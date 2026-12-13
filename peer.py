"""Run one mini2 peer: start a Node, optionally run a scripted workload, then serve a REPL (plan §6.5).

Output lines that tests and tools parse are fixed by the plans: exactly one `READY <replica_id>
<address>` line after start, `WORKLOAD_DONE <n>` after a workload, `LINGER_DONE` after a non-zero
`--linger`, and `ERR <message>` for a failed REPL command. Every line is flushed at once so a parent
process reading the pipe sees it.

Measurement support (measurement plan §5): workloads are seedable and paced on a fixed schedule,
and the workload runner logs `workload` events (start, end with lag, linger_end); an optional reader
thread issues `get`s; the REPL `mark` and `crash` commands log exact operator events. When the REPL
is enabled, the workload runs in a background thread so REPL commands work during it.

Examples:
    python peer.py --port 50051
    python peer.py --port 50052 --seeds 127.0.0.1:50051
    python peer.py --seeds-file hosts.txt --advertise 192.168.1.12:50051 --no-repl
    python peer.py --port 50053 --seeds 127.0.0.1:50051 --sync-mode digest
"""
import argparse
import json
import os
import random
import sys
import threading
import time
from pathlib import Path

from mini2 import MAX_VALUE_BYTES, Node

HELP = """commands:
  put <key> <value>     store value (parsed as JSON; stored as a string if that fails)
  get <key>             print the value as JSON, or (nil) if missing or deleted
  del <key>             delete key
  incr <name> [delta]   add delta (default 1) to counter name
  ctr <name>            print counter name
  sadd <set> <elem>     add elem to set
  srem <set> <elem>     remove elem from set
  smembers <set>        print the set's members as a sorted JSON list
  status                print this node's status as JSON
  peers                 print the member table, one row per member
  hash                  print this node's state hash
  mark <text>           write a `mark` event with this text to the op log
  leave | quit          leave the group gracefully and exit 0
  crash                 log a `crash` event, then exit at once without leaving (exit code 1)
  help                  show this help"""


def read_hosts(path: str) -> list[str]:
    """Return the host:port lines of a hosts file, skipping blank lines and # comments."""
    lines = Path(path).read_text(encoding="utf-8").splitlines()
    return [line.strip() for line in lines if line.strip() and not line.strip().startswith("#")]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command line described in plan §6.5 and measurement plan §5.2."""
    p = argparse.ArgumentParser(description="Run one mini2 peer.")
    p.add_argument("--port", type=int, default=50051)
    p.add_argument("--host", default="0.0.0.0", help="interface to bind")
    p.add_argument("--advertise", help="IP:PORT other peers dial (default 127.0.0.1:<port>)")
    p.add_argument("--seeds", default="", help="comma-separated host:port seeds")
    p.add_argument("--seeds-file", help="file with one host:port per line")
    p.add_argument("--sync-interval", type=float, default=2.0)
    p.add_argument("--heartbeat-interval", type=float, default=1.0)
    p.add_argument("--fail-timeout", type=float, default=5.0)
    p.add_argument("--log-dir", default="logs")
    p.add_argument("--drop-push-prob", type=float, default=0.0)
    p.add_argument("--no-repl", action="store_true", help="serve until terminated instead of reading stdin")
    p.add_argument("--workload", choices=["random", "counter", "fill"])
    p.add_argument("--duration", type=float, default=30.0, help="random workload and reader: seconds")
    p.add_argument("--rate", type=float, default=20.0, help="operations (bursts) per second")
    p.add_argument("--keys", type=int, default=100, help="key space size (keys k/0 .. k/<keys-1>)")
    p.add_argument("--count", type=int, default=1000, help="counter workload: increments")
    p.add_argument("--counter-name", default="c")
    p.add_argument("--exit-after-workload", action="store_true", help="leave and exit 0 after the workload")
    p.add_argument("--seed", type=int, help="seed for the workload and reader random choices")
    p.add_argument("--value-size", type=int, help="random/fill: write strings of exactly this encoded size")
    p.add_argument("--burst", type=int, default=1, help="writes per scheduled operation")
    p.add_argument("--delete-frac", type=float, default=0.0, help="random: fraction of writes that delete")
    p.add_argument("--read-rate", type=float, default=0.0, help="reader thread: gets per second")
    p.add_argument("--linger", type=float, default=0.0, help="seconds to keep serving after the workload")
    p.add_argument("--stats-interval", type=float, default=1.0, help="seconds between stats events; 0 = off")
    p.add_argument("--run-label", help="label recorded in the start event")
    p.add_argument("--sync-mode", choices=["full", "digest"], default="full",
                   help="full: every sync round exchanges whole maps (baseline); digest: compare state "
                        "hashes first and exchange maps only if they differ (Variation 1). Every peer "
                        "in a group must run code that has the Digest RPC")
    args = p.parse_args(argv)
    if args.value_size is not None and not 3 <= args.value_size <= MAX_VALUE_BYTES:
        p.error(f"--value-size must be between 3 and {MAX_VALUE_BYTES}")
    if args.burst < 1:
        p.error("--burst must be at least 1")
    if args.workload == "random" and args.burst > args.keys:
        p.error("--burst cannot exceed --keys (a burst writes distinct keys)")
    if not 0.0 <= args.delete_frac <= 1.0:
        p.error("--delete-frac must be between 0 and 1")
    if args.rate <= 0 or args.read_rate < 0:
        p.error("--rate must be positive and --read-rate non-negative")
    return args


def make_value(index: int, size: int) -> str:
    """Return an ASCII string whose JSON encoding is exactly size bytes (two quotes plus size - 2 chars)."""
    return (f"{index}:" + "x" * size)[: size - 2]


def run_workload(node: Node, args: argparse.Namespace, rng: random.Random) -> int:
    """Run the chosen workload and return the number of writes issued (puts + deletes + increments).

    Pacing follows a fixed schedule (measurement plan §3): operation i is due at start + i / rate.
    A writer that falls behind issues late operations at once and skips none; the largest lag is
    logged in the `workload` end event. Each operation issues `--burst` writes.
    """
    common = {"kind": args.workload, "requested_rate": args.rate, "burst": args.burst}
    node.log_event("workload", stage="start", **common)
    interval = 1.0 / args.rate
    started = time.monotonic()
    ops = writes = next_key = 0
    max_lag = 0.0
    while True:
        if args.workload == "random" and time.monotonic() - started >= args.duration:
            break
        if args.workload == "counter" and writes >= args.count:
            break
        if args.workload == "fill" and next_key >= args.keys:
            break
        max_lag = max(max_lag, time.monotonic() - (started + ops * interval))
        if args.workload == "random":
            for k in rng.sample(range(args.keys), args.burst):
                if rng.random() < args.delete_frac:
                    node.delete(f"k/{k}")
                else:
                    node.put(f"k/{k}", make_value(writes, args.value_size) if args.value_size
                             else rng.randrange(1_000_000))
                writes += 1
        elif args.workload == "fill":
            for k in range(next_key, min(next_key + args.burst, args.keys)):
                value = make_value(k, args.value_size) if args.value_size else rng.randrange(1_000_000)
                node.put(f"k/{k}", value)
                writes += 1
            next_key += args.burst
        else:
            for _ in range(min(args.burst, args.count - writes)):
                node.incr(args.counter_name)
                writes += 1
        ops += 1
        delay = started + ops * interval - time.monotonic()
        if delay > 0:
            time.sleep(delay)
    node.log_event("workload", stage="end", n=writes, max_lag_ms=round(max_lag * 1000, 3), **common)
    return writes


def read_loop(node: Node, args: argparse.Namespace, rng: random.Random, stop: threading.Event,
              limit: float | None) -> None:
    """Issue gets on random keys at --read-rate until stop is set or limit seconds have passed.

    Each get is logged by the Node with the version it returned, which is what stale-read analysis
    needs. Pacing follows the same fixed schedule as the workload.
    """
    interval = 1.0 / args.read_rate
    started = time.monotonic()
    done = 0
    while not stop.is_set() and (limit is None or time.monotonic() - started < limit):
        node.get(f"k/{rng.randrange(args.keys)}")
        done += 1
        delay = started + done * interval - time.monotonic()
        if delay > 0:
            stop.wait(delay)


def parse_value(text: str):
    """Parse a REPL value as JSON, falling back to the raw string."""
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


def run_command(node: Node, line: str) -> bool:
    """Execute one REPL line, printing its result. Returns False when the REPL should exit.

    Raises:
        ValueError, TypeError, RuntimeError: The command failed; the caller prints ERR.
    """
    parts = line.split(maxsplit=2)
    if not parts:
        return True
    cmd, rest = parts[0], parts[1:]

    def need(n: int) -> list[str]:
        if len(rest) < n:
            raise ValueError(f"{cmd}: expected {n} argument(s); try help")
        return rest

    missing = object()
    if cmd == "put":
        key, text = need(2)
        node.put(key, parse_value(text))
        print("OK")
    elif cmd == "get":
        value = node.get(need(1)[0], missing)
        print("(nil)" if value is missing else json.dumps(value))
    elif cmd == "del":
        node.delete(need(1)[0])
        print("OK")
    elif cmd == "incr":
        name = need(1)[0]
        node.incr(name, int(rest[1]) if len(rest) > 1 else 1)
        print("OK")
    elif cmd == "ctr":
        print(node.counter(need(1)[0]))
    elif cmd in ("sadd", "srem"):
        name, element = need(2)
        (node.set_add if cmd == "sadd" else node.set_remove)(name, element)
        print("OK")
    elif cmd == "smembers":
        print(json.dumps(sorted(node.set_members(need(1)[0]))))
    elif cmd == "status":
        print(json.dumps(node.status(), sort_keys=True))
    elif cmd == "peers":
        for m in node.status()["members"]:
            print(f"{m['replica_id']} {m['status']} {m['address']} hb={m['heartbeat']}")
    elif cmd == "hash":
        print(node.status()["state_hash"])
    elif cmd == "mark":
        need(1)
        node.log_event("mark", text=line.split(maxsplit=1)[1])  # the rest of the line, spaces kept
        print("OK")
    elif cmd in ("leave", "quit"):
        node.leave()
        print("BYE")
        return False
    elif cmd == "crash":
        # The op log is line-buffered, so the crash line reaches the OS before the process dies.
        node.log_event("crash")
        os._exit(1)  # no leave, no cleanup: peers must detect the failure themselves
    elif cmd == "help":
        print(HELP)
    else:
        raise ValueError(f"unknown command {cmd!r}; try help")
    return True


def main(argv: list[str] | None = None) -> int:
    """Start the peer, run the workload, reader and REPL as requested, and return the exit code."""
    # Pipes default to the locale encoding on Windows; force UTF-8 so parents parse the same bytes
    # on every OS, and line buffering so each line is visible as soon as it is printed.
    sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
    sys.stdin.reconfigure(encoding="utf-8")
    args = parse_args(argv)
    seeds = [s.strip() for s in args.seeds.split(",") if s.strip()]
    if args.seeds_file:
        seeds += read_hosts(args.seeds_file)

    node = Node(port=args.port, host=args.host, advertise=args.advertise, seeds=seeds,
                sync_interval=args.sync_interval, heartbeat_interval=args.heartbeat_interval,
                fail_timeout=args.fail_timeout, log_dir=args.log_dir, drop_push_prob=args.drop_push_prob,
                stats_interval=args.stats_interval, run_label=args.run_label, sync_mode=args.sync_mode)
    node.start()
    print(f"READY {node.replica_id} {node.address}")

    # Separate generators so adding reads does not change the workload's key sequence for a seed.
    workload_rng = random.Random(args.seed)
    reader_rng = random.Random(f"reader-{args.seed}") if args.seed is not None else random.Random()
    reader_stop = threading.Event()
    if args.read_rate > 0:
        # With a workload, reads last for the workload plus linger; alone, for duration plus linger.
        limit = None if args.workload else args.duration + args.linger
        threading.Thread(target=read_loop, args=(node, args, reader_rng, reader_stop, limit),
                         name="reader", daemon=True).start()

    def workload_then_linger() -> None:
        try:
            print(f"WORKLOAD_DONE {run_workload(node, args, workload_rng)}")
            common = {"kind": args.workload, "requested_rate": args.rate, "burst": args.burst}
            if args.linger > 0:
                time.sleep(args.linger)
                node.log_event("workload", stage="linger_end", **common)
                print("LINGER_DONE")
            else:
                node.log_event("workload", stage="linger_end", **common)
        except RuntimeError:
            pass  # the REPL ran `leave`/`quit` mid-workload: writes are refused, so stop quietly
        finally:
            reader_stop.set()

    try:
        workload_thread = None
        if args.workload and (args.no_repl or args.exit_after_workload):
            workload_then_linger()
            if args.exit_after_workload:
                node.leave()
                return 0
        elif args.workload:
            # With a REPL, the workload runs alongside it, so operators can type `mark` or `crash`
            # mid-workload and get exact event times (measurement plan §7, M6).
            workload_thread = threading.Thread(target=workload_then_linger, name="workload", daemon=True)
            workload_thread.start()

        if args.no_repl:
            # Serve until terminated. A sleep loop, not Event.wait(): on Windows, Ctrl-C cannot
            # interrupt a wait without a timeout, so the KeyboardInterrupt below would never fire.
            while True:
                time.sleep(1.0)

        for line in sys.stdin:
            try:
                if not run_command(node, line.strip()):
                    return 0
            except (ValueError, TypeError, RuntimeError) as exc:
                print(f"ERR {exc}")
        if workload_thread is not None:
            # stdin closed early: let the workload finish first, as when it ran before the REPL.
            while workload_thread.is_alive():
                workload_thread.join(timeout=1.0)
        node.leave()  # stdin closed: treat like quit
        return 0
    except KeyboardInterrupt:
        node.leave()
        return 0
    finally:
        reader_stop.set()


if __name__ == "__main__":
    sys.exit(main())
