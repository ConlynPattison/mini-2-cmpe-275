"""Run one mini2 peer: start a Node, optionally run a scripted workload, then serve a REPL (plan §6.5).

Output lines that tests and tools parse are fixed by the plan: exactly one `READY <replica_id>
<address>` line after start, `WORKLOAD_DONE <n>` after a workload, and `ERR <message>` for a failed
REPL command. Every line is flushed at once so a parent process reading the pipe sees it.

Examples:
    python peer.py --port 50051
    python peer.py --port 50052 --seeds 127.0.0.1:50051
    python peer.py --seeds-file hosts.txt --advertise 192.168.1.12:50051 --no-repl
"""
import argparse
import json
import os
import random
import sys
import time
from pathlib import Path

from mini2 import Node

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
  leave | quit          leave the group gracefully and exit 0
  crash                 exit at once without leaving (exit code 1)
  help                  show this help"""


def read_hosts(path: str) -> list[str]:
    """Return the host:port lines of a hosts file, skipping blank lines and # comments."""
    lines = Path(path).read_text(encoding="utf-8").splitlines()
    return [line.strip() for line in lines if line.strip() and not line.strip().startswith("#")]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command line described in plan §6.5."""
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
    p.add_argument("--workload", choices=["random", "counter"])
    p.add_argument("--duration", type=float, default=30.0, help="random workload: seconds")
    p.add_argument("--rate", type=float, default=20.0, help="operations per second")
    p.add_argument("--keys", type=int, default=100, help="random workload: key space size")
    p.add_argument("--count", type=int, default=1000, help="counter workload: increments")
    p.add_argument("--counter-name", default="c")
    p.add_argument("--exit-after-workload", action="store_true", help="leave and exit 0 after the workload")
    return p.parse_args(argv)


def run_workload(node: Node, args: argparse.Namespace) -> int:
    """Run the chosen workload at args.rate operations per second; return the number of operations.

    Operations are paced against a fixed schedule (start + i / rate), so a slow operation does not
    lower the average rate.
    """
    interval = 1.0 / args.rate
    started = time.monotonic()
    done = 0
    while True:
        if args.workload == "random":
            if time.monotonic() - started >= args.duration:
                break
            node.put(f"k/{random.randrange(args.keys)}", random.randrange(1_000_000))
        else:
            if done >= args.count:
                break
            node.incr(args.counter_name)
        done += 1
        delay = started + done * interval - time.monotonic()
        if delay > 0:
            time.sleep(delay)
    return done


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
    elif cmd in ("leave", "quit"):
        node.leave()
        print("BYE")
        return False
    elif cmd == "crash":
        os._exit(1)  # no leave, no cleanup: peers must detect the failure themselves
    elif cmd == "help":
        print(HELP)
    else:
        raise ValueError(f"unknown command {cmd!r}; try help")
    return True


def main(argv: list[str] | None = None) -> int:
    """Start the peer, run the workload and REPL as requested, and return the exit code."""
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
                fail_timeout=args.fail_timeout, log_dir=args.log_dir, drop_push_prob=args.drop_push_prob)
    node.start()
    print(f"READY {node.replica_id} {node.address}")

    try:
        if args.workload:
            print(f"WORKLOAD_DONE {run_workload(node, args)}")
            if args.exit_after_workload:
                node.leave()
                return 0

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
        node.leave()  # stdin closed: treat like quit
        return 0
    except KeyboardInterrupt:
        node.leave()
        return 0


if __name__ == "__main__":
    sys.exit(main())
