"""Run measurement scenarios and record each run in a uniform layout (measurement plan §6.2, §6.3).

Three modes:
- `--scenario M2|M3L|M4|M7 [--repeats N] [--cell NAME ...]` runs single-laptop scenarios end to end:
  for every cell and repeat it starts the peers on 127.0.0.1, waits for the workload, checks
  convergence with status.py, stops the peers gracefully (REPL `quit`), writes `run.json`, runs
  analyze.py, and compresses the logs into `logs.zip`. A failed cell is recorded and the sweep
  continues. (`SMOKE` is a tiny scenario used by the test suite.)
- `--env [FILE]` prints or writes this machine's environment (commit, OS, Python, clocks, library
  versions). Each laptop in a LAN run saves one into the run folder's `env/`.
- `--record M1|M3|M5a|M5b|M6a|M6b --repeat K --run-dir DIR` post-processes a LAN run whose logs
  and offsets the operators collected into DIR: writes `run.json`, runs analyze.py with the
  offsets, and compresses the logs.

`--transport grpc shm` runs both arms of the shared-memory variation, taking turns within every cell and
repeat so that heat and background load affect them equally (shared-memory plan §7.3). The arm is named
after the transport, and an arm with such a name always runs with that transport.

Scenario parameters live in SCENARIOS below and mirror measurement plan §7 and, for M7, shared-memory
plan §7.2; they are frozen once collection starts.

Examples:
    python tools/sweep.py --scenario M4 --repeats 3
    python tools/sweep.py --scenario M4 --repeats 1 --cell v64-b1-r10
    python tools/sweep.py --scenario M7 --transport grpc shm
    python tools/sweep.py --env env/laptop1.json
    python tools/sweep.py --record M1 --repeat 1 --ref-ip 192.168.1.11 \\
        --run-dir docs/results/measure/M1/baseline/20261220-1400-M1-r1
"""
import argparse
import json
import os
import platform
import queue
import shutil
import socket
import subprocess
import sys
import threading
import time
import zipfile
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
READY_TIMEOUT = 30.0
TRANSPORTS = ("grpc", "shm")


def transport_flags(arm: str) -> list[str]:
    """Return the peer flags an arm needs: its transport if it is named after one, else none.

    Tying the two together keeps a run from being stored under the wrong arm.
    """
    return ["--transport", arm] if arm in TRANSPORTS else []


def m1_args() -> list[str]:
    return ["--workload", "random", "--rate", "20", "--value-size", "100", "--keys", "1000",
            "--read-rate", "20", "--duration", "60", "--linger", "30"]


def m6_args() -> list[str]:
    return ["--workload", "random", "--rate", "10", "--value-size", "100", "--keys", "1000",
            "--duration", "90", "--linger", "30"]


def m3_args(rate: int) -> list[str]:
    return ["--workload", "random", "--keys", "10", "--rate", str(rate), "--value-size", "100",
            "--duration", "60", "--linger", "15"]


def m4_cells() -> list[dict]:
    cells = []
    for size, burst in ((64, 1), (1024, 1), (8192, 1), (65536, 1), (65536, 16)):
        for rate in (10, 100, 1000):
            writer = ["--workload", "random", "--value-size", str(size), "--burst", str(burst),
                      "--rate", str(rate), "--keys", "100", "--duration", "20", "--linger", "5"]
            # The reader reads until the sweep stops it, so reads cover the writer's whole run.
            reader = ["--read-rate", "200", "--keys", "100", "--duration", "3600"]
            cells.append({"name": f"v{size}-b{burst}-r{rate}", "peers": [reader, writer], "wait_for": [1],
                          "timeout": 120})
    return cells


def m7_cells() -> list[dict]:
    """Cells with 2, 4 or 6 peers on one laptop, all writing and reading (shared-memory plan §7.2)."""
    return [{"name": f"p{count}-v{size}",
             "peers": [["--workload", "random", "--rate", "50", "--value-size", str(size), "--keys", "100",
                        "--read-rate", "50", "--duration", "20", "--linger", "5"]] * count,
             "wait_for": list(range(count)), "timeout": 180}
            for size in (64, 65536) for count in (2, 4, 6)]


# Each local cell: peer argument lists (peer 0 is everyone's seed), the peers whose LINGER_DONE ends
# the run, and a generous timeout. LAN scenarios list the per-role arguments for run.json only.
SCENARIOS = {
    "M2": {"where": "local", "cells": [
        {"name": f"keys{k}", "peers": [["--workload", "fill", "--keys", str(k), "--value-size", "100",
                                        "--rate", "50", "--burst", "100", "--linger", "60"], [], []],
         "wait_for": [0], "timeout": 300} for k in (1000, 10000, 50000)]},
    "M3L": {"where": "local", "cells": [
        {"name": f"rate{r}", "peers": [m3_args(r)] * 3, "wait_for": [0, 1, 2], "timeout": 180}
        for r in (2, 10, 50)]},
    "M4": {"where": "local", "cells": m4_cells()},
    "M7": {"where": "local", "cells": m7_cells()},
    "SMOKE": {"where": "local", "cells": [
        {"name": "tiny", "peers": [["--workload", "random", "--keys", "20", "--rate", "20",
                                    "--value-size", "100", "--duration", "1", "--linger", "1",
                                    "--read-rate", "20"]] * 2,
         "wait_for": [0, 1], "timeout": 60}]},
    "M1": {"where": "lan", "roles": {"all six peers": m1_args()}},
    "M3": {"where": "lan", "cells": {f"rate{r}": {"all six peers": m3_args(r)} for r in (2, 10, 50)}},
    "M5a": {"where": "lan", "roles": {"all six peers": []}},
    "M5b": {"where": "lan", "roles": {"five writers": m1_args(), "joiner (starts at t = 20 s)": []}},
    "M6a": {"where": "lan", "roles": {"all six peers (REPL on)": m6_args()}},
    "M6b": {"where": "lan", "roles": {"all six peers (REPL on)": m6_args()}},
}


def environment() -> dict:
    """Return this machine's environment for run.json (measurement plan §3, Reproducibility).

    `dirty` means a tracked file differs from the commit. Untracked files do not count: hosts files
    and the results of earlier runs are always present during collection.
    """
    import grpc
    import google.protobuf

    def git(*args: str) -> str | None:
        try:
            return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, timeout=10,
                                  check=True).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            return None

    def clock(name: str) -> dict:
        c = time.get_clock_info(name)
        return {"implementation": c.implementation, "resolution": c.resolution, "adjustable": c.adjustable,
                "monotonic": c.monotonic}

    status = git("status", "--porcelain", "--untracked-files=no")
    return {"commit": git("rev-parse", "HEAD"), "dirty": bool(status) if status is not None else None,
            "host": socket.gethostname(), "os": platform.platform(), "python": platform.python_version(),
            "cpu_count": os.cpu_count(), "clock_monotonic": clock("monotonic"), "clock_time": clock("time"),
            "grpcio": grpc.__version__, "protobuf": google.protobuf.__version__}


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_peer(index: int, args: list[str], log_dir: Path, seed: int, label: str,
               seed_addr: str | None) -> dict:
    """Start one peer.py with a REPL on stdin and a thread collecting its output lines."""
    port = free_port()
    cmd = [sys.executable, str(ROOT / "peer.py"), "--port", str(port), "--host", "127.0.0.1",
           "--advertise", f"127.0.0.1:{port}", "--log-dir", str(log_dir), "--seed", str(seed),
           "--run-label", label, *args]
    if seed_addr:
        cmd += ["--seeds", seed_addr]
    proc = subprocess.Popen(cmd, cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, encoding="utf-8")
    lines: queue.Queue = queue.Queue()
    def pump() -> None:
        for line in proc.stdout:
            lines.put(line.rstrip("\n"))

    threading.Thread(target=pump, daemon=True).start()
    return {"index": index, "proc": proc, "lines": lines, "address": f"127.0.0.1:{port}", "args": args,
            "seed": seed, "output": []}


def wait_line(peer: dict, prefix: str, timeout: float) -> str | None:
    """Return the next output line starting with prefix, or None on timeout or exit."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            line = peer["lines"].get(timeout=0.2)
        except queue.Empty:
            if peer["proc"].poll() is not None and peer["lines"].empty():
                return None
            continue
        peer["output"].append(line)
        if line.startswith(prefix):
            return line
    return None


def run_cell(scenario: str, cell: dict, arm: str, repeat: int, out: Path) -> Path:
    """Run one cell once and record it; returns the run folder.

    If arm is the name of a transport, every peer runs with it.
    """
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    run_dir = out / scenario / arm / f"{stamp}-{cell['name']}-r{repeat}"
    log_dir = run_dir / "logs"
    log_dir.mkdir(parents=True)
    label = f"{scenario}-{cell['name']}-r{repeat}"
    record = {"scenario": scenario, "cell": cell["name"], "arm": arm, "repeat": repeat, "label": label,
              "started_at": time.time(), "environment": environment(), "peers": [], "errors": []}
    peers: list[dict] = []
    try:
        for i, args in enumerate([*args, *transport_flags(arm)] for args in cell["peers"]):
            seed_addr = peers[0]["address"] if peers else None
            peer = start_peer(i, args, log_dir, repeat * 100 + i, label, seed_addr)
            peers.append(peer)
            ready = wait_line(peer, "READY ", READY_TIMEOUT)
            if ready is None:
                raise RuntimeError(f"peer {i} did not print READY")
            peer["replica_id"] = ready.split()[1]
        for i in cell["wait_for"]:
            if wait_line(peers[i], "LINGER_DONE", cell["timeout"]) is None:
                raise RuntimeError(f"peer {i} did not finish its workload within {cell['timeout']} s")
        status = subprocess.run([sys.executable, str(ROOT / "tools" / "status.py"), "--wait", "15",
                                 *[p["address"] for p in peers]], capture_output=True, text=True,
                                encoding="utf-8", timeout=120)
        record["converged"] = status.returncode == 0
        record["status_output"] = status.stdout
    except Exception as exc:  # record and move on: a failed cell must not stop the sweep
        record["errors"].append(str(exc))
    finally:
        for peer in peers:
            if peer["proc"].poll() is None:
                try:
                    peer["proc"].stdin.write("quit\n")
                    peer["proc"].stdin.flush()
                except OSError:
                    pass
        for peer in peers:
            try:
                peer["proc"].wait(timeout=30)
            except subprocess.TimeoutExpired:
                peer["proc"].kill()
                peer["proc"].wait()
                record["errors"].append(f"peer {peer['index']} did not exit after quit; killed")
            record["peers"].append({"index": peer["index"], "replica_id": peer.get("replica_id"),
                                    "address": peer["address"], "seed": peer["seed"], "args": peer["args"],
                                    "exit_code": peer["proc"].returncode})
    record["finished_at"] = time.time()
    finish_run(run_dir, record, [])
    return run_dir


def finish_run(run_dir: Path, record: dict, analyze_extra: list[str]) -> None:
    """Analyze the run's logs, compress them into logs.zip, and write run.json."""
    log_dir = run_dir / "logs"
    result = subprocess.run([sys.executable, str(ROOT / "tools" / "analyze.py"), str(log_dir),
                             "--out", str(run_dir / "analysis.json"), *analyze_extra],
                            capture_output=True, text=True, encoding="utf-8", timeout=600)
    record["analysis_ok"] = result.returncode == 0
    if result.returncode != 0:
        record.setdefault("errors", []).append(f"analyze.py failed: {result.stderr[-2000:]}")
    if log_dir.exists():
        with zipfile.ZipFile(run_dir / "logs.zip", "w", zipfile.ZIP_DEFLATED) as archive:
            for f in sorted(log_dir.rglob("*.jsonl")):
                archive.write(f, f.relative_to(log_dir).as_posix())
        shutil.rmtree(log_dir)
    (run_dir / "run.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")


def record_lan(scenario: str, repeat: int, run_dir: Path, cell: str | None, ref_ip: str | None) -> None:
    """Write run.json for a LAN run collected by hand, then analyze and compress it."""
    spec = SCENARIOS[scenario]
    roles = spec["cells"][cell] if cell else spec.get("roles")
    record = {"scenario": scenario, "cell": cell, "arm": run_dir.parent.name, "repeat": repeat,
              "label": f"{scenario}{'-' + cell if cell else ''}-r{repeat}", "parameters": roles,
              "recorded_at": time.time(), "environment": environment(), "laptop_environments": {}}
    for f in sorted((run_dir / "env").glob("*.json")):
        record["laptop_environments"][f.stem] = json.loads(f.read_text(encoding="utf-8"))
    extra = []
    for phase in ("before", "after"):
        if (run_dir / "offsets" / phase).is_dir():
            extra += [f"--offsets-{phase}", str(run_dir / "offsets" / phase)]
    if ref_ip:
        extra += ["--ref-ip", ref_ip]
    finish_run(run_dir, record, extra)


def main(argv: list[str] | None = None) -> int:
    """Run the selected mode; returns 0 if every run succeeded, 1 otherwise."""
    p = argparse.ArgumentParser(description="Run and record mini2 measurement scenarios.")
    p.add_argument("--scenario", choices=[s for s, v in SCENARIOS.items() if v["where"] == "local"])
    p.add_argument("--cell", action="append", help="run only these cells (repeatable)")
    p.add_argument("--arm", help="name of the arm, if not a transport (default: baseline)")
    p.add_argument("--transport", nargs="+", choices=TRANSPORTS, metavar="NAME",
                   help="grpc, shm or both: run these arms in turn")
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--out", default=str(ROOT / "docs" / "results" / "measure"))
    p.add_argument("--env", nargs="?", const="-", help="print (or write to FILE) this machine's environment")
    p.add_argument("--record", choices=[s for s, v in SCENARIOS.items() if v["where"] == "lan"])
    p.add_argument("--repeat", type=int, help="--record: the repeat number")
    p.add_argument("--run-dir", help="--record: the collected run folder")
    p.add_argument("--record-cell", help="--record: the cell name (M3: rate2, rate10, rate50)")
    p.add_argument("--ref-ip", help="--record: IP of the reference laptop")
    args = p.parse_args(argv)
    if args.arm and args.transport:
        p.error("--transport names the arms itself; do not combine it with --arm")
    arms = args.transport or [args.arm or "baseline"]

    if args.env:
        text = json.dumps(environment(), indent=2) + "\n"
        if args.env == "-":
            print(text, end="")
        else:
            Path(args.env).parent.mkdir(parents=True, exist_ok=True)
            Path(args.env).write_text(text, encoding="utf-8")
        return 0
    if args.record:
        if args.repeat is None or not args.run_dir:
            p.error("--record needs --repeat and --run-dir")
        record_lan(args.record, args.repeat, Path(args.run_dir), args.record_cell, args.ref_ip)
        print(f"recorded {args.run_dir}")
        return 0
    if not args.scenario:
        p.error("give --scenario, --env or --record")

    cells = [c for c in SCENARIOS[args.scenario]["cells"] if not args.cell or c["name"] in args.cell]
    failures = 0
    for cell in cells:
        for repeat, arm in ((r, a) for r in range(1, args.repeats + 1) for a in arms):
            run_dir = run_cell(args.scenario, cell, arm, repeat, Path(args.out))
            rec = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
            ok = not rec["errors"] and rec.get("converged") and rec.get("analysis_ok")
            failures += 0 if ok else 1
            print(f"{'OK  ' if ok else 'FAIL'} {args.scenario} {cell['name']} r{repeat} {arm} -> {run_dir}"
                  + ("" if ok else f"  {rec['errors']}"), flush=True)
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
