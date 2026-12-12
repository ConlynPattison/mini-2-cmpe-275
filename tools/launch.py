"""Start N local peers as separate processes (plan §6.6).

Peer i listens on base-port + i, advertises host-ip:port, and uses peer 0 as its seed. Each peer's
`READY` line is printed as it arrives; later output from a peer is printed prefixed with its index.
Ctrl-C stops everything: the peers share the console, so each receives Ctrl-C and leaves
gracefully; any still running after a few seconds is terminated.

Examples:
    python tools/launch.py --count 3
    python tools/launch.py --count 2 --base-port 50061 -- --workload random --duration 10
"""
import argparse
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def forward_output(index: int, proc: subprocess.Popen, ready: threading.Event) -> None:
    """Echo one peer's output: the READY line as is, everything after it prefixed with [index]."""
    for line in proc.stdout:
        line = line.rstrip("\n")
        if not ready.is_set() and line.startswith("READY "):
            print(line, flush=True)
            ready.set()
        else:
            print(f"[{index}] {line}", flush=True)
    ready.set()  # the peer exited; do not wait for READY forever


def main(argv: list[str] | None = None) -> int:
    """Start the peers, wait for Ctrl-C, then shut them down. Returns the exit code."""
    argv = sys.argv[1:] if argv is None else argv
    extra: list[str] = []
    if "--" in argv:
        split = argv.index("--")
        argv, extra = argv[:split], argv[split + 1:]
    p = argparse.ArgumentParser(description="Start N local mini2 peers.",
                                epilog="Arguments after -- are passed to every peer.py.")
    p.add_argument("--count", type=int, required=True)
    p.add_argument("--base-port", type=int, default=50051)
    p.add_argument("--host-ip", default="127.0.0.1", help="IP the peers bind to and advertise")
    args = p.parse_args(argv)

    seed = f"{args.host_ip}:{args.base_port}"
    procs: list[subprocess.Popen] = []
    try:
        for i in range(args.count):
            port = args.base_port + i
            cmd = [sys.executable, str(ROOT / "peer.py"), "--no-repl", "--port", str(port),
                   "--host", args.host_ip, "--advertise", f"{args.host_ip}:{port}", "--seeds", seed, *extra]
            proc = subprocess.Popen(cmd, cwd=ROOT, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, text=True, encoding="utf-8")
            procs.append(proc)
            ready = threading.Event()
            threading.Thread(target=forward_output, args=(i, proc, ready), daemon=True).start()
            ready.wait()  # peer 0 must be up before the others use it as their seed
        while any(proc.poll() is None for proc in procs):
            time.sleep(0.5)
        return 0
    except KeyboardInterrupt:
        deadline = time.monotonic() + 5.0  # time for each peer's graceful leave
        for proc in procs:
            try:
                proc.wait(timeout=max(0.0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                pass
        return 0
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.terminate()
        for proc in procs:
            proc.wait()


if __name__ == "__main__":
    sys.exit(main())
