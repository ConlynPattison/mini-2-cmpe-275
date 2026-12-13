"""End-to-end tests (plan phase 4): peer.py processes on localhost, checked with tools/status.py.

Each peer is a separate process started with sys.executable on a fixed free port, using the fast
test timings. A reader thread per process collects its output lines so tests can wait for READY,
WORKLOAD_DONE or REPL replies without blocking on a pipe (which works the same on every OS).
"""
import json
import queue
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from helpers import FAST, free_port, wait_until

ROOT = Path(__file__).resolve().parent.parent
START_TIMEOUT = 20.0  # a cold Python + gRPC start can take several seconds on a busy Windows machine


def spawn(log_dir: Path, seeds: list[str] = (), extra: list[str] = (), repl: bool = False) -> dict:
    """Start peer.py on a free port and wait for its READY line.

    Returns a dict with the process, its output-line queue, address and replica id.
    """
    port = free_port()
    cmd = [sys.executable, str(ROOT / "peer.py"), "--port", str(port), "--host", "127.0.0.1",
           "--advertise", f"127.0.0.1:{port}", "--log-dir", str(log_dir),
           "--sync-interval", str(FAST["sync_interval"]),
           "--heartbeat-interval", str(FAST["heartbeat_interval"]),
           "--fail-timeout", str(FAST["fail_timeout"])]
    if seeds:
        cmd += ["--seeds", ",".join(seeds)]
    if not repl:
        cmd.append("--no-repl")
    cmd += list(extra)
    proc = subprocess.Popen(cmd, cwd=ROOT, stdin=subprocess.PIPE if repl else subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8")
    lines: queue.Queue[str] = queue.Queue()

    def pump() -> None:
        for line in proc.stdout:
            lines.put(line.rstrip("\n"))

    threading.Thread(target=pump, daemon=True).start()
    peer = {"proc": proc, "lines": lines, "address": f"127.0.0.1:{port}"}
    ready = next_line(peer, lambda line: line.startswith("READY "), START_TIMEOUT)
    _, peer["replica_id"], address = ready.split()
    assert address == peer["address"]
    return peer


def next_line(peer: dict, match, timeout: float) -> str:
    """Return the next output line of peer for which match(line) is true.

    Raises:
        AssertionError: No such line within timeout seconds (the process may have exited).
    """
    deadline = time.monotonic() + timeout
    seen = []
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError(f"no matching line from {peer['address']} within {timeout}s; saw {seen}")
        try:
            line = peer["lines"].get(timeout=remaining)
        except queue.Empty:
            continue
        seen.append(line)
        if match(line):
            return line


def send(peer: dict, command: str) -> None:
    """Write one REPL command to peer's stdin."""
    peer["proc"].stdin.write(command + "\n")
    peer["proc"].stdin.flush()


def status_tool(*args: str) -> subprocess.CompletedProcess:
    """Run tools/status.py with args and capture its output."""
    return subprocess.run([sys.executable, str(ROOT / "tools" / "status.py"), *args], cwd=ROOT,
                          capture_output=True, text=True, encoding="utf-8", timeout=60)


def log_records(log_dir: Path, replica_id: str) -> list[dict]:
    """Parse one process's op log."""
    text = (log_dir / f"{replica_id}.jsonl").read_text(encoding="utf-8")
    return [json.loads(line) for line in text.splitlines()]


@pytest.fixture
def peers():
    """Collect started peers and kill any still running at the end of the test."""
    started: list[dict] = []
    yield started
    for peer in started:
        if peer["proc"].poll() is None:
            peer["proc"].kill()
        peer["proc"].wait(timeout=10)
        peer["proc"].stdout.close()
        if peer["proc"].stdin:
            peer["proc"].stdin.close()


def test_random_workload_converges(tmp_path, peers):
    peers.append(spawn(tmp_path))
    seed = [peers[0]["address"]]
    workload = ["--workload", "random", "--duration", "3", "--rate", "50"]
    peers.append(spawn(tmp_path, seed, workload))
    peers.append(spawn(tmp_path, seed, workload))
    peers.append(spawn(tmp_path, seed))
    for worker in peers[1:3]:
        next_line(worker, lambda line: line.startswith("WORKLOAD_DONE "), 15.0)

    result = status_tool("--wait", "10", *[p["address"] for p in peers])
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.strip().splitlines()[-1] == "CONVERGED"
    assert len(result.stdout.strip().splitlines()) == 5  # four rows and the verdict


def test_counter_workload_sums_on_every_peer(tmp_path, peers):
    workload = ["--workload", "counter", "--count", "200", "--rate", "200"]
    peers.append(spawn(tmp_path, extra=workload, repl=True))
    peers.append(spawn(tmp_path, [peers[0]["address"]], workload, repl=True))
    peers.append(spawn(tmp_path, [peers[0]["address"]], workload, repl=True))
    for peer in peers:
        assert next_line(peer, lambda line: line.startswith("WORKLOAD_DONE "), 15.0) == "WORKLOAD_DONE 200"

    result = status_tool("--wait", "10", *[p["address"] for p in peers])
    assert result.returncode == 0, result.stdout + result.stderr

    for peer in peers:
        send(peer, "ctr c")
        assert next_line(peer, lambda line: line.strip().lstrip("-").isdigit(), 5.0) == "600"
    for peer in peers:
        send(peer, "quit")
        next_line(peer, lambda line: line == "BYE", 10.0)
        assert peer["proc"].wait(timeout=10) == 0


def test_crash_is_detected_and_a_new_peer_converges(tmp_path, peers):
    peers.append(spawn(tmp_path))
    seed = [peers[0]["address"]]
    peers.append(spawn(tmp_path, seed, ["--workload", "random", "--duration", "1", "--rate", "50"]))
    peers.append(spawn(tmp_path, seed))
    next_line(peers[1], lambda line: line.startswith("WORKLOAD_DONE "), 10.0)
    assert status_tool("--wait", "10", *[p["address"] for p in peers]).returncode == 0

    crashed = peers[2]
    crashed["proc"].kill()  # no leave announcement: a crash
    crashed["proc"].wait(timeout=10)
    survivors = [p["address"] for p in peers[:2]]

    def survivors_see_one_gone() -> bool:
        rows = status_tool(*survivors).stdout.splitlines()[:2]
        return all(re.search(r"\balive=1 gone=1 left=0$", row) for row in rows)

    wait_until(survivors_see_one_gone, timeout=FAST["fail_timeout"] + 5.0,
               message="status.py on both survivors shows the crashed peer gone")

    newcomer = spawn(tmp_path, seed)
    peers.append(newcomer)
    assert newcomer["replica_id"] not in {p["replica_id"] for p in peers[:3]}
    live = survivors + [newcomer["address"]]
    result = status_tool("--wait", "10", *live)
    assert result.returncode == 0, result.stdout + result.stderr

    # The newcomer copied the crashed peer's row at join and, having never seen its heartbeat
    # rise, treats it as alive until fail_timeout passes (plan §6.2 merge rule); then all agree.
    def all_see_one_gone() -> bool:
        rows = status_tool(*live).stdout.splitlines()[:3]
        return all(row.endswith("alive=2 gone=1 left=0") for row in rows)

    wait_until(all_see_one_gone, timeout=FAST["fail_timeout"] + 5.0,
               message="all three live peers see the crashed peer gone")


def test_repl_smoke(tmp_path):
    port = free_port()
    commands = "put a 1\nget a\nsadd s x\nsmembers s\nquit\n"
    cmd = [sys.executable, str(ROOT / "peer.py"), "--port", str(port), "--host", "127.0.0.1",
           "--log-dir", str(tmp_path)]
    result = subprocess.run(cmd, cwd=ROOT, input=commands, capture_output=True, text=True, encoding="utf-8",
                            timeout=60)
    assert result.returncode == 0, result.stdout + result.stderr
    lines = result.stdout.splitlines()
    assert re.fullmatch(rf"READY [0-9a-f]{{32}} 127\.0\.0\.1:{port}", lines[0])
    assert lines[1:] == ["OK", "1", "OK", '["x"]', "BYE"]


def test_netcheck_reports_rtt_and_offsets(tmp_path, peers):
    # Phase 5 tool: on one machine every peer shares a clock, so offsets must be near zero.
    peers.append(spawn(tmp_path / "logs"))
    peers.append(spawn(tmp_path / "logs", [peers[0]["address"]]))
    dead = f"127.0.0.1:{free_port()}"
    hosts = tmp_path / "hosts.txt"
    hosts.write_text("# test hosts\n\n" + "\n".join([p["address"] for p in peers] + [dead]) + "\n",
                     encoding="utf-8")
    result = subprocess.run([sys.executable, str(ROOT / "tools" / "netcheck.py"), "--hosts", str(hosts),
                             "--samples", "5"], cwd=tmp_path, capture_output=True, text=True,
                            encoding="utf-8", timeout=60)
    assert result.returncode == 1, result.stdout + result.stderr  # one address is unreachable
    assert f"{dead:<21}  UNREACHABLE" in result.stdout

    reports = list((tmp_path / "logs").glob("offsets-*.json"))
    assert len(reports) == 1
    report = json.loads(reports[0].read_text(encoding="utf-8"))
    assert report["local_ips"] == ["127.0.0.1"]  # every address in the hosts file is on this machine
    assert report["peers"][dead] == {"reachable": False}
    for peer in peers:
        r = report["peers"][peer["address"]]
        assert r["reachable"] and r["replica_id"] == peer["replica_id"] and r["samples"] == 5
        assert 0 < r["rtt_min_ms"] <= r["rtt_median_ms"]
        assert abs(r["offset_ms"]) < 50.0, r


def test_op_logs_parse_and_count_puts(tmp_path, peers):
    peers.append(spawn(tmp_path))
    workload = ["--workload", "random", "--duration", "1", "--rate", "50", "--exit-after-workload"]
    peers.append(spawn(tmp_path, [peers[0]["address"]], workload))
    peers.append(spawn(tmp_path, [peers[0]["address"]], workload))
    done = {}
    for worker in peers[1:]:
        line = next_line(worker, lambda line: line.startswith("WORKLOAD_DONE "), 10.0)
        done[worker["replica_id"]] = int(line.split()[1])
        assert worker["proc"].wait(timeout=15) == 0  # --exit-after-workload leaves and exits 0
    peers[0]["proc"].kill()
    peers[0]["proc"].wait(timeout=10)

    files = sorted(tmp_path.glob("*.jsonl"))
    assert {f.stem for f in files} == {p["replica_id"] for p in peers}
    for f in files:
        records = log_records(tmp_path, f.stem)  # every line must parse as JSON
        for r in records:
            assert {"t_wall", "t_mono", "replica", "ev"} <= r.keys(), r
            assert r["replica"] == f.stem
        puts = sum(1 for r in records if r["ev"] == "put")
        assert puts == done.get(f.stem, 0)
    for replica_id in done:
        stages = [r.get("stage") for r in log_records(tmp_path, replica_id) if r["ev"] == "leave"]
        assert stages == ["start", "done"]


def test_digest_sync_mode_peers_converge_and_match_when_quiet(tmp_path, peers):
    # V1 plan §8.1: --sync-mode digest reaches the Node, and quiet rounds end at the fingerprint.
    peers.append(spawn(tmp_path, extra=["--sync-mode", "digest"]))
    seed = [peers[0]["address"]]
    peers.append(spawn(tmp_path, seed, ["--sync-mode", "digest", "--workload", "random", "--duration", "1",
                                        "--rate", "50"]))
    next_line(peers[1], lambda line: line.startswith("WORKLOAD_DONE "), 15.0)
    result = status_tool("--wait", "10", *[p["address"] for p in peers])
    assert result.returncode == 0, result.stdout + result.stderr

    def quiet_match_seen() -> bool:
        return all(any(r["ev"] == "sync" and r["digest_match"] is True
                       for r in log_records(tmp_path, p["replica_id"])) for p in peers)

    wait_until(quiet_match_seen, timeout=10.0, message="both peers log a matched fingerprint round")
    for p in peers:
        start = next(r for r in log_records(tmp_path, p["replica_id"]) if r["ev"] == "start")
        assert start["sync_mode"] == "digest"


def test_unknown_sync_mode_is_rejected():
    result = subprocess.run([sys.executable, str(ROOT / "peer.py"), "--sync-mode", "bogus", "--no-repl"],
                            cwd=ROOT, capture_output=True, text=True, encoding="utf-8", timeout=60)
    assert result.returncode == 2
    assert "--sync-mode" in result.stderr and "invalid choice" in result.stderr
    assert "READY" not in result.stdout
