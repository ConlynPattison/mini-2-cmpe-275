"""Measurement instrumentation tests (measurement plan §8): log fields, peer.py flags, REPL, sweep."""
import json
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

from helpers import make_nodes, start_node, wait_until
from mini2 import replica_pb2
from mini2.node import entry_to_pb, member_to_pb

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools"))
import sweep  # noqa: E402


def records(log_dir: Path, replica_id: str | None = None) -> list[dict]:
    """Parse one replica's op log, or the only log in log_dir."""
    files = [log_dir / f"{replica_id}.jsonl"] if replica_id else list(log_dir.glob("*.jsonl"))
    assert len(files) == 1, files
    return [json.loads(line) for line in files[0].read_text(encoding="utf-8").splitlines()]


def run_peer(log_dir: Path, *args: str,
             stdin: str | None = None) -> tuple[subprocess.CompletedProcess, list[dict]]:
    """Run peer.py to completion on a free port; return the process result and its op-log records."""
    cmd = [sys.executable, str(ROOT / "peer.py"), "--port", "0", "--host", "127.0.0.1",
           "--log-dir", str(log_dir), *args]
    result = subprocess.run(cmd, cwd=ROOT, input=stdin, capture_output=True, text=True, encoding="utf-8",
                            timeout=60)
    return result, records(log_dir)


# --- library instrumentation ----------------------------------------------------------------

def test_push_and_sync_lines_carry_message_sizes(tmp_path):
    with make_nodes(2, log_dir=tmp_path) as (a, b):
        wait_until(lambda: any(m["status"] == "alive" for m in a.status()["members"]), timeout=2.0,
                   message="A sees B")
        a.put("only", {"x": 1})
        wait_until(lambda: b.get("only") == {"x": 1}, timeout=2.0, message="B receives the put")
        entry = a._store.get_entry("only")
        push = next(r for r in records(tmp_path, a.replica_id) if r["ev"] == "push_send" and r["ok"])
        assert push["bytes"] == replica_pb2.EntryBatch(entries=[entry_to_pb("only", entry)]).ByteSize()

        # Once the maps are equal and stay so, a sync sends and receives exactly the full map.
        full = replica_pb2.EntryBatch(entries=[entry_to_pb(k, e) for k, e in a._store.snapshot().items()])
        count = len([r for r in records(tmp_path, a.replica_id) if r["ev"] == "sync"])
        wait_until(lambda: len([r for r in records(tmp_path, a.replica_id) if r["ev"] == "sync"]) > count + 1,
                   timeout=2.0, message="two more sync rounds on A")
        sync = [r for r in records(tmp_path, a.replica_id) if r["ev"] == "sync"][-1]
        assert sync["ok"] and sync["sent_bytes"] == sync["received_bytes"] == full.ByteSize()

        d = start_node(seeds=[a.address], log_dir=tmp_path)
        try:
            join = next(r for r in records(tmp_path, d.replica_id) if r["ev"] == "join")
            entries_part = full.ByteSize()
            members_part = replica_pb2.Snapshot(
                members=[member_to_pb(m) for m in a._membership.table()]).ByteSize()
            # Heartbeat counters change between the reply and now, so allow a few bytes of slack.
            assert join["ok"] and abs(join["bytes"] - (entries_part + members_part)) <= 8
        finally:
            d.stop()


def test_stats_events_report_process_and_map_state(tmp_path):
    node = start_node(log_dir=tmp_path, stats_interval=0.1, run_label="stats-test")
    try:
        node.put("a", "x" * 10)
        node.put("b", [1, 2, 3])
        node.delete("b")
        wait_until(lambda: len([r for r in records(tmp_path) if r["ev"] == "stats"]) >= 3, timeout=3.0,
                   message="three stats lines")
    finally:
        node.stop()
    recs = records(tmp_path)
    assert recs[0]["ev"] == "start" and recs[0]["label"] == "stats-test"
    stats = [r for r in recs if r["ev"] == "stats"]
    expected = {"cpu_user", "cpu_sys", "entries", "tombstones", "value_bytes", "clock", "outbox",
                "alive", "gone", "left"}
    assert all(expected <= r.keys() for r in stats)
    last = stats[-1]
    assert (last["entries"], last["tombstones"], last["value_bytes"]) == (2, 1, len('"' + "x" * 10 + '"'))
    assert last["clock"] == 3 and last["cpu_user"] + last["cpu_sys"] > 0
    gaps = [b["t_mono"] - a["t_mono"] for a, b in zip(stats, stats[1:])]
    assert all(0.05 < g < 1.0 for g in gaps), gaps


def test_stats_interval_zero_writes_no_stats(tmp_path):
    with make_nodes(1, log_dir=tmp_path) as (node,):
        node.put("a", 1)
        wait_until(lambda: any(r["ev"] == "put" for r in records(tmp_path)), timeout=1.0,
                   message="put logged")
    assert not any(r["ev"] == "stats" for r in records(tmp_path))


# --- peer.py workload flags ------------------------------------------------------------------

def test_value_size_burst_reads_linger_and_workload_events(tmp_path):
    result, recs = run_peer(tmp_path, "--workload", "random", "--keys", "50", "--value-size", "64",
                            "--burst", "4", "--rate", "10", "--duration", "1", "--read-rate", "40",
                            "--linger", "0.5", "--seed", "5", "--exit-after-workload")
    assert result.returncode == 0, result.stdout + result.stderr
    lines = result.stdout.splitlines()
    n = int(next(l for l in lines if l.startswith("WORKLOAD_DONE ")).split()[1])
    assert "LINGER_DONE" in lines
    puts = [r for r in recs if r["ev"] == "put"]
    assert len(puts) == n and n % 4 == 0 and n >= 8
    assert {r["bytes"] for r in puts} == {64}
    for i in range(0, n, 4):  # each burst writes four distinct keys
        assert len({r["key"] for r in puts[i:i + 4]}) == 4
    assert any(r["ev"] == "get" for r in recs)

    stages = {r["stage"]: r for r in recs if r["ev"] == "workload"}
    assert set(stages) == {"start", "end", "linger_end"}
    assert stages["start"]["kind"] == "random" and stages["start"]["requested_rate"] == 10
    assert stages["start"]["burst"] == 4
    assert stages["end"]["n"] == n and stages["end"]["max_lag_ms"] >= 0
    assert stages["linger_end"]["t_mono"] - stages["end"]["t_mono"] >= 0.5


def test_fill_with_max_value_size_and_zero_linger(tmp_path):
    result, recs = run_peer(tmp_path, "--workload", "fill", "--keys", "3", "--value-size", "65536",
                            "--rate", "20", "--exit-after-workload")
    assert result.returncode == 0, result.stdout + result.stderr
    puts = [r for r in recs if r["ev"] == "put"]
    assert [r["key"] for r in puts] == ["k/0", "k/1", "k/2"]
    assert {r["bytes"] for r in puts} == {65536}
    assert "LINGER_DONE" not in result.stdout
    stages = [r["stage"] for r in recs if r["ev"] == "workload"]
    assert stages == ["start", "end", "linger_end"]  # linger_end is written even with no linger


def test_delete_fraction_one_writes_only_deletes(tmp_path):
    result, recs = run_peer(tmp_path, "--workload", "random", "--keys", "20", "--delete-frac", "1.0",
                            "--rate", "30", "--duration", "0.4", "--exit-after-workload")
    assert result.returncode == 0
    n = int(next(l for l in result.stdout.splitlines() if l.startswith("WORKLOAD_DONE ")).split()[1])
    assert n > 0 and sum(1 for r in recs if r["ev"] == "delete") == n
    assert not any(r["ev"] == "put" for r in recs)


def test_same_seed_gives_same_key_sequence(tmp_path):
    def keys(sub: str, seed: str) -> list[str]:
        _, recs = run_peer(tmp_path / sub, "--workload", "random", "--keys", "1000", "--rate", "50",
                           "--duration", "0.4", "--seed", seed, "--exit-after-workload")
        return [r["key"] for r in recs if r["ev"] == "put"]

    first, again, other = keys("a", "7"), keys("b", "7"), keys("c", "8")
    common = min(len(first), len(again))
    assert common >= 10 and first[:common] == again[:common]
    assert first[:10] != other[:10]


# --- REPL additions --------------------------------------------------------------------------

def test_repl_mark_and_crash_are_logged(tmp_path):
    result, recs = run_peer(tmp_path, stdin="mark hello\nmark unplug now\ncrash\n")
    assert result.returncode == 1  # crash exits without leaving
    assert result.stdout.splitlines()[1:3] == ["OK", "OK"]
    marks = [r["text"] for r in recs if r["ev"] == "mark"]
    assert marks == ["hello", "unplug now"]
    assert recs[-1]["ev"] == "crash"
    assert not any(r["ev"] in ("leave", "stop") for r in recs)


def test_repl_commands_work_during_a_workload(tmp_path):
    # M6 relies on typing `mark`/`crash` mid-workload; they must not wait for the workload to end.
    cmd = [sys.executable, str(ROOT / "peer.py"), "--port", "0", "--host", "127.0.0.1",
           "--log-dir", str(tmp_path), "--workload", "random", "--keys", "100", "--rate", "20",
           "--duration", "30"]
    proc = subprocess.Popen(cmd, cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, text=True,
                            encoding="utf-8")
    try:
        wait_until(lambda: any(f.stat().st_size and any(r["ev"] == "put" for r in records(tmp_path))
                               for f in tmp_path.glob("*.jsonl")), timeout=20.0, message="workload writing")
        proc.stdin.write("mark mid\ncrash\n")
        proc.stdin.flush()
        assert proc.wait(timeout=10) == 1  # long before the 30 s workload would end
    finally:
        if proc.poll() is None:
            proc.kill()
    recs = records(tmp_path)
    evs = [r["ev"] for r in recs]
    assert evs[-1] == "crash" and "mark" in evs
    assert evs.index("mark") > evs.index("put")
    assert not any(r["ev"] == "workload" and r["stage"] == "end" for r in recs)


# --- sweep ------------------------------------------------------------------------------------

def test_dirty_flag_ignores_untracked_files(tmp_path, monkeypatch):
    def git(*args: str) -> None:
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid",
                        "-c", "commit.gpgsign=false", *args], cwd=tmp_path, check=True, capture_output=True)

    monkeypatch.setattr(sweep, "ROOT", tmp_path)
    code = tmp_path / "code.py"
    code.write_text("a = 1\n", encoding="utf-8")
    git("init")
    git("add", "code.py")
    git("commit", "-m", "x")
    (tmp_path / "hosts.txt").write_text("127.0.0.1:1\n", encoding="utf-8")
    assert sweep.environment()["dirty"] is False
    code.write_text("a = 2\n", encoding="utf-8")
    assert sweep.environment()["dirty"] is True


def test_sweep_smoke_writes_run_analysis_and_logs(tmp_path):
    result = subprocess.run([sys.executable, str(ROOT / "tools" / "sweep.py"), "--scenario", "SMOKE",
                             "--repeats", "1", "--out", str(tmp_path)], cwd=ROOT, capture_output=True,
                            text=True, encoding="utf-8", timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    run_dirs = list((tmp_path / "SMOKE" / "baseline").iterdir())
    assert len(run_dirs) == 1 and run_dirs[0].name.endswith("-tiny-r1")
    run = json.loads((run_dirs[0] / "run.json").read_text(encoding="utf-8"))
    assert run["converged"] and run["analysis_ok"] and not run["errors"]
    env = run["environment"]
    for field in ("commit", "host", "os", "python", "cpu_count", "grpcio", "protobuf"):
        assert field in env
    for clock in ("clock_monotonic", "clock_time"):
        assert {"implementation", "resolution", "adjustable"} <= env[clock].keys()
    assert [p["seed"] for p in run["peers"]] == [100, 101]
    analysis = json.loads((run_dirs[0] / "analysis.json").read_text(encoding="utf-8"))
    assert analysis["window"]["end_reason"] == "latest workload linger_end"
    with zipfile.ZipFile(run_dirs[0] / "logs.zip") as archive:
        assert len([n for n in archive.namelist() if n.endswith(".jsonl")]) == 2
    assert not (run_dirs[0] / "logs").exists()


# --- Variation 1: arms (V1 plan §8.2) -----------------------------------------------------------

def test_digest_arm_adds_the_sync_mode_flag_to_every_peer(tmp_path):
    result = subprocess.run([sys.executable, str(ROOT / "tools" / "sweep.py"), "--scenario", "SMOKE",
                             "--repeats", "1", "--arm", "digest", "--out", str(tmp_path)], cwd=ROOT,
                            capture_output=True, text=True, encoding="utf-8", timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    [run_dir] = (tmp_path / "SMOKE" / "digest").iterdir()
    run = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
    assert run["arm"] == "digest" and run["converged"] and not run["errors"]
    cell_args = sweep.SCENARIOS["SMOKE"]["cells"][0]["peers"]
    assert [p["args"] for p in run["peers"]] == [[*a, "--sync-mode", "digest"] for a in cell_args]
    analysis = json.loads((run_dir / "analysis.json").read_text(encoding="utf-8"))
    assert analysis["sync_mode"] == "digest"


def test_arm_names_are_checked():
    assert sweep.ARM_FLAGS == {"baseline": [], "digest": ["--sync-mode", "digest"]}
    with pytest.raises(SystemExit):
        sweep.main(["--scenario", "SMOKE", "--arm", "digset"])
