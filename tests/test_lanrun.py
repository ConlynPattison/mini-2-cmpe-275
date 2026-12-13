"""LAN helper tests: three agents on 127.0.0.1 driven by the coordinator code, with short scenarios."""
import json
import sys
import threading
import time
import zipfile
from datetime import datetime
from pathlib import Path

import pytest

from helpers import free_port

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools"))
import lanrun  # noqa: E402
import sweep  # noqa: E402

TIMING = ["--sync-interval", "0.2", "--heartbeat-interval", "0.1", "--fail-timeout", "0.6"]
SHORT = ["--workload", "random", "--duration", "2", "--rate", "20", "--keys", "50", *TIMING]


@pytest.fixture
def group(tmp_path, monkeypatch):
    """Three running agents, each with its own log folder, plus the coordinator's view of them."""
    monkeypatch.setattr(lanrun, "EVENT_AT", 0.5)
    monkeypatch.setattr(lanrun, "SETTLE", 0.2)
    hosts = [f"127.0.0.1:{free_port()}" for _ in range(6)]
    probe_hosts = [f"127.0.0.1:{free_port()}" for _ in range(3)]
    servers = [lanrun.make_agent(n, "127.0.0.1", hosts, probe_hosts, tmp_path / f"agent{n}", port=0)
               for n in lanrun.LAPTOPS]
    for server in servers:
        threading.Thread(target=server.serve_forever, daemon=True).start()
    yield {"agents": {n: f"127.0.0.1:{s.server_address[1]}" for n, s in zip(lanrun.LAPTOPS, servers)},
           "hosts": hosts, "probe_hosts": probe_hosts, "servers": servers}
    for server in servers:
        lanrun.op_reset(server.state, {})
        server.shutdown()
        server.server_close()


def set_flags(monkeypatch, kind: str, *roles: list[str]) -> None:
    """Replace a scenario's flags with short ones, one list per role."""
    monkeypatch.setitem(sweep.SCENARIOS, kind,
                        {"where": "lan", "roles": {f"role {i}": flags for i, flags in enumerate(roles)}})


def only_run(out: Path, kind: str) -> Path:
    [run_dir] = (out / "measure" / kind / "baseline").iterdir()
    return run_dir


# --- flags and planning ------------------------------------------------------------------------

def test_flags_come_from_the_frozen_scenarios():
    m5b = {"kind": "M5b", "cell": None, "repeat": 1}
    assert lanrun.peer_flags(m5b, 4) == sweep.m1_args()
    assert lanrun.peer_flags(m5b, 5) == []  # the joiner
    assert lanrun.peer_flags({"kind": "M3", "cell": "rate10", "repeat": 2}, 0) == sweep.m3_args(10)
    assert lanrun.workload_time(sweep.m1_args()) == (90.0, "LINGER_DONE")
    assert lanrun.workload_time(lanrun.SESSIONS["T4"]["all"]) == (20.0, "WORKLOAD_DONE")
    assert lanrun.run_label({"kind": "M3", "cell": "rate10", "repeat": 2}) == "M3-rate10-r2"
    for bad in ({"kind": "M3", "cell": None, "repeat": 1}, {"kind": "M1", "cell": "x", "repeat": 1},
                {"kind": "M6b", "cell": None, "repeat": 1}, {"kind": "M1", "cell": None, "repeat": 0}):
        with pytest.raises(ValueError):
            lanrun.peer_flags(bad, 0)


def test_default_batch_is_the_plans_23_runs(tmp_path, monkeypatch):
    for name, text in (("hosts.txt", [1, 2, 3, 1, 2, 3]), ("probe.txt", [1, 2, 3])):
        (tmp_path / name).write_text("".join(f"10.0.0.{n}:5\n" for n in text), encoding="utf-8")
    batches = []
    monkeypatch.setattr(lanrun, "reset_all", lambda group: None)
    monkeypatch.setattr(lanrun, "preflight", lambda group: [])
    monkeypatch.setattr(lanrun, "run_batch", lambda group, jobs, out, arm: batches.append(jobs) or 0)
    files = ["--hosts", str(tmp_path / "hosts.txt"), "--probe-hosts", str(tmp_path / "probe.txt")]
    assert lanrun.main(["run", "--scenario", "M1", "M3", "M5a", "M5b", "M6a", *files]) == 0
    assert lanrun.main(["run", "--scenario", "M3", "--cell", "rate10", "--repeat", "2", *files]) == 0
    assert len(batches[0]) == 23
    assert batches[1] == [("M3", "rate10", 2)]


def test_agent_on_the_wrong_laptop_explains_itself(tmp_path, capsys):
    (tmp_path / "hosts.txt").write_text("".join(f"192.0.2.{n}:5\n" for n in (1, 2, 3, 1, 2, 3)),
                                        encoding="utf-8")  # documentation addresses: never local
    (tmp_path / "probe.txt").write_text("".join(f"192.0.2.{n}:6\n" for n in (1, 2, 3)), encoding="utf-8")
    with pytest.raises(SystemExit):
        lanrun.main(["agent", "--laptop", "2", "--allow", "192.0.2.1", "--hosts", str(tmp_path / "hosts.txt"),
                     "--probe-hosts", str(tmp_path / "probe.txt")])
    assert "Check that this is laptop 2" in capsys.readouterr().err


def test_unreachable_laptop_is_reported_quickly(monkeypatch):
    monkeypatch.setattr(lanrun, "CONNECT_TIMEOUT", 0.3)
    started = time.monotonic()
    with pytest.raises(ConnectionError, match="laptop 2 did not answer"):
        lanrun.call({"agents": {2: "192.0.2.1:5"}}, 2, "info")
    assert time.monotonic() - started < 5.0


# --- measurement runs ----------------------------------------------------------------------------

def test_crash_run_is_stored_like_a_hand_collected_run(group, tmp_path, monkeypatch):
    set_flags(monkeypatch, "M6a", [*SHORT, "--linger", "1"])
    assert lanrun.run_scenario(group, "M6a", None, 2, tmp_path, "baseline")
    run_dir = only_run(tmp_path, "M6a")
    assert run_dir.name.endswith("-M6a-r2")
    for phase in ("before", "after"):
        assert len(list((run_dir / "offsets" / phase).glob("offsets-*.json"))) == 3
    assert len(list((run_dir / "env").glob("*.json"))) == 3
    with zipfile.ZipFile(run_dir / "logs.zip") as archive:
        assert sorted(n.split("/")[0] for n in archive.namelist()) == ["laptop1", "laptop1", "laptop2",
                                                                       "laptop2", "laptop3", "laptop3"]
        events = [json.loads(line) for n in archive.namelist() for line in archive.read(n).splitlines()]
    starts = [e for e in events if e["ev"] == "start"]
    assert {e["label"] for e in starts} == {"M6a-r2"}
    [crash] = [e for e in events if e["ev"] == "crash"]
    assert next(e["address"] for e in starts if e["replica"] == crash["replica"]) == group["hosts"][4]
    run = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
    assert run["errors"] == [] and run["converged"] is True and len(run["laptop_environments"]) == 3
    peers = json.loads((run_dir / "lanrun.json").read_text(encoding="utf-8"))["peers"]
    commands = [p["command"] for p in peers]
    assert [c.split("--seed ")[1] for c in commands] == [f"20{i} --host 127.0.0.1" for i in range(6)]


def test_join_and_discovery_runs(group, tmp_path, monkeypatch):
    set_flags(monkeypatch, "M5b", SHORT, TIMING)
    set_flags(monkeypatch, "M5a", TIMING)
    assert lanrun.run_batch(group, [("M5b", None, 1), ("M5a", None, 1)], tmp_path, "baseline") == 0
    peers = json.loads((only_run(tmp_path, "M5b") / "lanrun.json").read_text(encoding="utf-8"))["peers"]
    assert [p["index"] for p in peers] == [0, 1, 2, 3, 4, 5]
    assert "--workload" in peers[4]["command"] and "--workload" not in peers[5]["command"]


def test_failed_run_is_recorded_and_the_batch_continues(group, tmp_path, monkeypatch, capsys):
    set_flags(monkeypatch, "M1", [*SHORT, "--no-such-flag", "1"])  # every peer exits before READY
    set_flags(monkeypatch, "M5a", TIMING)
    assert lanrun.run_batch(group, [("M1", None, 1), ("M5a", None, 1)], tmp_path, "baseline") == 1
    run = json.loads((only_run(tmp_path, "M1") / "run.json").read_text(encoding="utf-8"))
    assert "did not print READY" in run["errors"][0]
    out = capsys.readouterr().out
    assert "FAIL M1-r1" in out and "OK   M5a-r1" in out


def test_peer_that_dies_mid_workload_fails_the_run(group, tmp_path, monkeypatch):
    set_flags(monkeypatch, "M1", SHORT)
    real_wait = lanrun.wait_workloads

    def kill_then_wait(*args, **kwargs):
        lanrun.call_peer(group, 2, "kill")
        real_wait(*args, **kwargs)

    monkeypatch.setattr(lanrun, "wait_workloads", kill_then_wait)
    assert not lanrun.run_scenario(group, "M1", None, 1, tmp_path, "baseline")
    run_dir = only_run(tmp_path, "M1")
    errors = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))["errors"]
    assert "peer 2 exited during its workload" in errors[0]
    with zipfile.ZipFile(run_dir / "logs.zip") as archive:
        assert len(archive.namelist()) == 6  # the logs that exist are kept


def test_batch_stops_when_an_agent_is_lost(group, tmp_path, monkeypatch, capsys):
    set_flags(monkeypatch, "M5a", TIMING)
    group["agents"][3] = f"127.0.0.1:{free_port()}"  # nothing listens here
    assert lanrun.run_batch(group, [("M5a", None, r) for r in (1, 2, 3)], tmp_path, "baseline") == 3
    assert "STOPPED" in capsys.readouterr().out
    assert len(list((tmp_path / "measure" / "M5a" / "baseline").iterdir())) == 1


# --- sessions --------------------------------------------------------------------------------------

@pytest.mark.parametrize("kind, flags", [
    ("T1", {"all": TIMING}),  # T2 runs the same code
    ("T4", {"all": ["--workload", "counter", "--count", "50", "--rate", "50", *TIMING]}),  # covers T3 too
    ("T5", {"all": SHORT, 5: [*SHORT, "--drop-push-prob", "1.0"]}),
    ("T6", {"all": SHORT, "restart": SHORT}),
    ("T7", {"all": SHORT, 4: TIMING}),
])
def test_session_passes_and_is_recorded(group, tmp_path, monkeypatch, kind, flags):
    monkeypatch.setitem(lanrun.SESSIONS, kind, {"peers": lanrun.SESSIONS[kind]["peers"], **flags})
    assert lanrun.run_session(group, kind, tmp_path), next(tmp_path.glob("*.md")).read_text(encoding="utf-8")
    [report] = tmp_path.glob(f"*-{kind}.md")
    assert "**PASS**" in report.read_text(encoding="utf-8")
    folder = tmp_path / report.stem
    logs = list(folder.rglob("*.jsonl"))
    assert len(logs) == {"T1": 3, "T6": 7}.get(kind, 6)
    assert len(list(folder.glob("offsets-*.json"))) == (3 if kind == "T1" else 0)


def test_failed_session_is_reported_and_not_overwritten(group, tmp_path, monkeypatch):
    # No peer drops its pushes, so T5's condition does not hold.
    monkeypatch.setitem(lanrun.SESSIONS, "T5", {"peers": 6, "all": SHORT})
    (tmp_path / f"{datetime.now():%Y-%m-%d}-T5").mkdir()  # an earlier attempt
    assert not lanrun.run_session(group, "T5", tmp_path)
    [report] = tmp_path.glob("*.md")
    assert report.stem.endswith("-T5-run2")
    assert "**FAIL**" in report.read_text(encoding="utf-8")


# --- what an agent refuses ------------------------------------------------------------------------

def test_agent_refuses_unknown_requests(group):
    run = {"kind": "M1", "cell": None, "repeat": 1, "stamp": "20260101-000000"}

    def refused(laptop: int, op: str, match: str, **req) -> None:
        with pytest.raises(RuntimeError, match=match):
            lanrun.call(group, laptop, op, **req)

    refused(1, "shell", "unknown operation", command="x")
    refused(1, "start", "unknown scenario", run={**run, "kind": "M6b"}, index=0)
    refused(1, "start", "unknown cell", run={**run, "cell": "../x"}, index=0)
    refused(1, "start", "bad run stamp", run={**run, "stamp": "../../x"}, index=0)
    refused(1, "start", "does not belong", run=run, index=1)
    refused(1, "logs", "bad run stamp", run={**run, "stamp": "/etc"})
    refused(1, "kill", "not started by this agent", index=0)
    lanrun.call(group, 1, "start", run={**run, "kind": "T1"}, index=0)
    refused(1, "send", "not permitted", index=0, command="put a 1")
    refused(1, "start", "already running", run={**run, "kind": "T1"}, index=0)
    assert lanrun.call(group, 1, "info")["busy"] == [group["hosts"][0]]
    assert lanrun.call(group, 1, "reset") == {"killed": 1}


def test_agent_refuses_other_addresses(group):
    group["servers"][0].state["allow"] = "192.0.2.1"
    with pytest.raises(RuntimeError, match="not allowed"):
        lanrun.call(group, 1, "info")


# --- preflight ------------------------------------------------------------------------------------

def test_preflight_names_every_problem(monkeypatch):
    env = {"commit": "c1", "dirty": False, "python": "3.13.7", "grpcio": "1", "protobuf": "2"}
    infos = {n: {"laptop": n, "local_ips": ["ip"], "busy": [], "hosts": ["h"], "probe_hosts": ["p"],
                 "started_commit": "c1", "environment": dict(env)} for n in lanrun.LAPTOPS}
    infos[2]["environment"]["python"] = "3.13.17"  # a different patch release is fine
    group = {"agents": {}, "hosts": ["h"], "probe_hosts": ["p"]}
    monkeypatch.setattr(lanrun, "call", lambda group, laptop, op: infos[laptop])
    assert lanrun.preflight(group) == []
    infos[2]["environment"].update(commit="c2", dirty=True)
    infos[3].update(hosts=["other"], busy=["a:1"], local_ips=[], laptop=2)
    text = "\n".join(lanrun.preflight(group))
    for part in ("commit differs", "laptop 2 has modified", "restart the agent",
                 "laptop 3's hosts file differs", "already has something listening on a:1",
                 "not on that machine", "--laptop 2"):
        assert part in text


# --- Variation 1: arms (V1 plan §8.2) -----------------------------------------------------------

def test_arm_flags_are_added_to_scenarios_only():
    m1 = {"kind": "M1", "cell": None, "repeat": 1}
    assert lanrun.peer_flags(m1, 0) == sweep.m1_args()  # no arm: the baseline
    assert lanrun.peer_flags({**m1, "arm": "baseline"}, 0) == sweep.m1_args()
    assert lanrun.peer_flags({**m1, "arm": "digest"}, 3) == [*sweep.m1_args(), "--sync-mode", "digest"]
    m5b = {"kind": "M5b", "cell": None, "repeat": 1, "arm": "digest"}
    assert lanrun.peer_flags(m5b, 5) == ["--sync-mode", "digest"]  # the joiner too
    assert lanrun.peer_flags({"kind": "T3", "arm": "digest"}, 0) == lanrun.SESSIONS["T3"]["all"]
    with pytest.raises(ValueError, match="unknown arm"):
        lanrun.peer_flags({**m1, "arm": "digset"}, 0)


def test_unknown_arm_is_rejected_on_the_command_line(tmp_path):
    for name, text in (("hosts.txt", [1, 2, 3, 1, 2, 3]), ("probe.txt", [1, 2, 3])):
        (tmp_path / name).write_text("".join(f"10.0.0.{n}:5\n" for n in text), encoding="utf-8")
    with pytest.raises(SystemExit):
        lanrun.main(["run", "--scenario", "M1", "--arm", "digset", "--hosts", str(tmp_path / "hosts.txt"),
                     "--probe-hosts", str(tmp_path / "probe.txt")])


def test_digest_arm_reaches_every_peer_on_every_laptop(group, tmp_path, monkeypatch):
    set_flags(monkeypatch, "M5a", TIMING)
    assert lanrun.run_scenario(group, "M5a", None, 1, tmp_path, "digest")
    [run_dir] = (tmp_path / "measure" / "M5a" / "digest").iterdir()
    peers = json.loads((run_dir / "lanrun.json").read_text(encoding="utf-8"))["peers"]
    assert len(peers) == 6 and all("--sync-mode digest" in p["command"] for p in peers)
    with zipfile.ZipFile(run_dir / "logs.zip") as archive:
        events = [json.loads(line) for n in archive.namelist() for line in archive.read(n).splitlines()]
    assert [e["sync_mode"] for e in events if e["ev"] == "start"] == ["digest"] * 6
    analysis = json.loads((run_dir / "analysis.json").read_text(encoding="utf-8"))
    assert analysis["sync_mode"] == "digest"
