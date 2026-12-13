"""analyze.py metric definitions (measurement plan §6.1) on hand-built logs with known answers.

Also Variation 1's sync-cost fields and sync mode (V1 plan §8.3), and that logs without them analyze
as before.
"""
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tools"))
import analyze  # noqa: E402

A, B, C, X = "a" * 32, "b" * 32, "c" * 32, "x" * 32
H1, H2 = "10.0.0.1", "10.0.0.2"


def R(replica: str, ev: str, t: float, mono: float | None = None, **fields) -> dict:
    """One op-log record; t_mono defaults to t (a host whose wall clock equals its monotonic clock)."""
    return {"t_wall": t, "t_mono": t if mono is None else mono, "replica": replica, "ev": ev, **fields}


def start(replica: str, t: float, ip: str = "127.0.0.1", port: int = 1, label: str | None = None, mono=None):
    return R(replica, "start", t, mono, address=f"{ip}:{port}", seeds=[], label=label)


def member(replica: str, t: float, peer: str, status: str, mono=None):
    return R(replica, "member", t, mono, peer=peer, address="h:1", status=status)


def put(replica: str, t: float, key: str, ts: int, mono=None):
    return R(replica, "put", t, mono, key=key, ts=ts, writer=replica, bytes=3)


def apply(replica: str, t: float, key: str, ts: int, writer: str, source: str = "push", mono=None):
    return R(replica, "apply", t, mono, key=key, ts=ts, writer=writer, deleted=False, source=source)


def stop(replica: str, t: float, mono=None):
    return R(replica, "stop", t, mono)


def write_logs(folder: Path, recs: list[dict]) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    by_replica: dict[str, list[dict]] = {}
    for r in recs:
        by_replica.setdefault(r["replica"], []).append(r)
    for rid, rs in by_replica.items():
        (folder / f"{rid}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rs), encoding="utf-8")
    return folder


def two_peers_alive() -> list[dict]:
    """A and B on one host; A sees B alive at 1.0, B sees A at 1.5, so the window starts at 1.5."""
    return [start(A, 0.0, port=1), start(B, 0.0, port=2),
            member(A, 1.0, B, "alive"), member(B, 1.5, A, "alive")]


# --- window ---------------------------------------------------------------------------------

def test_window_default_and_end_fallbacks(tmp_path):
    base = two_peers_alive() + [put(A, 2.0, "k", 1), apply(B, 2.01, "k", 1, A)]
    linger = [R(A, "workload", 3.0, stage="end", kind="random", requested_rate=1, burst=1, n=1, max_lag_ms=0),
              R(A, "workload", 4.0, stage="linger_end", kind="random", requested_rate=1, burst=1),
              R(B, "workload", 4.5, stage="linger_end", kind="random", requested_rate=1, burst=1),
              R(A, "leave", 5.0, stage="start"), stop(A, 5.1), stop(B, 5.2)]
    w = analyze.analyze(write_logs(tmp_path / "1", base + linger))["window"]
    assert (w["start"], w["end"], w["rule"]) == (1.5, 4.5, "default")
    assert w["end_reason"] == "latest workload linger_end"

    only_end = [r for r in linger if r.get("stage") != "linger_end"]
    w = analyze.analyze(write_logs(tmp_path / "2", base + only_end))["window"]
    assert (w["end"], w["end_reason"]) == (3.0, "latest workload end")

    no_workload = [R(A, "leave", 5.0, stage="start"), stop(A, 5.1), stop(B, 5.2)]
    w = analyze.analyze(write_logs(tmp_path / "3", base + no_workload))["window"]
    assert (w["end"], w["end_reason"]) == (2.01, "last line before any leave")


def test_window_override_and_whole_log(tmp_path):
    recs = two_peers_alive() + [put(A, 2.0, "k", 1), stop(A, 6.0), stop(B, 6.0)]
    folder = write_logs(tmp_path / "1", recs)
    w = analyze.analyze(folder, window=(1.8, 2.2))["window"]
    assert (w["start"], w["end"], w["rule"]) == (1.8, 2.2, "--window")
    w = analyze.analyze(folder, whole_log=True)["window"]
    assert (w["start"], w["end"], w["rule"]) == (0.0, 6.0, "whole_log")

    labelled = [start(A, 0.0, port=1, label="M6a-r2")] + recs[1:]
    w = analyze.analyze(write_logs(tmp_path / "2", labelled))["window"]
    assert w["rule"] == "whole_log"  # M5/M6 runs measure startup and failures


def test_window_start_falls_back_when_peers_never_all_alive(tmp_path):
    recs = [start(A, 0.0, port=1), start(B, 0.5, port=2), member(A, 1.0, B, "alive"), stop(A, 3), stop(B, 3)]
    result = analyze.analyze(write_logs(tmp_path, recs))
    assert result["window"]["start"] == 0.0
    assert "window_start_fallback" in [f["flag"] for f in result["flags"]]


# --- delivery, undelivered, convergence -------------------------------------------------------

def test_delivery_latency_and_supersession(tmp_path):
    recs = two_peers_alive() + [
        put(A, 2.0, "k1", 1), apply(B, 2.010, "k1", 1, A, "push"),
        put(B, 2.05, "k2", 5),                      # B already holds a higher version of k2
        put(A, 2.1, "k2", 2),                       # so A's (2, A) reaches B only by supersession
        put(A, 2.2, "k3", 3), apply(B, 2.240, "k3", 3, A, "sync"),
        apply(A, 2.06, "k2", 5, B, "push"),
        stop(A, 3.0), stop(B, 3.0)]
    d = analyze.analyze(write_logs(tmp_path, recs))["metrics"]["delivery_latency"]
    assert d["same_host"]["count"] == 3  # k1 and k3 to B, B's k2 to A
    assert d["same_host"]["max_ms"] == pytest.approx(40.0)
    assert d["by_source"] == {"push": 2, "sync": 1}
    assert d["sync_share"] == pytest.approx(1 / 3, abs=1e-3)
    assert d["delivered_by_supersession"]["count"] == 1
    assert d["delivered_by_supersession"]["share"] == pytest.approx(0.25)
    assert d["cross_host"]["count"] == 0


def test_undelivered_writes_and_convergence(tmp_path):
    recs = two_peers_alive() + [
        put(A, 2.0, "k", 1), apply(B, 2.3, "k", 1, A),
        put(A, 2.5, "lost", 2),                     # never reaches B: undelivered
        stop(A, 4.0), stop(B, 4.0)]
    m = analyze.analyze(write_logs(tmp_path, recs))["metrics"]
    assert m["undelivered_writes"] == {"count": 1, "by_writer": {A: 1}, "lost_in_crash": 0}
    assert m["convergence"]["seconds"] == 0.0  # no apply after the last write

    recs2 = two_peers_alive() + [put(A, 2.0, "k", 1), apply(B, 2.3, "k", 1, A), stop(A, 4), stop(B, 4)]
    assert analyze.analyze(write_logs(tmp_path / "2", recs2))["metrics"]["convergence"]["seconds"] == \
        pytest.approx(0.3)


# --- stale reads ------------------------------------------------------------------------------

def test_stale_reads(tmp_path):
    recs = two_peers_alive() + [
        put(A, 2.0, "k", 1), apply(B, 2.1, "k", 1, A),
        put(A, 3.0, "k", 3),
        R(B, "get", 3.5, key="k", ts=1, writer=A),     # misses (3, A) written 0.5 s earlier: stale
        apply(B, 3.6, "k", 3, A),
        R(B, "get", 3.7, key="k", ts=3, writer=A),     # current: not stale
        R(B, "get", 3.8, key="never", ts=None, writer=None),  # nothing written: not stale
        R(B, "get", 1.9, key="k", ts=None, writer=None),      # before any write: not stale
        R(B, "get", 1.2, key="k", ts=None, writer=None),      # before the window starts (1.5): ignored
        stop(A, 5.0), stop(B, 5.0)]
    s = analyze.analyze(write_logs(tmp_path, recs))["metrics"]["stale_reads"]
    assert (s["reads"], s["stale"]) == (4, 1)
    assert s["age_max_ms"] == pytest.approx(500.0)


# --- concurrent overwrites and inversions ------------------------------------------------------

def test_concurrent_overwrite_needs_no_clock_correction(tmp_path):
    # Two hosts; B's wall clock runs 5 s ahead and no offsets are given.
    skew = 5.0
    recs = [start(A, 0.0, H1, mono=100.0), start(B, skew, H2, mono=200.0),
            member(A, 1.0, B, "alive", mono=101.0), member(B, 1.0 + skew, A, "alive", mono=201.0),
            put(A, 2.0, "k", 3, mono=102.0),
            put(B, 2.2 + skew, "k", 4, mono=202.2),           # B had not applied (3, A): concurrent
            apply(A, 2.3, "k", 4, B, mono=102.3),
            put(A, 2.4, "k", 5, mono=102.4),                  # A had applied (4, B): not concurrent
            apply(B, 2.5 + skew, "k", 3, A, mono=202.5),
            apply(B, 2.6 + skew, "k", 5, A, mono=202.6),
            put(B, 2.7 + skew, "k", 6, mono=202.7),           # B had applied (5, A): not concurrent
            stop(A, 4.0, mono=104.0), stop(B, 4.0 + skew, mono=204.0)]
    result = analyze.analyze(write_logs(tmp_path, recs), whole_log=True)
    assert result["time_base"] == "uncorrected"
    assert "uncorrected_cross_host" in [f["flag"] for f in result["flags"]]
    c = result["metrics"]["concurrent_overwrites"]
    assert (c["count"], c["writes"]) == (1, 4)


def test_inversions_compare_neighbors_only(tmp_path):
    recs = [start(A, 0.0, port=1), start(B, 0.0, port=2), start(C, 0.0, port=3)] + [
        member(r, 0.5, p, "alive") for r in (A, B, C) for p in (A, B, C) if r != p] + [
        put(A, 1.0, "x", 5), put(B, 1.1, "x", 6), put(C, 1.2, "x", 4),  # only (6,B)->(4,C) inverts
        stop(A, 2), stop(B, 2), stop(C, 2)]
    inv = analyze.analyze(write_logs(tmp_path, recs), whole_log=True)["metrics"]["inversions"]
    assert inv["count"] == 1  # comparing all pairs would also count (5,A)->(4,C)


def offsets_file(folder: Path, name: str, local_ip: str, peers: dict, measured_at: float) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    body = {"host": name, "local_ips": [local_ip], "measured_at": measured_at, "samples_requested": 5,
            "peers": {f"{ip}:50051": {"reachable": True, "replica_id": "r", "samples": 5, "rtt_min_ms": rtt,
                                      "rtt_median_ms": rtt, "offset_ms": off, "offset_error_ms": rtt / 2}
                      for ip, (off, rtt) in peers.items()}}
    (folder / f"offsets-{name}.json").write_text(json.dumps(body), encoding="utf-8")


def test_inversion_within_error_bound_is_not_counted(tmp_path):
    # Cross-host pair 5 ms apart, error bound 10 ms (RTT 20 ms): not an inversion.
    offsets_file(tmp_path / "before", "laptop1", H1, {H1: (0.0, 0.2), H2: (0.0, 20.0)}, 0.0)
    recs = [start(A, 0.0, H1), start(B, 0.0, H2), member(A, 0.5, B, "alive"), member(B, 0.5, A, "alive"),
            put(A, 1.000, "x", 5), put(B, 1.005, "x", 4), stop(A, 2), stop(B, 2)]
    result = analyze.analyze(write_logs(tmp_path / "logs", recs), offsets_before=str(tmp_path / "before"),
                             ref_ip=H1, whole_log=True)
    assert result["error_bounds"]["cross_host_ms"][H2] == pytest.approx(10.0)
    assert result["metrics"]["inversions"]["count"] == 0


# --- clocks -----------------------------------------------------------------------------------

def test_offsets_from_reference_file_interpolated_with_consistency_check(tmp_path):
    # Reference laptop H1 measures H2 as 5.000 s ahead before and 5.010 s after (RTT 2 ms).
    offsets_file(tmp_path / "before", "laptop1", H1, {H1: (0.0, 0.1), H2: (5000.0, 2.0)}, 90.0)
    offsets_file(tmp_path / "after", "laptop1", H1, {H1: (0.0, 0.1), H2: (5010.0, 2.0)}, 110.0)
    offsets_file(tmp_path / "before", "laptop2", H2, {H1: (-5000.0, 2.0), H2: (0.0, 0.1)}, 95.0)
    offsets_file(tmp_path / "after", "laptop2", H2, {H1: (-4000.0, 2.0), H2: (0.0, 0.1)}, 115.0)  # disagrees
    recs = [start(A, 95.0, H1), start(B, 100.0, H2),
            member(A, 96.0, B, "alive"), member(B, 101.0, A, "alive"),
            put(A, 99.0, "k", 1), apply(B, 104.005, "k", 1, A), stop(A, 120.0), stop(B, 125.0)]
    folder = write_logs(tmp_path / "logs", recs)
    result = analyze.analyze(folder, offsets_before=str(tmp_path / "before"),
                             offsets_after=str(tmp_path / "after"), ref_ip=H1, whole_log=True)
    assert result["time_base"] == "corrected"
    assert result["error_bounds"]["cross_host_ms"][H2] == pytest.approx(1.0 + 10.0)  # rtt/2 + drift
    hosts = result["metrics"]["clock_health"]["hosts"]
    assert hosts[H2]["consistency"] == "inconsistent"
    assert [f for f in result["flags"] if f["flag"] == "offset_inconsistent"][0]["phase"] == "after"

    # The apply at B's wall clock 104.005 is 70% of the way from 90 to 110: offset 5.007 s.
    info = analyze.build_replicas(analyze.load_records(folder))
    model = analyze.build_clock_model(info, analyze.load_offset_files(str(tmp_path / "before")),
                                      analyze.load_offset_files(str(tmp_path / "after")), H1, [])
    analyze.apply_clock_model(info, model)
    applied = next(r for r in info[B]["records"] if r["ev"] == "apply")
    assert applied["_T"] == pytest.approx(104.005 - (5.0 + 0.010 * (104.005 - 90.0) / 20.0))


def test_clock_step_is_flagged(tmp_path):
    recs = two_peers_alive() + [R(A, "get", 2.0, mono=2.0, key="k", ts=None, writer=None),
                                R(A, "get", 2.3, mono=2.1, key="k", ts=None, writer=None),  # +0.2 s jump
                                stop(A, 3.0, mono=2.8), stop(B, 3.0)]
    result = analyze.analyze(write_logs(tmp_path, recs))
    assert result["metrics"]["clock_health"]["replicas"][A]["clock_step"] is True
    assert result["metrics"]["clock_health"]["replicas"][B]["clock_step"] is False
    assert [f["replica"] for f in result["flags"] if f["flag"] == "clock_step"] == [A]


def test_one_odd_line_is_not_a_clock_step(tmp_path):
    # The process was paused 0.2 s between reading t_wall and t_mono for the line at 2.1.
    recs = two_peers_alive() + [R(A, "get", 2.0, mono=2.0, key="k", ts=None, writer=None),
                                R(A, "get", 2.1, mono=2.3, key="k", ts=None, writer=None),
                                R(A, "get", 2.4, mono=2.4, key="k", ts=None, writer=None),
                                stop(A, 3.0), stop(B, 3.0)]
    result = analyze.analyze(write_logs(tmp_path, recs))
    assert result["metrics"]["clock_health"]["replicas"][A]["clock_step"] is False
    assert not [f for f in result["flags"] if f["flag"] == "clock_step"]


# --- failures ---------------------------------------------------------------------------------

def crash_logs(crash_event: bool) -> list[dict]:
    recs = [start(A, 0.0, port=1), start(X, 0.0, port=2),
            member(A, 0.5, X, "alive"), member(X, 0.5, A, "alive"),
            put(X, 1.0, "k", 1)]
    if crash_event:
        recs.append(R(X, "crash", 2.0))
    else:
        recs.append(R(X, "get", 1.5, key="k", ts=1, writer=X))  # last line: no stop, no crash event
    recs += [member(A, 2.7, X, "gone"), stop(A, 5.0)]
    return recs


def test_crash_time_sources_and_lost_writes(tmp_path):
    m = analyze.analyze(write_logs(tmp_path / "1", crash_logs(True)))["metrics"]
    det = m["failure_detection"][X]
    assert (det["source"], det["crash_time"], det["detected_after_s"]) == ("crash_event", 2.0, {A: 0.7})
    assert m["undelivered_writes"] == {"count": 1, "by_writer": {X: 1}, "lost_in_crash": 1}

    det = analyze.analyze(write_logs(tmp_path / "2", crash_logs(False)), crash_time=2.2)
    assert det["metrics"]["failure_detection"][X]["source"] == "--crash-time"
    assert det["metrics"]["failure_detection"][X]["detected_after_s"] == {A: 0.5}

    result = analyze.analyze(write_logs(tmp_path / "3", crash_logs(False)))
    assert result["metrics"]["failure_detection"][X]["source"] == "last_line"
    assert result["metrics"]["failure_detection"][X]["crash_time"] == 1.5
    assert "approximate_crash_time" in [f["flag"] for f in result["flags"]]


def test_partition_window_sides_heal_and_overwritten_keys(tmp_path):
    recs = [start(A, 0.0, port=1), start(B, 0.0, port=2),
            member(A, 1.0, B, "alive"), member(B, 1.0, A, "alive"),
            R(A, "mark", 10.0, text="unplug"), R(B, "mark", 10.2, text="unplug"),
            member(A, 15.0, B, "gone"), member(B, 15.0, A, "gone"),
            put(A, 16.0, "p", 10), put(B, 20.0, "p", 12), put(A, 21.0, "q", 13),
            R(A, "mark", 40.0, text="replug"), R(B, "mark", 40.2, text="replug"),
            member(A, 41.1, B, "alive"), member(B, 41.5, A, "alive"),
            apply(A, 42.1, "p", 12, B, "sync"), apply(B, 43.1, "q", 13, A, "sync"),
            member(A, 50.0, B, "gone"), member(A, 50.5, B, "alive"),   # a false suspicion later on
            stop(A, 60.0), stop(B, 60.0)]
    m = analyze.analyze(write_logs(tmp_path, recs))["metrics"]
    p = m["partition"]
    assert (p["unplug"], p["replug"]) == (pytest.approx(10.1), pytest.approx(40.1))
    assert sorted(len(s) for s in p["sides"].values()) == [1, 1]
    assert p["membership_heal_s"] == pytest.approx(1.4)
    assert p["data_heal_s"] == pytest.approx(3.0)
    assert p["keys_written_on_several_sides"] == 1
    side_of_a = next(name for name, members in p["sides"].items() if members[0]["replica"] == A)
    assert p["overwritten_by_other_side"][side_of_a] == 1  # A's write to p lost to B's
    assert m["false_suspicions"]["count"] == 1
    assert m["false_suspicions"]["explained_by_partition"] == 2


# --- costs, cpu, throughput, discovery, percentiles --------------------------------------------

def test_sync_push_cpu_throughput_and_discovery(tmp_path):
    stats = lambda t, cpu: R(A, "stats", t, cpu_user=cpu, cpu_sys=0.0, entries=1, tombstones=0, value_bytes=3,
                             clock=1, outbox=0, alive=1, gone=0, left=0)
    recs = two_peers_alive() + [
        R(B, "join", 0.3, via="h", ok=True, entries=0, members=1, bytes=10),
        R(A, "workload", 2.0, stage="start", kind="random", requested_rate=20, burst=5),
        put(A, 2.0, "k", 1), put(A, 4.0, "k", 2),
        R(A, "workload", 4.0, stage="end", kind="random", requested_rate=20, burst=5, n=100, max_lag_ms=1.5),
        R(A, "sync", 3.0, peer=B, sent=2, received=2, applied=0, ok=True, ms=1.0,
          sent_bytes=100, received_bytes=100),
        R(A, "sync", 5.0, peer=B, sent=2, received=2, applied=0, ok=True, ms=3.0,
          sent_bytes=60, received_bytes=60),
        R(A, "push_send", 2.0, peer=B, entries=1, ok=True, dropped=False, ms=0.5, bytes=40),
        R(A, "push_send", 4.0, peer=B, entries=0, ok=False, dropped=True, ms=0.0, bytes=0),
        stats(2.0, 1.0), stats(3.0, 1.5), stats(5.0, 1.6), stats(6.0, 1.7),
        R(A, "workload", 6.0, stage="linger_end", kind="random", requested_rate=20, burst=5),
        stop(A, 7.0), stop(B, 7.0)]
    m = analyze.analyze(write_logs(tmp_path, recs))["metrics"]
    assert m["sync_cost"]["busy"]["rounds"] == 1 and m["sync_cost"]["busy"]["bytes_total"] == 200
    assert m["sync_cost"]["quiet"]["rounds"] == 1 and m["sync_cost"]["quiet"]["bytes_per_round_mean"] == 120
    assert m["sync_cost"]["quiet"]["bytes_per_s"] == pytest.approx(120 / 2.0)  # quiet = 4.0 .. 6.0
    assert (m["push_cost"]["ok"], m["push_cost"]["dropped"], m["push_cost"]["bytes_total"]) == (1, 1, 40)
    assert m["cpu"]["per_replica"][A]["busy"] == pytest.approx(0.5)
    assert m["cpu"]["per_replica"][A]["quiet"] == pytest.approx(0.075)
    t = m["throughput"][A]
    assert (t["requested_writes_per_s"], t["achieved_writes_per_s"], t["max_lag_ms"]) == (100, 50.0, 1.5)
    assert m["map_growth"][A]["final"] == [4.5, 1, 0, 3]
    d = m["discovery"]["per_replica"]
    assert d[B] == {"join_s": 0.3, "first_alive_s": 1.5} and d[A]["join_s"] is None


def test_percentile_interpolates_between_ranks():
    assert analyze.percentile([1, 2, 3, 4], 50) == 2.5
    assert analyze.percentile([10], 99) == 10
    assert analyze.percentile([], 50) is None
    assert analyze.percentile([0, 10], 95) == pytest.approx(9.5)


def test_logs_zip_input(tmp_path):
    import zipfile
    folder = write_logs(tmp_path / "logs", two_peers_alive() + [put(A, 2, "k", 1), stop(A, 3), stop(B, 3)])
    with zipfile.ZipFile(tmp_path / "logs.zip", "w") as z:
        for f in folder.glob("*.jsonl"):
            z.write(f, f.name)
    assert analyze.analyze(tmp_path / "logs.zip")["replicas"].keys() == {A, B}


# --- Variation 1: digest sync fields (V1 plan §8.3) --------------------------------------------

def sync(t: float, sent_bytes: int, received_bytes: int, ok: bool = True, **digest) -> dict:
    """A `sync` line from A to B; digest fields are added only when given (baseline logs lack them)."""
    return R(A, "sync", t, peer=B, sent=2, received=2, applied=0, ok=ok, ms=1.0,
             sent_bytes=sent_bytes, received_bytes=received_bytes, **digest)


def busy_then_quiet(starts: list[dict], syncs: list[dict]) -> list[dict]:
    """Writes from 2.0 to 4.0 (busy), quiet until linger_end at 6.0, around the given sync lines."""
    return starts + [member(A, 1.0, B, "alive"), member(B, 1.5, A, "alive"),
                     put(A, 2.0, "k", 1), put(A, 4.0, "k", 2), *syncs,
                     R(A, "workload", 6.0, stage="linger_end", kind="random", requested_rate=1, burst=1),
                     stop(A, 7.0), stop(B, 7.0)]


def with_mode(replica: str, port: int, mode: str | None) -> dict:
    r = start(replica, 0.0, port=port)
    return r if mode is None else {**r, "sync_mode": mode}


def test_digest_fields_give_match_share_and_byte_totals(tmp_path):
    syncs = [
        sync(2.5, 100, 100, digest_match=False, digest_bytes=70, hash_ms=5.0),    # busy: mismatch
        sync(3.0, 0, 0, ok=False, digest_match=None, digest_bytes=68, hash_ms=4.0),  # busy: Digest failed
        sync(4.5, 0, 0, digest_match=True, digest_bytes=70, hash_ms=0.01),        # quiet: match
        sync(5.0, 0, 0, digest_match=True, digest_bytes=70, hash_ms=0.03),        # quiet: match
        sync(5.5, 50, 50, digest_match=False, digest_bytes=70, hash_ms=2.0),      # quiet: mismatch
    ]
    starts = [with_mode(A, 1, "digest"), with_mode(B, 2, "digest")]
    result = analyze.analyze(write_logs(tmp_path, busy_then_quiet(starts, syncs)))
    assert result["sync_mode"] == "digest"
    busy, quiet = result["metrics"]["sync_cost"]["busy"], result["metrics"]["sync_cost"]["quiet"]
    assert (busy["rounds"], busy["digest_rounds"], busy["digest_match_rounds"]) == (2, 1, 0)
    assert busy["digest_match_share"] == 0.0
    assert busy["digest_bytes_total"] == 138 and busy["bytes_total"] == 200 + 138
    assert busy["hash_ms_p50"] == 5.0  # only rounds whose digest_match is not null
    assert (quiet["rounds"], quiet["digest_rounds"], quiet["digest_match_rounds"]) == (3, 3, 2)
    assert quiet["digest_match_share"] == pytest.approx(2 / 3, abs=1e-4)
    assert quiet["digest_bytes_total"] == 210 and quiet["bytes_total"] == 100 + 210
    assert quiet["bytes_per_round_mean"] == pytest.approx(310 / 3, abs=0.1)
    assert quiet["bytes_per_s"] == pytest.approx(310 / 2.0)  # quiet = 4.0 .. 6.0
    assert quiet["hash_ms_p50"] == 0.03 and quiet["hash_ms_p95"] == pytest.approx(1.803)


def test_baseline_and_full_mode_logs_have_no_digest_activity(tmp_path):
    old = busy_then_quiet([with_mode(A, 1, None), with_mode(B, 2, None)],
                          [sync(3.0, 100, 100), sync(5.0, 60, 60)])
    full = busy_then_quiet([with_mode(A, 1, "full"), with_mode(B, 2, "full")],
                           [sync(3.0, 100, 100, digest_match=None, digest_bytes=0, hash_ms=0.0),
                            sync(5.0, 60, 60, digest_match=None, digest_bytes=0, hash_ms=0.0)])
    results = [analyze.analyze(write_logs(tmp_path / name, recs))
               for name, recs in (("old", old), ("full", full))]
    assert [r["sync_mode"] for r in results] == [None, "full"]
    for r in results:
        busy, quiet = r["metrics"]["sync_cost"]["busy"], r["metrics"]["sync_cost"]["quiet"]
        assert busy["bytes_total"] == 200 and quiet["bytes_per_round_mean"] == 120   # as before V1
        assert quiet["bytes_per_s"] == pytest.approx(120 / 2.0)
        for seg in (busy, quiet):
            assert (seg["digest_rounds"], seg["digest_match_rounds"], seg["digest_bytes_total"]) == (0, 0, 0)
            assert seg["digest_match_share"] is None
            assert seg["hash_ms_p50"] is None and seg["hash_ms_p95"] is None
        assert "mixed_sync_mode" not in [f["flag"] for f in r["flags"]]
    # Apart from sync_mode, the two analyses agree field for field.
    strip = lambda r: {k: v for k, v in r.items() if k not in ("logdir", "sync_mode")}
    assert strip(results[0]) == strip(results[1])


@pytest.mark.parametrize("modes", [("digest", "full"), ("digest", None)])
def test_peers_that_disagree_on_sync_mode_are_flagged(tmp_path, modes):
    recs = busy_then_quiet([with_mode(A, 1, modes[0]), with_mode(B, 2, modes[1])], [])
    result = analyze.analyze(write_logs(tmp_path, recs))
    assert result["sync_mode"] == "mixed"
    [flag] = [f for f in result["flags"] if f["flag"] == "mixed_sync_mode"]
    assert flag["modes"] == sorted(str(m) for m in modes)


def test_summary_prints_digest_match_share(tmp_path, capsys):
    starts = [with_mode(A, 1, "digest"), with_mode(B, 2, "digest")]
    syncs = [sync(4.5, 0, 0, digest_match=True, digest_bytes=70, hash_ms=0.01)]
    analyze.main([str(write_logs(tmp_path, busy_then_quiet(starts, syncs)))])
    out = capsys.readouterr().out
    assert "sync quiet: digest match share=1.0 (1/1 rounds)" in out
    assert "sync busy: digest match share=None (0/0 rounds)" in out
