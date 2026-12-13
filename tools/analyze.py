"""Compute measurement metrics from mini2 op logs, offline (measurement plan §6.1).

Reads every `*.jsonl` op log under LOGDIR (a folder, or a `logs.zip` archive), optionally corrects
cross-host times with `netcheck.py` offset files measured before and after the run, and writes one
JSON document with every metric plus the window, error bounds and flags used. A short summary is
printed to stdout. Metric definitions follow measurement plan §6.1 exactly; `tests/test_analyze.py`
pins them, so change both together.

For the shared-memory variation it also splits latency and push cost by transport, measures the sender's
time per write, and counts ring events (shared-memory plan §7.3). Logs without those fields get empty
values there, and all other metrics are unaffected.

Time model (measurement plan §3):
- comparisons between two events on the same host use `t_mono` (machine-wide on macOS and Windows);
- comparisons across hosts use `t_wall` converted to the reference laptop's clock, with the offset
  interpolated linearly between the before and after measurements;
- every cross-host comparison carries an error bound (half the minimum RTT plus the offset drift);
  a comparison only counts when the time difference exceeds that bound.

Examples:
    python tools/analyze.py docs/results/measure/M4/baseline/20261220-1400-v64-b1-r10-r1/logs.zip
    python tools/analyze.py logs/M1 --offsets-before offsets/before --offsets-after offsets/after \\
        --ref-ip 192.168.1.11 --out analysis.json
"""
import argparse
import io
import ipaddress
import json
import statistics
import sys
import time
import zipfile
from collections import Counter, defaultdict
from itertools import pairwise
from pathlib import Path

CLOCK_STEP_S = 0.050  # a lasting jump in t_wall - t_mono larger than this is a clock step (plan §3)
LOW_VERSION = (-1, "")


# --- loading --------------------------------------------------------------------------------

def load_records(path: Path) -> list[dict]:
    """Return every op-log record under path (a folder searched recursively, or a .zip archive)."""
    texts = []
    if path.is_file() and path.suffix == ".zip":
        with zipfile.ZipFile(path) as archive:
            texts = [archive.read(n).decode("utf-8") for n in archive.namelist() if n.endswith(".jsonl")]
    else:
        texts = [p.read_text(encoding="utf-8") for p in sorted(path.rglob("*.jsonl"))]
    return [json.loads(line) for text in texts for line in io.StringIO(text) if line.strip()]


def load_offset_files(folder: str | None) -> list[dict]:
    """Return the parsed `offsets-*.json` files in folder (empty when folder is None)."""
    if folder is None:
        return []
    return [json.loads(p.read_text(encoding="utf-8")) for p in sorted(Path(folder).glob("offsets-*.json"))]


def ip_of(address: str) -> str:
    return address.rsplit(":", 1)[0]


def ip_sort_key(ip: str):
    try:
        return (0, ipaddress.ip_address(ip))
    except ValueError:
        return (1, ip)


# --- statistics helpers ----------------------------------------------------------------------

def percentile(values: list[float], p: float) -> float | None:
    """Return the p-th percentile (0-100) by linear interpolation between closest ranks."""
    if not values:
        return None
    s = sorted(values)
    pos = (len(s) - 1) * p / 100.0
    lo = int(pos)
    hi = min(lo + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def ms(value: float | None) -> float | None:
    return None if value is None else round(value * 1000.0, 3)


def summarize_seconds(values: list[float]) -> dict:
    """Count, p50, p95, p99 and max of durations given in seconds, reported in milliseconds."""
    return {"count": len(values), "p50_ms": ms(percentile(values, 50)), "p95_ms": ms(percentile(values, 95)),
            "p99_ms": ms(percentile(values, 99)), "max_ms": ms(max(values) if values else None)}


def version(r: dict) -> tuple[int, str]:
    return (r["ts"], r["writer"])


def vkey(r: dict) -> tuple[str, int, str]:
    return (r["key"], r["ts"], r["writer"])


# --- replicas and clocks ---------------------------------------------------------------------

def build_replicas(records: list[dict]) -> dict:
    """Group records by replica and collect each replica's host, label, lifetime and fate."""
    grouped = defaultdict(list)
    for r in records:
        grouped[r["replica"]].append(r)
    info = {}
    for rid, recs in grouped.items():
        recs.sort(key=lambda r: r["t_mono"])
        start = next((r for r in recs if r["ev"] == "start"), None)
        host = ip_of(start["address"]) if start else "?"
        for r in recs:
            r["_host"] = host
        events = {r["ev"] for r in recs}
        info[rid] = {"records": recs, "host": host, "label": start.get("label") if start else None,
                     "start": start or recs[0], "first": recs[0], "last": recs[-1],
                     "crash": next((r for r in recs if r["ev"] == "crash"), None),
                     "stopped": "stop" in events, "left": "leave" in events}
    return info


def host_offsets(files: list[dict], ref_ip: str) -> tuple[dict, float | None, dict | None]:
    """From the reference laptop's own file, return ({ip: (offset_s, rtt_min_s)}, measured_at, file)."""
    ref = next((f for f in files if ref_ip in f.get("local_ips", [])), None)
    if ref is None:
        return {}, None, None
    per_ip = defaultdict(list)
    for address, p in ref["peers"].items():
        if p.get("reachable"):
            per_ip[ip_of(address)].append(p)
    out = {ip: (statistics.mean(p["offset_ms"] for p in ps) / 1000.0,
                min(p["rtt_min_ms"] for p in ps) / 1000.0)
           for ip, ps in per_ip.items()}
    return out, ref["measured_at"], ref


def build_clock_model(info: dict, before: list[dict], after: list[dict], ref_ip: str | None,
                      flags: list) -> dict:
    """Decide the reference host and each host's offset and error bound (measurement plan §3)."""
    hosts = sorted({ri["host"] for ri in info.values()}, key=ip_sort_key)
    if ref_ip is None:
        locals_seen = [ip for f in before + after for ip in f.get("local_ips", []) if ip in hosts]
        ref_ip = min(locals_seen, key=ip_sort_key) if locals_seen else hosts[0]
    model = {"ref_ip": ref_ip, "hosts": {}, "time_base": "single_host" if len(hosts) == 1 else "corrected",
             "mono_resolution_s": time.get_clock_info("monotonic").resolution}
    if len(hosts) == 1:
        model["hosts"][hosts[0]] = {"offset_before_s": 0.0, "offset_after_s": 0.0, "error_s": 0.0,
                                    "consistency": "n/a"}
        return model
    b, tb, ref_b = host_offsets(before, ref_ip)
    a, ta, ref_a = host_offsets(after, ref_ip)
    if not b and not a:
        model["time_base"] = "uncorrected"
        flags.append({"flag": "uncorrected_cross_host",
                      "detail": "no reference offsets file found; cross-host times use raw t_wall"})
    for h in hosts:
        if h == ref_ip:
            model["hosts"][h] = {"offset_before_s": 0.0, "offset_after_s": 0.0, "error_s": 0.0,
                                 "consistency": "reference"}
            continue
        if h not in b and h not in a:
            model["hosts"][h] = {"offset_before_s": None, "offset_after_s": None, "error_s": None,
                                 "consistency": "unchecked"}
            if model["time_base"] == "corrected":
                flags.append({"flag": "uncorrected_cross_host", "host": h,
                              "detail": "host missing from the reference offsets file"})
            continue
        ob, rb = b.get(h, a.get(h))
        oa, ra = a.get(h, b.get(h))
        error = min(rb, ra) / 2.0 + abs(oa - ob)
        model["hosts"][h] = {"offset_before_s": ob, "offset_after_s": oa, "error_s": error,
                             "measured_before": tb, "measured_after": ta, "consistency": "unchecked"}
    check_consistency(model, before, ref_b, "before", flags)
    check_consistency(model, after, ref_a, "after", flags)
    return model


def check_consistency(model: dict, files: list[dict], ref_file: dict | None, phase: str, flags: list) -> None:
    """Compare each other laptop's reverse measurement with the reference one: A->B ~ -(B->A)."""
    ref_ip = model["ref_ip"]
    for f in files:
        if f is ref_file:
            continue
        for h in f.get("local_ips", []):
            hm = model["hosts"].get(h)
            if not hm or hm.get("error_s") is None or h == ref_ip:
                continue
            rev = [p for addr, p in f["peers"].items() if ip_of(addr) == ref_ip and p.get("reachable")]
            if not rev:
                continue
            o_rev = statistics.mean(p["offset_ms"] for p in rev) / 1000.0
            r_rev = min(p["rtt_min_ms"] for p in rev) / 1000.0
            o_h = hm["offset_before_s"] if phase == "before" else hm["offset_after_s"]
            diff, tol = abs(o_rev + o_h), hm["error_s"] + r_rev / 2.0
            if diff > tol:
                hm["consistency"] = "inconsistent"
                flags.append({"flag": "offset_inconsistent", "host": h, "phase": phase,
                              "diff_ms": ms(diff), "tolerance_ms": ms(tol)})
            elif hm["consistency"] != "inconsistent":
                hm["consistency"] = "ok"


def apply_clock_model(info: dict, model: dict) -> None:
    """Set each record's reference time `_T` (seconds, reference laptop's wall clock)."""
    for ri in info.values():
        hm = model["hosts"].get(ri["host"], {})
        ob, oa = hm.get("offset_before_s"), hm.get("offset_after_s")
        tb, ta = hm.get("measured_before"), hm.get("measured_after")
        for r in ri["records"]:
            if ob is None:
                r["_T"] = r["t_wall"]
                continue
            if tb is not None and ta is not None and ta > tb:
                frac = min(1.0, max(0.0, (r["t_wall"] - tb) / (ta - tb)))
                off = ob + (oa - ob) * frac
            else:
                off = ob
            r["_T"] = r["t_wall"] - off


def clock_steps(info: dict, flags: list) -> dict:
    """Per replica, the largest lasting jump in t_wall - t_mono between consecutive lines (plan §3).

    OpLog.write reads the two clocks one after the other, so a process paused between the reads
    writes one line with a wrong offset and the next line is back to normal. That is not a clock
    step: each offset is replaced by the median of itself and its neighbors, which removes a single
    odd line and keeps a lasting jump at full size. The first and last lines have one neighbor and
    stay as they are, so a jump there is still flagged.
    """
    result = {}
    for rid, ri in info.items():
        raw = [r["t_wall"] - r["t_mono"] for r in ri["records"]]
        offsets = list(raw)
        for i in range(1, len(raw) - 1):
            offsets[i] = statistics.median(raw[i - 1:i + 2])
        jump = max((abs(b - a) for a, b in pairwise(offsets)), default=0.0)
        result[rid] = {"max_jump_ms": ms(jump), "clock_step": jump > CLOCK_STEP_S}
        if jump > CLOCK_STEP_S:
            flags.append({"flag": "clock_step", "replica": rid, "jump_ms": ms(jump),
                          "detail": "cross-host metrics involving this replica are unreliable"})
    return result


# --- the analysis --------------------------------------------------------------------------

def analyze(logdir: str | Path, offsets_before: str | None = None, offsets_after: str | None = None,
            ref_ip: str | None = None, window: tuple[float, float] | None = None,
            crash_time: float | None = None, whole_log: bool = False) -> dict:
    """Return every metric of measurement plan §6.1 for the logs under logdir, as a JSON-ready dict."""
    flags: list[dict] = []
    records = load_records(Path(logdir))
    if not records:
        raise ValueError(f"no op-log records found under {logdir}")
    info = build_replicas(records)
    model = build_clock_model(info, load_offset_files(offsets_before), load_offset_files(offsets_after),
                              ref_ip, flags)
    apply_clock_model(info, model)
    steps = clock_steps(info, flags)
    ref = model["ref_ip"]
    mono_res = model["mono_resolution_s"]

    def delta(a: dict, b: dict) -> float:
        """Seconds from event a to event b: t_mono on one host, corrected t_wall across hosts."""
        return b["t_mono"] - a["t_mono"] if a["_host"] == b["_host"] else b["_T"] - a["_T"]

    def bound(h1: str, h2: str) -> float:
        if h1 == h2:
            return mono_res
        return sum((model["hosts"].get(h, {}).get("error_s") or 0.0) for h in (h1, h2) if h != ref)

    win = choose_window(info, window, whole_log, flags)
    w0, w1 = win["start"], win["end"]

    def in_window(r: dict) -> bool:
        return w0 <= r["_T"] <= w1

    everything = [r for ri in info.values() for r in ri["records"]]
    writes = sorted((r for r in everything if r["ev"] in ("put", "delete")), key=lambda r: r["_T"])
    applies = [r for r in everything if r["ev"] == "apply"]
    applied: dict[str, dict] = defaultdict(dict)
    held_max: dict[str, dict] = defaultdict(dict)
    for rid, ri in info.items():
        for r in ri["records"]:
            if r["ev"] == "apply":
                applied[rid].setdefault(vkey(r), r)
            if r["ev"] in ("apply", "put", "delete"):
                held_max[rid][r["key"]] = max(held_max[rid].get(r["key"], LOW_VERSION), version(r))
    win_writes = [w for w in writes if in_window(w)]
    crashed = {rid for rid, ri in info.items() if ri["crash"] or not ri["stopped"]}

    metrics = {
        "delivery_latency": delivery_latency(info, win_writes, applied, held_max, delta),
        "undelivered_writes": undelivered_writes(info, writes, applied, held_max, crashed),
        "convergence": convergence(writes, applies),
        "stale_reads": stale_reads([r for r in everything if r["ev"] == "get" and in_window(r)], writes,
                                   delta, bound),
    }
    overwrites = concurrent_overwrites(writes, in_window, applied, len(win_writes))
    metrics["concurrent_overwrites"] = overwrites
    metrics["inversions"] = inversions(win_writes, delta, bound, overwrites["count"])
    last_w = max((w["_T"] for w in win_writes), default=None)
    first_w = min((w["_T"] for w in win_writes), default=None)
    metrics["sync_cost"] = sync_cost([r for r in everything if r["ev"] == "sync" and in_window(r)],
                                     first_w, last_w, w0, w1, flags)
    metrics["push_cost"] = push_cost([r for r in everything if r["ev"] == "push_send" and in_window(r)])
    metrics["sender_time"] = sender_time(info, in_window)
    metrics["syncs_by_reason"] = dict(Counter(r["reason"] for r in everything
                                              if r["ev"] == "sync" and "reason" in r and in_window(r)))
    metrics["ring"] = ring_events(info, everything, in_window)
    metrics["cpu"] = cpu_usage(info, in_window, last_w)
    metrics["map_growth"] = map_growth(info, in_window, w0)
    metrics["throughput"] = throughput(info)
    metrics["failure_detection"] = failure_detection(info, crash_time, flags)
    metrics["partition"] = partition(info, everything, writes, applied)
    metrics["false_suspicions"] = false_suspicions(info, metrics["partition"])
    metrics["discovery"] = discovery(info)
    metrics["clock_health"] = {"replicas": steps,
                               "hosts": {h: {"offset_before_ms": ms(v.get("offset_before_s")),
                                             "offset_after_ms": ms(v.get("offset_after_s")),
                                             "error_bound_ms": ms(v.get("error_s")),
                                             "consistency": v.get("consistency")}
                                         for h, v in model["hosts"].items()}}

    return {
        "logdir": str(logdir),
        "replicas": {rid: {"host": ri["host"], "label": ri["label"], "records": len(ri["records"]),
                           "crashed": rid in crashed, "left": ri["left"], "stopped": ri["stopped"]}
                     for rid, ri in info.items()},
        "ref_ip": ref,
        "time_base": model["time_base"],
        "window": win,
        "error_bounds": {"same_host_ms": ms(mono_res),
                         "cross_host_ms": {h: ms(v.get("error_s")) for h, v in model["hosts"].items()}},
        "flags": flags,
        "metrics": metrics,
    }


def choose_window(info: dict, window: tuple[float, float] | None, whole_log: bool, flags: list) -> dict:
    """Pick the analysis window (measurement plan §3 default rule, --window, or whole log)."""
    all_t = [r["_T"] for ri in info.values() for r in ri["records"]]
    labels = [str(ri["label"] or "") for ri in info.values()]
    if window is not None:
        return {"start": window[0], "end": window[1], "duration_s": round(window[1] - window[0], 3),
                "rule": "--window", "start_reason": "given", "end_reason": "given"}
    if whole_log or any(lbl.upper().startswith(("M5", "M6")) for lbl in labels):
        return {"start": min(all_t), "end": max(all_t), "duration_s": round(max(all_t) - min(all_t), 3),
                "rule": "whole_log", "start_reason": "first line", "end_reason": "last line"}

    starts = []
    for rid in info:
        others = set(info) - {rid}
        t = all_alive_time(info[rid], others)
        if t is None:
            starts = None
            break
        starts.append(t)
    if starts:
        w0, start_reason = max(starts), "all peers mutually alive"
    else:
        w0, start_reason = min(all_t), "first line (peers never all mutually alive)"
        flags.append({"flag": "window_start_fallback", "detail": start_reason})

    everything = [r for ri in info.values() for r in ri["records"]]
    linger_ends = [r["_T"] for r in everything if r["ev"] == "workload" and r.get("stage") == "linger_end"]
    ends = [r["_T"] for r in everything if r["ev"] == "workload" and r.get("stage") == "end"]
    if linger_ends:
        w1, end_reason = max(linger_ends), "latest workload linger_end"
    elif ends:
        w1, end_reason = max(ends), "latest workload end"
    else:
        leaves = [r["_T"] for r in everything if r["ev"] == "leave"]
        cutoff = min(leaves) if leaves else None
        w1 = max(t for t in all_t if cutoff is None or t < cutoff)
        end_reason = "last line before any leave"
    return {"start": w0, "end": w1, "duration_s": round(w1 - w0, 3), "rule": "default",
            "start_reason": start_reason, "end_reason": end_reason}


def all_alive_time(ri: dict, others: set) -> float | None:
    """Reference time when this replica first lists every other replica as alive (None if never)."""
    if not others:
        return ri["start"]["_T"]
    status: dict[str, str] = {}
    for r in ri["records"]:
        if r["ev"] == "member":
            status[r["peer"]] = r["status"]
            if all(status.get(o) == "alive" for o in others):
                return r["_T"]
    return None


def delivery_latency(info, win_writes, applied, held_max, delta) -> dict:
    """Write-to-apply latency per receiving replica, split by host relation and source (§6.1).

    `by_via` covers only writes delivered by push, split again by the transport that brought them.
    """
    groups = {"same_host": [], "cross_host": []}
    by_via = defaultdict(lambda: {"same_host": [], "cross_host": []})
    by_source = Counter()
    superseded = missing = 0
    for w in win_writes:
        for rid, ri in info.items():
            if rid == w["replica"] or not ri["first"]["_T"] <= w["_T"] <= ri["last"]["_T"]:
                continue
            a = applied[rid].get(vkey(w))
            if a is not None:
                relation = "same_host" if ri["host"] == w["_host"] else "cross_host"
                groups[relation].append(delta(w, a))
                by_source[a["source"]] += 1
                if "via" in a:
                    by_via[a["via"]][relation].append(delta(w, a))
            elif held_max[rid].get(w["key"], LOW_VERSION) > version(w):
                superseded += 1
            else:
                missing += 1
    delivered = sum(by_source.values())
    total = delivered + superseded + missing
    return {"same_host": summarize_seconds(groups["same_host"]),
            "cross_host": summarize_seconds(groups["cross_host"]),
            "by_source": dict(by_source),
            "sync_share": round(by_source["sync"] / delivered, 4) if delivered else None,
            "delivered_by_supersession": {"count": superseded,
                                          "share": round(superseded / total, 4) if total else None},
            "not_delivered_pairs": missing,
            "by_via": {via: {relation: summarize_seconds(values) for relation, values in rows.items()}
                       for via, rows in sorted(by_via.items())}}


def undelivered_writes(info, writes, applied, held_max, crashed) -> dict:
    """Writes some surviving replica never applied and never superseded (§6.1)."""
    if not writes:
        return {"count": 0, "by_writer": {}, "lost_in_crash": 0}
    last_write = max(w["_T"] for w in writes)
    survivors = [rid for rid, ri in info.items() if rid not in crashed and ri["last"]["_T"] >= last_write]
    missing, by_writer = set(), Counter()
    for w in writes:
        for rid in survivors:
            if rid == w["replica"]:
                continue
            if vkey(w) not in applied[rid] and held_max[rid].get(w["key"], LOW_VERSION) <= version(w):
                if vkey(w) not in missing:
                    missing.add(vkey(w))
                    by_writer[w["replica"]] += 1
    lost = sum(n for rid, n in by_writer.items() if rid in crashed)
    return {"count": len(missing), "by_writer": dict(by_writer), "lost_in_crash": lost}


def convergence(writes, applies) -> dict:
    """Time from the last write anywhere to the last apply anywhere after it (§6.1)."""
    if not writes:
        return {"seconds": None, "last_write": None}
    last_write = max(w["_T"] for w in writes)
    after = [a["_T"] for a in applies if a["_T"] >= last_write]
    return {"seconds": round(max(after) - last_write, 6) if after else 0.0, "last_write": last_write}


def stale_reads(gets, writes, delta, bound) -> dict:
    """Reads that missed a higher version already written elsewhere, beyond the error bound (§6.1)."""
    by_key = defaultdict(list)
    for w in writes:
        by_key[w["key"]].append(w)
    stale, ages = 0, []
    for g in gets:
        seen = None if g.get("ts") is None else (g["ts"], g["writer"])
        oldest_age = None
        for w in by_key.get(g["key"], ()):
            if seen is not None and version(w) <= seen:
                continue
            age = delta(w, g)
            if age > bound(w["_host"], g["_host"]):
                oldest_age = age if oldest_age is None else max(oldest_age, age)
        if oldest_age is not None:
            stale += 1
            ages.append(oldest_age)
    return {"reads": len(gets), "stale": stale, "rate": round(stale / len(gets), 6) if gets else None,
            "age_p50_ms": ms(percentile(ages, 50)), "age_p95_ms": ms(percentile(ages, 95)),
            "age_max_ms": ms(max(ages) if ages else None)}


def concurrent_overwrites(writes, in_window, applied, n_window_writes) -> dict:
    """Writes superseded by another replica's write made without having applied them (§6.1).

    Uses only the superseding replica's own log (t_mono), so it needs no clock correction.
    """
    by_key = defaultdict(list)
    for w in writes:
        by_key[w["key"]].append(w)
    count = 0
    for ws in by_key.values():
        ws.sort(key=version)
        for v1, v2 in pairwise(ws):
            if not in_window(v2) or v2["replica"] == v1["replica"]:
                continue
            seen = applied[v2["replica"]].get(vkey(v1))
            if seen is None or seen["t_mono"] >= v2["t_mono"]:
                count += 1
    return {"count": count, "writes": n_window_writes,
            "rate": round(count / n_window_writes, 6) if n_window_writes else None}


def inversions(win_writes, delta, bound, n_overwrites) -> dict:
    """Neighboring writes (by corrected wall time) whose version order disagrees beyond the bound (§6.1)."""
    by_key = defaultdict(list)
    for w in win_writes:
        by_key[w["key"]].append(w)
    count = 0
    for ws in by_key.values():
        ws.sort(key=lambda r: r["_T"])
        for a, b in pairwise(ws):
            if version(a) > version(b) and delta(a, b) > bound(a["_host"], b["_host"]):
                count += 1
    return {"count": count,
            "share_of_concurrent_overwrites": round(count / n_overwrites, 6) if n_overwrites else None}


def _segment(rows: list[dict], duration: float | None) -> dict:
    sizes = [r.get("sent_bytes", 0) + r.get("received_bytes", 0) for r in rows]
    entries = [r["sent"] + r["received"] for r in rows]
    times = [r["ms"] for r in rows]
    total = sum(sizes)
    return {"rounds": len(rows), "ok_rounds": sum(1 for r in rows if r["ok"]), "bytes_total": total,
            "bytes_per_round_mean": round(statistics.mean(sizes), 1) if sizes else None,
            "bytes_per_round_p50": percentile(sizes, 50),
            "bytes_per_round_max": max(sizes) if sizes else None,
            "entries_per_round_mean": round(statistics.mean(entries), 1) if entries else None,
            "ms_p50": percentile(times, 50), "ms_p95": percentile(times, 95),
            "duration_s": round(duration, 3) if duration is not None else None,
            "bytes_per_s": round(total / duration, 1) if duration else None}


def sync_cost(syncs, first_w, last_w, w0, w1, flags) -> dict:
    """Sync bytes, entries and ms per round, busy (inside the write window) vs quiet (§6.1)."""
    if syncs and "sent_bytes" not in syncs[0]:
        flags.append({"flag": "no_byte_fields", "detail": "sync lines carry no byte counts (older logs)"})
    if last_w is None:
        return {"busy": _segment([], None), "quiet": _segment(syncs, w1 - w0)}
    busy = [r for r in syncs if first_w <= r["_T"] <= last_w]
    quiet = [r for r in syncs if r["_T"] > last_w]
    return {"busy": _segment(busy, last_w - max(w0, first_w)), "quiet": _segment(quiet, w1 - last_w)}


def push_cost(pushes, split: bool = True) -> dict:
    """Push batches: bytes, entries, ms, ok/failed/dropped counts (§6.1), and the same per transport.

    There is one line per receiving peer. `ms` must not be compared between transports: for gRPC it
    includes the receiver's merge, for the ring it does not. Use `sender_time` instead.
    """
    sent = [r for r in pushes if not r["dropped"]]
    times = [r["ms"] for r in sent]
    vias = sorted({r["via"] for r in pushes if "via" in r}) if split else []
    by_via = {via: push_cost([r for r in pushes if r.get("via") == via], split=False) for via in vias}
    return {"batches": len(pushes), "ok": sum(1 for r in sent if r["ok"]),
            "failed": sum(1 for r in sent if not r["ok"]), "dropped": len(pushes) - len(sent),
            "bytes_total": sum(r.get("bytes", 0) for r in sent),
            "bytes_mean": round(statistics.mean(r.get("bytes", 0) for r in sent), 1) if sent else None,
            "entries_mean": round(statistics.mean(r["entries"] for r in sent), 2) if sent else None,
            "ms_p50": percentile(times, 50), "ms_p95": percentile(times, 95),
            **({"by_via": by_via} if split else {})}


def sender_time(info, in_window) -> dict:
    """How long the sender thread spends delivering each batch to all its peers (shared-memory plan, H3).

    This is comparable between transports, unlike one push's `ms`. A gRPC batch costs the sum of its
    calls, one per peer. A ring batch is written once, so its lines all carry the same time, which counts
    once. The lines of one batch are consecutive, and a new batch starts when a peer comes up again.
    Dropped pushes are left out.
    """
    batches = []  # [milliseconds, entries]
    for ri in info.values():
        peers, ring_counted = set(), False
        for r in ri["records"]:
            if r["ev"] != "push_send" or r["dropped"] or not in_window(r):
                continue
            if not peers or r["peer"] in peers:
                batches.append([0.0, r["entries"]])
                peers, ring_counted = set(), False
            peers.add(r["peer"])
            if r.get("via") != "shm" or not ring_counted:
                batches[-1][0] += r["ms"]
            ring_counted = ring_counted or r.get("via") == "shm"
    writes = sum(entries for _, entries in batches)
    times = [t for t, _ in batches]
    return {"batches": len(batches), "writes": writes, "per_batch_p50_ms": percentile(times, 50),
            "per_batch_p95_ms": percentile(times, 95),
            "per_write_mean_ms": round(sum(times) / writes, 4) if writes else None}


def ring_events(info, everything, in_window) -> dict:
    """Overruns and other ring events in the window, and how long peers took to open each other's rings.

    Attach time runs from the later of the two peers' starts and covers the whole log, because it is
    usually over before the window begins.
    """
    states = Counter(r["state"] for r in everything if r["ev"] == "ring" and in_window(r))
    attach = [r["t_mono"] - max(info[r["replica"]]["start"]["t_mono"], info[r["peer"]]["start"]["t_mono"])
              for r in everything if r["ev"] == "ring" and r["state"] == "attached" and r["peer"] in info]
    return {"overruns": states["overrun"],
            "lost_bytes": sum(r["lost_bytes"] for r in everything if r["ev"] == "ring" and in_window(r)),
            "oversize": states["oversize"], "failed": states["failed"], "attached": len(attach),
            "attach_median_s": round(statistics.median(attach), 4) if attach else None,
            "attach_max_s": round(max(attach), 4) if attach else None}


def cpu_usage(info, in_window, last_w) -> dict:
    """CPU seconds per wall second per process from `stats` deltas, busy vs quiet (§6.1)."""
    per = {}
    for rid, ri in info.items():
        stats = [r for r in ri["records"] if r["ev"] == "stats" and in_window(r)]
        busy, quiet = [], []
        for a, b in pairwise(stats):
            dt = b["t_mono"] - a["t_mono"]
            if dt <= 0:
                continue
            frac = ((b["cpu_user"] + b["cpu_sys"]) - (a["cpu_user"] + a["cpu_sys"])) / dt
            (busy if last_w is not None and b["_T"] <= last_w else quiet).append(frac)
        per[rid] = {"busy": round(statistics.mean(busy), 4) if busy else None,
                    "quiet": round(statistics.mean(quiet), 4) if quiet else None}
    busy_vals = [v["busy"] for v in per.values() if v["busy"] is not None]
    quiet_vals = [v["quiet"] for v in per.values() if v["quiet"] is not None]
    return {"per_replica": per, "busy_median": statistics.median(busy_vals) if busy_vals else None,
            "quiet_median": statistics.median(quiet_vals) if quiet_vals else None}


def map_growth(info, in_window, w0) -> dict:
    """Entries, tombstones and value bytes over time per replica, from `stats` (§6.1)."""
    out = {}
    for rid, ri in info.items():
        series = [[round(r["_T"] - w0, 3), r["entries"], r["tombstones"], r["value_bytes"]]
                  for r in ri["records"] if r["ev"] == "stats" and in_window(r)]
        out[rid] = {"columns": ["t_s", "entries", "tombstones", "value_bytes"], "series": series,
                    "final": series[-1] if series else None}
    return out


def throughput(info) -> dict:
    """Achieved writes/s per writer versus requested, plus max_lag_ms (§6.1)."""
    out = {}
    for rid, ri in info.items():
        start = next((r for r in ri["records"] if r["ev"] == "workload" and r.get("stage") == "start"), None)
        end = next((r for r in ri["records"] if r["ev"] == "workload" and r.get("stage") == "end"), None)
        if start is None or end is None:
            continue
        dur = end["t_mono"] - start["t_mono"]
        out[rid] = {"kind": start["kind"], "requested_writes_per_s": start["requested_rate"] * start["burst"],
                    "achieved_writes_per_s": round(end["n"] / dur, 3) if dur > 0 else None,
                    "writes": end["n"], "duration_s": round(dur, 3), "max_lag_ms": end["max_lag_ms"]}
    return out


def failure_detection(info, crash_time, flags) -> dict:
    """Per crashed replica, how long each surviving peer took to mark it gone (§6.1)."""
    out = {}
    for x, rx in info.items():
        if rx["crash"]:
            tc, source = rx["crash"]["_T"], "crash_event"
        elif not rx["stopped"]:
            if crash_time is not None:
                tc, source = crash_time, "--crash-time"
            else:
                tc, source = rx["last"]["_T"], "last_line"
                flags.append({"flag": "approximate_crash_time", "replica": x,
                              "detail": "no crash event or --crash-time; using the last log line"})
        else:
            continue
        detected = {}
        for rid, ri in info.items():
            if rid == x or not ri["first"]["_T"] <= tc <= ri["last"]["_T"]:
                continue
            gone = next((r for r in ri["records"] if r["ev"] == "member" and r["peer"] == x
                         and r["status"] == "gone" and r["_T"] >= tc), None)
            detected[rid] = round(gone["_T"] - tc, 3) if gone else None
        out[x] = {"crash_time": tc, "source": source, "detected_after_s": detected}
    return out


def statuses_at(ri: dict, t: float) -> dict:
    """The member statuses one replica held at reference time t."""
    status = {}
    for r in ri["records"]:
        if r["_T"] > t:
            break
        if r["ev"] == "member":
            status[r["peer"]] = r["status"]
    return status


def partition(info, everything, writes, applied) -> dict | None:
    """Partition sides, heal times and overwritten keys, from `unplug`/`replug` marks (§6.1)."""
    unplugs = [r["_T"] for r in everything if r["ev"] == "mark" and r.get("text") == "unplug"]
    replugs = [r["_T"] for r in everything if r["ev"] == "mark" and r.get("text") == "replug"]
    if not unplugs or not replugs:
        return None
    t_un, t_re = statistics.mean(unplugs), statistics.mean(replugs)
    t_mid = (t_un + t_re) / 2.0
    present = [rid for rid, ri in info.items() if ri["first"]["_T"] <= t_mid <= ri["last"]["_T"]]
    views = {rid: statuses_at(info[rid], t_mid) for rid in present}
    side_of, sides = {}, []
    for rid in present:  # components of the mutual-alive graph at mid-partition
        if rid in side_of:
            continue
        stack, comp = [rid], []
        side_of[rid] = len(sides)
        while stack:
            cur = stack.pop()
            comp.append(cur)
            for other in present:
                mutual = views[cur].get(other) == "alive" and views[other].get(cur) == "alive"
                if other not in side_of and mutual:
                    side_of[other] = len(sides)
                    stack.append(other)
        sides.append(sorted(comp))

    heal = []
    unhealed = 0
    for rid in present:
        for other in present:
            if side_of[rid] == side_of[other]:
                continue
            back = next((r for r in info[rid]["records"] if r["ev"] == "member" and r["peer"] == other
                         and r["status"] == "alive" and r["_T"] >= t_re), None)
            if back is None:
                unhealed += 1
            else:
                heal.append(back["_T"] - t_re)

    during = [w for w in writes if t_un <= w["_T"] <= t_re]
    data_heal = []
    for w in during:
        for rid in present:
            if side_of.get(rid) == side_of.get(w["replica"]):
                continue
            a = applied[rid].get(vkey(w))
            if a is not None:
                data_heal.append(max(0.0, a["_T"] - t_re))

    final_writer = {}
    for w in writes:
        if w["key"] not in final_writer or version(w) > version(final_writer[w["key"]]):
            final_writer[w["key"]] = w
    sides_writing = defaultdict(set)
    for w in during:
        if w["replica"] in side_of:
            sides_writing[w["key"]].add(side_of[w["replica"]])
    both, lost = 0, Counter()
    for key, ss in sides_writing.items():
        if len(ss) < 2:
            continue
        both += 1
        winner = side_of.get(final_writer[key]["replica"])
        for s in ss - {winner}:
            lost[f"side{s}"] += 1
    return {"unplug": t_un, "replug": t_re, "duration_s": round(t_re - t_un, 3),
            "sides": {f"side{i}": [{"replica": rid, "host": info[rid]["host"]} for rid in comp]
                      for i, comp in enumerate(sides)},
            "membership_heal_s": round(max(heal), 3) if heal else None, "unhealed_pairs": unhealed,
            "data_heal_s": round(max(data_heal), 3) if data_heal else None,
            "keys_written_on_several_sides": both,
            "overwritten_by_other_side": {f"side{i}": lost[f"side{i}"] for i in range(len(sides))}}


def false_suspicions(info, part: dict | None) -> dict:
    """`gone` marks for peers that later turned `alive` again, outside any partition window (§6.1)."""
    found, during_partition = [], 0
    for rid, ri in info.items():
        last_gone: dict[str, float] = {}
        for r in ri["records"]:
            if r["ev"] != "member":
                continue
            if r["status"] == "gone":
                last_gone[r["peer"]] = r["_T"]
            elif r["status"] == "alive" and r["peer"] in last_gone:
                tg = last_gone.pop(r["peer"])
                if part and part["unplug"] <= tg <= part["replug"] + 1.0:
                    during_partition += 1
                else:
                    found.append({"observer": rid, "peer": r["peer"], "gone_at": tg, "alive_at": r["_T"]})
    return {"count": len(found), "events": found, "explained_by_partition": during_partition}


def discovery(info) -> dict:
    """Per replica, time from start to first successful join and to first peer seen alive (§6.1)."""
    out = {}
    for rid, ri in info.items():
        t0 = ri["start"]["t_mono"]
        join = next((r for r in ri["records"] if r["ev"] == "join" and r.get("ok")), None)
        alive = next((r for r in ri["records"] if r["ev"] == "member" and r["status"] == "alive"), None)
        out[rid] = {"join_s": round(join["t_mono"] - t0, 4) if join else None,
                    "first_alive_s": round(alive["t_mono"] - t0, 4) if alive else None}
    joins = [v["join_s"] for v in out.values() if v["join_s"] is not None]
    firsts = [v["first_alive_s"] for v in out.values() if v["first_alive_s"] is not None]
    return {"per_replica": out, "join_median_s": statistics.median(joins) if joins else None,
            "first_alive_median_s": statistics.median(firsts) if firsts else None}


# --- command line ----------------------------------------------------------------------------

def print_summary(result: dict) -> None:
    m = result["metrics"]
    w = result["window"]
    print(f"replicas: {len(result['replicas'])}  time base: {result['time_base']}  ref: {result['ref_ip']}")
    print(f"window: {w['duration_s']} s ({w['rule']}; start: {w['start_reason']}; end: {w['end_reason']})")
    for rel in ("same_host", "cross_host"):
        d = m["delivery_latency"][rel]
        if d["count"]:
            print(f"delivery {rel}: n={d['count']} p50={d['p50_ms']} ms p95={d['p95_ms']} ms "
                  f"p99={d['p99_ms']} ms max={d['max_ms']} ms")
    print(f"sync share {m['delivery_latency']['sync_share']}  "
          f"supersession {m['delivery_latency']['delivered_by_supersession']}")
    if m["sender_time"]["writes"]:
        print(f"sender: {m['sender_time']['per_write_mean_ms']} ms per write; pushes "
              f"{ {via: c['batches'] for via, c in m['push_cost']['by_via'].items()} }; "
              f"ring overruns {m['ring']['overruns']}")
    print(f"undelivered writes: {m['undelivered_writes']['count']}  "
          f"convergence: {m['convergence']['seconds']} s")
    s = m["stale_reads"]
    print(f"stale reads: {s['stale']}/{s['reads']}  age p50={s['age_p50_ms']} ms p95={s['age_p95_ms']} ms")
    print(f"concurrent overwrites: {m['concurrent_overwrites']['count']}  "
          f"inversions: {m['inversions']['count']}")
    for seg in ("busy", "quiet"):
        c = m["sync_cost"][seg]
        print(f"sync {seg}: rounds={c['rounds']} bytes/round={c['bytes_per_round_mean']} "
              f"bytes/s={c['bytes_per_s']}")
    print(f"cpu busy median={m['cpu']['busy_median']} quiet median={m['cpu']['quiet_median']}")
    print(f"flags: {[f['flag'] for f in result['flags']] or 'none'}")


def main(argv: list[str] | None = None) -> int:
    """Analyze one run's logs, write the JSON result, and print a summary. Returns the exit code."""
    p = argparse.ArgumentParser(description="Compute measurement metrics from mini2 op logs.")
    p.add_argument("logdir", help="folder of *.jsonl op logs, or a logs.zip archive")
    p.add_argument("--offsets-before", help="folder with offsets-*.json measured before the run")
    p.add_argument("--offsets-after", help="folder with offsets-*.json measured after the run")
    p.add_argument("--ref-ip",
                   help="IP of the reference laptop (default: lowest local IP in the offsets files)")
    p.add_argument("--window", nargs=2, type=float, metavar=("START", "END"),
                   help="analysis window in reference-clock seconds (time.time() values)")
    p.add_argument("--crash-time", type=float, help="crash time (reference clock) when no crash event exists")
    p.add_argument("--whole-log", action="store_true", help="analyze the whole log (M5/M6 labels imply this)")
    p.add_argument("--out", help="write the JSON result here")
    args = p.parse_args(argv)
    result = analyze(args.logdir, args.offsets_before, args.offsets_after, args.ref_ip,
                     tuple(args.window) if args.window else None, args.crash_time, args.whole_log)
    if args.out:
        Path(args.out).write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print_summary(result)
    return 0


if __name__ == "__main__":
    sys.exit(main())
