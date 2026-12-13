"""Compare two arms of a measurement, cell by cell (shared-memory plan §7.3 and §7.4).

Reads every run under `<root>/<scenario>/<arm>/` and prints one Markdown table per scenario and laptop:
the median and min-max range of each headline metric over the repeats, and a verdict. Runs from
different laptops are never mixed.

The rule for a verdict: the arms differ only if their min-max ranges do not overlap. Fewer than three
good runs in either arm give no verdict at all.

Runs that failed, did not converge, or lost a write of a live peer are listed first and left out of the
tables. The exit code is 1 if there were any, or if there was nothing to compare.

Examples:
    python tools/compare.py baseline grpc --scenario M4       # check the control first
    python tools/compare.py grpc shm --out comparison.md
"""
import argparse
import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MIN_RUNS = 3


def _slowest_detection(m: dict) -> float | None:
    times = [t for crash in m["failure_detection"].values() for t in crash["detected_after_s"].values()
             if t is not None]
    return max(times, default=None)


def _percent(value: float | None) -> float | None:
    return None if value is None else value * 100


def _writers(m: dict, field: str, combine) -> float | None:
    values = [w[field] for w in m["throughput"].values() if w[field] is not None]
    return combine(values) if values else None


# Label and how to read it from analysis.json's metrics. A metric that is missing, as in runs analyzed by
# an older version, is skipped for that run.
METRICS = [
    ("Delivery, same laptop, p50 (ms)", lambda m: m["delivery_latency"]["same_host"]["p50_ms"]),
    ("Delivery, same laptop, p99 (ms)", lambda m: m["delivery_latency"]["same_host"]["p99_ms"]),
    ("Delivery, other laptops, p50 (ms)", lambda m: m["delivery_latency"]["cross_host"]["p50_ms"]),
    ("Delivery, other laptops, p99 (ms)", lambda m: m["delivery_latency"]["cross_host"]["p99_ms"]),
    ("Stale reads (%)", lambda m: _percent(m["stale_reads"]["rate"])),
    ("Sender time per write (ms)", lambda m: m["sender_time"]["per_write_mean_ms"]),
    ("Writes achieved, all writers (per s)", lambda m: _writers(m, "achieved_writes_per_s", sum)),
    ("Largest writer lag (ms)", lambda m: _writers(m, "max_lag_ms", max)),
    ("CPU while writing, median peer (cores)", lambda m: m["cpu"]["busy_median"]),
    ("Sync traffic while writing (KB/s)", lambda m: m["sync_cost"]["busy"]["bytes_per_s"] / 1000),
    ("Readers overrun (count)", lambda m: m["ring"]["overruns"]),
    ("Concurrent overwrites (%)", lambda m: _percent(m["concurrent_overwrites"]["rate"])),
    ("Converged after the last write (s)", lambda m: m["convergence"]["seconds"]),
    ("Crash noticed by the slowest peer (s)", _slowest_detection),
    ("Writes lost in the crash", lambda m: m["undelivered_writes"]["lost_in_crash"]
     if m["failure_detection"] else None),
]


def problems(run: dict, analysis: dict | None) -> list[str]:
    """Return why a run cannot be used, or an empty list. Writes lost with a crashed peer are allowed."""
    found = list(run.get("errors", []))
    if not run.get("converged"):
        found.append("did not converge")
    if analysis is None:
        found.append("no analysis.json")
    else:
        lost = analysis["metrics"]["undelivered_writes"]
        if lost["count"] > lost["lost_in_crash"]:
            found.append(f"{lost['count'] - lost['lost_in_crash']} write(s) of live peers not delivered")
    return found


def load(root: Path, scenario: str, arm: str) -> tuple[dict, list[str], set[str]]:
    """Read one arm's runs of a scenario.

    Returns:
        The good runs as {(laptop, cell): [metrics, ...]}, the problems found as printable lines, and the
        commits the runs came from ("+" marks modified code).
    """
    good, bad, commits = defaultdict(list), [], set()
    for path in sorted((root / scenario / arm).glob("*/run.json")):
        run = json.loads(path.read_text(encoding="utf-8"))
        result = path.parent / "analysis.json"
        analysis = json.loads(result.read_text(encoding="utf-8")) if result.exists() else None
        env = run["environment"]
        commits.add(str(env["commit"])[:7] + ("+" if env["dirty"] else ""))
        found = problems(run, analysis)
        if found:
            bad.append(f"{scenario}/{arm}/{path.parent.name}: {'; '.join(found)}")
            continue
        if analysis["flags"]:
            flags = ", ".join(sorted({f["flag"] for f in analysis["flags"]}))
            print(f"note: {scenario}/{arm}/{path.parent.name} was flagged: {flags}")
        good[(env["host"], run.get("cell") or "-")].append(analysis["metrics"])
    return good, bad, commits


def values(runs: list[dict], read) -> list[float]:
    """Return one metric's value from every run that has it."""
    found = []
    for metrics in runs:
        try:
            value = read(metrics)
        except (KeyError, TypeError):  # not measured in this run
            continue
        if value is not None:
            found.append(value)
    return found


def number(value: float) -> str:
    """Format with about three significant digits."""
    return f"{value:.0f}" if abs(value) >= 100 else f"{value:.3g}"


def spread(found: list[float]) -> str:
    """Format as `median (min-max)`."""
    return f"{number(statistics.median(found))} ({number(min(found))}–{number(max(found))})"


def verdict(a: list[float], b: list[float], arm_b: str) -> str:
    """Say how arm_b differs from the other arm, by the rule that only separate ranges count."""
    if min(len(a), len(b)) < MIN_RUNS:
        return f"too few runs ({len(a)} and {len(b)})"
    if max(a) >= min(b) and max(b) >= min(a):
        return "no clear difference"
    before, after = statistics.median(a), statistics.median(b)
    low, high = sorted((before, after))
    factor = f" ({number(high / low)}×)" if low > 0 else ""
    return f"**{arm_b} {'lower' if after < before else 'higher'}{factor}**"


def main(argv: list[str] | None = None) -> int:
    """Print the comparison; returns 1 if a run had a problem or there was nothing to compare."""
    sys.stdout.reconfigure(encoding="utf-8")  # Windows consoles and pipes default to a code page
    p = argparse.ArgumentParser(description="Compare two arms of a mini2 measurement.")
    p.add_argument("arm_a", help="the reference arm, for example grpc")
    p.add_argument("arm_b", help="the arm to judge, for example shm")
    p.add_argument("--scenario", action="append", help="compare only these (repeatable; default: all)")
    p.add_argument("--root", default=str(ROOT / "docs" / "results" / "measure"))
    p.add_argument("--out", help="also write the tables to this file")
    args = p.parse_args(argv)
    root = Path(args.root)

    lines, bad = [], []
    for scenario in args.scenario or sorted(d.name for d in root.iterdir() if d.is_dir()):
        a, bad_a, commits_a = load(root, scenario, args.arm_a)
        b, bad_b, commits_b = load(root, scenario, args.arm_b)
        bad += bad_a + bad_b
        shared = [key for key in a if key in b]  # folder order, which is the order the cells were run in
        for host in sorted({host for host, _ in shared}):
            lines += [f"### {scenario} on {host}", "",
                      f"{args.arm_a}: {', '.join(sorted(commits_a))}; "
                      f"{args.arm_b}: {', '.join(sorted(commits_b))}. Median (min–max) over the repeats.", "",
                      f"| Cell | Metric | {args.arm_a} | {args.arm_b} | Verdict |", "|---|---|---|---|---|"]
            for _, cell in [key for key in shared if key[0] == host]:
                for label, read in METRICS:
                    in_a, in_b = values(a[(host, cell)], read), values(b[(host, cell)], read)
                    if in_a and in_b and any(in_a + in_b):  # skip metrics that are zero throughout
                        lines.append(f"| {cell} | {label} | {spread(in_a)} | {spread(in_b)} | "
                                     f"{verdict(in_a, in_b, args.arm_b)} |")
            lines.append("")
    for line in bad:
        print(f"PROBLEM, left out: {line}")
    if not lines:
        print(f"nothing to compare: no cell has good runs of both {args.arm_a} and {args.arm_b}")
    print("\n".join(lines))
    if args.out:
        Path(args.out).write_text("\n".join(lines) + "\n", encoding="utf-8")
    return 1 if bad or not lines else 0


if __name__ == "__main__":
    sys.exit(main())
