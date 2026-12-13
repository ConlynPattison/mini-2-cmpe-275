"""Tests for tools/compare.py and for running both transport arms (shared-memory plan §8, S3)."""
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools"))
import compare  # noqa: E402
import sweep  # noqa: E402


def metrics(p50: float | None, undelivered: int = 0, lost_in_crash: int = 0) -> dict:
    """Return just enough of analysis.json's metrics; the missing ones must be skipped, not fail."""
    return {"delivery_latency": {"same_host": {"p50_ms": p50, "p99_ms": None},
                                 "cross_host": {"p50_ms": None, "p99_ms": None}},
            "undelivered_writes": {"count": undelivered, "lost_in_crash": lost_in_crash},
            "failure_detection": {}}


def add_run(root: Path, arm: str, number: int, p50: float | None, *, scenario: str = "M4", cell: str = "c1",
            host: str = "laptop2", errors: list[str] = (), converged: bool = True, **lost) -> None:
    folder = root / scenario / arm / f"20261220-1200{number:02d}-{cell}-{host}-r{number}"
    folder.mkdir(parents=True)
    run = {"cell": cell, "errors": list(errors), "converged": converged,
           "environment": {"host": host, "commit": "abcdef1234", "dirty": False}}
    (folder / "run.json").write_text(json.dumps(run), encoding="utf-8")
    (folder / "analysis.json").write_text(json.dumps({"flags": [], "metrics": metrics(p50, **lost)}),
                                          encoding="utf-8")


def add_arm(root: Path, arm: str, values: list[float], **kwargs) -> None:
    for number, value in enumerate(values, 1):
        add_run(root, arm, number, value, **kwargs)


# --- the overlap rule -------------------------------------------------------------------------------

@pytest.mark.parametrize("a, b, expected", [
    ([4.0, 5.0, 6.0], [1.0, 2.0, 3.0], "**shm lower (2.5×)**"),
    ([1.0, 2.0, 3.0], [4.0, 5.0, 6.0], "**shm higher (2.5×)**"),
    ([1.0, 2.0, 3.0], [3.0, 4.0, 5.0], "no clear difference"),  # touching ranges overlap
    ([1.0, 2.0, 9.0], [3.0, 3.1, 3.2], "no clear difference"),  # one range inside the other
    ([0.0, 0.0, 0.0], [0.0, 0.0, 0.0], "no clear difference"),
    ([0.0, 0.0, 0.0], [1.0, 1.0, 1.0], "**shm higher**"),  # no factor from zero
    ([5.0, 5.0], [1.0, 1.0, 1.0], "too few runs (2 and 3)"),
])
def test_only_separate_ranges_count_as_a_difference(a, b, expected):
    assert compare.verdict(a, b, "shm") == expected


def test_table_has_medians_ranges_and_verdict(tmp_path, capsys):
    add_arm(tmp_path, "grpc", [0.50, 0.48, 0.55])
    add_arm(tmp_path, "shm", [0.20, 0.21, 0.19])
    out = tmp_path / "table.md"
    assert compare.main(["grpc", "shm", "--root", str(tmp_path), "--out", str(out)]) == 0
    row = ("| c1 | Delivery, same laptop, p50 (ms) | 0.5 (0.48–0.55) | 0.2 (0.19–0.21) | "
           "**shm lower (2.5×)** |")
    assert row in out.read_text(encoding="utf-8") and row in capsys.readouterr().out
    assert "p99" not in out.read_text(encoding="utf-8")  # not measured, so no row


def test_laptops_and_cells_are_never_mixed(tmp_path, capsys):
    for host, scale in (("mac", 10.0), ("laptop2", 1.0)):
        for cell in ("c1", "c2"):
            add_arm(tmp_path, "grpc", [5 * scale, 6 * scale, 7 * scale], host=host, cell=cell)
            add_arm(tmp_path, "shm", [1 * scale, 2 * scale, 3 * scale], host=host, cell=cell)
    add_arm(tmp_path, "grpc", [1.0, 1.0, 1.0], host="laptop3")  # only one arm: nothing to compare
    assert compare.main(["grpc", "shm", "--root", str(tmp_path)]) == 0
    out = capsys.readouterr().out
    assert out.count("### M4 on") == 2 and "laptop3" not in out
    assert out.count("60 (50–70)") == 2 and out.count("6 (5–7)") == 2


def test_bad_runs_are_reported_and_left_out(tmp_path, capsys):
    add_arm(tmp_path, "grpc", [5.0, 6.0, 7.0])
    add_arm(tmp_path, "shm", [1.0, 2.0, 3.0])
    add_run(tmp_path, "shm", 4, 99.0, errors=["peer 1 died"])
    add_run(tmp_path, "shm", 5, 99.0, converged=False)
    add_run(tmp_path, "shm", 6, 99.0, undelivered=3, lost_in_crash=1)
    add_run(tmp_path, "shm", 7, 2.5, undelivered=2, lost_in_crash=2)  # only a crashed peer's: allowed
    assert compare.main(["grpc", "shm", "--root", str(tmp_path)]) == 1
    out = capsys.readouterr().out
    assert out.count("PROBLEM") == 3 and "99" not in out
    assert "peer 1 died" in out and "did not converge" in out
    assert "2 write(s) of live peers not delivered" in out
    assert "2.25 (1–3)" in out


def test_nothing_to_compare_is_an_error(tmp_path, capsys):
    add_arm(tmp_path, "grpc", [1.0, 1.0, 1.0])
    assert compare.main(["grpc", "shm", "--root", str(tmp_path)]) == 1
    assert "nothing to compare" in capsys.readouterr().out


# --- running the arms --------------------------------------------------------------------------------

def test_m7_has_two_four_and_six_peers_that_all_write_and_read():
    cells = {c["name"]: c for c in sweep.SCENARIOS["M7"]["cells"]}
    assert {name: len(c["peers"]) for name, c in cells.items()} == {
        "p2-v64": 2, "p4-v64": 4, "p6-v64": 6, "p2-v65536": 2, "p4-v65536": 4, "p6-v65536": 6}
    for cell in cells.values():
        assert cell["wait_for"] == list(range(len(cell["peers"])))
        for args in cell["peers"]:
            assert "--workload" in args and "--read-rate" in args


def test_an_arm_named_after_a_transport_uses_it():
    assert sweep.transport_flags("shm") == ["--transport", "shm"]
    assert sweep.transport_flags("grpc") == ["--transport", "grpc"]
    assert sweep.transport_flags("baseline") == []
    with pytest.raises(SystemExit):
        sweep.main(["--scenario", "M4", "--arm", "x", "--transport", "shm"])


def test_sweep_runs_both_arms_and_compare_reads_them(tmp_path, monkeypatch, capsys):
    # Longer than SMOKE: analysis starts once the peers see each other, about a second into the run.
    args = ["--workload", "random", "--keys", "20", "--rate", "20", "--duration", "4", "--linger", "1"]
    monkeypatch.setitem(sweep.SCENARIOS, "SMOKE", {"where": "local", "cells": [
        {"name": "tiny", "peers": [args] * 2, "wait_for": [0, 1], "timeout": 60}]})
    assert sweep.main(["--scenario", "SMOKE", "--repeats", "1", "--transport", "grpc", "shm",
                       "--out", str(tmp_path)]) == 0
    folders = {}
    for arm in ("grpc", "shm"):
        [folders[arm]] = (tmp_path / "SMOKE" / arm).iterdir()
        run = json.loads((folders[arm] / "run.json").read_text(encoding="utf-8"))
        assert run["arm"] == arm
        assert all(p["args"][-2:] == ["--transport", arm] for p in run["peers"])
        found = json.loads((folders[arm] / "analysis.json").read_text(encoding="utf-8"))["metrics"]
        assert list(found["delivery_latency"]["by_via"]) == [arm]  # the window starts after attaching
    assert folders["grpc"].name <= folders["shm"].name  # in the order given
    assert compare.main(["grpc", "shm", "--root", str(tmp_path)]) == 0
    out = capsys.readouterr().out
    assert "Sender time per write" in out and "too few runs (1 and 1)" in out
