# Next steps after the baseline build

The baseline library and its measurement tooling are complete. `baseline-v1` was
validated on the Mac; the fixes from that check are
in `baseline-v2`. Adding the LAN helper makes **`baseline-v3`**, which every later step uses. The
steps below then validated the system on the LAN, collected the baseline dataset and summarized it.
Data collection ended on 2026-12-13; the table shows what was done and what was left out. The steps
are kept as a record of the procedure.

## Where things stand

| Item | State |
|---|---|
| Library, peer app, tools (Phases 0–5) | Done, reviewed, tests pass on Windows |
| Measurement tooling (Phase 6 build) | Done, reviewed, tagged `baseline-v1` |
| Fixes from the Mac check (D13-D15) | Done on the Mac, tagged `baseline-v2` |
| LAN helper `tools/lanrun.py` (D16) | Done, tagged `baseline-v3` |
| Test suite on macOS | Done 2026-12-12: 139 passed, 11 of 11 runs |
| Mac port-reuse check | Done 2026-12-12: two peers could share a port; fixed (D13) |
| LAN validation sessions T1–T8 | T1–T7 pass (2026-12-13); **T8 not run** |
| Baseline dataset (scenarios M1–M6) | Collected 2026-12-13, except **M6b and the logging-cost check, not run** |
| `docs/results/measure/SUMMARY.md` | Written 2026-12-13 |
| Shared-memory variation | Results and report on `variation/shared-memory` |
| Digest-first sync (Variation 1) | Results and summary on `var-1-digest-sync` |

Key documents:
- `.claude/plan/IMPLEMENTATION_PLAN.md`: spec for Phases 0–5 (§9 is the deviations log).
- `.claude/plan/MEASUREMENT_PLAN.md`: spec for Phase 6 (scenarios, metric definitions).
- `.claude/execution/deviations.md`: every deviation and interpretation, with evidence, plus open items.
- `docs/lan-runbook.md`: step-by-step T1–T8.
- `docs/measurement-runbook.md`: step-by-step M1–M6.

---

## Step 0: Publish the code (owner: repo owner, ~1 min)

**What it means.** The other laptops get the code and the `baseline-v3` tag from GitHub, so both have
to be pushed first.

```bash
git push origin main
git push origin baseline-v3
```

**Done when** `git ls-remote --tags origin` lists `baseline-v3`.

---

## Step 1: Run the test suite on the Mac (owner: laptop 1, ~15 min)

**What it means.** Every test so far ran on Windows only. The library must run unchanged on macOS
(plan §8), and the Mac has platform differences we have not exercised yet (gRPC wheels, port reuse,
process signals). This step confirms the code works there before anyone relies on it on the LAN.

**Needs.** macOS 11 or later (the pinned gRPC wheels require it) and Python 3.13.

```bash
git clone https://github.com/ConlynPattison/mini-2-cmpe-275.git   # or git pull in an existing clone
cd mini-2-cmpe-275
git checkout baseline-v3
python3.13 -m venv .venv && source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pytest -q
```

Also do the **port-reuse check** from the LAN runbook checklist: start
`python peer.py --port 50059 --host 127.0.0.1 --no-repl --log-dir logs/portcheck` in two
terminals. The second should fail with `Failed to bind`. If it prints `READY`, two peers can
silently share a port on the Mac; report it (fix: the gRPC server option `grpc.so_reuseport = 0`,
which needs approval).

**Result (2026-12-12).** The tests pass. The port check found that the second peer does print `READY`.
That is fixed (D13), so the second peer now fails with `Failed to bind`. Every laptop runs the suite again
from `baseline-v3` before Step 2. Details: `.claude/execution/deviations.md`, D13-D15 and section 3.

**Done when** `pytest` reports all tests passed (160 at `baseline-v3`) and the port-reuse result is
known. **If tests fail:** do not work around them. Send the failing test names and output back for
a fix; a fix means a new commit and a new tag, and every later step uses that tag.

---

## Step 2: LAN validation sessions T1–T8 (owner: whole team, ~2–3 hours)

**What it means.** Prove the baseline behaves correctly across three real laptops on the offline
wired LAN before measuring it. Each session is a pass/fail check of one behavior:

| Session | Checks |
|---|---|
| T1 | Every laptop reaches every other; round-trip times recorded |
| T2 | Clock offsets between laptops recorded |
| T3 | Six peers writing for 30 s all converge |
| T4 | Six peers × 1,000 counter increments: every peer reads 6,000 |
| T5 | A peer that drops every push still converges (via sync) |
| T6 | A crashed peer is marked gone; a restarted peer catches up |
| T7 | A graceful leave mid-workload loses none of its writes |
| T8 | A 30 s partition heals and converges; overwritten keys counted |

**Needs.** All three laptops on `baseline-v3` with tests passing, fixed IPs, Wi-Fi off, sleep
disabled, firewall rules, and `hosts.txt` / `hosts1.txt` (all in the runbook checklist).

**How.** Follow `docs/lan-runbook.md`. `tools/lanrun.py` runs T1–T7 and writes their results files; run T8 by
hand. For T8, copy `docs/results/TEMPLATE.md` to
`docs/results/<YYYY-MM-DD>-T<n>.md`, fill it in, and save every laptop's logs under
`docs/results/<YYYY-MM-DD>-T<n>/`.

**Done when** T1–T8 are recorded in `docs/results/`, each marked pass or fail. A failure is a
finding, not something to retry until it passes: record it and send it back. Failures that need code
changes are fixed (new tag) before Step 3; others are written up for the discovery phase.

---

## Step 3: Collect the baseline dataset M1–M6 (owner: whole team, ~4 hours)

**What it means.** Produce the numbers every variation will be compared against: fixed scenarios,
each repeated, with every run stored. A variation later reruns these exact scenarios on its own
code, so the only difference between the two datasets is the mechanism the variation changes.
**Parameters must not change** once collection starts.

| Scenario | Where | Feeds |
|---|---|---|
| M1 steady state | LAN | V1 busy/quiet sync cost, cross-laptop delivery, stale reads, CPU |
| M2 map size vs sync cost | one laptop | V1 core measurement |
| M3 / M3L contention | LAN / one laptop | concurrent overwrites, clock-order inversions |
| M4 on-host transport sweep | Mac and one Windows laptop | V2 core measurement |
| M5 discovery and join | LAN | V3 baseline, join under writes |
| M6 crash and partition | LAN | failure detection, partition heal, overwritten keys |

**Needs.** Step 2 passed; every laptop on the same tag (`baseline-v3` unless a fix produced a later
one); `hosts-probe.txt` for clock measurements; the one-time logging-cost check on the M4 laptops.

**How.** Follow `docs/measurement-runbook.md`.
- Single-laptop scenarios are scripted: `python tools/sweep.py --scenario M2|M3L|M4 --repeats 3`.
- `python tools/lanrun.py run --scenario M1 M3 M5a M5b M6a` runs every LAN scenario except M6b.
- M6b is run by hand: measure clocks before and after each run with `netcheck.py`,
  collect logs, then `python tools/sweep.py --record ...` on laptop 1 to produce each run's
  `run.json`, `analysis.json` and `logs.zip`.

**Done when** every scenario and cell has its repeats under `docs/results/measure/` (3 each; 5 for
M5a), each with `analysis.json`, and the results are committed. Report the total size of
`docs/results/measure/` after the first pass (one M4 sweep repeat was about 8 MB on Windows), so we
can decide whether committing raw logs stays practical.

---

## Step 4: Write the baseline summary (owner: Claude Code, ~1 hour)

**What it means.** Turn the stored runs into the baseline column each variation will be compared
against.

**How.** Claude Code reads every `analysis.json` and writes `docs/results/measure/SUMMARY.md`: for
each scenario and cell, the median and min–max range across repeats of each headline metric
(percentiles are never pooled across runs), the logging-cost results, and every analysis flag
raised (clock steps, offset inconsistencies, approximate crash times).

**Done when** `SUMMARY.md` is committed and reviewed. The baseline is then complete, and variation
work (digest-first sync, shared-memory transport, multicast DNS discovery) can start from the same
tag, rerunning the same scenarios.

---

## Open items carried forward

From `.claude/execution/deviations.md` §4:
- **Windows: calls to a crashed peer** wait out full timeouts until it is marked gone (up to 5 s),
  briefly delaying sync rounds and pushes. Known and unchanged; M6 data will show its size.
- **A newcomer briefly treats dead peers as alive** (finding F6), until `fail_timeout` passes.
  Known; M5b and M6 data will show its effect.
- **Cross-laptop clock correction** is tested only with synthetic logs; the first real LAN runs
  (Step 3, M1 onward) are its first real-world use. Check each LAN run's `analysis.json` for
  `offset_inconsistent` or `clock_step` flags.
