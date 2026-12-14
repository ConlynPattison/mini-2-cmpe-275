# CLAUDE.md — Mini 2 (peer-to-peer replicated key-value memory)

## What this repo is
A Python library (`mini2`) in which every process holds a full copy of one shared key-value map.
Writes apply locally, are pushed to all live peers, and are repaired by periodic full-state sync.
Conflicts resolve by last-writer-wins on `(Lamport ts, replica id)`. Membership is a gossip
heartbeat table with a seed list. There is no leader. Consistency is eventual.

**This branch is `variation/shared-memory`. Its spec is `.claude/plan/SHM_VARIATION_PLAN.md`**: pushes between
peers on the same laptop go through a shared-memory ring instead of gRPC; nothing else changes. Reread it from
disk before every phase. This branch is never merged into `main`; fixes on `main` are ported here by hand (its §9).

The baseline it builds on is specified by `.claude/plan/IMPLEMENTATION_PLAN.md` (Phases 0–5) and
`.claude/plan/MEASUREMENT_PLAN.md` (Phase 6); both still apply to everything the variation does not change.
Build only this variation, which includes the UDP doorbell, and the spreadsheet demo (`sheet.py`), specified by
`.claude/plan/SPREADSHEET_DEMO_DESIGN.md`. Not the pure-UDP arm, no other variation. The demo must not change `mini2/`
or `peer.py`: the results belong to the code tagged `shm-v1`.

`.claude/plan/Mini 2 Baseline Design.md` is the design doc behind the plan (the *why*). Do not consult
or cite it unless something in the plan is truly unclear; where they differ, the plan wins.

## How we work
- One phase at a time. At the end of a phase, stop and report:
  - files changed;
  - tests added;
  - the `pytest` summary;
  - deviations;
  - open questions.
  Wait for the reviewer before starting the next phase.
- Follow the plan exactly. If it is wrong or unclear, ask. Log any unavoidable deviation in the
  variation plan's §11.
- Keep it simple:
  - use only the classes the plan names;
  - no base classes, factories, registries, config objects, or asyncio;
  - no features the plan does not list.
- Tests ship with the code. Never skip or weaken a test to make it pass. Wait with `wait_until`, not `sleep`.
- Never make an RPC while holding a lock.
- Document code by the `python-documentation` skill (`.claude/skills/python-documentation/SKILL.md`).
- Code must run on macOS and Windows:
  - use `pathlib` and `sys.executable`;
  - no `shell=True`;
  - pass `encoding="utf-8"` when opening text files.
- Leave changes uncommitted unless asked.
- Update this file at the end of each phase.

## Current status
### Shared-memory variation
S0 (platform check) — done: `tools/shm_check.py` passes on Windows and the Mac.
S1 (the ring) — done and reviewed: `mini2/ring.py`, `tests/test_ring.py`; 179 tests pass on Windows (about
6 min).
S2 (into the node) — done and reviewed: `transport="shm"` in `mini2/node.py`, `--transport` in `peer.py`,
`tests/test_shm_replication.py`; 207 tests pass on Windows (about 6 min).
S3 (measurement tools) — done and reviewed: `--transport` in `tools/sweep.py` and `tools/lanrun.py`, scenario
M7, transport metrics in `tools/analyze.py`, `tools/compare.py`, `docs/shm-runbook.md`, `tests/test_compare.py`; 225
tests pass on Windows (about 8 min) and the Mac (about 3 min). Tagged `shm-v1` (`97144e8`): collect data from that tag.
S4 (collect and report) — collected 2026-12-13 from `shm-v1`, 156 good runs; waiting for review. Both laptops ran a
reduced set: six M4 cells, all of M7, no M3L (plan §7.2, §11). Report: `docs/results/measure/SHM-REPORT.md`; tables:
`shm-control.md` and `shm-comparison.md` beside it.
Evidence: `.claude/execution/shm-notes.md`.

### Spreadsheet demo
Built 2026-12-13; waiting for review. `sheet.py`, `tests/test_sheet.py`, `docs/demo-runbook.md`; 241 tests pass on the
Mac (about 3 min).
Not yet run on Windows, across laptops, or with a cable pulled (design §9, step 3).

### Baseline (at `baseline-v3`, where this branch starts)
Phase 0 (scaffold) — done and reviewed.
Phase 1 (store) — done and reviewed. `mini2/store.py`, `tests/test_store.py`,
`tests/test_store_properties.py`; 72 tests pass.
Phase 2 (membership + node skeleton) — done and reviewed. `mini2/membership.py`, `mini2/oplog.py`,
`mini2/node.py` skeleton, `tests/helpers.py`, `tests/test_membership.py`, `tests/test_membership_live.py`.
Phase 3 (replication) — done and reviewed. `mini2/node.py` now has the data API, sender and sync
threads, Push/Sync handlers and `leave`; `tests/test_replication.py`; 107 tests pass (about 14 s).
Phase 4 (peer app, tools, e2e) — done and reviewed (launch.py Ctrl-C checked by hand). `peer.py`, `tools/launch.py`,
`tools/status.py`, `README.md`, `tests/test_e2e.py`; 112 tests pass (about 27 s).
Phase 5 (LAN validation) — tools and docs done and reviewed: `tools/netcheck.py`,
`docs/lan-runbook.md`, `docs/results/TEMPLATE.md`; 113 tests pass (about 30 s). Sessions T1–T8 are
run by the team on the three laptops; results go in `docs/results/` and come back for analysis.
Phase 6 (measurement) — build done and reviewed; tagged `baseline-v1`: op-log byte fields and `stats` events, new
`peer.py` flags and REPL `mark`/`crash`, `tools/analyze.py`, `tools/sweep.py`,
`docs/measurement-runbook.md`, `docs/results/measure/README.md`, `tests/test_measure.py`,
`tests/test_analyze.py`; 139 tests pass (about 42 s). Deviations D8–D12 approved. Collection
starts after T1–T8 pass, from the commit tagged `baseline-v3`.
macOS validation — done 2026-12-12 (Intel Mac, macOS 14.8.9): 139 tests pass (11 of 11 runs, about 40 s),
T3–T7 rehearsed on loopback, M4 dry run 15/15. Fixes D13–D15 approved and applied (port reuse, clock-step
false alarms, `dirty` flag); 142 tests pass on the Mac. Tagged `baseline-v2`. Details in
`.claude/execution/deviations.md` (D13–D15, F7–F11).
LAN helper (D16) — built 2026-12-12: `tools/lanrun.py`, `tests/test_lanrun.py`, design in
`.claude/plan/LAN_HELPER_DESIGN.md`; 160 tests pass on the Mac (about 2 min). Before the LAN sessions: run the
suite on Windows, then tag `baseline-v3`.

Baseline deviations and interpretations, with evidence, are in `.claude/execution/deviations.md`. Record this
variation's in `.claude/execution/shm-notes.md` (and log its deviations in the variation plan's §11).

## Commands
- Create venv (macOS): `python3.13 -m venv .venv && source .venv/bin/activate`
- Create venv (Windows): `py -3.13 -m venv .venv` then `.venv\Scripts\activate`
  (PowerShell may need `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once to run `activate`;
  or skip activation and call `.venv\Scripts\python.exe` directly.)
- Install: `python -m pip install -r requirements.txt`
- Regenerate gRPC code after editing the proto: `python tools/gen_proto.py`
- Run tests: `python -m pytest -q`
- One peer with a REPL: `python peer.py --port 50051` (`help` lists commands)
- Several local peers: `python tools/launch.py --count 4 [-- <peer.py args>]`
- Convergence check: `python tools/status.py ADDR... [--wait 10]` or `--hosts hosts.txt`
- Local measurement sweep: `python tools/sweep.py --scenario M2|M3L|M4 [--repeats 3] [--cell NAME]`
- LAN helper, every laptop: `python tools/lanrun.py agent --laptop N --allow <laptop 1 IP>`; then on laptop 1:
  `python tools/lanrun.py run --check`, `... run --session T1 ... T7`, `... run --scenario M1 M3 M5a M5b M6a`
- Analyze one run's logs: `python tools/analyze.py <logs dir or logs.zip> [--offsets-before D --offsets-after D --ref-ip IP]`
- Push through shared memory on one laptop: `python peer.py --transport shm ...` (default `grpc`)
- Both transports in turn: `python tools/sweep.py --scenario M3L|M4|M7 --transport grpc shm`, and
  `python tools/lanrun.py run --scenario M1 M6a --transport grpc shm`; then `python tools/compare.py grpc shm`
- Spreadsheet demo, once per terminal window: `python sheet.py` (with `hosts.txt`) or `python sheet.py --local`
- Shared-memory platform check, once per OS: `python tools/shm_check.py`

## Layout
See `.claude/plan/IMPLEMENTATION_PLAN.md` §4, plus `.claude/plan/SHM_VARIATION_PLAN.md` §5 for this branch
and `.claude/plan/SPREADSHEET_DEMO_DESIGN.md` §9 for the demo. Do not add modules without asking.
The plan and design doc live in `.claude/plan/`, not at the repo root as §4 shows (reviewer decision).
Claude Code working material (plan, skills, and the `design/`, `docs/`, `execution/` folders) lives under `.claude/`.

## Gotchas
- Keep `replica.proto` inside `mini2/` and compile with `-I.`, so the generated code imports `from mini2 import replica_pb2`.
- Pin `grpcio` and `grpcio-tools` to the same version. The generated `replica_pb2_grpc.py` records
  `GRPC_GENERATED_VERSION` and warns or fails if the installed `grpcio` is older.
- Pinned: grpcio/grpcio-tools 1.86.0, protobuf 7.37.0, pytest 9.2.0, hypothesis 6.173.2.
  The cp313 macOS wheels are `macosx_11_0_universal2`, so the Intel Mac needs macOS 11 or later.
- On the Windows dev laptop, Python 3.13 is installed via Chocolatey (`choco install python313`, admin
  shell) at `C:\Python313`, matching the other versions; winget installs are blocked by org policy.
- Values are encoded exactly as the plan says (`json.dumps(..., sort_keys=True, separators=(",", ":"))`,
  default `ensure_ascii=True`), so non-ASCII text is `\uXXXX`-escaped and counts 6 bytes per character
  toward the 64 KB limit.
- Hypothesis merge tests derive each value from its version `(key, ts, replica)`: one version is one
  write. Random values per version would break commutativity by construction, not by a bug.
- Always run tests as `python -m pytest` (not bare `pytest`) so the repo root is on `sys.path`.
- Windows does not refuse a connection to a closed localhost port promptly: the RPC runs to its
  deadline. Any first call to a dead peer costs its full timeout. Keep RPC timeouts on the heartbeat
  path at or below the heartbeat interval (deviation D5).
- The server sets `grpc.so_reuseport = 0` (D13); without it macOS lets two peers bind the same port.
- gRPC reconnect backoff defaults to growing up to 120 s; channels cap it at 5 s (deviation D6).
- Make every outgoing RPC through `Node._call` (returns None on failure). `stop()` closes channels
  before joining threads so in-flight calls are cancelled instead of outliving the join (D7).
- Live tests bind to `127.0.0.1` (via `tests/helpers.py`) to avoid firewall prompts. To check a
  live test for flakiness, run it 10 times in a loop; a single pass proves little.
- Measurement: once collection starts, scenario parameters (`tools/sweep.py` SCENARIOS and the
  measurement runbook) are frozen; variations must reuse them unchanged. Op-log event and field names
  are parsed by `tools/analyze.py`; add fields, never rename them.
- `push_send.ms` must not be compared between transports; use `sender_time` (per write) and delivery latency.
- Compare arms only with `tools/compare.py`: ranges must not overlap, at least 3 runs each, laptops kept apart.
- `os.times()` CPU on Windows advances in ~15.6 ms ticks; CPU rates need intervals of a second or more.
- LAN scenarios except M6b must be run with `tools/lanrun.py` in every arm; do not mix in hand-started runs (D16).
- Ring header words: only through `memoryview.cast("Q")`, only by the ring's owner, in the order plan §6.1 gives.
  `RingReader.read()` must re-check `reserved` after copying. Never reorder or "simplify" these.
- Testing the ring path: use a very long `sync_interval`, or sync repairs a lost push before the test can see it.
  The sender merges waiting writes into one batch, which can be too large for a tiny test ring and go over gRPC.
- With the REPL on, `peer.py` runs the workload in a thread (D8), so `mark`/`crash` work mid-workload.
