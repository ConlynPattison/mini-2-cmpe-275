# Mini 2 — Measurement Plan (Phase 6)

**Status: revised after review. The reviewer confirms before work starts.**
Once approved, this file is the spec for Phase 6 the same way `IMPLEMENTATION_PLAN.md` was for
Phases 0–5; that plan's §8 working rules apply unchanged.

**When it starts:** after LAN sessions T1–T8 (`docs/lan-runbook.md`) have passed and been recorded.
A baseline that fails validation is not worth measuring.

---

## 1. Goal

Produce a **baseline dataset**: fixed scenarios, run the same way several times, on the baseline
code, with every number the planned variations will be judged on. Each variation later runs the
**same scenarios with the same parameters and the same measurement code**, so the comparison
isolates the one mechanism the variation changes.

The phase has two parts:
1. **Build** (Claude Code): small observational additions to the library and `peer.py`, an analysis
   tool, a local scenario runner, a measurement runbook, tests.
2. **Collect** (team, with Claude Code analyzing): run the scenario catalogue (§7), store raw logs
   and analysis output under `docs/results/measure/`, and tag the code commit used.

## 2. What the variations need (source: design doc, "Three variations" and "Discovery")

| Consumer | Metrics the baseline must supply |
|---|---|
| V1 digest-first sync | bytes, entries and ms per sync round; CPU per second; split busy vs quiet; as map size grows; convergence time |
| V2 shared-memory transport | same-host delivery latency and stale-read window by value/batch size and write rate; achieved throughput; CPU per process |
| V3 multicast DNS discovery | time from process start to first peer found; time to join |
| Discovery phase | stale-read window, concurrent-overwrite rate (the design doc's 'lost-update rate') vs write rate, Lamport-vs-wall-clock inversions, crash detection time, writes lost in a crash, partition heal time and overwritten keys, metadata growth |

## 3. Fixed decisions

| Topic | Decision |
|---|---|
| Replication behavior | **Unchanged.** No change to merge rules, timings, timeouts, thread roles, or the wire protocol (`replica.proto` stays as is). The one baseline change this phase relies on, removing gRPC's message-size limits, is already in the baseline and logged in `IMPLEMENTATION_PLAN.md` §9. A full-state sync or join is still one message, so its size grows with the map (about 150 bytes per entry with 100-byte values, so about 7.5 MB at 50,000 keys). |
| Dependencies | None added. CPU from `os.times()`; sizes from protobuf `ByteSize()`; everything else is the standard library. |
| Where data comes from | The op logs (extended, §5.1) plus `netcheck.py` offset files. All metrics are computed **offline** by `tools/analyze.py`; peers never compute metrics. |
| Additions are opt-in | New `peer.py` flags default to today's behavior. The only always-on changes are extra fields on existing log events (existing field names and meanings unchanged). |
| Clock correction | Same-host times use `t_mono`; cross-host times use `t_wall` converted to the reference laptop's clock.<br>**Offset source:** the reference laptop's own `offsets-<hostname>.json` (it measures every other host). The other laptops' files are a consistency check only: A's offset to B should be about minus B's offset to A. Flag a disagreement larger than the error bound.<br>Offsets are measured before and after each LAN run and interpolated linearly in time.<br>**Error bound** for a cross-host comparison: half the minimum round-trip time for that host pair plus `\|offset_after − offset_before\|`. For same-host comparisons it is the reported resolution of the monotonic clock.<br>**Clock-step check:** for each process, `t_wall − t_mono` must change smoothly. A jump larger than 50 ms between consecutive lines is flagged as a clock step, and cross-host metrics for that process are reported as unreliable. |
| Reproducibility | Every workload takes a `--seed`; every run writes a `run.json` with commit, parameters, host, OS, Python version and CPU count.<br>`run.json` also records `time.get_clock_info("monotonic")` and `time.get_clock_info("time")` (implementation, resolution, adjustable) and the installed `grpcio` and `protobuf` versions.<br>The library's own random choices are not seeded by `--seed`: sync targets, gossip targets and push drops. Reruns are statistically comparable, not identical; repeats cover this. |
| Same code for every arm | Variations are built on top of the commit tagged `baseline-v1` (made at the end of the build part), so their measurement code is identical. |
| Default analysis window | Unless `--window` is given, metrics cover the interval from the first moment every peer in the run lists all the others as `alive`, to the end of the linger: the latest `workload` `linger_end` event across the run's replicas. If there is none, the latest `workload` `end` event; if there are no `workload` events, the last line before any `leave` event. Exception: M5 and M6 measure startup and failures, so they use the whole log. The window used is written to `analysis.json`. |
| Summary statistics | Percentiles are computed within each run. Across repeats, report the median and the min–max range of each per-run value. Samples are never pooled across runs. |
| Workload pacing | Workloads follow a fixed schedule (operation *i* is due at `start + i / rate`). A writer that falls behind issues late operations immediately and skips none. How far behind it fell is logged (see the `workload` event in §5.1). |

## 4. Out of scope

Variations themselves; the spreadsheet app and its corner cases (rows, cells, formulas, fractional
positions); replica-id reuse and out-of-order delivery injection (both need replication changes);
memory profiling (no portable stdlib measure; map size in bytes is logged instead); live dashboards;
any change listed as out of scope in `IMPLEMENTATION_PLAN.md` §3.

## 5. Changes to existing files

### 5.1 Op log additions (`mini2/node.py`, `mini2/store.py`, `peer.py`)

Existing events gain fields (append only; plan §6.3 names unchanged):

| ev | added fields | meaning |
|---|---|---|
| `push_send` | `bytes` | `EntryBatch.ByteSize()` of the batch (0 when dropped) |
| `sync` | `sent_bytes`, `received_bytes` | `ByteSize()` of the request and the reply (reply 0 on failure) |
| `join` | `bytes` | `Snapshot.ByteSize()` (0 on failure) |
| `start` | `label` | the run label (`null` if none) |

New events (append only; existing events unchanged):

| ev | fields | written by |
|---|---|---|
| `stats` | `cpu_user`, `cpu_sys` (cumulative process seconds from `os.times()`), `entries`, `tombstones`, `value_bytes` (sum of stored value lengths), `clock`, `outbox` (queued pushes), `alive`, `gone`, `left` | a new `stats` thread in `Node`, every `stats_interval` seconds (0 = disabled, the library default) |
| `crash` | none | `peer.py` REPL `crash`, immediately before `os._exit(1)` |
| `mark` | `text` | `peer.py` REPL `mark <text>` |
| `workload` | `stage` (`"start"`, `"end"` or `"linger_end"`), `kind`, `requested_rate`, `burst`, `n` (writes issued, at end), `max_lag_ms` (at end) | `peer.py` workload runner; `linger_end` is written when the linger ends, right before `LINGER_DONE` is printed, or immediately after the `end` stage when `--linger` is 0 |

`crash` and `mark` give analysis exact crash and partition times; operators no longer rely on the
last log line or on their own notes.

`Node.__init__` gains `stats_interval: float = 0.0` and `run_label: str | None = None`.
`Store` gains `value_bytes() -> int` (sum of `len(value)` over live entries, under the lock).
The stats thread follows the existing rules: checks the stop event, no RPCs, no lock held while
logging.

### 5.2 `peer.py` flags

| Flag | Default | Behavior |
|---|---|---|
| `--seed N` | none (unseeded) | Seeds the workload and reader RNG (`random.Random(N)`). |
| `--value-size B` | none (random int, as today) | `random`/`fill` workloads write a JSON string whose **encoded** length is exactly B bytes (B ≥ 3, ≤ 65,536). |
| `--burst K` | 1 | Each scheduled operation writes K puts back to back (distinct keys), so one push batch carries about K entries. `--rate` counts bursts per second. |
| `--delete-frac F` | 0.0 | In the `random` workload, fraction F of writes are deletes (for tombstone growth). |
| `--workload fill` | — | New choice: put each key `k/0` … `k/<keys-1>` exactly once, in order, at `--rate` × `--burst`. Builds a map of known size. |
| `--read-rate R` | 0 | A reader thread does `get` on random keys at R/s for `--duration` seconds (or for the workload's run time), plus any `--linger`. Works with or without `--workload`. |
| `--linger S` | 0 | After `WORKLOAD_DONE`, keep serving S seconds (reads continue if `--read-rate`), then print `LINGER_DONE` and continue as today (exit, REPL or serve). Captures quiet-period syncs. |
| `--stats-interval S` | 1.0 | Passed to `Node`; 0 disables. |
| `--run-label TEXT` | none | Passed to `Node`; appears in the `start` event. |

**Pacing:** `--rate` follows the fixed-schedule rule in §3: operation *i* is due at
`start + i / rate`; a writer that falls behind issues late operations immediately and skips none,
and its lag is recorded in the `workload` event.

`WORKLOAD_DONE <n>` counts writes issued (puts + deletes) and keeps its current format. The lag goes
in the `workload` event, not stdout. Existing behavior and tests are unchanged when the new flags
are absent.

**REPL additions:**
- `mark <text>` writes a `mark` event and prints `OK`.
- `crash` now writes a `crash` event before exiting. It is otherwise unchanged.

## 6. New files

```
tools/analyze.py                  # logs (+ offsets) -> metrics JSON + printed summary
tools/sweep.py                    # run local (single-laptop) scenarios with repeats
docs/measurement-runbook.md       # how to run every scenario, LAN and local (§6.4)
docs/results/measure/README.md    # results layout and naming
tests/test_measure.py             # instrumentation fields, new peer.py flags, sweep smoke test
tests/test_analyze.py             # every metric on small synthetic logs with known answers
```

### 6.1 `tools/analyze.py`

```
python tools/analyze.py LOGDIR [--offsets-before DIR] [--offsets-after DIR] [--ref-ip IP]
                               [--window START END] [--crash-time T] [--out analysis.json]
```

- **Window:** the default analysis window rule in §3 applies unless `--window` is given. The window
  ends at the latest `workload` `linger_end` across the run's replicas; if there is none, at the
  latest `workload` `end`; if there are no `workload` events, at the last line before any `leave`
  event.
- **Crash time** comes from the `crash` event if present, else `--crash-time`, else the replica's
  last log line (flagged as approximate).
- **Partition start and end** come from `mark` events whose text is `unplug` and `replug`.

Reads every `*.jsonl` under LOGDIR. Host of a replica = IP of the `address` in its `start` event.
Offsets: `--offsets-*` point at folders holding the `offsets-<hostname>.json` files from each laptop;
the tool converts every `t_wall` to the reference host's clock (`--ref-ip`, default laptop 1),
interpolating between the before and after measurements (offset source and error bounds as in §3).
Without offsets, cross-host metrics are reported as uncorrected and flagged.

Metrics (definitions are normative; tests in `test_analyze.py` pin them):

| Metric | Definition |
|---|---|
| Delivery latency | For each write (key, ts, writer) and each other replica: time of that replica's first `apply` of the same version minus the write's time. Split by same-host / cross-host and by `source` (push / sync / join). Report count, p50, p95, p99, max; share delivered by sync. Writes that a replica never applied because it first received a higher version are counted as **delivered by supersession** and reported next to the latency figures (count and share). They are not latency samples. |
| Undelivered writes | Writes with no `apply` on some live replica by the end of the log and not superseded there by a higher version. Must be 0 after convergence; > 0 only for crashed writers. |
| Convergence time | Last write time (any replica) to the last `apply` anywhere after it. |
| Stale read | A `get` at time t on replica R that returned version v (or nothing) while a higher version of that key had been written somewhere before t. Report stale-read rate; staleness age = t minus the write time of the oldest missed version (p50/p95/max). |
| Concurrent overwrite | A write superseded (next higher version of the same key) by a write from another replica that had not applied it before writing. Report count and rate per write, by scenario rate. Uses only the superseding replica's own log ("had it applied v1 before writing v2?"), so it needs no clock correction. M3L, run on one laptop, is the reference measurement; M3 on the LAN is a cross-check. |
| Lamport/wall inversion | For each key, take its writes in corrected wall-time order and compare neighboring pairs only. A pair is an inversion when version order disagrees with wall-time order by more than the error bound (§3). Only writes where neither writer had seen the other's write can invert; report the count and that share of concurrent overwrites. |
| Sync cost | Per `sync` line: `sent_bytes + received_bytes`, entries, ms. Aggregated per second and per round, busy (inside the write window) vs quiet (after the last write). |
| Push cost | Per `push_send`: bytes, entries, ms, ok/dropped counts. |
| CPU | From `stats` deltas: CPU seconds per wall second per process, busy vs quiet. |
| Map growth | `entries`, `tombstones`, `value_bytes` over time from `stats`. |
| Throughput | Achieved writes/s per writer versus requested, plus `max_lag_ms` from the `workload` event. |
| Failure detection | For a crashed replica (crash time from the source above): per surviving peer, first `member … gone` minus crash time. False suspicion: `gone` for a replica that later turns `alive` again. For M6b, heal time is measured from the `replug` mark. |
| Discovery | Per replica: first successful `join` minus `start`; first `member … alive` minus `start`. |
| Clock health | Per process, the clock-step check result. Per host pair, the offset used, its error bound, and the consistency-check result. |

Output: one JSON document (all metrics, plus the inputs and window used) and a short human summary
on stdout. `analysis.json` also records:
- the window used and how it was chosen (default or `--window`);
- the error bounds used;
- every flag raised (clock step, approximate crash time, offset inconsistency, uncorrected
  cross-host metrics).

### 6.2 `tools/sweep.py`

```
python tools/sweep.py --scenario M2|M3L|M4 [--arm baseline] [--repeats 3] [--out docs/results/measure]
```

Runs single-laptop scenarios end to end: for each cell and repeat it starts the peers (like
`launch.py`, 127.0.0.1, fixed free ports, `--seed` = repeat number × 100 + peer index), waits for
`WORKLOAD_DONE`/`LINGER_DONE`, checks convergence with `status.py --wait 15`, stops the peers
(graceful leave), writes `run.json` (including the clock-info and version fields from §3), runs
`analyze.py`, and moves on. Scenario parameters live in one table at the top of the script,
mirroring §7. A failed cell is recorded and the sweep continues.

### 6.3 Results layout

```
docs/results/measure/<scenario>/<arm>/<YYYYMMDD-HHMM>-r<k>/
    run.json          # commit, arm, scenario, cell parameters, repeat, host, OS, Python, CPU count,
                      # clock info, grpcio and protobuf versions
    logs.zip          # raw op logs, compressed: one archive per run
    offsets/before/   # LAN runs only
    offsets/after/
    analysis.json     # analyze.py output
```

### 6.4 `docs/measurement-runbook.md`

Step-by-step instructions for every scenario in §7, LAN and local. It must include:
- the `mark` procedure for M6b and the `crash` procedure for M6a;
- `netcheck.py` before and after every LAN run;
- a one-time **logging cost check** on each laptop used for M4, recorded in the results:
  `python -m timeit -s "from mini2.oplog import OpLog; l = OpLog('bench.jsonl', 'x')" "l.write('put', key='k/1', ts=1, writer='x', bytes=100)"`
  (then delete `bench.jsonl`).

## 7. Scenario catalogue

Parameters are fixed; variations reuse them exactly. Default timings (sync 2 s, heartbeat 1 s, fail
5 s) unless stated. "LAN" = six peers, two per laptop, as in the LAN runbook; "local" = one laptop.

| ID | Where | Setup | Parameters | Repeats | Feeds |
|---|---|---|---|---|---|
| **M1** steady state | LAN | 6 peers, all write and read | `random`, rate 20, value-size 100, keys 1000, read-rate 20, duration 60, linger 30 | 3 | V1 (busy/quiet sync), V2 cross-host control, stale reads, delivery latency, CPU |
| **M2** map size vs sync cost | local (3 peers) | one peer fills, all linger | `fill`, keys ∈ {1 000, 10 000, 50 000}, value-size 100, rate 50 × burst 100, linger 60 | 3 per size | V1 core: bytes/CPU per quiet round vs map size |
| **M3** contention | LAN (M3) and local (M3L, 3 peers) | all write few keys | `random`, keys 10, rate ∈ {2, 10, 50}, value-size 100, duration 60, linger 15 | 3 per rate | concurrent-overwrite rate vs write rate, Lamport inversions |
| **M4** on-host transport sweep | local (2 peers: writer + reader) | writer writes, reader reads | value-size ∈ {64, 1 024, 8 192, 65 536}, plus a 1 MB batch row (value-size 65 536 × burst 16); rate ∈ {10, 100, 1 000}; keys 100 (every cell, including the 1 MB batch row); duration 20, linger 5; reader read-rate 200 | 3 per cell | V2: same-host latency, stale-read window, achieved throughput, CPU (cells that saturate are kept and flagged) |
| **M5** discovery and join | LAN | (a) start 6 peers in runbook order; (b) 5 peers run M1's workload, the 6th joins at t = 20 s | (a) no workload; (b) as M1 | (a) 5, (b) 3 | V3 baseline; join-under-writes catch-up time |
| **M6** failures | LAN | (a) crash a writer at t = 20 s; (b) unplug laptop 1 for 30 s at t = 20 s | `random`, rate 10, value-size 100, keys 1000, duration 90, linger 30 | 3 each | crash detection time, writes lost in a crash, partition heal time, overwritten keys, false suspicions |

**M2 note:** valid because the baseline no longer limits message size. Expect about 7.5 MB per sync
message at 50,000 keys.

**M4 note:** logging cost: each operation writes and flushes one JSON line. That cost is the same in
every arm, but it narrows differences between arms. The runbook measures it once per laptop (§6.4),
and `SUMMARY.md` reports it next to the M4 latencies.

**M6 methods:**
- **M6a:** the crash uses the REPL `crash` command, which writes the `crash` event.
- **M6b:** an operator types `mark unplug` and `mark replug` on one peer on laptop 1 and on one peer
  on another laptop, right when pulling and reconnecting the cable.
- M6 peers therefore run with the REPL enabled.

Laptops for M4: run the sweep on laptop 1 (macOS) and one Windows laptop (§10, decision 3).
Approximate collection time: M1 ~10 min, M2 ~25 min, M3 ~40 min, M4 ~25 min per laptop,
M5 ~20 min, M6 ~30 min.

**Not covered** (design-doc discovery rows needing code changes or the spreadsheet): replica id
reused after restart, out-of-order delivery injection, same-cell text merging, row insert and row
delete cases, formula convergence, position precision.
- False suspicion by suspending a process is optional and Mac-only (`kill -STOP` / `kill -CONT`).
- Heavily loaded M4 cells may produce false suspicions on their own; `analyze.py` reports any it finds.

## 8. Tests (part of the build)

- `test_measure.py`
  - `push_send`, `sync`, `join` lines carry the byte fields, equal to the messages' `ByteSize()`.
  - `stats` lines appear at the interval with every field; `value_bytes` matches the stored values;
    `stats_interval=0` writes none.
  - `--value-size` gives exactly that encoded length (64 and 65,536); `--burst` writes K puts per
    tick; `fill` writes each key once; `--delete-frac 1.0` writes only deletes; the same `--seed`
    gives the same key sequence; `--read-rate` produces `get` lines; `--linger` delays `LINGER_DONE`.
  - REPL `crash` writes a `crash` line before the process exits (the line is present after exit
    code 1).
  - REPL `mark hello` writes a `mark` line with `text == "hello"` and prints `OK`.
  - The workload writes `workload` start and end lines; `n` equals the writes issued; `max_lag_ms`
    is present and ≥ 0.
  - `linger_end` is written after `--linger S`, and is written even when the linger is 0.
  - `sweep.py` smoke test: one tiny cell end to end produces `run.json` and `analysis.json`;
    `run.json` contains the clock-info and version fields.
- `test_analyze.py`: hand-built logs with known answers for every metric in §6.1, including offset
  interpolation, same-host vs cross-host split, a stale read, a concurrent overwrite, an inversion,
  a crash. Also:
  - The default window starts when all peers are first mutually alive and ends at the linger end;
    `--window` overrides it; M5/M6-style logs use the whole log.
  - The window end uses each fallback in turn: latest `linger_end`, then latest `workload` `end`,
    then the last line before any `leave`.
  - Delivered-by-supersession counting.
  - Concurrent overwrite is detected correctly even when the two hosts' `t_wall` clocks differ by
    several seconds and no offsets are given.
  - Inversion: only neighboring pairs are compared, and a pair within the error bound is not counted.
  - Clock-step detection flags an injected jump in `t_wall − t_mono`.
  - Offsets come from the reference laptop's file; an inconsistent reverse measurement raises a flag.
  - Crash time comes from the `crash` event, then `--crash-time`, then the last line (flagged).
  - The partition window comes from `unplug` and `replug` marks.
- All existing tests pass unchanged. Full suite stays under 2.5 minutes.

## 9. Done when

0. Confirm the message-size change is in the baseline and logged in the deviation log (see the
   revision note).
1. Build: code, tests and docs above are in; `python -m pytest -q` passes on Windows and macOS;
   `sweep.py --scenario M4 --repeats 1` runs on one laptop as a dry run.
2. The build commit is tagged `baseline-v1`.
3. Collect: every scenario in §7 has its repeats stored under `docs/results/measure/` with
   `analysis.json`, collected from the tagged commit.
4. A short summary (`docs/results/measure/SUMMARY.md`) tabulates the headline numbers per scenario
   using the summary-statistics rule in §3 (median of the per-run values, with the min–max range),
   which becomes the baseline column for each variation. It also includes the logging-cost check
   result and every analysis flag raised.

## 10. Review decisions

| # | Topic | Decision |
|---|---|---|
| 1 | Repeats | 3 per scenario/cell, 5 for M5a; raise to 5 for any metric with wide spread on the first pass |
| 2 | Stats thread and new `Node` parameters | Accepted: they only observe and are off by default in the library |
| 3 | M4 laptops | The Mac and one Windows laptop |
| 4 | Saturating M4 cells | Kept and flagged with achieved rate and `max_lag_ms` (now meaningful, since message-size limits are gone) |
| 5 | False suspicion | Mac-only and optional; natural false suspicions under load are reported by `analyze.py` |
| 6 | Raw logs in git | Committed as one `logs.zip` per run; check the total size after the first pass |
| 7 | Clock offsets | `netcheck.py` before and after every LAN run |
| 8 | Scenario list | Frozen with the edits in this revision (M4 `--keys 100`, M6 methods, default window, `mark`/`crash`/`workload` events). No parameter changes after collection starts. |
| — | gRPC message limits | Removed in the baseline before this phase (deviation logged); M2's 50,000-key cell and M4's large cells stay as specified |
