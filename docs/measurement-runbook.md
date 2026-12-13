# Measurement runbook (Phase 6 baseline dataset)

This runbook collects the baseline dataset defined in `.claude/plan/MEASUREMENT_PLAN.md`: scenarios
M1–M6, each repeated, with every run stored under `docs/results/measure/`. Each variation later
reruns these exact scenarios, so **do not change any parameter below** once collection starts.

Start only after LAN sessions T1–T8 (`docs/lan-runbook.md`) have passed and been recorded. Laptops,
IPs, firewall rules, hosts files, Wi-Fi and sleep settings are the same as in that runbook:

| Laptop | OS | LAN IP (example) | Peers |
|---|---|---|---|
| 1 | macOS (Intel) | 192.168.1.11 | :50051, :50052 (and probe :50059) |
| 2 | Windows | 192.168.1.12 | :50051, :50052 (and probe :50059) |
| 3 | Windows | 192.168.1.13 | :50051, :50052 (and probe :50059) |

Laptop 1 is the **reference laptop**: cross-host times are converted to its clock.

---

## Before the first run

1. **Same tagged code everywhere.** On every laptop: `git fetch --tags && git checkout baseline-v3`,
   then `python -m pytest -q` passes. Record `git rev-parse --short HEAD`.
2. **Probe hosts file.** Create `hosts-probe.txt` (used only for clock measurements):
   ```
   192.168.1.11:50059
   192.168.1.12:50059
   192.168.1.13:50059
   ```
3. **Logging cost check** (once on each laptop used for M4, laptop 1 and laptop 2). Run, then delete
   `bench.jsonl`:
   ```bash
   python -m timeit -s "from mini2.oplog import OpLog; l = OpLog('bench.jsonl', 'x')" "l.write('put', key='k/1', ts=1, writer='x', bytes=100)"
   ```
   Save the printed line as `docs/results/measure/logging-cost-laptop<N>.txt`.
4. Close other applications, keep the laptops on power, and keep `caffeinate -dims` running on the Mac.

---

## Local scenarios (one laptop, scripted)

`tools/sweep.py` runs these end to end: it starts the peers, waits, checks convergence, stops them
gracefully, and stores each run (`run.json`, `analysis.json`, `logs.zip`). It prints one `OK` or
`FAIL` line per run; a failed run is recorded and the sweep continues.

| Scenario | Laptop | Command | Runs | Time |
|---|---|---|---|---|
| M2 map size vs sync cost | laptop 2 | `python tools/sweep.py --scenario M2 --repeats 3` | 9 | ~25 min |
| M3L contention (local) | laptop 2 | `python tools/sweep.py --scenario M3L --repeats 3` | 9 | ~40 min |
| M4 on-host transport sweep | laptop 1 **and** laptop 2 | `python tools/sweep.py --scenario M4 --repeats 3` | 45 each | ~25 min each |

Leave the laptop alone while a sweep runs. If a run fails, rerun just that cell afterwards with
`--cell <name> --repeats 1` (the name is in the FAIL line) and note it in `SUMMARY.md`.

---

## LAN scenarios (three laptops)

### Running this with the helper

`tools/lanrun.py` runs M1, M3, M5a, M5b and M6a from laptop 1, so nobody has to start peers or copy
logs by hand. Do the setup checklist in `docs/lan-runbook.md` first; the helper does not replace it. It also needs
`hosts-probe.txt` (one line per laptop, port 50059) on every laptop.

1. On **every** laptop, in its own terminal (N = laptop number; the address is laptop 1's):
   ```bash
   python tools/lanrun.py agent --laptop N --allow 192.168.1.11
   ```
2. On laptop 1, in a second terminal:
   ```bash
   python tools/lanrun.py run --check     # prints what is wrong, or "all three laptops are ready"
   python tools/lanrun.py run --scenario M1 M3 M5a M5b M6a      # all 23 runs, about 1 hour
   python tools/lanrun.py run --scenario M3 --cell rate10 --repeat 2   # redo one failed run
   ```
3. Stop the agents with Ctrl-C when finished. They have no password, so run them only on the offline LAN.

Every run prints `OK` or `FAIL`, with any analysis flags, and is stored in the usual run folder on laptop 1.
A failed run is kept and the batch goes on; if a laptop stops answering, the batch stops. Leave the laptops
alone during a batch. Note failures and flags in `SUMMARY.md`.

**Use the helper for these scenarios in the baseline and in every variation.** It stops peers with `quit`
and starts peers 1–5 together, so do not mix its runs with runs started by hand in one dataset.
**M6b needs the cable pulled, so run it by hand** in every arm, with the agents stopped, using the steps below.

### By hand (M6b, and reference for the others)

### Naming

- **Peer index** follows `hosts.txt` order: laptop 1 :50051 = 0, laptop 2 :50051 = 1,
  laptop 3 :50051 = 2, laptop 1 :50052 = 3, laptop 2 :50052 = 4, laptop 3 :50052 = 5.
- **Seed** = repeat × 100 + peer index (repeat 2, peer 4 → `--seed 204`).
- **Label** = scenario, cell if any, repeat: `M1-r1`, `M3-rate10-r2`, `M6b-r3`. It goes in
  `--run-label` and in `--log-dir logs/<label>`. M5 and M6 labels make analysis use the whole log.
- **Run folder** (create on laptop 1):
  `docs/results/measure/<scenario>/baseline/<YYYYMMDD-HHMM>-<label>/`.

### Peer command

```bash
python peer.py --port <port> --advertise <this IP>:<port> --seeds-file hosts.txt --log-dir logs/<label> --seed <seed> --run-label <label> <scenario flags>
```

Start laptop 1's `:50051` first, wait for `READY`, then the other five within a few seconds.

### Every LAN run, step by step

1. **Environment.** On each laptop: `python tools/sweep.py --env env-laptop<N>.json`, and copy the
   file into the run folder's `env/`.
2. **Clocks before.** Start a probe peer on each laptop:
   `python peer.py --port 50059 --advertise <this IP>:50059 --seeds-file hosts-probe.txt --log-dir logs/probe --no-repl`.
   When all three are up, on **each** laptop run `python tools/netcheck.py --hosts hosts-probe.txt --samples 20`
   and copy `logs/offsets-<hostname>.json` into the run folder's `offsets/before/`.
   Stop the probe peers (Ctrl-C).
3. **Run** the scenario (below).
4. **Clocks after.** Repeat step 2, copying the files into `offsets/after/` this time.
5. **Logs.** Copy each laptop's `logs/<label>/` folder into the run folder's `logs/laptop<N>/`.
6. **Record.** On laptop 1:
   ```bash
   python tools/sweep.py --record <scenario> --repeat <k> --run-dir <run folder> --ref-ip 192.168.1.11 [--record-cell rate10]
   ```
   This writes `run.json` and `analysis.json` and replaces `logs/` with `logs.zip`. Check that its
   summary shows `time base: corrected` and no `offset_inconsistent` or `clock_step` flags; if it
   does, note them in `SUMMARY.md` (do not rerun silently).

### M1: steady state (3 repeats)

All six peers: `--no-repl --workload random --rate 20 --value-size 100 --keys 1000 --read-rate 20 --duration 60 --linger 30`.
Wait for `LINGER_DONE` on all six, then `python tools/status.py --hosts hosts.txt --wait 15`
(expect `CONVERGED`), then Ctrl-C every peer.

### M3: contention (3 cells × 3 repeats)

For rate R in 2, 10, 50 (cells `rate2`, `rate10`, `rate50`), all six peers:
`--no-repl --workload random --keys 10 --rate R --value-size 100 --duration 60 --linger 15`.
Then as M1. Record with `--record-cell rateR`.

### M5a: discovery (5 repeats)

All six peers with no workload: `--no-repl`. Start them in the usual order. When
`python tools/status.py --hosts hosts.txt --wait 15` shows `CONVERGED` with `alive=5` on every row,
wait 10 s more, then Ctrl-C every peer.

### M5b: join under writes (3 repeats)

Five peers (all except laptop 3 `:50052`) run M1's flags. About 20 s after the first `READY`, start
laptop 3 `:50052` with no workload (`--no-repl`). Wait for `LINGER_DONE` on the five writers, then
status as M1, then Ctrl-C every peer.

### M6a: crash (3 repeats)

All six peers **with the REPL** (no `--no-repl`):
`--workload random --rate 10 --value-size 100 --keys 1000 --duration 90 --linger 30`.
About 20 s in, type `crash` in laptop 2 `:50052`'s terminal (it exits at once and logs the exact
crash time). Wait for `LINGER_DONE` on the other five, run status (the crashed address shows
`UNREACHABLE`), then type `quit` in each remaining peer.

### M6b: partition (3 repeats)

All six peers with the REPL and M6a's flags. About 20 s in, at the moment laptop 1's Ethernet cable
is pulled, type `mark unplug` in laptop 1 `:50051` **and** in laptop 2 `:50051`. After 30 s, at the
moment the cable goes back in, type `mark replug` in both. Wait for `LINGER_DONE` on all six, run
`python tools/status.py --hosts hosts.txt --wait 30`, then type `quit` in each peer.

---

## After collection

Commit the run folders (each holds `run.json`, `analysis.json`, `logs.zip`, and for LAN runs `env/`
and `offsets/`). Check the total size of `docs/results/measure/` after the first pass and report it.
Claude Code then writes `docs/results/measure/SUMMARY.md`: for every scenario and cell, the median
and min–max range across repeats of each headline metric, the logging-cost results, and every
analysis flag raised.

---

## Variation 1 arm: digest-first sync

Spec: `.claude/plan/V1_DIGEST_SYNC_PLAN.md` (§10). This arm reruns some of the scenarios above, with
**the same parameters**, on code where every peer runs `--sync-mode digest`. Results go next to the
baseline's, in `docs/results/measure/<scenario>/digest/`.

### Before the first digest run

1. **The baseline dataset is complete**, collected from `baseline-v3` as described above. Nothing in
   this section changes how the baseline is collected.
2. **Same branch everywhere.** The branch must be reachable from every laptop first (it is pushed,
   or copied another way). Then on every laptop: `git fetch && git checkout var-1-digest-sync`, and
   `python -m pytest -q` passes. No new packages are needed.
3. **Restart the lanrun agents** after the checkout; `run --check` refuses laptops on different
   commits or with an agent started on older code.
4. **Never mix code versions.** A peer on `baseline-v3` has no `Digest` RPC, so digest rounds against
   it fail and are not retried as full syncs.

### Runs

| Scenario | Status | Where | Command | Runs |
|---|---|---|---|---|
| M2 map size vs sync cost | **Required** | laptop 2 (as the baseline) | `python tools/sweep.py --scenario M2 --arm digest --repeats 3` | 9 |
| M1 steady state | **Required** | laptop 1, helper | `python tools/lanrun.py run --scenario M1 --arm digest` | 3 |
| M6a crash | Optional | laptop 1, helper | `python tools/lanrun.py run --scenario M6a --arm digest` | 3 |
| M6b partition | Optional | by hand | as M6b above, with `--sync-mode digest` added to every peer command | 3 |

For M6b by hand, put the run folder under `docs/results/measure/M6b/digest/`: `sweep.py --record`
takes the arm from the folder name. `--arm` accepts only `baseline` and `digest`; the helper's
sessions (T1–T7) always run the baseline and ignore it.

### After each digest run

Check that the run's analysis shows `"sync_mode": "digest"`. `"mixed"` (with a `mixed_sync_mode`
flag) or `null` means some peer ran other code or missed the flag: note it in `V1_SUMMARY.md` and
rerun that repeat.

### What to compare (baseline vs digest, per scenario)

From each run's `analysis.json` (`metrics.sync_cost.busy` / `.quiet`, `metrics.cpu`, and the
delivery and convergence metrics):
- sync bytes per round and per second (these include `digest_bytes`), busy and quiet;
- `digest_match_share`, busy and quiet (expected: near 0 busy, near 1 quiet);
- CPU per second, busy and quiet; `hash_ms_p50` / `hash_ms_p95` by map size (M2);
- convergence time and delivery latency (expected: unchanged).

Report the median and min–max across repeats, as for the baseline. Claude Code then writes
`docs/results/measure/V1_SUMMARY.md`.
