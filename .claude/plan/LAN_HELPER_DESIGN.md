# LAN helper: short design

**Status:** approved and built 2026-12-12 (deviation D16), with the four recommendations in section 10
accepted. Changes made while building are marked *(as built)*.

## 1. Purpose

One command on laptop 1 runs the LAN sessions and measurement scenarios across all three laptops and
stores the results in the folders the runbooks already use. It replaces typing six peer commands,
checking clocks and copying logs for every run.

| Run by the helper | Run by hand, as the runbooks say now |
|---|---|
| Sessions T1–T7 | T8 (cable pull) |
| M1, M3, M5a, M5b, M6a: 23 runs | M6b (cable pull): 3 runs |
| | One-time setup: static IPs, firewall, Wi-Fi, sleep, hosts files |
| | Single-laptop scenarios (M2, M3L, M4): `tools/sweep.py` already automates them |

Scenario parameters, the library, `peer.py` and the op-log format do not change.

## 2. How it is used

One new file, `tools/lanrun.py`, with two modes.

```bash
# every laptop, once per sitting (N = laptop number)
python tools/lanrun.py agent --laptop N --allow 192.168.1.11

# laptop 1, in a second terminal
python tools/lanrun.py run --check                       # preflight only
python tools/lanrun.py run --session T1 T2 T3 T4 T5 T6 T7
python tools/lanrun.py run --scenario M1 --repeats 3
python tools/lanrun.py run --scenario M3 --cell rate10 --repeat 2   # redo one run
```

- The **agent** starts and stops peers on its own laptop and returns files. It decides nothing.
- The **coordinator** (`run`) drives all three agents, including laptop 1's own.

Both read the existing `hosts.txt` and `hosts-probe.txt`. Peer index is the line number in `hosts.txt`,
as in the measurement runbook. Seeds, labels and folder names follow from it.

## 3. How the two sides talk

Plain HTTP with JSON bodies, using Python's standard library (`http.server`, `urllib`), on port 50060.
The runbook's firewall rule (50051–50060) already covers that port. There are no new dependencies and
no change to `replica.proto`.

| Request | What the agent does |
|---|---|
| `info` | Returns its laptop number, local IPs, `sweep.environment()`, and a hash of each hosts file |
| `start` | Starts one peer, given a scenario or session, cell, repeat and peer index; returns after `READY` |
| `lines` | Returns a peer's output so far, its exit code, and the command it was started with |
| `send` | Sends one permitted REPL command: `crash`, `quit`, `leave`, `ctr c`, and T7's `put` and `get` lines |
| `kill` | Hard-kills one peer (T6) |
| `netcheck` | Runs `tools/netcheck.py` against the probe peers; returns the offsets JSON |
| `logs` | Returns a zip of one run's op logs |
| `reset` | Stops every peer this agent started |

**Safety.** Requests name a scenario and a peer index, never a command line or a path. The agent looks up
the flags in its own copy of the code, accepts requests only from the `--allow` address, and controls only
processes it started. There is no password, so use it only on the offline LAN and stop the agents
afterwards.

## 4. One measurement run

1. **Reset** all agents, so nothing is left over from the previous run.
2. **Environment:** save each laptop's to `env/laptop<N>.json`.
3. **Clocks before:** start the probe peers, run `netcheck` on one laptop at a time, save the files to
   `offsets/before/`, and stop the probe peers.
4. **Start peers:** index 0 first; after its `READY`, the other five together.
5. **Wait.** The coordinator sends nothing until shortly before the workload should end, so it does not
   disturb the measurement. The exceptions are part of the scenario:
   - M5b: start peer 5 at 20 s.
   - M6a: send `crash` to peer 4 at 20 s.
6. **Finish:** poll for `LINGER_DONE`, run `status.py --wait 15`, then send `quit` to every peer.
   M5a has no workload: wait until every row shows `alive=5`, then 10 s more.
7. **Clocks after:** as step 3, into `offsets/after/`.
8. **Collect** logs into `logs/laptop<N>/`. Each laptop also keeps its own copy.
9. **Record:** run `sweep.py --record`, unchanged. Also write `lanrun.json` with the commands used, the
   `status.py` output, times and errors. *(As built: `run.json` also gets `converged`, `status_output` and
   `errors`, as `sweep.py`'s local runs have, and folder names include seconds so a quick redo cannot
   collide.)*

Measurement flags come from `SCENARIOS` in `tools/sweep.py`, so they stay defined in one place.

## 5. Sessions T1–T7

These reuse the same steps, with the flags and pass conditions from `docs/lan-runbook.md` in one table in
`lanrun.py`. The helper checks each pass condition, saves logs to `docs/results/<date>-T<n>/laptop<N>/`,
and writes `docs/results/<date>-T<n>.md` in the template's layout. People add their notes to that file.

| Session | Beyond starting peers and checking convergence |
|---|---|
| T1, T2 | `status.py` and `netcheck` from every laptop; save the RTTs and offsets |
| T4 | `ctr c` on all six peers returns `6000` |
| T5 | Peer 5 gets `--drop-push-prob 1.0`; check its log shows only dropped pushes |
| T6 | Hard-kill peer 4 at 20 s, check `gone=1` on the other five, restart it, check its new replica id |
| T7 | Peer 4 writes three keys and leaves at 20 s; check the keys on peer 3 |

For T1, `status.py` must also run on each laptop, so `netcheck` requests return both outputs.

## 6. When something goes wrong

- **Preflight stops the batch before any run** if the laptops' commits, Python minor versions, package
  versions or hosts files differ *(as built: 3.13 patch releases may differ, since the laptops' do)*; if any laptop has modified tracked files; if a peer port is in use; or if an agent
  is on the wrong laptop.
- **Every request and wait has a timeout.** On a failure, the helper still collects whatever logs exist,
  records the errors, prints `FAIL`, and moves to the next run. It never deletes or silently repeats a run.
- **If an agent stops answering**, the batch ends, because every later run would fail too.
- **If the coordinator dies**, peers keep running until the next `reset`, or until Ctrl-C in the agent's
  terminal.

## 7. Differences from running by hand

1. **Peers run with the REPL on and stop with `quit`**, not `--no-repl` and Ctrl-C. A script cannot
   reliably send Ctrl-C to a peer on Windows. Both paths call the same `node.leave()`, and `sweep.py`
   already works this way. The workload then runs in a background thread (D8).
2. **Peers 1–5 start together**, not a few seconds apart. This affects M5a, which measures discovery time.

So the baseline and every variation should use the helper for these scenarios, and by-hand runs should not
be mixed into the same dataset. M6b stays by hand in every arm.

## 8. Time

The 23 measurement runs contain about 29 minutes of running. Assuming about 1 minute of handling per run,
a full set takes **about 1 hour**, against an estimated 2–3.5 hours by hand. T1–T7 should take 10–15
minutes. The first real batch will replace these estimates.

## 9. Build and rollout

**Size:** one file, with functions and one HTTP handler class *(as built: about 900 lines with docstrings,
more than the 350-450 estimated)*.

**Tests** (`tests/test_lanrun.py`), using three agents on 127.0.0.1 with different ports:
- a very short run produces the full run folder, and `analysis.json` is written;
- a peer that dies early gives a recorded `FAIL`, and the next run still works;
- requests for an unknown scenario, a command not on the list, or from another address are refused;
- preflight refuses laptops on different commits.

**Order:**
1. Build and test on the Mac, then run the suite on Windows.
2. Update the runbooks and log the deviation. Commit and tag `baseline-v3`, so every run records one
   commit. The library is identical to `baseline-v2`.
3. On the LAN, run `--check`, then T1–T7 with the helper, then T8 by hand.
4. If those pass, run M1, M3, M5a, M5b and M6a with the helper, and M6b by hand.

## 10. Decisions for the reviewer

| # | Question | Recommendation |
|---|---|---|
| 1 | Should the helper run T1–T7 as well as the measurement scenarios? | Yes. It tests the helper on the real LAN before any data is collected |
| 2 | Accept the two differences in section 7? | Yes, if the baseline and every variation use the helper |
| 3 | Tag `baseline-v3` before any LAN session? | Yes, so sessions and data come from the same commit |
| 4 | After a failed run, continue or stop? | Continue, and redo failed runs afterwards with `--repeat` |
