# Execution notes: deviations, interpretations, and platform findings

Running record of everything the implementation does that the plan (`.claude/plan/IMPLEMENTATION_PLAN.md`)
does not say word for word. The plan's §9 table stays the official deviations log; this file holds
the detail and evidence behind each row, plus smaller interpretations that are not deviations.

Sections:
1. Approved deviations: changes from the plan, each approved by the reviewer and logged in §9.
2. Interpretations: choices made where the plan is silent or loose; no plan text is contradicted.
3. Platform findings: measured behavior that shaped the code or will matter in the LAN sessions.
4. Open items: things to verify later.

---

## 1. Approved deviations

| # | Phase | Change | Where | Approved |
|---|---|---|---|---|
| D1 | 0–1 | Plan and design doc live in `.claude/plan/`, not the repo root (§4). First moved to `CLAUDE/plan/`, then `CLAUDE/` folded into `.claude/`. | repo layout | 2026-12-12 |
| D2 | 0 | Added `.gitignore` (`__pycache__/`, `logs/`), not in §4. | `.gitignore` | 2026-12-12 |
| D3 | 1 | Added the `python-documentation` skill, not in §4. | `.claude/skills/python-documentation/SKILL.md` | 2026-12-12 |
| D4 | 2 | gRPC message size limits removed (`-1`) on the server and every channel. | `mini2/node.py` `GRPC_OPTIONS` | 2026-12-12 |
| D5 | 2 | Heartbeat and probe RPC timeout is `min(HEARTBEAT_TIMEOUT, heartbeat_interval)` instead of a flat `HEARTBEAT_TIMEOUT`. | `mini2/node.py` `Node._send_heartbeat` | 2026-12-12 (Decision 1, option A) |
| D6 | 2 | Channels cap gRPC reconnect backoff at 5000 ms (`grpc.max_reconnect_backoff_ms`). | `mini2/node.py` `CHANNEL_OPTIONS` | 2026-12-12 (Decision 2) |
| D7 | 3 | `stop()` closes channels *before* joining threads (§6.4 closes them last), and no new RPC starts once stop has begun. | `mini2/node.py` `Node.stop`, `Node._call` | 2026-12-12 |
| D8 | 6 | With the REPL enabled (and no `--exit-after-workload`), the workload runs in a background thread so REPL commands work during it. | `peer.py` `main` | 2026-12-12 |
| D9 | 6 | `Node.log_event(ev, **fields)`: public method so `peer.py` can write `workload`, `mark` and `crash` events. | `mini2/node.py` | 2026-12-12 |
| D10 | 6 | `netcheck.py` offset files gain `local_ips` (the hosts-file IPs on the measuring machine). | `tools/netcheck.py` | 2026-12-12 |
| D11 | 6 | Run folder names include the cell (local: `<YYYYMMDD-HHMMSS>-<cell>-r<k>`; LAN: `<YYYYMMDD-HHMM>-<label>`), not the plan's `<YYYYMMDD-HHMM>-r<k>`. | `tools/sweep.py`, `docs/measurement-runbook.md` | 2026-12-12 |
| D12 | 6 | Extra tool options: `sweep.py --env`, `--record`, `--cell` and a test-only `SMOKE` scenario; `analyze.py --whole-log`. | `tools/sweep.py`, `tools/analyze.py` | 2026-12-12 |
| D13 | 6 | The server sets `grpc.so_reuseport = 0`, so a second peer on a port already in use fails to start. | `mini2/node.py` `SERVER_OPTIONS` | 2026-12-12 |
| D14 | 6 | The clock-step check (measurement plan §3) ignores a jump that affects a single op-log line. | `tools/analyze.py` `clock_steps` | 2026-12-12 |
| D15 | 6 | `dirty` in `run.json` counts changed tracked files only, not untracked files. | `tools/sweep.py` `environment` | 2026-12-12 |
| D16 | 6 | Added `tools/lanrun.py`: runs T1-T7 and M1, M3, M5a, M5b, M6a across the three laptops. Not in either plan. | `tools/lanrun.py`, `tests/test_lanrun.py`, both runbooks | 2026-12-12 |

### D4: gRPC message size

gRPC's default receive limit is 4 MB. Full-state `Sync` and `Join` carry the whole map, and a
`Push` batch can hold 500 entries of up to 64 KB (about 32 MB). Once the map passes about 4 MB, syncs
and joins fail. Both `grpc.max_receive_message_length` and `grpc.max_send_message_length` are set to
`-1` (unlimited) on the server and on every client channel. Test with a Join larger than 4 MB is
scheduled for phase 3, when `put` exists.

### D5: heartbeat RPC timeout capped at one heartbeat interval

**Problem.** On Windows, an RPC to a localhost port with no listener is not refused promptly: the
call runs until its deadline (see F1). When peer C stops, the others still list C as alive for up to
`fail_timeout`, so the heartbeat thread may pick C and block for the full 1.0 s `HEARTBEAT_TIMEOUT`.
During the block, the node's own heartbeat does not rise, so other peers mark a live node gone.

**Evidence (Windows, test timings: heartbeat 0.1 s, fail timeout 0.6 s).**

| | Max heartbeat tick gap after C stops | Live nodes falsely marked gone (3 trials) | `test_stopped_node_is_marked_gone` |
|---|---|---|---|
| Before | 1.11–1.13 s | in every trial (5 marks total) | failed 4 of 10 runs |
| After D5 | 0.21–0.23 s | none | passed 10 of 10 runs |

**Effect at production timings.** With the default 1.0 s heartbeat interval the cap equals the
plan's `HEARTBEAT_TIMEOUT`, so behavior is unchanged. It only bites when the interval is shorter
(tests, or tuning during discovery).

**Options considered.** (A, chosen) cap the timeout; (B) loosen this test's `fail_timeout`, which
weakens the plan's test timings; (C) send heartbeats from a separate thread so a tick never blocks,
which adds threads the plan does not have.

**Remaining exposure.** Probes to gone peers use the same capped timeout. The seed fallback still
uses its 0.5 s timeout, but it only runs when no peer is alive, so nobody is waiting on our heartbeat.
At production timings, every dead-but-not-yet-gone peer the heartbeat picks still costs up to one
heartbeat interval; worth measuring in discovery (false-suspicion row of the design doc).

### D6: reconnect backoff capped at 5 s

**Problem.** Channels are cached per address (§6.4). After failures, gRPC waits before reconnecting,
with the wait growing up to 120 s by default. RPCs on a channel in backoff fail at once without
trying. So a peer that returns at the same address (partition heal T8, restart on the same port T6,
a falsely suspected peer) can stay unreachable through our cached channel for up to two minutes, and
stay "gone" even though probes are running.

**Evidence (Windows).** After 20 s of failed calls, the default channel took 6.6 s to succeed once
the server came back, while a fresh channel connected immediately. With the 5 s cap, after 30 s of
failed calls, the cached channel recovered 0.51 s after the server came back.

**Trade-off.** A shorter backoff means more calls to a dead peer actually attempt a connection,
which on Windows waits out the call's full timeout (F1) instead of failing at once. D5 bounds that
cost for heartbeats. Push (`PUSH_TIMEOUT` 1.0 s) and Sync (`SYNC_TIMEOUT` 5.0 s) to dead-but-not-yet-
gone peers will feel it in phase 3; watch for it there.

### D7: close channels before joining threads in `stop()`

**Problem.** §6.4 orders stop as: set event, join threads (2 s each), stop server, close channels.
A sync or sender thread can be mid-call to a peer that has just died; on Windows that call waits out
its whole timeout (F1: `SYNC_TIMEOUT` 5 s, `PUSH_TIMEOUT` 1 s). The 2 s join then expires, `stop()`
returns late, and the thread outlives the node. Every `leave()` ends in `stop()`, so it pays too.

**Evidence (Windows).** Live tests that stop nodes one after another (each later node's threads may
be calling an already-stopped one) took about 2.3 s each instead of 0.3 s; the replication plus
live-membership tests took 16–27 s per run. After D7: 12–13 s per run, steady, 10 of 10 runs passing.
A check confirmed that `channel.close()` cancels an in-flight call at once (`CANCELLED` after 0.3 s
against a 5 s deadline) and that a call on a closed channel raises `ValueError`.

**Change.** `stop()` marks the node stopped and takes the channel list under the node lock, sets the
stop event, closes the channels (cancelling in-flight calls), then joins threads, stops the server,
and logs `stop`. All outgoing RPCs go through `Node._call`, which makes no call once stop has begun
and returns None on `grpc.RpcError` or the closed-channel `ValueError`.

**Effect.** Same observable stop semantics (abrupt, no leave announcement); stop is just prompt.

### D8–D12: Phase 6 build (measurement plan)

- **D8, concurrent REPL.** The measurement plan's M6 methods have operators type `crash` and
  `mark unplug` mid-workload, but `peer.py` only read stdin after the workload and linger, so those
  commands would have run minutes late. Now, when the REPL is on and `--exit-after-workload` is off,
  the workload (and linger) run in a thread. If stdin closes, the peer waits for the workload to
  finish before leaving (the old behavior); a `quit` mid-workload stops the workload quietly.
  `--no-repl` and `--exit-after-workload` runs are unchanged. Test:
  `test_repl_commands_work_during_a_workload`.
- **D9, `Node.log_event`.** §5.1 has `peer.py` write `workload`, `mark` and `crash` events into the
  node's op log; the op log is private to `Node`, so a one-line public pass-through was added rather
  than reaching into `node._oplog`.
- **D10, `local_ips`.** §3 takes offsets from "the reference laptop's own file", but offset files
  only carried a hostname, and nothing maps hostnames to IPs. `netcheck.py` now records which
  hosts-file IPs belong to the measuring machine (a socket can bind only to a local IP, which works
  the same on macOS and Windows). Older files without the field are treated as "no reference file".
- **D11, run folder names.** §6.3's `<YYYYMMDD-HHMM>-r<k>` would collide for the cells of one
  scenario (M4 has 15 cells per repeat); the cell (or LAN label) is added, and local runs use
  seconds in the timestamp.
- **D12, tool options.** `--env` and `--record` give hand-collected LAN runs the same `run.json`,
  analysis and `logs.zip` as local runs; `--cell` reruns one failed cell; `SMOKE` is the tiny
  scenario the sweep smoke test (§8) needs; `--whole-log` forces the M5/M6 window rule when a label
  is missing.

### D13-D15: fixes from the macOS validation

- **D13, port reuse.** See F7. With the option off, the second peer exits with `Failed to bind`, as on
  Windows, and a peer can still restart on the same port right after `kill -9`. Limit: a `127.0.0.1` bind
  can still overlap a `0.0.0.0` bind on the same port; LAN peers all bind `0.0.0.0`. Test:
  `test_second_node_on_the_same_port_is_refused`.
- **D14, clock steps.** See F9. Each `t_wall - t_mono` offset is replaced by the median of itself and its
  two neighbors before jumps are measured, so one odd line is ignored and a lasting jump keeps its full
  size. The first and last lines are not smoothed, so an odd one there is still flagged. The odd line's
  own cross-host times stay off by the pause. Reanalyzing the 15 dry-run logs removed the one false flag
  and changed no metric outside `clock_health`. Test: `test_one_odd_line_is_not_a_clock_step`.
- **D15, `dirty`.** See F11. A new, uncommitted source file is not detected; changes to tracked code are.
  Test: `test_dirty_flag_ignores_untracked_files`.

### D16: LAN helper

Design and reasons: `.claude/plan/LAN_HELPER_DESIGN.md`. Every variation reruns the same 23 LAN runs, and
starting six peers, checking clocks and copying logs by hand takes most of the time and invites mistakes.
`mini2/`, `peer.py`, `tools/sweep.py` and the scenario parameters are unchanged. What differs from runs
started by hand:
- peers run with the REPL on and stop with `quit` (same `node.leave()`), because a script cannot reliably
  send Ctrl-C to one process on Windows;
- peers 1-5 start together instead of seconds apart, which affects M5a's discovery times.

The baseline and every variation must therefore use the helper for these scenarios. T8 and M6b need the
cable pulled and stay by hand. `hosts.example.txt` was reordered to the order both runbooks and the helper
need (each laptop's first peer, then each laptop's second); it used to list each laptop's two peers together.

---

## 2. Interpretations (within the plan)

### Repository and tooling
- `mini2/__init__.py` gains each export in the phase that creates it (`MAX_VALUE_BYTES` in phase 1,
  `Node` in phase 2), since importing a module that does not exist yet would break the package.
- Live tests bind to `127.0.0.1` (helpers default) so no firewall prompt appears on Windows or macOS.
- Test fixtures live in `tests/helpers.py` (`make_nodes` is a context manager that stops every node);
  there is no `conftest.py`, since §4 does not list one.

### Store (phase 1)
- A non-`str` key raises `ValueError` (not `TypeError`), matching how the plan treats bad names.
- `delete` of a missing key still writes a tombstone, so it beats any lower-versioned write that
  arrives later.
- `encode_value` is a public module-level function (the plan's exact JSON encoding), shared by the
  store and tests. `_write` and `_scan` are private `Store` helpers; `_scan` is the internal prefix
  scan the plan allows.
- `incr` holds the store lock across read-modify-write of its own slot.
- `test_merge_raises_clock_even_when_not_applied` sets `s.clock = 0` directly: without it the clock
  can never be below a stored entry's ts, so the test could not tell whether the code path exists.
- Hypothesis merge tests derive each value from its version `(key, ts, replica)`; one version is one
  write, and random values per version would break commutativity by construction.

### Membership, op log, node (phase 2)
- `Store` is created in `Node.__init__`; the server is bound before `Membership` and `OpLog` are
  created, because the default advertised address needs the bound port. §6.4 Start step 1 lists them
  in a different order; the observable behavior is the same (nothing is served before
  `server.start()`).
- `FALLBACK_JOIN_TIMEOUT = 0.5` names the plan's 0.5 s seed-fallback timeout.
- `entries_from_pb` (extra conversion helper beside the four §6.4 names) builds the dict
  `Store.merge` takes and keeps the higher version if a batch repeats a key.
- `_Servicer` subclasses the generated `ReplicaServicer` so unimplemented RPCs (`Push`, `Sync` until
  phase 3) answer `UNIMPLEMENTED`. This is the generated gRPC base, not a project base class.
- `start()` raises `RuntimeError` if called twice or if the port cannot be bound. `stop()` is safe
  to call more than once and before `start()`; it waits for the server to finish stopping.
- `member` events: a peer seen for the first time logs its status (normally `alive`); our own row
  is never logged.
- `join` is logged for every attempt, including failures. A node alone with an unreachable seed
  logs a failed `join` every `PROBE_EVERY` heartbeat ticks (every 5 s at default timings).
- `OpLog` creates the log directory, opens the file with `newline="\n"` so log bytes are identical
  on macOS and Windows, and silently drops writes after `close()` so late threads are harmless.

### Replication (phase 3)
- **Op-log events for the convention helpers.** `incr` and `set_add` log a `put` of the underlying
  key (`ctr/<name>/<replica_id>`, `set/<name>/<element>`); `set_remove` logs a `delete`. So the phase
  4 check "count of `put` lines matches the workload count" holds for the counter workload.
- **Only `Node.get` logs `get`.** `counter()` and `set_members()` read many keys and log nothing;
  §6.3 defines `get` per key.
- **`peer` fields** in `push_send` and `sync` are replica ids (as in `member`); addresses are in the
  `member` lines. A dropped push logs `ok=false, dropped=true, ms=0`.
- **Write path locking.** Local writes hold the node lock from the "leaving?" check through the
  store write and the enqueue (an unbounded queue, so it never blocks). Once `leave()` sets its flag,
  no write can land behind its flush. Lock order is always Node, then Store.
- **Writes after `stop()`** (a simulated crash) are not refused: the plan only refuses writes after
  `leave()` begins. They apply locally and are queued but never sent.
- **`leave()`** is safe to call more than once; on a node that is not running it just stops. Its
  final announcement uses the same capped heartbeat call as gossip (D5).
- **Sync handler** replies with a snapshot taken after merging the request, as §6.4 says.
- **All outgoing RPCs go through `Node._call`** (see D7), which returns None on failure.
- **Tests.**
  - The concurrent-writes test takes each write's version from the op-log `put` lines and expects
    the higher `(ts, writer)` to win; a barrier releases both writers together.
  - "Tombstone wins over an older put" sends a stale entry straight to a node with a raw `Push`,
    standing in for a delayed push.
  - "Leave under writes" waits up to 1 s for the 200 keys on B and C (pushes were acked before
    `leave()` returned, so this normally passes at once).
  - The >4 MB test (D4) pushes about 4.8 MB from A to B and then joins D through A.

### Peer app, tools, end-to-end tests (phase 4)
- **REPL output format** (the plan fixes only READY, WORKLOAD_DONE and ERR): writes print `OK`;
  `get` prints the value as JSON, or `(nil)` when missing or deleted (so a stored `null` prints
  `null`); `ctr` prints the integer; `smembers` prints a sorted JSON list; `peers` prints
  `<replica_id> <status> <address> hb=<n>` per member; `hash` prints the state hash; `status` prints
  the status dict as JSON; `leave`/`quit` print `BYE` after leaving.
- **`put <key> <value>`**: the value is the rest of the line, so it may contain spaces
  (`put s hello world` stores `"hello world"`). Keys cannot contain spaces in the REPL.
- **End of stdin** is treated like `quit` (graceful leave, exit 0). Ctrl-C in either mode also leaves
  gracefully. `--no-repl` serves in a `time.sleep` loop because on Windows Ctrl-C cannot interrupt
  an `Event.wait()` without a timeout.
- **`--seeds` and `--seeds-file`** may be combined; their addresses are concatenated in that order.
- **Workload pacing** follows a fixed schedule (`start + i / rate`), so slow operations do not lower
  the average rate. Values in the random workload are `random.randrange(1_000_000)`.
- **stdout/stdin are reconfigured to UTF-8 and line-buffered**: on Windows, pipes otherwise use the
  locale code page, and buffered output would hide READY from the parent process.
- **`launch.py`** passes `--host <host-ip>` as well as `--advertise`, so `--host-ip 127.0.0.1` (the
  default) binds loopback only and triggers no firewall prompt. It starts peer 0, waits for its
  READY line, then starts the others (each waits for its predecessor's READY). Output after READY is
  echoed with an `[i]` prefix. On Ctrl-C it waits up to 5 s for the peers' graceful leaves, then
  terminates stragglers.
- **`status.py` row format**: `<id8>  <address>  entries=N tombstones=N hash=<12 hex> alive=N gone=N
  left=N` (counts exclude the peer itself), or `--------  <address>  UNREACHABLE`. It inserts the
  repo root into `sys.path` so it runs from any directory. No reachable peer counts as `DIVERGED`.
- **e2e tests** use the fast test timings, `--host 127.0.0.1`, and a reader thread per process.
  The counter test uses `--rate 200` so 200 increments take 1 s (the default 20/s would take 10 s).
  The op-log check runs its own scenario with `--exit-after-workload`, which also covers that flag.

### LAN validation tooling (phase 5)
- **`netcheck.py` timing.** One untimed warm-up `Status` call per address opens the connection
  (so connection setup does not inflate RTT); RTT uses `time.perf_counter()`, and the offset uses
  the wall-clock midpoint `t0_wall + rtt / 2`. Each peer's entry also carries `offset_error_ms`
  (half the min RTT, the bound on the offset error) and the number of successful samples.
- **`netcheck.py` output.** Writes `logs/offsets-<hostname>.json` relative to the current directory,
  like `peer.py`'s default `--log-dir logs`. Exits 0 if every address answered, 1 otherwise (the
  plan does not specify an exit code). Unreachable addresses are recorded as `{"reachable": false}`.
- **netcheck test** lives in `tests/test_e2e.py` (the tools' end-to-end file); the plan lists no
  phase 5 tests. On one machine it checks reachability, RTT ordering, |offset| < 50 ms, the
  UNREACHABLE row, and the JSON file.
- **Runbook choices.**
  - T5 is a separate run (T3 plus one `--drop-push-prob 1.0` peer) so its logs stay clean.
  - T6 crashes a workload peer with a hard kill by port (`Stop-Process` / `kill -9`), because a
    peer's REPL only starts after its workload; Ctrl-C would be a graceful leave, not a crash.
  - T7's leaver runs with a REPL and no workload, writes three unique `t7/*` keys, then `leave`s,
    so "its writes are present everywhere" can be checked exactly (the random workload's keys are
    shared and get overwritten).
  - T8's overwritten-key count is a short analysis script embedded in the runbook (run from a
    scratch file), not a new module. Final value per key = highest `(ts, writer)` over every
    logged `put`/`delete`, which is what converged peers hold.
  - The Mac port-reuse check (open item) is a checklist step.

### Measurement build (phase 6)
- **Byte counts** come from protobuf `ByteSize()` on the message actually sent (`push_send` once per
  batch; `sync` request and reply; `join` snapshot). Computing them costs a little CPU on every
  message; the cost is identical in every arm.
- **`stats`** is written by a fifth thread only when `stats_interval > 0` (library default 0;
  `peer.py` default 1.0). `os.times()` CPU on Windows advances in about 15.6 ms ticks, so CPU rates
  are only meaningful over intervals of a second or more.
- **Workload details.** `WORKLOAD_DONE n` counts every write issued, including counter increments.
  `--burst` applies to all workloads (random: K distinct keys per burst, so `--burst` ≤ `--keys`;
  fill: the next K keys; counter: K increments). `max_lag_ms` is the largest lateness of an
  operation's start against its due time. `LINGER_DONE` prints only when `--linger` > 0, while the
  `linger_end` event is always written. Values from `--value-size` are ASCII `"<index>:xxx…"` strings
  so their encoded size is exact. The reader uses a separate RNG (seeded from `--seed`), so turning
  reads on does not change the workload's key sequence.
- **M4 reader** gets `--duration 3600`: it reads until the sweep stops it, so reads cover the
  writer's whole run whatever the start-up skew. **M5b's joiner** runs no workload.
- **analyze.py rules.**
  - *Receivers* for delivery latency: every other replica whose log spans the write time. Writes
    a receiver never applied but already held a higher version of are "delivered by supersession";
    the rest are `not_delivered_pairs`.
  - *Undelivered writes* use survivors only (not crashed, still logging at the last write).
    A replica counts as crashed if it logged `crash` or has no `stop` line.
  - *Stale read* counts only when the missed write precedes the read by more than the error bound
    (conservative), and the age is from the oldest missed write.
  - *Concurrent overwrite* compares each write with the next higher version of its key only.
  - *Crash time* given with `--crash-time` is on the reference clock (a `time.time()` value).
  - *Partition*: unplug and replug times are the mean of the marks with that text; sides are the
    connected groups of mutually-alive replicas at mid-partition (so a three-way split is reported
    as three sides). Membership heal = slowest cross-side `alive` after replug; data heal = slowest
    cross-side apply of a write made during the partition.
  - *False suspicion*: a `gone` later followed by `alive` for the same peer on the same observer;
    those whose `gone` falls between unplug and replug + 1 s are counted as explained by the partition.
  - *Default reference IP*: `--ref-ip`, else the lowest local IP across the offset files, else the
    lowest host IP in the logs.
  - *Percentiles* use linear interpolation between closest ranks.
- **Measured on Windows (dry runs):** 64 B values at 1,000 writes/s were sustained (p50 delivery
  0.32 ms); 1 MB batches at 1,000/s saturated at about 2,560 writes/s with 16.8 s maximum lag, about
  34% of writes delivered by supersession and about 48% stale reads. These are dry-run numbers on an
  unrecorded commit, not baseline data.

### Variation 1: digest-first sync (`.claude/plan/V1_DIGEST_SYNC_PLAN.md`)

Built 2026-12-13 on the local branch `var-1-digest-sync` (from `baseline-v3`), phases V1.0-V1.4.
No deviations from the V1 plan (its §12 is empty). These are interpretations where it is loose:
- **`state_hash()` uses the cache in both modes.** V1 plan §5 makes `state_hash()` return
  `digest().hex()`, so on this branch `Status` calls (`status.py`, REPL `hash`) are cheaper than on
  `baseline-v3`, in full mode too. The measurement tools poll `Status` only before and after a run's
  window, so window metrics are not affected. The hash bytes are unchanged (pinned by
  `test_state_hash_known_value` and `test_digest_of_empty_store_is_sha256_of_nothing`).
- **`ms` in digest mode** (approved by the reviewer 2026-12-13). It is hashing time + the `Digest`
  call + the `Sync` call if one runs. Building the `Sync` request is not timed in either mode (the
  baseline's `ms` covers only the `Sync` call), so the arms stay comparable; timing the literal
  "whole round" would add encoding time to digest mode only.
- **A failed `Digest` call** logs `sync` with `ok=false`, `digest_match=null`, `sent=received=applied=0`,
  `sent_bytes=received_bytes=0`, `digest_bytes` = the request's size, and its `hash_ms`.
- **Matched rounds** log `sent`, `received`, `applied`, `sent_bytes` and `received_bytes` as 0
  (V1 plan §6.2). Full-mode `sync` lines carry `digest_match=null`, `digest_bytes=0`, `hash_ms=0.0`.
- **`hash_ms_p50`/`p95` in `analyze.py`** cover only rounds whose `digest_match` is not null (a
  digest exchange that got an answer). Full-mode zeros would otherwise drag the percentiles down.
  Failed `Digest` rounds still count toward `digest_bytes_total` and the byte totals.
- **`sync_mode` in `analyze.py`** comes from each replica's `start` event. If some replicas name a
  mode and others do not (old code), the run is `"mixed"` with a `mixed_sync_mode` flag.
- **Arms.** `sweep.ARM_FLAGS` is the single list of arms; `lanrun.py` reuses it. A `run` dict without
  `arm` (older coordinators, existing tests) is the baseline. Sessions T1-T7 never take arm flags:
  they validate the baseline, and V1 plan §8.2 sends the arm only with scenarios.
- **Mixed code is caught before a LAN run**: `lanrun.py run --check` already refuses laptops on
  different commits, so a laptop still on `baseline-v3` (which would silently ignore `arm`) cannot
  join a digest run. `analyze.py`'s `mixed`/`null` `sync_mode` is the second check.
- **Tests.** The 160 tests from `baseline-v3` are unchanged; the digest-mode replication tests
  repeat the mixed-workload body instead of parametrizing the existing test, to keep it untouched.
  On the Windows dev laptop the suite (196 tests) takes about 8 minutes, against about 2 minutes on
  the Mac; the time is in the live tests (store tests take about 3 s).

---

## 3. Platform findings

- **F1. Windows: refused connections are slow.** An RPC to a localhost port with no listener ran its
  full 2.0 s deadline (`DEADLINE_EXCEEDED`) rather than failing with `UNAVAILABLE`. Any first call to
  a dead peer costs its whole timeout on Windows. Drove D5 and D7; affects D6's trade-off.
- **F2. gRPC reconnect backoff.** Default backoff grows to 120 s; measured 6.6 s recovery after 20 s
  of failures. Drove D6.
- **F3. Python install.** On the Windows dev laptop, `winget` installs are blocked by organization
  policy (installer exit 1625). Python 3.13 was installed with Chocolatey (`choco install python313`),
  matching the existing 3.11 and 3.12 installs at `C:\Python3xx`.
- **F4. macOS wheels.** The pinned grpcio, grpcio-tools and protobuf ship cp313 macOS wheels only as
  `macosx_11_0_universal2`; the Intel Mac needs macOS 11 or later.
- **F5. Line endings.** Git on Windows (autocrlf) warns that LF will become CRLF in the working copy.
  Harmless: Python and the generated code do not care, and op logs are written with explicit `\n`.
- **F6. A newcomer briefly treats dead peers as alive (design behavior, not a bug).** A joining node
  copies every member row from the seed's snapshot, including rows of peers that are already gone.
  Under the §6.2 merge rule a newly learned row gets `last_change = now`, so the newcomer reports a
  dead peer as `alive` until `fail_timeout` passes without a heartbeat rise, and pushes and syncs to it
  meanwhile (which on Windows costs full timeouts, F1). Seen in the phase 4 crash test: right after
  joining, the newcomer showed `alive=3 gone=0` while the survivors showed `alive=2 gone=1`; all three
  agreed within `fail_timeout`. Candidate for discovery (join after a crash; a gone-status hint in the
  snapshot would be a variation, not baseline).

### macOS validation (2026-12-12)

Laptop 1: Intel i7-9750H, macOS 14.8.9, Python 3.13.7 (Homebrew), commit `41af098` (code identical to
`baseline-v1`; only `docs/next-steps.md` differs). All pinned wheels installed.

| Check | Result |
|---|---|
| `python -m pytest -q` | 139 passed in 41 s, then 10 of 10 further runs passed (37-41 s each) |
| Port-reuse check | **Failed** at `baseline-v1`: the second peer prints `READY` (F7). Fixed by D13 |
| T3-T7 rehearsed with the runbook's flags, six peers on loopback | All pass conditions met; every Ctrl-C was a clean leave |
| Crash detection (default timings, T6) | Survivors marked the killed peer gone after 5.8-6.1 s; no live peer was marked gone |
| Restart on the same port right after `kill -9` | Works, with a new replica id |
| Two of six peers suspended 15 s (`kill -STOP`/`-CONT`) | Marked gone; membership healed 2.6 s after resuming; converged |
| `launch.py` Ctrl-C in a terminal | All four peers left gracefully |
| M4 dry run (one repeat, 15 cells) | 15 of 15 OK, 6.2 MB (F10) |
| Logging cost | 22 us per op-log line |

Not covered: anything needing the LAN (T1, T2, T8, cross-laptop clock correction, what the Mac's
adapter does when unplugged), and M2/M3L, which the runbook assigns to laptop 2. The rehearsal does
not replace T3-T7 on the LAN.

- **F7. macOS: two peers can bind the same port.** Both print `READY` and neither reports an error;
  in the check, the second peer answered all six `Status` calls. A peer left over from an earlier
  session could therefore take a new peer's traffic. Fixed by D13.
- **F8. macOS refuses connections promptly.** An RPC to a closed localhost port failed with
  `UNAVAILABLE` in under 2 ms, against the full timeout on Windows (F1). Laptop 1 detects and skips
  a dead local process faster than laptops 2 and 3; keep this in mind when comparing M6 data by laptop.
- **F9. `clock_step` can be a false alarm.** The dry run's `v64-b1-r1000` cell was flagged with a
  66.9 ms jump. One op-log line was off and the next was back to normal: the process was paused
  between the `time.time()` and `time.monotonic()` calls in `OpLog.write`. A real step persists.
  Same-host metrics use `t_mono` and are unaffected. Fixed by D14.
- **F10. M4 saturates on the Mac in three cells**: `v65536-b1-r1000`, `v65536-b16-r100` and
  `v65536-b16-r1000` (maximum lag 0.7, 7.8 and 18.8 s; 51-73% of writes delivered by supersession).
  Expected (measurement plan section 10, decision 4). Every cell converged with no undelivered writes.
  These are dry-run numbers, not baseline data, and were not kept in the repo.
- **F11. `run.json` would nearly always say `dirty: true` (any OS).** `sweep.py` counted untracked files,
  so `hosts.txt` or an earlier run's uncommitted results set the flag even when the code is unmodified.
  Checked by creating `hosts.txt`. Fixed by D15.

---

## 4. Open items

- ~~Port reuse on macOS~~: fixed 2026-12-12 (F7, D13). **Still to do:** run the suite on Windows with the fix.
- ~~macOS test run~~: done 2026-12-12 (section 3, macOS validation).
- **LAN sessions T1–T8** are run by the team; results go in `docs/results/` for analysis.
- **Phase 6 collection** (measurement runbook) starts after T1–T8 pass, from the commit tagged
  `baseline-v3` (`baseline-v1` plus D13-D16; tag it once the suite passes on Windows).
- **Push and Sync to dead-but-not-yet-gone peers on Windows (known, unchanged).** Until a crashed
  peer is marked gone (up to `fail_timeout`, 5 s by default), the sync thread may pick it and wait the
  full `SYNC_TIMEOUT` (5 s) on Windows, skipping that many sync rounds; the sender waits up to
  `PUSH_TIMEOUT` (1 s) per batch for it, delaying pushes to the peers after it in the loop. The plan's
  timeouts are kept; stop is no longer affected (D7). Worth measuring in discovery (crash right after
  a write, join under heavy writes).
- ~~Join larger than 4 MB~~: done in phase 3 (`test_join_and_push_larger_than_grpc_default_limit`).
- **Variation 1 on the LAN.** `var-1-digest-sync` is on origin (pushed 2026-12-13; never merge it into
  `main`, which stays the baseline). Before the digest arm's M1/M6 runs, every laptop checks it out
  and runs the suite, the Mac included. Collection follows `docs/measurement-runbook.md`
  ("Variation 1 arm"), after the baseline dataset.
