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

---

## 3. Platform findings

- **F1. Windows: refused connections are slow.** An RPC to a localhost port with no listener ran its
  full 2.0 s deadline (`DEADLINE_EXCEEDED`) rather than failing with `UNAVAILABLE`. Any first call to
  a dead peer costs its whole timeout on Windows. Drove D5; affects D6's trade-off.
- **F2. gRPC reconnect backoff.** Default backoff grows to 120 s; measured 6.6 s recovery after 20 s
  of failures. Drove D6.
- **F3. Python install.** On the Windows dev laptop, `winget` installs are blocked by organization
  policy (installer exit 1625). Python 3.13 was installed with Chocolatey (`choco install python313`),
  matching the existing 3.11 and 3.12 installs at `C:\Python3xx`.
- **F4. macOS wheels.** The pinned grpcio, grpcio-tools and protobuf ship cp313 macOS wheels only as
  `macosx_11_0_universal2`; the Intel Mac needs macOS 11 or later.
- **F5. Line endings.** Git on Windows (autocrlf) warns that LF will become CRLF in the working copy.
  Harmless: Python and the generated code do not care, and op logs are written with explicit `\n`.

---

## 4. Open items

- **Port reuse on macOS (unverified).** gRPC sets `SO_REUSEPORT` on platforms that support it, which
  may let two peers bind the same port on the Mac without an error, splitting traffic. Check on the
  Mac in phase 4/5; if confirmed, the fix is the server option `("grpc.so_reuseport", 0)`, which would
  need reviewer approval.
- **Join larger than 4 MB.** Test D4 end-to-end in phase 3 once `put` exists.
- **Push and Sync to dead peers on Windows.** Measure in phase 3 how `PUSH_TIMEOUT` and
  `SYNC_TIMEOUT` interact with F1 and D6 (sender-queue backlog, sync round length).
