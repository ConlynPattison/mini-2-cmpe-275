# Mini 2 — Shared-Memory Variation Plan (Variation 2)

**Status: approved 2026-12-13, revised the same day to include the doorbell.** Section 10 lists one open question; it
does not block the build. This file is the spec for this variation, as `IMPLEMENTATION_PLAN.md` was for the
baseline. That plan's §8 working rules apply, plus the branch rules in §9 here.

**Branch:** `variation/shared-memory`, created from `baseline-v3`. It is never merged into `main`.

---

## 1. What we are building

In the baseline, every push goes over gRPC, even between two processes on the same laptop. This
variation changes one thing: **pushes between peers on the same laptop travel through shared memory.**

Each peer owns one ring buffer in shared memory and writes each batch into it once. Every other peer
on that laptop reads the batch from there. A tiny UDP packet, the **doorbell**, tells them there is something to
read; it carries no data. Everything else stays as it is:

| Traffic | Baseline | This variation |
|---|---|---|
| Push, same laptop | gRPC, one call per peer | **shared-memory ring, one write for all peers, plus a doorbell to each** |
| Push, other laptops | gRPC | gRPC |
| Sync, join, heartbeat, status | gRPC | gRPC |
| Merge rule, guarantees, op log | — | unchanged |

Every peer still both writes and reads. "Writer" and "reader" below describe a peer's role for one
particular ring: it is the writer of its own ring and a reader of the others.

The ring does not have to be perfectly reliable. Anything it misses is repaired by the existing sync.

## 2. Fixed decisions

| Topic | Decision |
|---|---|
| Wake-up | A **UDP doorbell** on the laptop's loopback address. Readers also check the rings every 50 ms, so a lost doorbell only costs that delay. |
| Pure-UDP arm | **Not built** (data sent in UDP packets, with no shared memory). §3 says what that costs the conclusions. |
| Switch | `--transport grpc\|shm`, default `grpc`. With `grpc`, this branch behaves exactly like the baseline. |
| Control | The `grpc` setting on this branch, run alongside `shm`. Its M4 results are also checked against the baseline's (§7.4). |
| Same laptop | Two peers are on the same laptop when the IP in their advertised addresses is the same. No change to `replica.proto` or the member table. |
| Payload | The same serialized `EntryBatch` bytes gRPC would send, so only the transport differs. |
| Ring | One per peer, 64 MiB, one writer, any number of readers. The writer never waits for readers. |
| Slow reader | A reader that is overrun skips to the newest data and immediately syncs with that writer. |
| Dependencies | None added. `multiprocessing.shared_memory` is in the standard library. |
| Platforms | x86-64 only, because the ring relies on x86 memory ordering. All three laptops qualify (Intel). `shm` refuses to start on anything else. |
| Timing | Build now. Collect data only after the baseline dataset is complete. |

**Differences from the design doc** ("Variation 2"): records are tracked by byte position instead of numbered
slots, so batches of any size fit; the doorbell carries no sequence number, because the ring already has the
position; peers recognize a shared laptop from the address, not a new membership field.

## 3. What to expect, and what we can claim

Throwaway probes on laptop 2 (Windows, i7-8700K, 2026-12-13) shaped the decisions above. They used two
bare processes with no merge and no op log, one run each, so they are **not results**.

| 100 pushes per second | gRPC | Ring with doorbell |
|---|---|---|
| Median delivery, 64 B | 0.44 ms | 0.12 ms |
| Median delivery, 64 KB | 0.63 ms | 0.26 ms |
| Median delivery, 1 MB | 4.9 ms | 2.3 ms |
| Sender's cost per 64 B push | 0.64 ms | 0.09 ms, of which about 0.05 ms is the doorbell |

**Why a doorbell and not polling.** A reader that sleeps between checks could not beat about 0.5 ms on Windows,
which is slower than gRPC for small values. One that never sleeps reached 0.04 ms but used a full core.

**Hypotheses to test:**

| # | Hypothesis |
|---|---|
| H1 | For values up to 64 KB, delivery on one laptop is at least twice as fast as gRPC. |
| H2 | For batches of about 1 MB, delivery is roughly twice as fast. |
| H3 | As peers are added to the laptop, the sender's cost per write grows much more slowly than with gRPC: one doorbell per peer instead of one full call. |
| H4 | Delivery between laptops does not change (M1). |
| H5 | Under overload the writer achieves a higher rate, because nothing slows it down, but readers are overrun and sync traffic rises. |

**What we may claim.** A win shows that *replacing gRPC with a shared-memory ring and a doorbell* helps on one
laptop. It does not show that shared memory itself is the cause: part of the gain comes from skipping gRPC's
own overhead, and for small values that is probably most of it. Separating the two needed the pure-UDP arm.
The report must say this.

## 4. Out of scope

The pure-UDP arm; sending any data in a doorbell; shared memory for sync, join or heartbeats; sharing the map
itself between processes; back-pressure from readers to the writer; ARM support; changes to merge
rules, timeouts, or existing scenario parameters.

## 5. Files

```
mini2/ring.py                    # new: RingWriter, RingReader
mini2/node.py                    # transport setting, ring thread, doorbell, per-peer choice in _push_batch
peer.py                          # --transport
tools/shm_check.py               # new: platform checks for S0
tools/sweep.py                   # --transport, scenario M7
tools/lanrun.py                  # --transport
tools/analyze.py                 # additions only (§7.3)
tools/compare.py                 # new: arm-versus-arm table
tests/test_ring.py               # new
tests/test_shm_replication.py    # new
tests/test_compare.py            # new
docs/shm-runbook.md              # new
docs/results/measure/SHM-REPORT.md   # new, written in S4
.claude/execution/shm-notes.md   # new: evidence, interpretations, platform findings
```

`RingWriter` and `RingReader` are the only new classes.

## 6. Design

### 6.1 The ring (`mini2/ring.py`)

```python
RING_CAPACITY = 64 * 1024 * 1024   # bytes of record space; a multiple of 8
HEADER_BYTES = 4096

class RingWriter:                                  # the peer's own ring
    def __init__(self, replica_id: str, doorbell_port: int, capacity: int = RING_CAPACITY): ...
    def write(self, data: bytes) -> bool           # False if the record is larger than capacity / 2
    def add_source(self, replica_id: str) -> bool  # list a writer we now read from; False if full
    def remove_source(self, replica_id: str) -> None
    def close(self) -> None

class RingReader:                                  # our view of another peer's ring
    def __init__(self, replica_id: str): ...       # raises OSError or ValueError if not ready yet
    def read(self) -> bytes | None                 # next record, or None if there is nothing new
    lost_bytes: int                                # total bytes skipped because we were overrun
    doorbell_port: int                             # where to ring the peer that owns this ring
    def drained(self) -> bool
    def lists(self, replica_id: str) -> bool       # does that peer read from replica_id?
    def close(self) -> None
```

**Name.** `m2` + the first 24 characters of the replica id. The full id does not fit: macOS allows about
31 characters.

**Header.** 64-bit words, each written by the owner only:

| Word | Meaning |
|---|---|
| 0 | Magic number, written last during setup. A reader that does not see it retries later. |
| 1 | Capacity. Readers use this, not the segment size, which the OS may round up. |
| 2 | `reserved`: the writer may be overwriting anything up to this position |
| 3 | `committed`: records are complete up to this position |
| 4 | Number of source slots used |
| 5 | The owner's doorbell port, set before the magic number |
| 16–511 | Source list: 248 slots of two words, the replica ids this peer reads from |

`reserved` and `committed` count bytes since the start and never wrap. A byte's place in the ring is its
position modulo the capacity.

**Record.** An 8-byte length, then the payload, padded to 8 bytes. A record may wrap around the end.

**Writing:** set `reserved` to the new end, copy the record, then set `committed` to the new end.

**Reading** at position `pos`:
1. Read `committed`. If it equals `pos`, there is nothing new.
2. Copy the length. If it is plausible, copy the payload.
3. Read `reserved`. If `reserved − pos` is greater than the capacity, the writer may have overwritten
   what was just copied: discard it, add the skipped bytes to `lost_bytes`, and move `pos` to `committed`.
4. Otherwise an implausible length means corruption (raise `ValueError`); else advance `pos` and return.

Step 3 is what makes this safe without a lock. **Never remove it or move it earlier.** In a stress run of
this exact protocol, about 1.6 million records were read with no torn record; with step 3 removed, about
3,700 were torn.

**Header words must be read and written through `memoryview.cast("Q")` on aligned offsets**, which does
each in one 8-byte access. `struct.pack_into("<Q")` writes byte by byte, and crashed the first probe with
a half-written header.

### 6.2 Who reads whose ring

The writer must know which peers read its ring, so it can skip gRPC for exactly those. Each peer
publishes that in the source list of **its own** ring, so every word still has a single writer.

For peer B to start reading from A:
1. B opens A's ring and sets its position to the current `committed`.
2. B adds A to its own source list.

Before each batch, A checks the source list of each same-laptop peer. If A is listed, that peer is served by
the ring; otherwise A uses gRPC. Because B set its position *before* listing A, no batch can fall between
the two. A batch that arrives both ways is harmless, because merging is idempotent.

A must have B's ring open to check this, and does, since every peer reads every other.

### 6.3 The doorbell

- In `shm` mode a peer opens a UDP socket on `127.0.0.1` with a port the OS picks, and publishes that port in its
  own ring's header. A writer has every local peer's ring open, so it knows every port. Nothing leaves the laptop.
- After a batch is committed to the ring, the writer sends a one-byte packet to each peer that reads it. The
  content is ignored: a woken reader checks every ring.
- No wake-up can be missed between "the ring is empty" and "wait": a packet that arrives in between is queued and
  ends the wait at once. A packet that is dropped costs at most one 50 ms wait.
- **Send and receive on separate sockets, and ignore send errors.** On Windows, sending to a port that has just
  closed makes the *next receive on the same socket* fail, so one crashed peer could break another's doorbell.

### 6.4 Changes to `Node`

```python
Node(..., transport: str = "grpc")
DOORBELL_WAIT = 0.05   # longest wait for a doorbell before checking the rings anyway
```

With `transport="grpc"` no ring, socket or thread is added, and every code path is the baseline's.

**Sending (`_push_batch`, sender thread).** Split the alive peers into ring peers and gRPC peers.
- Write the batch to the ring once if there is at least one ring peer, then ring each ring peer's doorbell.
- Send to the remaining peers over gRPC, as today. The ring write comes first, so a slow gRPC peer never
  delays a local one.
- If the record is too large for the ring, send it to everyone over gRPC.
- `drop_push_prob` is rolled once per batch for the ring, because one write serves every ring peer.

**The `ring` thread** (one per node) repeats:
1. Every 0.5 s: open the rings of alive same-laptop peers not yet open, and handle peers that have left.
2. For each open ring, read and merge up to 64 records, one merge per record, as a gRPC push does.
3. If no ring had data, wait for a doorbell, at most `DOORBELL_WAIT`.

If `lost_bytes` grew, it asks the sync thread to sync with that writer. The ring thread never makes an RPC
itself, because a slow sync would get it overrun again. If the thread fails, it first empties its source
list, so writers go back to gRPC.

**Sync thread.** It now also wakes for requested syncs, at most one waiting per writer. The periodic
schedule does not change. The reader has already moved to the newest record before it asks, and a writer
stores every entry before pushing it, so the sync covers everything skipped.

### 6.5 Lifecycle and failures

| Event | What happens |
|---|---|
| Peer starts | Creates its ring before it serves. Peers use gRPC for it until it lists them. |
| Graceful leave | The ring is flushed before the `left` announcement. Readers drain it, then close it. |
| Crash mid-write | `committed` was not advanced, so the partial record is never read. Earlier records stay readable, because readers still hold the memory. |
| Peer marked gone | Its ring stays open, in case the peer was only paused. |
| Doorbell lost | The reader finds the data at its next check, within 50 ms. |
| Reader paused or slow | The writer carries on. The reader is overrun, skips ahead, and syncs. |
| Ring missing or unreadable | That pair of peers uses gRPC. |
| Peers with different `--transport` | They find no ring and use gRPC. |

**Cleanup.** Windows frees a ring when the last process closes it. On macOS the name outlives a crash, so the
owner creates it with Python's default tracking, which removes it when the owner dies. Readers open it
with `track=False`; otherwise the first reader to exit would delete a ring still in use.

**Shutdown.** `stop()` joins the ring thread before closing the sockets and rings, and releases memory views first.

### 6.6 Op log

Existing fields keep their names and meanings. Additions:

| Event | Addition |
|---|---|
| `start` | `transport` |
| `push_send` | `via` (`"grpc"` or `"shm"`). There is still one line per receiving peer, so logging costs the same in both arms. |
| `apply` | `via`, for `source="push"`. `source` stays `"push"`, so the baseline's metrics need no change. |
| `sync` | `reason` (`"periodic"`, `"overrun"` or `"leave"`) |
| `ring` (new) | `state` (`"created"`, `"attached"`, `"detached"`, `"overrun"`, `"oversize"`, `"failed"`), `peer`, `lost_bytes` |

**`push_send.ms` is not comparable between arms.** For gRPC it includes the receiver's merge; for the ring it
is only the write and the doorbell. Compare **delivery latency** (write to apply) instead.

### 6.7 `peer.py`

`--transport grpc|shm`, default `grpc`.

## 7. Measurement

### 7.1 Arms

| Arm | Flags | Purpose |
|---|---|---|
| `grpc` | `--transport grpc` | Control, from the same commit as `shm` |
| `shm` | `--transport shm` | The variation |

### 7.2 Scenarios

Existing scenarios keep their exact parameters.

| Scenario | Where | Arms | Answers |
|---|---|---|---|
| M4 transport sweep | Mac and laptop 2 | `grpc`, `shm` | H1, H2, H5 |
| **M7 peers per laptop** (new) | Mac and laptop 2 | `grpc`, `shm` | H3 |
| M3L contention | laptop 2 | `grpc`, `shm` | Does delivery time change concurrent overwrites? |
| M1 steady state | LAN | `grpc`, `shm` | H4; a mix of local and remote peers |
| M6a crash | LAN | `grpc`, `shm` | Detection time and writes lost in a crash |

**Reduced on both laptops (2026-12-13, §11).** To save time, M3L is skipped and each laptop runs six of M4's 15 cells:

| Cells | Answers |
|---|---|
| `v64-b1-r100`, `v1024-b1-r100`, `v8192-b1-r100`, `v65536-b1-r100` | H1 |
| `v65536-b16-r10` | H2 |
| `v65536-b1-r1000` | H5 |

Both laptops still run all of M7 (H3), with both transports and three repeats everywhere.

M2, M3, M5 and M6b are skipped: they exercise sync, discovery or the network, not local pushes.

**M7.** 2, 4 or 6 peers on one laptop. Every peer writes **and** reads: `random`, rate 50, value size 64 or
65,536, keys 100, read rate 50, duration 20, linger 5. That is 6 cells, 3 repeats each. It exists because
M4 has only two peers, so every write has one recipient. gRPC sends a write once *per recipient* while the
ring writes it once in total and only rings a doorbell per peer. That difference only shows with more peers.

### 7.3 Tools

- **`sweep.py --transport grpc shm ...`** runs the listed arms **alternately within each cell and repeat**, so
  heat and background load affect them equally. The arm is recorded in `run.json` and the folder name.
- **`lanrun.py run --transport ...`** does the same for M1 and M6a.
- **`analyze.py`** gains delivery latency and push cost split by `via`, syncs by `reason`, and ring counts
  (overruns, lost bytes, oversize batches, time to attach). Existing metrics and their definitions do not
  change, and logs without the new fields still analyze as before.
- **`compare.py ARM_A ARM_B`** reads the `analysis.json` files and prints, per cell, the median and min–max
  range of each headline metric in both arms.

### 7.4 Rules for comparing

- **A difference counts only if the two arms' min–max ranges do not overlap.** Otherwise report "no clear
  difference".
- **Check the control first.** The `grpc` arm's M4 results must agree with the baseline's by the same rule. If
  not, find out why before comparing anything else.
- **Correctness comes before speed.** Every run must converge with no undelivered writes from live peers.

## 8. Phases

One phase at a time; stop and report after each, as in the baseline. Existing tests must keep passing.

### S0 — Platform check

Build `tools/shm_check.py`, which prints pass or fail for each check:
- an unrelated process can open a ring by name, at the planned name length;
- the §6.1 protocol survives a stress run with no torn records, and the version without step 3 fails;
- records stay readable after the writer is killed, and the name is then cleaned up;
- a doorbell wakes another process quickly, and is found by the 50 ms check when it is not sent;
- ringing a closed port does not break the sender's own doorbell.

Update `CLAUDE.md` on this branch to point to this plan.

**Done when** it passes on laptop 2 and on the Mac (a teammate runs it there). **If a check fails on either
OS, stop:** the design needs to change before anything is built on it.

### S1 — The ring

Build `mini2/ring.py`. Tests (`test_ring.py`):
- round trips from 1 byte to the size limit, including records that wrap; larger ones are refused;
- several readers each receive every record in order;
- an overrun reader reports the loss, resumes at the newest record, and never returns damaged data;
- a two-process stress test with a small ring and a slow reader;
- a writer killed mid-record leaves earlier records readable and the partial one invisible;
- opening a missing or half-initialized ring fails cleanly; the source list works and can fill up;
  the doorbell port is readable.

### S2 — Into the node

Build the `Node` and `peer.py` changes (§6.3–6.7). Tests (`test_shm_replication.py`):
- the plan's Phase 3 replication tests pass with `transport="shm"`;
- `transport="grpc"` creates no ring, no socket and no extra thread;
- same-laptop pushes are logged `via="shm"`; a peer with another IP, or another transport, gets gRPC;
- an idle peer receives a write well before the 50 ms check, and still receives it when doorbells are suppressed;
- no write is lost while peers are joining and attaching under load;
- with a small ring and a paused reader: an overrun, then a sync with `reason="overrun"`, then convergence;
- an oversize batch arrives over gRPC;
- crash and leave behave as in §6.5, and repeated start and stop leaves no ring behind.

### S3 — Measurement tools

Build §7.3, M7 and `docs/shm-runbook.md`. Tests: the new analysis output on hand-built logs, old logs still
giving the same metrics, `compare.py`'s overlap rule, and a small sweep that runs both arms.

**Done when** the suite passes on Windows and the Mac, and one M4 repeat of every arm runs on laptop 2 as a
dry run. Then tag **`shm-v1`**.

### S4 — Collect and report

**Starts only when** the baseline dataset is complete, its results are on this branch, and any later fixes on
`main` have been ported (§9).

The team runs the runbook from the tagged commit. Approximate time: M4 50 min and M7 20 min per laptop, M3L
25 min, M1 and M6a 1 hour. Claude Code then writes `SHM-REPORT.md`: the control check, each hypothesis with
its numbers and verdict, the limit on what we can claim (§3), and every flag raised.

## 9. Branch rules

- Nothing from this branch goes to `main`, including documents and results.
- Fixes on `main` are ported to this branch **by hand**, one at a time, each recorded in §11 with its commit. We
  expect few or none.
- If `main` gets a new baseline tag, port it and rerun the suite before collecting.
- If a bug in baseline code is found here, report it. It is fixed on `main` first, then ported.
- After `shm-v1`, changes to measured code need a new tag and a fresh collection of both arms.

## 10. Decisions and open questions

**Decided** (reviewer, 2026-12-13):
- M7 is included, to measure how each transport scales with the number of peers on one laptop.
- The UDP doorbell is part of this variation. Only the pure-UDP arm is out.
- With the doorbell in, the "constant polling" arm proposed for M4 is dropped. It only existed to show what
  polling gave up.
- This variation's raw logs (`logs.zip`, about 150 MB) are not committed. The team keeps them in shared storage; the
  small result files are committed. The baseline's logs are not affected.

**Still open:**

1. **Deadline.** When is the report due? It decides whether M3L and M6a should be cut first if time runs short.

## 11. Checklist and deviations

| Phase | Status | Reviewed |
|---|---|---|
| S0 Platform check | done: passes on laptop 2 (Windows) and the Mac | 2026-12-13 |
| S1 Ring | done; its tests pass on Windows and the Mac | 2026-12-13 |
| S2 Node integration | done; its tests pass on Windows and the Mac | 2026-12-13 |
| S3 Measurement tools | done: 225 tests pass on Windows and the Mac, M4 and M7 dry runs good; tagged `shm-v1` (`97144e8`) | 2026-12-13 |
| S4 Collect and report | collected 2026-12-13; report in `docs/results/measure/SHM-REPORT.md` | |

Deviations (append only):

| Phase | What changed from the plan | Why | Approved by |
|---|---|---|---|
| S3 | `analyze.py` also reports `sender_time` (time the sender spends per batch and per write), not listed in §7.3 | H3 is about the sender's cost, and no listed metric can show it: `push_send.ms` is not comparable between transports (§6.6) | Reviewer, 2026-12-13 |
| S3 | The LAN part may follow the baseline's LAN runs in the same sitting, before the rest of the baseline dataset is complete (§8, S4) | Sets up the network once. Nothing is compared until the baseline is complete | Reviewer, 2026-12-13 |
| S4 | Laptop 2 runs six of M4's 15 cells and no M3L (§7.2): 72 runs, about 33 minutes, instead of 144 and about 80. The cells were chosen before data collection began, when only dry runs existed | Not enough time on laptop 2. Every hypothesis is still tested on Windows. Lost: whether faster delivery changes concurrent overwrites (M3L), and how the other write rates behave on Windows | Reviewer, 2026-12-13 |
| S4 | The Mac runs the same reduced set as laptop 2: six M4 cells and all of M7, 72 runs. Decided after the LAN runs and before any M4 or M7 run | Time. Lost: how the other write rates behave on the Mac, and the control check for those nine cells | Reviewer, 2026-12-13 |
| S4 | M1 repeat 2 was run again with both transports; the first pair is in `M1/superseded/` | The Mac's USB hub disconnected during the shm run and cut its Ethernet for about 6 s (macOS system log) | Reviewer, 2026-12-13 |
| S4 | The test suite was not run again on the Mac before collecting | It had passed there on the same commit in S3 | Reviewer, 2026-12-13 |

Changes ported from `main`:

| `main` commit | What | Ported in |
|---|---|---|
| | | |
