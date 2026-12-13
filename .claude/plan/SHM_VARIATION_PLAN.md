# Mini 2 — Shared-Memory Variation Plan (Variation 2)

**Status: approved 2026-12-13.** Section 10 lists two questions still open; neither blocks S0–S2.
This file is the spec for this variation, as `IMPLEMENTATION_PLAN.md` was for the baseline. That plan's §8
working rules apply, plus the branch rules in §9 here.

**Branch:** `variation/shared-memory`, created from `baseline-v3`. It is never merged into `main`.

---

## 1. What we are building

In the baseline, every push goes over gRPC, even between two processes on the same laptop. This
variation changes one thing: **pushes between peers on the same laptop travel through shared memory.**

Each peer owns one ring buffer in shared memory and writes each batch into it once. Every other peer
on that laptop reads the batch from there. Everything else stays as it is:

| Traffic | Baseline | This variation |
|---|---|---|
| Push, same laptop | gRPC, one call per peer | **shared-memory ring, one write for all peers** |
| Push, other laptops | gRPC | gRPC |
| Sync, join, heartbeat, status | gRPC | gRPC |
| Merge rule, guarantees, op log | — | unchanged |

Every peer still both writes and reads. "Writer" and "reader" below describe a peer's role for one
particular ring: it is the writer of its own ring and a reader of the others.

The ring does not have to be perfectly reliable. Anything it misses is repaired by the existing sync.

## 2. Fixed decisions

| Topic | Decision |
|---|---|
| Wake-up | Readers **poll**. There is no doorbell. A UDP doorbell is a stretch goal, only if time remains at the very end (§8, S5). |
| Pure-UDP arm | Not built. §3 says what that costs the conclusions. |
| Switch | `--transport grpc\|shm`, default `grpc`. With `grpc`, this branch behaves exactly like the baseline. |
| Control | The `grpc` setting on this branch, run alongside `shm`. Its M4 results are also checked against the baseline's (§7.4). |
| Same laptop | Two peers are on the same laptop when the IP in their advertised addresses is the same. No change to `replica.proto` or the member table. |
| Payload | The same serialized `EntryBatch` bytes gRPC would send, so only the transport differs. |
| Ring | One per peer, 64 MiB, one writer, any number of readers. The writer never waits for readers. |
| Slow reader | A reader that is overrun skips to the newest data and immediately syncs with that writer. |
| Dependencies | None added. `multiprocessing.shared_memory` is in the standard library. |
| Platforms | x86-64 only, because the ring relies on x86 memory ordering. All three laptops qualify (Intel). `shm` refuses to start on anything else. |
| Timing | Build now. Collect data only after the baseline dataset is complete. |

**Differences from the design doc** ("Variation 2"): no doorbell; records are tracked by byte position
instead of numbered slots, so batches of any size fit; peers recognize a shared laptop from the
address, not a new membership field.

## 3. What to expect, and what we can claim

Throwaway probes on laptop 2 (Windows, i7-8700K, 2026-12-13) shaped the decisions above. They used two
bare processes with no merge and no op log, one run each, so they are **not results**.

**Median delivery time of one push, 100 per second:**

| Batch | gRPC | Ring, poll every 0.5 ms | Ring, busy polling |
|---|---|---|---|
| 64 B | 0.44 ms | 0.53 ms | 0.04 ms |
| 64 KB | 0.63 ms | 0.55 ms | 0.20 ms |
| 1 MB | 4.9 ms | 2.3 ms | 2.2 ms |
| Sender's cost per 64 B push | 0.64 ms | 0.04 ms | 0.04 ms |
| Reader's polling CPU | ~0 | ~1–2% of a core | **100% of a core** |

- **Polling sets a floor.** On Windows a 0.1 ms sleep took as long as a 0.5 ms one, so about 0.5 ms is
  the best a sleeping reader does there. The Mac is not measured yet (S0).
- **Spinning briefly after each message is not a free middle ground.** It only cut latency at message rates
  where it also kept a core about 99% busy. The plan uses a fixed interval instead.

**Hypotheses to test:**

| # | Hypothesis |
|---|---|
| H1 | For small values, delivery is **no faster** than gRPC, and may be slightly slower. |
| H2 | For batches of about 1 MB, delivery is roughly twice as fast. |
| H3 | The sender's cost per write stays flat as peers are added to the laptop. With gRPC it grows with every peer. |
| H4 | Delivery between laptops does not change (M1). |
| H5 | Busy polling shows the latency a doorbell could approach, at the price of a full core per peer. |
| H6 | Under overload the writer achieves a higher rate, because nothing slows it down, but readers are overrun and sync traffic rises. |

**What we may claim.** A win shows that *replacing gRPC with a shared-memory ring* helps on one laptop.
It does not show that shared memory itself is the cause: part of the gain may come from skipping
gRPC's own overhead. Separating the two needed the UDP arm. The report must say this.

## 4. Out of scope

The UDP arm; the doorbell (except S5); shared memory for sync, join or heartbeats; sharing the map
itself between processes; back-pressure from readers to the writer; ARM support; changes to merge
rules, timeouts, or existing scenario parameters.

## 5. Files

```
mini2/ring.py                    # new: RingWriter, RingReader
mini2/node.py                    # transport setting, ring thread, per-peer choice in _push_batch
peer.py                          # --transport, --poll-interval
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
    def __init__(self, replica_id: str, capacity: int = RING_CAPACITY): ...
    def write(self, data: bytes) -> bool           # False if the record is larger than capacity / 2
    def add_source(self, replica_id: str) -> bool  # list a writer we now read from; False if full
    def remove_source(self, replica_id: str) -> None
    def close(self) -> None

class RingReader:                                  # our view of another peer's ring
    def __init__(self, replica_id: str): ...       # raises OSError or ValueError if not ready yet
    def read(self) -> bytes | None                 # next record, or None if there is nothing new
    lost_bytes: int                                # total bytes skipped because we were overrun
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

### 6.3 Changes to `Node`

```python
Node(..., transport: str = "grpc", poll_interval: float = 0.0005)
```

With `transport="grpc"` no ring is created, no thread is added, and every code path is the baseline's.

**Sending (`_push_batch`, sender thread).** Split the alive peers into ring peers and gRPC peers.
- Write the batch to the ring once if there is at least one ring peer.
- Send to the remaining peers over gRPC, as today. The ring write comes first, so a slow gRPC peer never
  delays a local one.
- If the record is too large for the ring, send it to everyone over gRPC.
- `drop_push_prob` is rolled once per batch for the ring, because one write serves every ring peer.

**The `ring` thread** (one per node) repeats:
1. Every 0.5 s: open the rings of alive same-laptop peers not yet open, and handle peers that have left.
2. For each open ring, read and merge up to 64 records, one merge per record, as a gRPC push does.
3. If no ring had data, sleep `poll_interval`. With 0 it yields and loops: busy polling.

If `lost_bytes` grew, it asks the sync thread to sync with that writer. The ring thread never makes an RPC
itself, because a slow sync would get it overrun again. If the thread fails, it first empties its source
list, so writers go back to gRPC.

**Sync thread.** It now also wakes for requested syncs, at most one waiting per writer. The periodic
schedule does not change. The reader has already moved to the newest record before it asks, and a writer
stores every entry before pushing it, so the sync covers everything skipped.

### 6.4 Lifecycle and failures

| Event | What happens |
|---|---|
| Peer starts | Creates its ring before it serves. Peers use gRPC for it until it lists them. |
| Graceful leave | The ring is flushed before the `left` announcement. Readers drain it, then close it. |
| Crash mid-write | `committed` was not advanced, so the partial record is never read. Earlier records stay readable, because readers still hold the memory. |
| Peer marked gone | Its ring stays open, in case the peer was only paused. |
| Reader paused or slow | The writer carries on. The reader is overrun, skips ahead, and syncs. |
| Ring missing or unreadable | That pair of peers uses gRPC. |
| Peers with different `--transport` | They find no ring and use gRPC. |

**Cleanup.** Windows frees a ring when the last process closes it. On macOS the name outlives a crash, so the
owner creates it with Python's default tracking, which removes it when the owner dies. Readers open it
with `track=False`; otherwise the first reader to exit would delete a ring still in use.

**Shutdown.** `stop()` joins the ring thread before closing any ring, and releases memory views first.

### 6.5 Op log

Existing fields keep their names and meanings. Additions:

| Event | Addition |
|---|---|
| `start` | `transport`, `poll_interval` |
| `push_send` | `via` (`"grpc"` or `"shm"`). There is still one line per receiving peer, so logging costs the same in both arms. |
| `apply` | `via`, for `source="push"`. `source` stays `"push"`, so the baseline's metrics need no change. |
| `sync` | `reason` (`"periodic"`, `"overrun"` or `"leave"`) |
| `ring` (new) | `state` (`"created"`, `"attached"`, `"detached"`, `"overrun"`, `"oversize"`, `"failed"`), `peer`, `lost_bytes` |

**`push_send.ms` is not comparable between arms.** For gRPC it includes the receiver's merge; for the ring it
is only the write. Compare **delivery latency** (write to apply) instead.

### 6.6 `peer.py`

`--transport grpc|shm` (default `grpc`) and `--poll-interval SECONDS` (default 0.0005; 0 = busy polling).

## 7. Measurement

### 7.1 Arms

| Arm | Flags | Purpose |
|---|---|---|
| `grpc` | `--transport grpc` | Control, from the same commit as `shm` |
| `shm` | `--transport shm` | The variation |
| `shm-busy` | `--transport shm --poll-interval 0` | Latency floor (H5), M4 only |

### 7.2 Scenarios

Existing scenarios keep their exact parameters.

| Scenario | Where | Arms | Answers |
|---|---|---|---|
| M4 transport sweep | Mac and laptop 2 | all three | H1, H2, H5, H6 |
| **M7 peers per laptop** (new) | Mac and laptop 2 | `grpc`, `shm` | H3 |
| M3L contention | laptop 2 | `grpc`, `shm` | Does delivery time change concurrent overwrites? |
| M1 steady state | LAN | `grpc`, `shm` | H4; a mix of local and remote peers |
| M6a crash | LAN | `grpc`, `shm` | Detection time and writes lost in a crash |

M2, M3, M5 and M6b are skipped: they exercise sync, discovery or the network, not local pushes.

**M7.** 2, 4 or 6 peers on one laptop. Every peer writes **and** reads: `random`, rate 50, value size 64 or
65,536, keys 100, read rate 50, duration 20, linger 5. That is 6 cells, 3 repeats each. It exists because
M4 has only two peers, so every write has one recipient. gRPC sends a write once *per recipient* while the
ring writes it once in total, and that difference only shows with more peers.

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
- how long `time.sleep` really takes at 0.1, 0.5 and 1 ms.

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
- opening a missing or half-initialized ring fails cleanly; the source list works and can fill up.

### S2 — Into the node

Build the `Node` and `peer.py` changes (§6.3–6.6). Tests (`test_shm_replication.py`):
- the plan's Phase 3 replication tests pass with `transport="shm"`;
- `transport="grpc"` creates no ring and no extra thread;
- same-laptop pushes are logged `via="shm"`; a peer with another IP, or another transport, gets gRPC;
- no write is lost while peers are joining and attaching under load;
- with a small ring and a paused reader: an overrun, then a sync with `reason="overrun"`, then convergence;
- an oversize batch arrives over gRPC;
- crash and leave behave as in §6.4, and repeated start and stop leaves no ring behind.

### S3 — Measurement tools

Build §7.3, M7 and `docs/shm-runbook.md`. Tests: the new analysis output on hand-built logs, old logs still
giving the same metrics, `compare.py`'s overlap rule, and a small sweep that runs both arms.

**Done when** the suite passes on Windows and the Mac, and one M4 repeat of every arm runs on laptop 2 as a
dry run. Then tag **`shm-v1`**.

### S4 — Collect and report

**Starts only when** the baseline dataset is complete, its results are on this branch, and any later fixes on
`main` have been ported (§9).

The team runs the runbook from the tagged commit. Approximate time: M4 75 min and M7 20 min per laptop, M3L
25 min, M1 and M6a 1 hour. Claude Code then writes `SHM-REPORT.md`: the control check, each hypothesis with
its numbers and verdict, the limit on what we can claim (§3), and every flag raised.

### S5 — Stretch: doorbell

Only if S4 is finished and time remains. Each peer listens on a UDP port, and a writer sends a small packet
after each ring write so a sleeping reader wakes at once. In the probe this cut 64 B delivery from 0.53 ms
to 0.12 ms without using a core. It needs its own short design and approval first.

## 9. Branch rules

- Nothing from this branch goes to `main`, including documents and results.
- Fixes on `main` are ported to this branch **by hand**, one at a time, each recorded in §11 with its commit. We
  expect few or none.
- If `main` gets a new baseline tag, port it and rerun the suite before collecting.
- If a bug in baseline code is found here, report it. It is fixed on `main` first, then ported.
- After `shm-v1`, changes to measured code need a new tag and a fresh collection of both arms.

## 10. Decisions and open questions

**Decided:** M7 is included (reviewer, 2026-12-13), to measure how each transport scales with the number of
peers on one laptop.

**Still open:**

1. **The `shm-busy` arm (§7.1).** Include it? *Recommended:* with the doorbell deferred, it is the only evidence of
   how much latency polling gives up. It costs about 25 minutes per laptop.
2. **Deadline.** When is the report due? It decides whether S5 is realistic, and whether M3L and M6a should be
   cut first if time runs short.

## 11. Checklist and deviations

| Phase | Status | Reviewed |
|---|---|---|
| S0 Platform check | not started | |
| S1 Ring | not started | |
| S2 Node integration | not started | |
| S3 Measurement tools | not started | |
| S4 Collect and report | blocked on the baseline dataset | |
| S5 Doorbell (stretch) | deferred | |

Deviations (append only):

| Phase | What changed from the plan | Why | Approved by |
|---|---|---|---|
| | | | |

Changes ported from `main`:

| `main` commit | What | Ported in |
|---|---|---|
| | | |
