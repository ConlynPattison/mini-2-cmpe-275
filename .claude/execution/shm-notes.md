# Execution notes: shared-memory variation

Evidence, interpretations and platform findings for `.claude/plan/SHM_VARIATION_PLAN.md`. Deviations are
logged in that plan's §11, with any detail here. Baseline notes stay in `deviations.md`.

## S0: platform check

`python tools/shm_check.py`, about 20 seconds.

| Check | Laptop 2: Windows 10, i7-8700K, Python 3.13.17 (3 runs) | Laptop 1: macOS 14.8.9, i7-9750H, Python 3.13.7 (1 run) |
|---|---|---|
| Overall | ALL PASS | ALL PASS |
| x86-64 | yes | yes |
| Two unrelated processes open a 64 MiB ring by name, one after the other | ok | ok |
| Records read under overrun | 67,850–68,950 good, 9,164–9,830 overruns, **0 damaged** | 63,950 good, 6,440 overruns, **0 damaged** |
| Same test without the safety re-check (must fail) | 122,656–235,072 damaged | 5,209 damaged |
| Writer killed mid-record: finished records readable, unfinished one hidden, name removed | yes | yes |
| Doorbell wake-up, median / worst | 0.08 ms / 0.2 ms | 0.09 ms / 0.2 ms |
| Doorbell never sent: found by the reader's own check, worst | 60–63 ms | 41 ms |
| Ringing a dead peer | harmless | harmless |

On the Mac the killed writer's ring was removed by Python's tracker, which is what the plan relies on (§6.5).

## S1: the ring

`mini2/ring.py` and 19 tests. `test_ring.py` passed 10 of 10 repeat runs on Windows (before the last test was added).

To check the tests themselves, the ring was broken on purpose, one change at a time. Each was caught:

| Deliberate mistake | Tests that failed |
|---|---|
| No re-check after copying (plan §6.1, step 3) | 4 |
| Re-check compares with `committed` instead of `reserved` | 2 |
| Re-check off by one (`>=`) | 1 |
| Publishing a record before copying it | 1 (the two-process flood) |

Not exercised here: a reader process deleting the ring when it exits. Only macOS can show that;
`test_a_reader_process_exiting_does_not_remove_the_ring` covers it when the suite runs there.

**For S2:** after an overrun, `read()` returns None although the writer is probably still writing. The ring thread must
go on to its next pass, not treat it as idle. In a first version of the flood test a reader that paused 20 ms
after every None never caught up with a small ring.

## S2: into the node

`tests/test_shm_replication.py` (28 tests) passed 10 of 10 repeat runs on Windows. All 12 baseline replication tests also
run with `transport="shm"`.

**Deliberate mistakes.** Nine were tried, one at a time. Two were missed at first, because another mechanism covered
for them, and one was caught only by luck. Those three tests were rewritten; all nine are now caught: announcing a
ring before opening it, no sync after an overrun, sending over both transports, closing a departed peer's ring
unread, no doorbell, requested syncs starving periodic ones, accepting ARM, treating every peer as local, and
leaving rings open on stop.

**First look at speed.** One run per cell on laptop 2, uncommitted code. **Not results**, only a check that the approach
works with merging and logging in place:

| M4 cell | Transport | Writes/s achieved | Delivery p50 / p99 | Stale reads | CPU | Sender, per push |
|---|---|---|---|---|---|---|
| 64 B, 100/s | gRPC | 100 | 0.50 / 0.70 ms | 0.1% | 0.01 | 0.63 ms |
| | shm | 100 | 0.20 / 0.31 ms | 0.1% | 0.00 | 0.06 ms |
| 64 B, 1,000/s | gRPC | 1,000 | 0.32 / 0.63 ms | 0.4% | 0.13 | 0.44 ms |
| | shm | 1,000 | 0.13 / 0.25 ms | 0.5% | 0.03 | 0.04 ms |
| 64 KB, 100/s | gRPC | 100 | 0.65 / 37 ms | 0.2% | 0.13 | 0.71 ms |
| | shm | 100 | 0.35 / 14 ms | 0.1% | 0.06 | 0.09 ms |
| 1 MB batch, 100/s | gRPC | 1,600 | 3.9 / 68 ms | 9.6% | 0.61 | 1.2 ms |
| | shm | 1,600 | 1.6 / 20 ms | 2.6% | 0.31 | 0.22 ms |
| 1 MB batch, 1,000/s | gRPC | 2,458 | 16 / 208 ms | 45% | 0.88 | 8.9 ms |
| | shm | 3,311 | 1.7 / 20 ms | 6.7% | 0.66 | 0.47 ms |

- Every run converged with no undelivered write.
- **No reader was overrun, even in the overloaded cell.** H5 expected overruns. With 64 MiB the limit seems to be the
  writer's own speed, not the reader's.
- The first 0.2 s of each shm run still used gRPC, until the peers had opened each other's rings.
- "Sender, per push" is not comparable between the two (plan §6.6): gRPC waits for the receiver's merge.

**Mac (2026-12-13):** `tests/test_ring.py` and `tests/test_shm_replication.py` pass there too (47 passed, 32 s). That
includes the case only a Mac can fail, a reader process deleting the ring when it exits.

## S3: measurement tools

**Full suite before tagging `shm-v1`:** 225 passed on Windows (457 s) and on the Mac (177 s), both at `97144e8`'s code.

**Baseline metrics are unchanged.** 27 real M4 runs were analyzed with `baseline-v3`'s `analyze.py` and with this
branch's. No existing value differed; the only differences were the new fields.

**Dry run** on laptop 2: every M4 and M7 cell once with each transport, 42 runs, uncommitted code. All converged, with no
undelivered write, no flag and no overrun. **Not results:** one run per cell, so `compare.py` gives no verdict.

| Cell | Delivery p50, gRPC / shm (ms) | p99 (ms) | Sender time per write (ms) | Stale reads (%) | CPU (cores) |
|---|---|---|---|---|---|
| M4 64 B, 100/s | 0.51 / 0.21 | 0.8 / 0.7 | 0.68 / 0.07 | 0.0 / 0.1 | 0.02 / 0.00 |
| M4 8 KB, 1,000/s | 0.34 / 0.15 | 2.9 / 0.6 | 0.52 / 0.05 | 0.6 / 0.4 | 0.14 / 0.04 |
| M4 64 KB, 1,000/s | 0.42 / 0.19 | 56 / 15 | 0.60 / 0.07 | 2.3 / 0.7 | 0.34 / 0.15 |
| M4 1 MB batch, 100/s | 4.0 / 1.6 | 68 / 21 | 0.34 / 0.06 | 9.1 / 3.3 | 0.63 / 0.32 |
| M4 1 MB batch, 1,000/s (overload) | 18 / 1.8 | 303 / 19 | 0.28 / 0.06 | 53 / 5.7 | 0.90 / 0.65 |
| M7 2 peers, 64 B | 0.52 / 0.21 | 0.8 / 0.3 | 0.69 / 0.06 | 0.1 / 0.0 | 0.02 / 0.00 |
| M7 4 peers, 64 B | 1.09 / 0.23 | 2.4 / 0.4 | 1.75 / 0.12 | 0.1 / 0.0 | 0.10 / 0.00 |
| M7 6 peers, 64 B | 1.53 / 0.22 | 3.4 / 0.4 | 2.65 / 0.13 | 0.2 / 0.0 | 0.18 / 0.00 |
| M7 2 peers, 64 KB | 0.71 / 0.36 | 35 / 12 | 1.62 / 0.11 | 0.1 / 0.0 | 0.11 / 0.07 |
| M7 4 peers, 64 KB | 1.34 / 0.35 | 40 / 13 | 3.67 / 0.18 | 0.4 / 0.0 | 0.19 / 0.07 |
| M7 6 peers, 64 KB | 2.25 / 0.40 | 48 / 15 | 6.06 / 0.25 | 1.1 / 0.1 | 0.31 / 0.09 |

- **M7 shows what it was added for.** With gRPC, delivery and sender time grow with every peer, because the calls are
  made one after another. With the ring, delivery stays flat.
- **H5 is in doubt:** even the overloaded cell overran nobody (also seen in S2).
- In two M7 cells up to 0.12% of deliveries in the window still used gRPC: the window opens when the peers see each
  other, and the last ring can be opened a moment later. p99 was the same without them.
- **Size:** one repeat of M4 and M7 with both transports is 25 MB, almost all of it `logs.zip`. The full set (3 repeats,
  2 laptops) would be about 150 MB.

**How `sender_time` is computed.** A gRPC batch costs the sum of its calls, one per peer. A ring batch is written once, and
its log lines all repeat that one time, so it counts once. A test pins this, including a batch that uses both.

## Platform findings

- **SF1. Windows: never receive on the socket that sends doorbells.** After sending to a port that had just
  closed, the next receive on the same socket failed with `ConnectionResetError` (WinError 10054). With separate
  sockets, ringing a dead peer did no harm. This is why plan §6.3 requires two sockets.
- **SF2. Windows: a 50 ms wait takes about 60 ms.** A lost doorbell therefore costs up to about 60 ms there.
- **SF3. `struct.pack_into` is not safe for header words.** It writes byte by byte, and a reader saw a new
  sequence number with an old length. `memoryview.cast("Q")` is required (plan §6.1).

## Interpretations

- **Freed source slots are reused** (plan §6.1 only says the list has 248 slots), so the limit applies to peers read at
  the same time, not to every peer ever seen.
- **After an overrun the reader skips to the end of the ring**, as §6.1 says; the skipped records include the newest one,
  and the sync that follows brings it.
- `ring_name()` is a public function beside the two classes.
- **An unreadable ring** is given up for good, and the reader also asks for a sync with that peer (logged with
  `reason="overrun"`), since it cannot know what it missed.
- **`via` and `reason` are logged with `transport="grpc"` too**, so both arms write the same fields.
- **An arm named `grpc` or `shm` always runs with that transport**, in `sweep.py` and `lanrun.py`, even if it is given with
  `--arm`. A run can then never be stored under the wrong transport.
- **`compare.py` also refuses a verdict for fewer than three good runs**, and leaves out runs that failed, did not
  converge, or lost a write of a live peer. Plan §7.4 only gives the overlap rule and "correctness first".
- The baseline replication tests are reused as they are, by changing the helpers' default transport. "Another laptop"
  is simulated by advertising `localhost` instead of `127.0.0.1`: reachable, but a different address.

- `tools/shm_check.py` contains its own small copy of the ring protocol instead of importing `mini2/ring.py`. S0
  has to run before that module exists, and it tests the platform rather than our code.
