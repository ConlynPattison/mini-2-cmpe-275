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

- `tools/shm_check.py` contains its own small copy of the ring protocol instead of importing `mini2/ring.py`. S0
  has to run before that module exists, and it tests the platform rather than our code.
