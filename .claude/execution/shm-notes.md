# Execution notes: shared-memory variation

Evidence, interpretations and platform findings for `.claude/plan/SHM_VARIATION_PLAN.md`. Deviations are
logged in that plan's §11, with any detail here. Baseline notes stay in `deviations.md`.

## S0: platform check

`python tools/shm_check.py`, about 20 seconds.

| Check | Laptop 2: Windows 10, i7-8700K, Python 3.13.17 (3 runs) | Mac |
|---|---|---|
| x86-64 | yes | **not run yet** |
| Two unrelated processes open a 64 MiB ring by name, one after the other | ok | |
| Records read under overrun | 67,850–68,950 good, 9,164–9,830 overruns, **0 damaged** | |
| Same test without the safety re-check (must fail) | 122,656–235,072 damaged | |
| Writer killed mid-record: finished records readable, unfinished one hidden, name removed | yes | |
| Doorbell wake-up, median / worst | 0.08 ms / 0.2 ms | |
| Doorbell never sent: found by the reader's own check, worst | 60–63 ms | |
| Ringing a dead peer | harmless | |

On the Mac, Python may print a "leaked shared_memory objects" warning. That is its tracker removing the killed
writer's ring, which is what the plan relies on (§6.5).

## Platform findings

- **SF1. Windows: never receive on the socket that sends doorbells.** After sending to a port that had just
  closed, the next receive on the same socket failed with `ConnectionResetError` (WinError 10054). With separate
  sockets, ringing a dead peer did no harm. This is why plan §6.3 requires two sockets.
- **SF2. Windows: a 50 ms wait takes about 60 ms.** A lost doorbell therefore costs up to about 60 ms there.
- **SF3. `struct.pack_into` is not safe for header words.** It writes byte by byte, and a reader saw a new
  sequence number with an old length. `memoryview.cast("Q")` is required (plan §6.1).

## Interpretations

- `tools/shm_check.py` contains its own small copy of the ring protocol instead of importing `mini2/ring.py`. S0
  has to run before that module exists, and it tests the platform rather than our code.
