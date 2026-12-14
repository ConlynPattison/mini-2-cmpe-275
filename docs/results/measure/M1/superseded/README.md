# Replaced M1 runs (shared-memory variation)

These two runs are not used in any comparison. Both were replaced by runs made later the same day.

| Run | Transport | State | Replaced by |
|---|---|---|---|
| `20261213-154413-M1-r2-shm` | shm | Invalid: laptop 1 lost its network during the run | `shm/20261213-162537-M1-r2` |
| `20261213-154220-M1-r2-grpc` | grpc | Good | `grpc/20261213-162344-M1-r2` |

**What happened.** At 15:44:55 on 2026-12-13 the Mac's USB hub disconnected, and its Ethernet adapter went with it. The
link came back at 15:45:01. The macOS system log records "hardware connection lost" for the hub and `en7 link INACTIVE`,
then `ACTIVE`. Peers on laptop 1 and the other laptops marked each other as gone for a few seconds, so some writes took
seconds to arrive (p99 5.8 s on the same laptop, 8.6 s between laptops). The run still converged, and no write was lost.

**Why it was replaced.** The cause is outside the software and confirmed by the system log. It was not removed because
of its numbers alone. None of the LAN measurement runs
still in use, here or in the baseline, overlaps a drop of the Mac's link in that log.

**Why the good gRPC run was replaced too.** The runbook repeats a cell with both transports, so that each pair runs
back to back under the same conditions.
