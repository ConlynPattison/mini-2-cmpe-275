# Shared memory for pushes between peers on the same laptop: results

**Question.** Peers on one laptop send each other writes over gRPC in the baseline. Does replacing those pushes with a
shared-memory ring and a UDP "doorbell" make delivery faster and cheaper? Traffic between laptops stays on gRPC.

**Answer.** Yes. Writes reached the other peers on the laptop 1.3 to 7.6 times faster (median) in every normally loaded
single-laptop test, and about 10 times faster in the LAN runs. Peers used less CPU in every single-laptop test. The
advantage grows with the number of peers, shrinks for very large batches, and does not change delivery between laptops.
No write was lost with either transport.

## What was measured

| Scenario | Where | Runs per transport |
|---|---|---|
| M1: six peers writing steadily, two per laptop | three laptops on a LAN | 3 |
| M6a: the same layout, one peer crashes | three laptops on a LAN | 3 |
| M4: one writer, one receiver; six combinations of value size, batch and rate | Mac and laptop 2, each alone | 36 |
| M7: 2, 4 or 6 peers on one laptop, all writing and reading | Mac and laptop 2, each alone | 36 |

All 156 runs come from commit `97144e8` (tag `shm-v1`) on 2026-12-13, with the two transports taking turns. All
converged, with no undelivered writes. The Mac has an Intel i7 (12 threads) and runs macOS 14; laptop 2 runs Windows 11
(24 threads).

**How to read the numbers.** Each is the median of three runs. A difference counts only if the two transports' ranges do
not overlap at all. With three runs each, that still happens by chance in about 1 comparison in 10, so one isolated
small difference means little. The main results below repeat across sizes and on both laptops.

Full tables: [shm-comparison.md](shm-comparison.md).

## Is the comparison fair?

Before comparing, we checked that gRPC in this version behaves like the baseline ([shm-control.md](shm-control.md)).

- **M4: yes.** 86 of 96 comparisons show no clear difference. The other 10 are about what chance alone would give, and
  eight of them are 4% or less. Two are larger, both on the Mac: p99 delivery of 64-byte values (1.85 ms in the baseline,
  3.66 ms here) and stale reads with 8 KB values (0.02% and 0.21%).
- **LAN: gRPC was somewhat faster than in the baseline.** Median delivery between laptops was 9–12% lower in M1
  and M6a. We do not know why. The shared-memory runs alternated with these gRPC runs, so that comparison is not
  affected, but the shared-memory LAN runs should not be compared directly with the baseline.

## Results by hypothesis

### H1: at least twice as fast for values up to 64 KB. Mostly supported

Median delivery in M4 at 100 writes per second, in ms:

| Value size | Mac: gRPC | Mac: shared memory | Faster | Laptop 2: gRPC | Laptop 2: shared memory | Faster |
|---|---|---|---|---|---|---|
| 64 B | 1.49 | 0.578 | 2.6× | 0.91 | 0.38 | 2.4× |
| 1 KB | 1.09 | 0.347 | 3.2× | 0.917 | 0.392 | 2.3× |
| 8 KB | 0.993 | 0.508 | 1.95× | 0.948 | 0.413 | 2.3× |
| 64 KB | 1.18 | 0.596 | 1.97× | 1.16 | 0.641 | 1.8× |

The target is met in five of the eight cases and narrowly missed in three, including 64 KB on both laptops. Every case is
a clear difference.

### H2: about twice as fast for 1 MB batches. Weaker than predicted

With batches of sixteen 64 KB values, median delivery fell from 11.1 to 8.67 ms on the Mac (1.3×) and from 10.3 to
6.45 ms on laptop 2 (1.6×). The slowest deliveries gained more on laptop 2 (p99 2.4× lower) than on the Mac (1.4×). A
likely reason is that, for large batches, encoding and merging the data take most of the time, and both transports do
that work. We did not measure those steps separately.

### H3: the sender's cost grows more slowly as peers are added. Supported

Time the sender spends per write in M7, in ms:

| Laptop, value size | gRPC: 2 → 4 → 6 peers | Growth | Shared memory: 2 → 4 → 6 peers | Growth | Gap at 6 peers |
|---|---|---|---|---|---|
| Mac, 64 B | 1.73 → 3.51 → 5.87 | 3.4× | 0.15 → 0.26 → 0.41 | 2.7× | 14× |
| Mac, 64 KB | 3.26 → 7.75 → 12.0 | 3.7× | 0.42 → 0.75 → 1.06 | 2.5× | 11× |
| Laptop 2, 64 B | 1.49 → 3.38 → 4.79 | 3.2× | 0.12 → 0.20 → 0.24 | 2.0× | 20× |
| Laptop 2, 64 KB | 2.89 → 6.30 → 9.86 | 3.4× | 0.26 → 0.36 → 0.44 | 1.7× | 23× |

gRPC sends every write once per receiver. The ring stores it once and only rings a doorbell per receiver. The cost still
grows with shared memory, and on the Mac with 64-byte values the growth is not much slower, but it starts far lower.

The benefit reaches readers too. With six peers and 64 KB values, stale reads fell from 5.3% to 0.6% on the Mac and from
2.6% to 0.2% on laptop 2, and concurrent overwrites fell from 6.5% to 1.2% and from 3.1% to 0.4%.

### H4: delivery between laptops does not change. Supported

| M1, median delivery | gRPC | Shared memory | Verdict |
|---|---|---|---|
| Same laptop (the Mac's, laptop 2's and laptop 3's pairs together) | 6.41 ms | 0.61 ms | 10.5× lower |
| Same laptop, p99 | 37 ms | 2.45 ms | 15.1× lower |
| Between laptops | 6.35 ms | 6.82 ms | no clear difference |
| Between laptops, p99 | 36.2 ms | 30.6 ms | no clear difference |

M6a agrees: 9.7× lower on the same laptop, no clear difference between laptops.

### H5: under overload writes go faster, but readers are overrun and sync traffic rises. Partly supported

This is M4 with 64 KB values at 1,000 writes per second. Only the Mac was overloaded.

| | Mac: gRPC | Mac: shared memory | Laptop 2: gRPC | Laptop 2: shared memory |
|---|---|---|---|---|
| Writes achieved per second | 930 | 997 | 1,000 | 1,000 |
| Median delivery | 246 ms | 0.41 ms | 1.3 ms | 0.31 ms |
| p99 delivery | 547 ms | 105 ms | 101 ms | 26 ms |
| Stale reads | 67% | 10.5% | 6.4% | 1.4% |
| Sync traffic | 11.1 MB/s | 12.4 MB/s | 12.4 MB/s | 12.4 MB/s |

On the Mac, writes went 7% faster and sync traffic rose 12%, as predicted. Readers were **not** overrun: no run in the
whole dataset had a single overrun. The large drop in median delivery is the difference between a transport that falls
behind and builds a queue, and one that keeps up. It should not be quoted as a general speed-up. Laptop 2 kept up with
both transports, so it does not test this hypothesis.

## Crash behaviour

Nothing suggests that a crash is handled worse (M6a). No write was lost with either transport. The slowest peer noticed
the crash after 6.0 s (5.9–6.0) with gRPC and 6.4 s (5.7–7.9) with shared memory: no clear difference.

## Costs and oddities

- **Occasional late writes.** With two peers and 64-byte values (M7), the longest delay before a write was issued was
  higher with shared memory on both laptops: 56 ms against 6.4 ms on the Mac, and 8.3 ms against 4.7 ms on laptop 2. The
  difference is not clear with more peers, and the matching M4 test shows the opposite. We have not explained it.
- **Slower final convergence in M6a:** 28 ms against 11 ms after the last write. M1 shows no such difference.
- **CPU on the LAN.** The saving is clear in M6a (1.08×) but not in M1. In the single-laptop tests it is clear in every
  case, from 1.1× to 3.6×.
- **Start-up.** Peers use gRPC until they have opened each other's rings, which took up to 2.3 s. About 400 of 670,000
  same-laptop deliveries measured in the shared-memory runs therefore went over gRPC.

## Limits

- **This does not prove that shared memory itself is the cause.** We replaced gRPC with a ring *and* a doorbell, and part
  of the gain comes from skipping gRPC's own overhead. For small values that is probably most of it. Telling the two
  apart would need a third version that sends the data over plain UDP, which we did not build.
- **Reduced test set.** To save time, both laptops ran six of M4's 15 combinations and skipped M3L. The cells were chosen
  before those tests were run. Other write rates were therefore not compared.
- **One pair of runs was replaced.** During M1 repeat 2 the Mac's USB hub disconnected and cut its network for about
  6 seconds, which the macOS system log confirms. Both transports were run again ([details](M1/superseded/README.md)).
- **Few repeats and few machines:** three runs each, on two laptops for the single-laptop tests.

## Reproducing this

```bash
python tools/compare.py baseline grpc --scenario M1 --scenario M4 --scenario M6a   # shm-control.md
python tools/compare.py grpc shm                                                   # shm-comparison.md
```

Raw logs are not in git. The team keeps them in its Google Drive, under `shm-v1`.
