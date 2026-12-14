# Variation 1, digest-first sync: results

**Question.** In the baseline, every sync round sends the whole map both ways, even when both peers already agree. In
digest mode a round first compares a 32-byte fingerprint (hash) of each map, and sends the maps only if they differ.
What does that save, and what does it cost?

**Answer.** It depends on whether the map is changing.

- **When writes stop, it removes almost all sync traffic.** A round costs 70 bytes whatever the map size, instead of up
  to 15 MB. Idle CPU on laptop 2 fell by up to 8 times.
- **Under steady writes to a small map (1,000 keys), it cut sync traffic by 30%.** We expected almost no saving.
- **While a large map (50,000 keys) was being filled quickly, it made delivery about 5 times slower.** We expected no
  change. The raw logs point to the cost of hashing the whole map again after every change.

No write was lost, and every run converged.

## What was measured

| Scenario | Where | Digest runs | Compared with |
|---|---|---|---|
| M1: six peers writing steadily for 60 s, then idle; 1,000 keys | three laptops on a LAN | 3 | 3 baseline runs |
| M2: one peer fills the map with 1,000, 10,000 or 50,000 keys, then three peers sit idle | laptop 2 | 9 | 9 baseline runs |
| M2, the same | the Mac | 9 | nothing: the baseline's M2 ran only on laptop 2 |

Digest runs come from commit `271781d` and baseline runs from `baseline-v3` (`f08fe59`), all on 2026-12-13. All 21 digest
runs used digest mode on every peer and had no flags.

**How to read the numbers.** Each is the median of three runs, with the range in brackets where it matters. A difference
counts only if the two ranges do not overlap. With three runs each that still happens by chance in about 1 comparison in
10, so a small isolated difference means little.

**The baseline was measured several hours earlier, not side by side.** On the LAN, unchanged gRPC code measured later that
day (the shared-memory variation's control runs) had about 10% lower latency and CPU use than the baseline. The M1 table
shows those runs as a second reference, and M1 differences of about that size are not treated as results.

## When nothing is being written

| | Sync traffic, baseline | Sync traffic, digest | CPU per peer, baseline | CPU per peer, digest |
|---|---|---|---|---|
| M2, 1,000 keys | 444 KB/s | 0.1 KB/s | 0.017 cores | 0.010 cores (1.8× lower) |
| M2, 10,000 keys | 4.2 MB/s | 0.1 KB/s | 0.074 cores | 0.010 cores (7.5× lower) |
| M2, 50,000 keys | 17.4 MB/s | 0.49 MB/s | 0.28 cores | 0.035 cores (8.0× lower) |
| M1 on the LAN | 871 KB/s | 0.2 KB/s | 0.035 cores | 0.023 cores (1.6× lower) |

Every difference here is clear. The baseline's cost grows with the map; the digest's hardly does, because the hash is
cached and reused until the map changes. A quiet round took about 1.6 ms at every size on laptop 2, against 343 ms for the
baseline at 50,000 keys.

The 0.49 MB/s at 50,000 keys comes from the two or three rounds just after the last write, when the maps still differed
and were sent in full. Every other round was 70 bytes.

The Mac agrees: 70 bytes per round, and about 0.1 KB/s at all three sizes.

## Under steady writes (M1)

| While writing | Baseline | gRPC again, later the same day | Digest |
|---|---|---|---|
| Sync traffic | 769 KB/s (765–779) | 768 KB/s (766–769) | **538 KB/s (518–604)** |
| Rounds where the hashes matched | – | – | 29% (20–32%) |
| Time per sync round | 33.7 ms | 32.0 ms | 48.2 ms |
| CPU per peer | 0.249 cores (0.244–0.276) | 0.228 cores (0.205–0.228) | 0.251 cores (0.251–0.260) |
| Delivery between laptops, median | 7.2 ms (6.9–7.2) | 6.3 ms (6.2–6.3) | 7.1 ms (6.8–7.6) |
| Delivery on the same laptop, p99 | 43 ms (43–46) | 37 ms (32–40) | 47 ms (47–49) |
| Converged after the last write | 13 ms | 14 ms | 15 ms |

- **Traffic fell 30%.** The plan expected the hashes almost never to match during writes. They matched in 29% of rounds,
  probably because at 120 writes per second, each delivered within milliseconds, there are short gaps in which two maps
  are equal.
- **Any cost is small and uncertain.** CPU and median delivery match the baseline, but are about 10% above the later gRPC
  runs. Same-laptop p99 is slightly above both. Without baseline
  runs made alongside the digest runs, we cannot tell a small cost from drift during the day.

## While filling a large map (M2, 50,000 keys)

One peer writes 5,000 keys per second for 10 seconds (laptop 2):

| While writing | Baseline | Digest |
|---|---|---|
| Delivery, median | 30 ms (22–31) | **153 ms (135–172)**, 5.1× slower |
| Delivery, p99 | 578 ms (394–613) | **1,228 ms (1,097–1,685)**, 2.1× slower |
| Converged after the last write | 0.42 s (0.22–0.58) | **1.18 s (0.97–1.72)**, 2.8× slower |
| Sync traffic | 9.7 MB/s | 6.2 MB/s, 1.6× lower |
| Writes that arrived by sync instead of push | 0% (0–0.6) | 6% (5–12) |

**The likely cause is hashing.** Any write makes the cached hash useless, so each round hashes the whole map again: about
130 ms per hash here, and about 240 ms on the Mac. When the hashes differ, the full exchange follows as well. The raw logs
of the three laptop 2 runs support this:

- Writes whose delivery overlapped a hash took 270–545 ms (median per run). The others took 9–11 ms, no slower than the
  baseline's 15–21 ms. (These use every write of the fill, so they differ slightly from the table.)
- Each push call took as long as in the baseline (2.8–2.9 ms), so the laptop itself was not slower.
- The Mac shows the same pattern.

This is strong evidence but not proof. Slow deliveries last longer, so they are also more likely to overlap a hash by
chance, and we did not run a version with the hashing removed. Hashing happens outside the store's lock, so the likely
conflict is over Python's interpreter lock, which lets only one thread run Python code at a time.

## Predictions against results

| The plan expected | Result |
|---|---|
| Large savings when idle | **Yes**, and larger for bigger maps |
| Little or no saving under steady writes | **Better than expected** on a small map: 30% less sync traffic |
| Hashes match in nearly every idle round | **Yes**: 97–100% |
| Hashes almost never match during writes | **No**: 29% in M1, about 25% in M2 |
| Delivery and convergence unchanged | **No clear change in median delivery or convergence in M1. Clearly worse** while filling a large map |

## When to use it

Digest mode suits maps that are idle much of the time, or small. It is a poor fit for a large map under heavy writing as
built here. Two known improvements were left out to keep this variation simple: a hash that is updated with each write
instead of recomputed, and sending only the differences when the hashes do not match.

## Limits

- The baseline was measured hours earlier, not alternated with digest runs (see above).
- Three runs per case. The slowdown was measured against a baseline on one laptop only.
- We tested 1,000, 10,000 and 50,000 keys, and only 50,000 while writing in M2, because the smaller fills finish too
  quickly to measure. We do not know at which size the slowdown begins.
- The optional crash and partition tests (M6a, M6b) were not run in digest mode.
