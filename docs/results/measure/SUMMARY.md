# Baseline results

These are the headline numbers for the unmodified system, and the reference for both variations. Every number is
computed from the stored runs' `analysis.json` files.

**In short**
- **It is correct.** In all 131 good runs every peer ended with the same map, and no write was lost. Sessions T1–T7 pass.
- **Delivery is fast under normal load:** about 7 ms between laptops, and about 1 ms between two
  peers alone on one laptop (M4). Same-laptop delivery is also about 7 ms when six peers are busy on the LAN (M1).
- **Idle peers still do a lot of work.** They keep sending each other the whole map, up to 17 MB/s with 50,000 keys. This
  is what digest-first sync (Variation 1) targets.
- **Large values at high rates overload it.** Delivery then takes hundreds of milliseconds and most reads are stale. This
  is where the shared-memory variation helps most.

## How to read the numbers

- Each figure is the **median of the repeats, with the lowest and highest in brackets**. There are three repeats, or five
  for M5a. Percentiles are computed within each run and never pooled across runs.
- **p50** is the median delivery time and **p99** the time that 99% of deliveries beat.
- **Stale reads** are reads that returned an old value although a newer write had already been made elsewhere.
- Code: tag `baseline-v3` (`f08fe59`), collected on 2026-12-13. Laptop 1 is a Mac (Intel i7, 12 threads, macOS 14.8.9).
  Laptop 2 (24 threads) and laptop 3 (8 threads) run Windows 11.

## M1: steady state on the LAN

Six peers, two per laptop. Each writes 20 times and reads 20 times per second for 60 s over 1,000 keys.

| Metric | Same laptop | Between laptops |
|---|---|---|
| Delivery p50 (ms) | 7.12 (6.06–7.44) | 7.22 (6.91–7.24) |
| Delivery p95 (ms) | 18.9 (18.3–20.5) | 17.9 (16.1–18.2) |
| Delivery p99 (ms) | 43.2 (42.8–45.8) | 38.2 (35.9–45.6) |

| Metric | While writing | Idle |
|---|---|---|
| Sync traffic, all peers (KB/s) | 769 (765–779) | 871 (862–872) |
| Data per sync round (KB) | 291 (290–291) | 298 (297–298) |
| Time per sync round (ms) | 33.7 (33.7–33.9) | 38.4 (34.4–40.4) |
| CPU per peer (cores) | 0.249 (0.244–0.276) | 0.0353 (0.0349–0.0357) |

Stale reads: 0.0657 (0.0191–0.104)% of reads. Concurrent overwrites: 0.113 (0.029–0.242)% of writes. Converged 12.8 (12.5–14.4) ms after the last write.

## M2: cost of syncing an idle map

Three peers on laptop 2, after one has filled the map with 100-byte values. Each peer syncs the full map with a random
peer every 2 seconds, even when nothing has changed.

| Keys | Data per round, both ways | Time per round (ms) | Sync traffic (KB/s) | CPU per peer (cores) |
|---|---|---|---|---|
| 1,000 | 0.298 MB | 7.5 (7.47–7.51) | 444 | 0.0173 (0.0166–0.0179) |
| 10,000 | 3 MB | 67.6 (67.5–71.1) | 4,209 (4,156–4,255) | 0.0742 (0.0702–0.0817) |
| 50,000 | 15.1 MB | 343 (338–356) | 17,389 (16,140–17,402) | 0.276 (0.259–0.31) |

The cost grows with the size of the map, not with how much changed. While the 50,000 keys were being written, delivery
took 30 (22.2–31.1) ms at p50 and 578 (394–613) ms at p99.

## M3 and M3L: many peers writing the same few keys

Every peer writes to the same 10 keys. A *concurrent overwrite* replaces a write its author had not yet seen. An
*inversion* is an overwrite whose winner was actually written earlier than the write it replaced.

| Scenario | Writes per peer per s | Concurrent overwrites (% of writes) | Inversions (count) | Delivery, same laptop, p50 (ms) | Delivery, other laptops, p50 (ms) |
|---|---|---|---|---|---|
| M3: LAN, 6 peers | 2 | 4.78 (1.43–4.99) | 9 (5–19) | 9.88 (9.47–10) | 7.9 (7.87–8.58) |
| M3: LAN, 6 peers | 10 | 6.95 (5.61–8.19) | 71 (22–186) | 9.28 (7.47–9.56) | 7.09 (6.61–7.76) |
| M3: LAN, 6 peers | 50 | 14.6 (11.4–19.7) | 531 (397–1,194) | 5.69 (4.46–6.26) | 4.84 (4.68–6.16) |
| M3L: laptop 2, 3 peers | 2 | 0 (0–1.15) | 0 (0–4) | 1.99 (1.98–2.05) | – |
| M3L: laptop 2, 3 peers | 10 | 0 | 0 | 1.9 (1.84–2.17) | – |
| M3L: laptop 2, 3 peers | 50 | 0.103 (0–2.3) | 2 (0–8) | 1.65 (1.61–1.67) | – |

On the LAN, overwrites become more common as the write rate rises. They are rare on one laptop, where there are half as
many peers and writes arrive several times faster.

## M4: one writer and one reader on the same laptop

The writer sends batches of one or 16 values at three rates. † marks cases where the writer could not keep up with the
requested rate; those show the overload limit, not normal delivery. *Largest lag* is the furthest the writer fell behind
its schedule.

**Laptop 1 (Mac)**

| Value size × batch, batches per s | Delivery p50 (ms) | Delivery p99 (ms) | Stale reads (%) | Writes achieved (per s) | Largest lag (ms) | CPU (cores) |
|---|---|---|---|---|---|---|
| 64 B × 1, 10 | 1.05 (1.01–1.2) | 1.8 (1.74–1.85) | 0 (0–0.0208) | 10 | 15.1 (5.08–24.6) | 0.0469 (0.0436–0.0477) |
| 64 B × 1, 100 | 1.42 (1.36–1.49) | 1.85 (1.73–1.86) | 0.0625 (0.0208–0.125) | 100 | 60.7 (6.68–61.6) | 0.171 (0.17–0.177) |
| 64 B × 1, 1,000 | 0.482 (0.473–0.482) | 2.12 (1.54–2.58) | 0.354 (0.292–0.812) | 1,000 | 65.7 (64.9–90.5) | 0.645 (0.624–0.647) |
| 1 KB × 1, 10 | 1.27 (1.04–1.5) | 1.87 (1.84–2.8) | 0 | 10 | 25.7 (15.3–67.5) | 0.0492 (0.0452–0.0518) |
| 1 KB × 1, 100 | 1.11 (0.785–1.17) | 50.1 (3.18–50.8) | 0.208 (0.0208–0.312) | 100 | 92.6 (29.9–116) | 0.146 (0.116–0.147) |
| 1 KB × 1, 1,000 | 0.596 (0.508–0.881) | 5.95 (3.79–8.27) | 0.979 (0.667–1.12) | 1,000 | 76.3 (68.4–81) | 0.701 (0.664–0.727) |
| 8 KB × 1, 10 | 1.06 (1–1.36) | 2.08 (1.93–2.63) | 0.0208 (0–0.0208) | 10 | 37.1 (5.09–64) | 0.0501 (0.0448–0.054) |
| 8 KB × 1, 100 | 0.68 (0.658–1.36) | 3.44 (1.74–3.74) | 0.0208 (0.0208–0.0417) | 100 | 7.58 (6.87–50.6) | 0.11 (0.108–0.182) |
| 8 KB × 1, 1,000 | 0.507 (0.496–0.533) | 5.58 (5.49–15.2) | 0.479 (0.417–1.04) | 1,000 | 73.7 (67.4–112) | 0.676 (0.674–0.681) |
| 64 KB × 1, 10 | 1.18 (1.09–1.2) | 25.3 (25–27.9) | 0.0209 (0–0.0417) | 10 | 26.1 (24.3–31.8) | 0.111 (0.108–0.113) |
| 64 KB × 1, 100 | 1.15 (1.13–1.21) | 53.2 (48.3–56.7) | 0.396 (0.271–0.458) | 100 | 36.9 (32.6–40.3) | 0.256 (0.254–0.262) |
| 64 KB × 1, 1,000 † | 246 (133–299) | 1,306 (417–1,552) | 70.9 (56.1–72.2) | 946 (925–989) | 1,137 (346–1,570) | 0.724 (0.711–0.731) |
| 64 KB × 16, 10 | 10.7 (10.1–10.9) | 77.9 (69.4–85.8) | 1.6 (1.52–1.65) | 160 | 73.1 (21.9–85) | 0.228 (0.206–0.231) |
| 64 KB × 16, 100 † | 418 (321–505) | 1,235 (639–1,298) | 76.5 (71.8–76.7) | 992 (982–998) | 7,563 (7,526–7,750) | 0.722 (0.722–0.725) |
| 64 KB × 16, 1,000 † | 463 (351–465) | 949 (873–1,232) | 74.2 (73.3–78.2) | 991 (968–1,002) | 18,761 (18,600–18,771) | 0.725 (0.712–0.726) |

**Laptop 2 (Windows)**

| Value size × batch, batches per s | Delivery p50 (ms) | Delivery p99 (ms) | Stale reads (%) | Writes achieved (per s) | Largest lag (ms) | CPU (cores) |
|---|---|---|---|---|---|---|
| 64 B × 1, 10 | 1.09 (1.08–1.1) | 1.99 (1.96–2.08) | 0 | 10 | 3.4 (0.995–3.96) | 0.0435 (0.0345–0.0515) |
| 64 B × 1, 100 | 0.895 (0.871–0.904) | 1.76 (1.7–1.78) | 0.125 (0.0626–0.188) | 100 | 1.85 (1.4–6.12) | 0.13 (0.127–0.135) |
| 64 B × 1, 1,000 | 0.72 (0.712–0.73) | 1.55 (1.54–1.62) | 0.438 (0.333–0.771) | 1,000 | 8.49 (8.35–11.2) | 0.75 (0.739–0.765) |
| 1 KB × 1, 10 | 1.12 (1.11–1.13) | 2.02 (1.98–2.11) | 0.0208 | 10 | 1.85 (1.75–4.06) | 0.0355 (0.0324–0.0403) |
| 1 KB × 1, 100 | 0.906 (0.891–0.909) | 1.77 (1.76–1.77) | 0.104 (0.0834–0.104) | 100 | 1.95 (1.37–5.26) | 0.135 (0.125–0.142) |
| 1 KB × 1, 1,000 | 0.761 (0.759–0.765) | 1.67 (1.62–1.7) | 0.771 (0.604–0.791) | 1,000 | 8.32 (2.63–12.6) | 0.746 (0.743–0.752) |
| 8 KB × 1, 10 | 1.1 (1.09–1.13) | 3.12 (1.88–3.23) | 0.0208 (0–0.0208) | 10 | 2.43 (0.875–5.74) | 0.0265 (0.0253–0.0428) |
| 8 KB × 1, 100 | 0.93 (0.918–0.945) | 3.18 (2.7–3.99) | 0.104 (0.0833–0.104) | 100 | 4.95 (4.53–11.5) | 0.158 (0.143–0.159) |
| 8 KB × 1, 1,000 | 0.881 (0.878–0.893) | 6.84 (6.62–7.51) | 0.792 (0.708–1.08) | 1,000 | 8.63 (8.62–12.5) | 0.78 (0.776–0.786) |
| 64 KB × 1, 10 | 1.46 (1.45–1.47) | 24.8 (23.2–28.4) | 0 (0–0.0417) | 10 | 12.9 (9.92–14.1) | 0.0895 (0.0874–0.0962) |
| 64 KB × 1, 100 | 1.17 (1.16–1.17) | 56.1 (55.3–56.4) | 0.333 (0.313–0.458) | 100 | 25 (21.3–26.7) | 0.236 (0.235–0.253) |
| 64 KB × 1, 1,000 | 1.32 (1.32–1.35) | 108 (101–116) | 7.02 (6.21–8.02) | 1,000 | 57.8 (56.8–59.6) | 0.897 (0.888–0.948) |
| 64 KB × 16, 10 | 10.4 (10.1–10.5) | 76.2 (67.2–76.6) | 1.6 (1.52–1.69) | 160 | 19.1 (17.9–22.5) | 0.209 (0.187–0.226) |
| 64 KB × 16, 100 | 80 (39.9–86.4) | 428 (401–586) | 64 (56.6–64.9) | 1,599 (1,598–1,600) | 185 (185–208) | 0.892 (0.872–0.917) |
| 64 KB × 16, 1,000 † | 262 (258–377) | 1,278 (1,038–1,711) | 79 (78.5–79.4) | 1,756 (1,623–1,766) | 17,790 (17,762–17,943) | 0.965 (0.949–0.967) |

- **Values up to 8 KB** are delivered in about 1 ms (p50) on both laptops, even at 1,000 writes per second.
- **Overload starts earlier on the Mac:** at about 60 MB/s of values. Laptop 2 handled about 100 MB/s, though with a
  growing delay.
- The 1 KB, 100 per second case on the Mac has an unusually high p99. We have not explained it.

## M5: discovery and joining

- **M5a, starting six peers:** a peer receives the map and member list from another 19.6 (16.4–27.8) ms after it starts, and
  first lists another peer as alive after 1.03 (1.03–1.04) s, which is one heartbeat. The first peer has nobody to join, so it
  waits 5–6 s.
- **M5b, joining while five peers write:** the sixth peer had the whole map (about 870 keys, 130 KB)
  57.5 ms (49.2–78.3) after it started, and no write was missed.

## M6a: one peer crashes

- **Detection:** half of the surviving peers had noticed after 5.22 (4.14–5.56) s, and the slowest after 6.09 (4.86–7.03) s. The timeout
  is 5 s. No healthy peer was wrongly marked as gone.
- **Losses:** none of the crashed peer's writes were lost in these three runs. A write made just before a crash could
  still be lost; these runs did not hit that case.
- **Delivery between laptops** was 7.42 (7.39–7.54) ms at p50, but 873 (855–914) ms at p99. The likely reason is that
  calls to the crashed peer wait for a timeout until it is marked as gone, which holds up other pushes.

## Problems found during collection

- **Analysis flags:** none in any good run (no clock steps, inconsistent clock offsets or approximate crash times).
- **One failed run, kept but not used:** `M1/baseline/20261212-171700-M1-r1`. Laptop 3 dropped off the network; we do not
  know why.
- **18 replaced runs:** laptop 2 slowed down by 1.5–3× partway through M4. Six cells were run again; the originals and
  the reason are in [M4/superseded](M4/superseded/README.md).
- **Change during the day:** gRPC runs of M1 and M6a made later the same day with the shared-memory build had about 10%
  lower latency and CPU use than these. Treat LAN differences of that size with caution unless both sides ran in turns.

## Not measured

| Planned | Status |
|---|---|
| M6b (network cable unplugged for 30 s) and session T8 | Not run. Recovery from a split network is therefore untested on real laptops |
| Logging-cost check | Not run. Every operation writes a log line, so the M4 latencies include an unmeasured cost. It is the same in every variation |
| Variation 3 (multicast discovery) | Not built; M5a would be its reference |

## Where the variations' results are

Each variation's report is on its own branch:
- Shared memory: `docs/results/measure/SHM-REPORT.md` on `variation/shared-memory`
- Digest-first sync: `docs/results/measure/V1_SUMMARY.md` on `var-1-digest-sync`
