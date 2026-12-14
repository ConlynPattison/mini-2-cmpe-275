# Superseded M4 runs (not part of the baseline)

18 valid runs from laptop 2 (`Cameron-Laptop`), collected from `baseline-v3` on 2026-12-13 between 14:43 and 14:53 and
replaced the same afternoon by the runs starting 15:10 to 15:17 in `../baseline/`.

**Why:** from about 14:45 to 14:52 the laptop ran 1.5 to 3 times slower, then recovered. The cause is unknown. The change
happened inside cells whose settings were constant (`v64-b1-r100`: 0.90, 0.90, then 1.51 ms median delivery), and made
64-byte values slower than 8 KB ones.

**Rule:** every cell with a run in the slow period was redone completely, all three repeats, including its normal runs. The
decision was made before shared-memory data collection began. No other cell was rerun.
