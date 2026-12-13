# Measurement results

Baseline dataset for the variations (spec: `.claude/plan/MEASUREMENT_PLAN.md`; procedure:
`docs/measurement-runbook.md`).

## Layout

```
docs/results/measure/
    <scenario>/<arm>/<YYYYMMDD-HHMM[SS]>-<cell or label>-r<k>/
        run.json        # scenario, cell, arm, repeat, label, parameters, environment, peers, errors
        analysis.json   # tools/analyze.py output: window, error bounds, flags, metrics
        logs.zip        # raw op logs (one <replica_id>.jsonl per peer, per laptop folder for LAN runs)
        env/            # LAN runs: one environment file per laptop
        offsets/before/ # LAN runs: netcheck.py offset files from each laptop, before the run
        offsets/after/  #           ... and after
    logging-cost-laptop<N>.txt
    SUMMARY.md          # headline numbers: median and min-max range across repeats
```

- `<scenario>`: M1–M6 (LAN) and M2, M3L, M4, M7 (local). `<arm>`: `baseline`; for the shared-memory variation
  `grpc` (its control) and `shm`. `tools/compare.py grpc shm` compares two arms (`docs/shm-runbook.md`).
- The `grpc` and `shm` arms' `logs.zip` files are not in git (`.gitignore`); the team keeps them in shared storage.
- Local runs are named by `tools/sweep.py` with the cell name (for example
  `20261220-140312-v1024-b1-r100-r2`); LAN runs use the label (for example `20261220-1400-M6b-r1`).

## Reproducing an analysis

Every number comes from `logs.zip`, so analyses can be recomputed without rerunning:

```bash
python tools/analyze.py <run folder>/logs.zip --offsets-before <run folder>/offsets/before \
    --offsets-after <run folder>/offsets/after --ref-ip 192.168.1.11 --out /tmp/analysis.json
```

(Omit the offset options for local runs.)
