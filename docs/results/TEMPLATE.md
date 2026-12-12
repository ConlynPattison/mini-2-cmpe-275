# T<n>: <session name>

Copy this file to `docs/results/<YYYY-MM-DD>-T<n>.md` and fill in every section. Session steps and
pass conditions are in `docs/lan-runbook.md`.

## Setup

| | Laptop 1 | Laptop 2 | Laptop 3 |
|---|---|---|---|
| OS and version | macOS | Windows | Windows |
| LAN IP | | | |
| Python (`python --version`) | | | |
| Commit (`git rev-parse --short HEAD`) | | | |
| Peers (port: replica id prefix) | | | |

- Date and start time:
- Who ran it:
- Flags that differ from the runbook (if any):

## Commands run

Exact commands, per laptop and port, in the order they were run:

```
laptop 1 :50051  python peer.py ...
```

## Expected result

(Copy the pass condition from the runbook.)

## Observed result

- **Pass / fail:**
- Final `status.py` output:

```
(paste here)
```

- Events with times (unplug, replug, crash, restart, leave), with the clock they were read from:

## Measurements

Fill in the rows that apply to this session.

| Measurement | Value |
|---|---|
| `WORKLOAD_DONE` counts (per peer) | |
| Time from end of writes to `CONVERGED` | |
| Counter value read on each peer (T4) | |
| Time until crashed peer shown `gone` (T6) | |
| Keys written on both sides / overwritten per side (T8) | |

RTTs and clock offsets (T1, T2), from each laptop's `netcheck.py` output:

| From \ To | Laptop 1 | Laptop 2 | Laptop 3 |
|---|---|---|---|
| Laptop 1 | – | rtt min / median, offset ± | |
| Laptop 2 | | – | |
| Laptop 3 | | | – |

## Logs collected

- Location: `docs/results/<YYYY-MM-DD>-T<n>/laptop1/`, `laptop2/`, `laptop3/`
- Offsets files (T1/T2):

## Notes and anomalies

Anything unexpected, even if the session passed: error lines, slow steps, peers marked gone that
were not stopped, firewall prompts, retries.
