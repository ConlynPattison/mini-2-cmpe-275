# Runbook: collecting the shared-memory data

This collects the data that compares shared memory with gRPC for pushes between peers on the same laptop.
Every scenario runs with both transports, taking turns automatically. Everything is scripted: nobody starts peers
or copies LAN logs by hand, and no cable has to be pulled.

The plan behind it is `.claude/plan/SHM_VARIATION_PLAN.md`. Laptop 2 runs a reduced set to save time: six M4 cells
and no M3L (plan §7.2 and §11). The copy of this page inside the `shm-v1` tag still shows the full set; this one wins.

| Scenario | Where | Runs | Time |
|---|---|---|---|
| M4 transport sweep | laptop 1 (Mac): all 15 cells | 90 | ~40 min, unattended |
| M4 transport sweep | laptop 2: six cells | 36 | ~16 min, unattended |
| M7 peers per laptop | laptop 1 (Mac) and laptop 2 | 36 on each | ~17 min on each, unattended |
| M1 and M6a | all three, over the LAN | 12 | ~35 min |

**To set up the network only once,** do the LAN part right after the baseline's LAN runs, in the same sitting. Finish the
baseline first, then stop the agents and switch all three laptops to `shm-v1`. The single-laptop parts can run at any
other time.

## Before you start

1. **The baseline comes first.** Its LAN runs must be finished and good before the LAN part here, and its whole
   dataset must be on this branch before step 3. If the baseline needed a fix, stop: the fix has to be ported and
   `shm-v1` replaced before anything is collected (plan §9).
2. **On every laptop**, switch to the tagged commit and check the platform:
   ```bash
   git fetch --tags && git switch --detach shm-v1
   python -m pytest -q
   python tools/shm_check.py        # must end in ALL PASS
   ```
3. **Prepare the laptops** as for the baseline (`docs/measurement-runbook.md`): power connected, sleep off, other
   applications closed, and `caffeinate -dims` running on the Mac.

## Step 1: one laptop at a time

On laptop 1 (Mac):

```bash
python tools/sweep.py --scenario M4 --transport grpc shm
python tools/sweep.py --scenario M7 --transport grpc shm
```

On laptop 2, which must be the same computer that ran the baseline's M4 (the first command is one line):

```bash
python tools/sweep.py --scenario M4 --transport grpc shm --cell v64-b1-r100 --cell v1024-b1-r100 --cell v8192-b1-r100 --cell v65536-b1-r100 --cell v65536-b16-r10 --cell v65536-b1-r1000
python tools/sweep.py --scenario M7 --transport grpc shm
```

Leave the laptop alone while a command runs. Each run prints `OK` or `FAIL`. The 1 MB cells at 1,000 per second
are meant to be overloaded: a low achieved rate there is a result, not a failure.

## Step 2: the LAN

The network, firewall, `hosts.txt` and `hosts-probe.txt` are set up as for the baseline (`docs/lan-runbook.md`).

1. On **every** laptop, in its own terminal (N is the laptop's number, the address is laptop 1's):
   ```bash
   python tools/lanrun.py agent --laptop N --allow 192.168.1.11
   ```
2. On laptop 1, in a second terminal:
   ```bash
   python tools/lanrun.py run --check     # prints what is wrong, or "all three laptops are ready"
   python tools/lanrun.py run --scenario M1 M6a --transport grpc shm
   ```
3. Stop the agents with Ctrl-C. They have no password, so run them only on the offline LAN.

Agents keep running the code they were started with, so restart them after switching to another tag. The check
catches it if you forget.

## Step 3: check the data

Results are in `docs/results/measure/<scenario>/grpc/` and `.../shm/` on the laptop that ran them. Copy them all to
one laptop, go back to the branch there (it also has the baseline's results), and run these in order:

```bash
git switch variation/shared-memory
```

1. **Is the control sound?** The `grpc` arm must agree with the baseline:
   ```bash
   python tools/compare.py baseline grpc --scenario M4
   ```
   Expect "no clear difference" nearly everywhere. If a whole group of cells differs, stop and report it: the
   laptop or the code has changed since the baseline, and the comparison below would not be fair.
   "Sender time per write" has no row here, because the baseline's analysis did not include it yet.
2. **The comparison itself:**
   ```bash
   python tools/compare.py grpc shm --out docs/results/measure/shm-comparison.md
   ```

A difference counts only if the two transports' ranges do not overlap at all. `compare.py` applies that rule, keeps
laptops apart, and lists any unusable run as `PROBLEM`.

## If a run fails

- **Keep it.** A failure is a finding. `compare.py` leaves it out of the numbers and lists it.
- **Repeat just that cell**, with the name from the `FAIL` line and both transports:
  ```bash
  python tools/sweep.py --scenario M4 --cell v64-b1-r10 --repeats 1 --transport grpc shm
  python tools/lanrun.py run --scenario M1 --repeat 2 --transport grpc shm
  ```
- **If `shm_check.py` or the same cell keeps failing, stop** and send the output back.

## Afterwards

1. **Save the raw logs first.** Each run folder has a `logs.zip`; together they are about 150 MB, and git ignores them.
   On every laptop that ran something (for the LAN part, laptop 1), copy the complete `grpc` and `shm` folders of
   each scenario from `docs/results/measure/` to the **team's Google Drive folder**, one subfolder per laptop:
   ```
   shm-v1/laptop1/M4/grpc/...    shm-v1/laptop1/M4/shm/...
   shm-v1/laptop2/M4/grpc/...    shm-v1/laptop2/M4/shm/...
   ```
   Check that the upload finished, and keep the files until the report is graded. Every number can be recomputed from
   them, and nothing else can replace them.
2. Commit the rest (`run.json`, `analysis.json`, the LAN runs' `env/` and `offsets/`) to `variation/shared-memory`,
   **never to `main`**. It is only a few MB.

Claude Code then writes `docs/results/measure/SHM-REPORT.md`.
