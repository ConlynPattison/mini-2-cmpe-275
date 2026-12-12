# LAN validation runbook (T1–T8)

This runbook validates the mini2 baseline on three laptops over an offline wired LAN. Work through
the checklist once, then run sessions T1–T8 in order. For each session, copy
`docs/results/TEMPLATE.md` to `docs/results/<YYYY-MM-DD>-T<n>.md`, fill it in, and save the logs as
described under "Collecting logs". Paste the results back for analysis.

Throughout, the laptops and addresses are:

| Laptop | OS | LAN IP (example) | Peers |
|---|---|---|---|
| 1 | macOS (Intel) | 192.168.1.11 | :50051, :50052 |
| 2 | Windows | 192.168.1.12 | :50051, :50052 |
| 3 | Windows | 192.168.1.13 | :50051, :50052 |

Replace the IPs with your real ones everywhere, including in `hosts.txt` and `hosts1.txt`.

Commands are written for a terminal in the repo root with the venv active
(`source .venv/bin/activate` on macOS, `.venv\Scripts\activate` on Windows). Where macOS and Windows
differ, both are given.

---

## Checklist (once, before T1)

### On every laptop

1. **Same code.** `git pull`, then record `git rev-parse --short HEAD`. All three must match.
2. **Python 3.13 venv with the pinned requirements.**
   ```bash
   # macOS                                   # Windows
   python3.13 -m venv .venv                  py -3.13 -m venv .venv
   source .venv/bin/activate                 .venv\Scripts\activate
   python -m pip install -r requirements.txt
   python -m pytest -q                       # must pass on every laptop
   ```
   The Mac needs macOS 11 or later (the pinned gRPC wheels require it).
3. **Fixed IP.** Give each laptop's Ethernet adapter a static IPv4 address (for example
   192.168.1.11/24; no gateway is needed) or a DHCP reservation on the router. Check it:
   - macOS: `ipconfig getifaddr en0` (the Ethernet adapter may be `en1`–`en7`; see `networksetup -listallhardwareports`)
   - Windows: `ipconfig` (look under the Ethernet adapter)
4. **Wi-Fi off**, so traffic only uses the wired LAN.
   - macOS: menu bar Wi-Fi icon, or `networksetup -setairportpower en0 off` (use the Wi-Fi device name).
   - Windows: Settings, Network & internet, Wi-Fi off.
5. **Sleep disabled** and power connected.
   - macOS: keep `caffeinate -dims` running in a spare terminal during every session.
   - Windows: `powercfg /change standby-timeout-ac 0`
6. **Firewall allows incoming connections to the peers.**
   - Windows (PowerShell as Administrator):
     ```powershell
     New-NetFirewallRule -DisplayName "mini2 peers" -Direction Inbound -Protocol TCP -LocalPort 50051-50060 -Action Allow -Profile Any
     # after the last session:
     Remove-NetFirewallRule -DisplayName "mini2 peers"
     ```
     A port rule is used because the venv's `python.exe` is a launcher: the process that actually
     listens is the base interpreter (for example `C:\Python313\python.exe`), so a program rule for
     the venv path would not match. `-Profile Any` covers an offline network that Windows labels
     "Public".
   - macOS: System Settings, Network, Firewall. Either turn the firewall off for the sessions, or
     under Options add the real Python binary and set it to allow incoming connections. Find the
     binary with `python -c "import os, sys; print(os.path.realpath(sys.executable))"`. If macOS
     asks "accept incoming network connections?" when a peer starts, click Allow.
7. **Hosts files.** In the repo root create both files with your real IPs:
   - `hosts.txt` (two peers per laptop, used from T3 on), based on `hosts.example.txt`:
     ```
     192.168.1.11:50051
     192.168.1.12:50051
     192.168.1.13:50051
     192.168.1.11:50052
     192.168.1.12:50052
     192.168.1.13:50052
     ```
   - `hosts1.txt` (one peer per laptop, for T1–T2): the first three lines above.

   Use identical files on all three laptops. Peers try seeds in file order, so listing every
   laptop's first peer first lets a starting peer find a running one quickly.

### On the Mac only: port-reuse check

By default gRPC lets two servers bind the same port on macOS without an error. The baseline turns this
off (`.claude/execution/deviations.md` D13). Confirm it once:

```bash
python peer.py --port 50059 --host 127.0.0.1 --no-repl --log-dir logs/portcheck   # terminal 1
python peer.py --port 50059 --host 127.0.0.1 --no-repl --log-dir logs/portcheck   # terminal 2
```

Expected: the second fails with `Failed to bind to address 127.0.0.1:50059` (this is what Windows
does). If the second prints `READY` instead, stop: the laptop is running code older than
`baseline-v2`. Stop both with Ctrl-C.

### Before every session

- Stop all peers from the previous session (Ctrl-C in each terminal).
- Use a fresh log directory per session: every peer command below passes `--log-dir logs/T<n>`.
- Laptop clocks are not synchronized (the LAN is offline). That is expected: T2 measures the
  offsets so op-log times can be corrected later.

---

## How to start peers

Every peer command has this shape (fill in the laptop's IP and the port):

```bash
python peer.py --port 50051 --advertise 192.168.1.12:50051 --seeds-file hosts.txt --log-dir logs/T3 [session flags]
```

- `--advertise` is required on the LAN: without it a peer tells others to dial `127.0.0.1`.
- **Start order.** Start laptop 1's `:50051` first and wait for its `READY` line (it may take up to
  about 10 s while it tries the other, not yet running, seeds). Then start the others in any order;
  they join through laptop 1 at once.
- A peer started with `--workload` begins writing as soon as it prints `READY`, so start all peers
  within a few seconds of each other.
- Each peer prints `READY <replica_id> <address>`; copy the replica ids into the results file.
- Stop a peer with Ctrl-C: it leaves gracefully (flushes pushes, final sync, announces "left").

Default timings: sync every 2 s, heartbeat every 1 s, a peer is marked gone after 5 s without a
heartbeat. A crashed peer should show as gone within about 5–10 s; a healed partition should
converge within about 10–20 s of reconnecting.

## Checking convergence

From any laptop:

```bash
python tools/status.py --hosts hosts.txt --wait 15
```

One row per peer, then `CONVERGED` (exit 0) or `DIVERGED` (exit 1). Each row shows the peer's
entries, tombstones, state-hash prefix, and how many other peers it sees `alive`, `gone` and `left`.
Unreachable addresses are listed as `UNREACHABLE` and left out of the comparison. Paste the full
output into the results file.

## Collecting logs

After each session, on each laptop, copy `logs/T<n>/` into the results folder:

```
docs/results/<YYYY-MM-DD>-T<n>/laptop1/   (laptop 2, laptop 3 likewise)
```

Each peer writes one `<replica_id>.jsonl` file: one JSON object per line with `t_wall` (wall
clock), `t_mono` (monotonic clock), `replica`, `ev`, and the event's fields. For T1–T2 also copy
`logs/offsets-<hostname>.json` from each laptop.

---

## Running this with the helper

`tools/lanrun.py` runs T1–T7 from laptop 1, so nobody has to start peers or copy
logs by hand. Do the setup checklist above first; the helper does not replace it. It also needs
`hosts-probe.txt` (one line per laptop, port 50059) on every laptop.

1. On **every** laptop, in its own terminal (N = laptop number; the address is laptop 1's):
   ```bash
   python tools/lanrun.py agent --laptop N --allow 192.168.1.11
   ```
2. On laptop 1, in a second terminal:
   ```bash
   python tools/lanrun.py run --check     # prints what is wrong, or "all three laptops are ready"
   python tools/lanrun.py run --session T1 T2 T3 T4 T5 T6 T7
   ```
3. Stop the agents with Ctrl-C when finished. They have no password, so run them only on the offline LAN.

Each session prints `PASS` or `FAIL` and writes `docs/results/<date>-T<n>.md` and its logs on laptop 1. Add
your observations to that file. Repeating a session on the same day writes a new `-run2` file; keep both.
**T8 needs the cable pulled, so run it by hand** as described below, with the agents stopped.

The steps below describe what each session does and how to run it by hand.

---

## Sessions

### T1: Connectivity

**Goal:** every laptop reaches every other laptop's peer; record RTTs.

1. On each laptop start one peer (laptop 1 first):
   ```bash
   python peer.py --port 50051 --advertise <this IP>:50051 --seeds-file hosts1.txt --log-dir logs/T1 --no-repl
   ```
2. On each laptop, once all three are up:
   ```bash
   python tools/status.py --hosts hosts1.txt --wait 15
   python tools/netcheck.py --hosts hosts1.txt --samples 20
   ```

**Pass:** `status.py` shows all three rows reachable with `alive=2`; `netcheck.py` reports every
address reachable (exit 0) on all three laptops. Record each laptop's netcheck table (min and median
RTT per pair). Leave the peers running for T2.

### T2: Clock offsets

**Goal:** keep the measured clock offsets with the results.

1. The T1 `netcheck.py` runs wrote `logs/offsets-<hostname>.json` on each laptop. Copy all three into
   `docs/results/<date>-T2/`.
2. Record each pair's offset and its `+/-` bound in the results file. A positive offset means the
   remote clock is ahead of the measuring laptop.

**Pass:** the three files are saved with the results. Stop the T1 peers.

### T3: Convergence under writes

**Goal:** six peers write concurrently for 30 s and then agree.

1. On each laptop start two peers (ports 50051 and 50052), laptop 1's `:50051` first:
   ```bash
   python peer.py --port <port> --advertise <this IP>:<port> --seeds-file hosts.txt --log-dir logs/T3 --no-repl --workload random --duration 30 --rate 20
   ```
2. Wait until all six print `WORKLOAD_DONE <n>` (record each n).
3. `python tools/status.py --hosts hosts.txt --wait 15`

**Pass:** `CONVERGED`, six rows, each `alive=5 gone=0 left=0`.

### T4: Counter

**Goal:** no increment is lost when six peers increment one counter concurrently.

1. Start six peers **with the REPL** (no `--no-repl`), laptop 1's `:50051` first:
   ```bash
   python peer.py --port <port> --advertise <this IP>:<port> --seeds-file hosts.txt --log-dir logs/T4 --workload counter --count 1000 --rate 50
   ```
2. Wait for `WORKLOAD_DONE 1000` on all six (about 20 s), then
   `python tools/status.py --hosts hosts.txt --wait 15`.
3. In each peer's terminal type `ctr c`.

**Pass:** every peer prints `6000`.

### T5: Lost pushes

**Goal:** a peer whose pushes are all dropped still converges through periodic sync.

1. Repeat T3's step 1 with `--log-dir logs/T5`, except laptop 3's `:50052` also gets
   `--drop-push-prob 1.0`.
2. Wait for all `WORKLOAD_DONE` lines, then `python tools/status.py --hosts hosts.txt --wait 15`.

**Pass:** `CONVERGED`. In laptop 3's `:50052` log every `push_send` line has `"dropped":true`, yet
the other peers have its writes (they arrive with `"source":"sync"` in `apply` lines).

### T6: Crash and rejoin

**Goal:** a crashed peer is marked gone; a restarted peer (new replica id) catches up.

1. Start six peers as in T3 but with `--log-dir logs/T6 --duration 60`.
2. About 20 s in, crash laptop 2's `:50052` (a hard kill, no graceful leave). Record the time.
   - Windows (PowerShell): `Get-NetTCPConnection -State Listen -LocalPort 50052 | ForEach-Object { Stop-Process -Id $_.OwningProcess -Force }`
   - macOS: `kill -9 $(lsof -ti tcp:50052 -sTCP:LISTEN)`
3. Within about 10 s run `python tools/status.py --hosts hosts.txt` on another laptop: laptop 2's
   `:50052` is `UNREACHABLE` and the five other rows show `gone=1`.
4. Restart laptop 2's `:50052` with the same command but `--duration 20`. It prints a **new**
   replica id; record it.
5. After every workload has finished: `python tools/status.py --hosts hosts.txt --wait 15`.

**Pass:** the others marked the crashed peer gone (step 3), and the final check is `CONVERGED`
with six reachable rows. The crashed replica id stays `gone` forever, so rows show `alive=5 gone=1`;
that is expected.

### T7: Graceful leave under writes

**Goal:** a peer that leaves mid-workload loses none of its writes, and every peer marks it `left`.

1. Start six peers as in T3 but with `--log-dir logs/T7 --duration 60`, except:
   - laptop 2's `:50052` (the leaver): **no** `--workload` and **no** `--no-repl`;
   - laptop 1's `:50052`: keep `--workload` but drop `--no-repl`, so it has a REPL after its workload.
2. About 20 s in, type in the leaver's terminal:
   ```
   put t7/a 1
   put t7/b 2
   put t7/c 3
   leave
   ```
   It prints `OK` three times, then `BYE`, and exits.
3. After every workload has finished: `python tools/status.py --hosts hosts.txt --wait 15`.
4. In laptop 1's `:50052` REPL type `get t7/a`, `get t7/b`, `get t7/c`.

**Pass:** `CONVERGED` (the leaver's address is `UNREACHABLE` and excluded); the five rows show
`left=1`; the gets print `1`, `2`, `3`. The leaver's log ends with `leave` (`start`), `leave`
(`done`), `stop`.

### T8: Partition and heal

**Goal:** both sides keep writing while laptop 1 is cut off; after reconnecting all six peers
converge, and we count the keys where one side's writes were overwritten by the other's.

1. Start six peers as in T3 but with `--log-dir logs/T8 --duration 90 --rate 10`.
2. About 20 s in, unplug laptop 1's Ethernet cable. On laptop 1 record the time with
   `python -c "import time; print(time.time())"` (this is `T_UNPLUG`).
3. During the partition, run `python tools/status.py --hosts hosts.txt` on laptop 2: laptop 1's two
   addresses are `UNREACHABLE`, and laptop 2/3 rows show `gone=2` within about 10 s. On laptop 1
   run `python tools/status.py 192.168.1.11:50051 192.168.1.11:50052` and record whether its two
   peers still see each other. When the link goes down, macOS may drop the adapter's IP address,
   in which case laptop 1's peers lose each other too (three sides instead of two). Either outcome
   is fine; record which one happened.
4. After 30 s plug the cable back in and record the time again on laptop 1 (`T_REPLUG`).
5. After every workload has finished: `python tools/status.py --hosts hosts.txt --wait 30`.
6. Collect all six logs into one folder (for example `docs/results/<date>-T8/`) and run the
   analysis below.

**Pass:** `CONVERGED` after replug, and the overwritten-key counts are recorded.

**Analysis.** Save as a scratch file (not in the repo) and run
`python t8_count.py docs/results/<date>-T8 <T_UNPLUG> <T_REPLUG> 192.168.1.11`:

```python
import json, sys
from collections import Counter
from pathlib import Path

root, t_unplug, t_replug, laptop1_ip = Path(sys.argv[1]), float(sys.argv[2]), float(sys.argv[3]), sys.argv[4]
host_of, writes = {}, {}  # replica id -> IP; key -> [(ts, writer, t_wall)]
for f in root.rglob("*.jsonl"):
    for line in f.read_text(encoding="utf-8").splitlines():
        r = json.loads(line)
        if r["ev"] == "start":
            host_of[r["replica"]] = r["address"].rsplit(":", 1)[0]
        elif r["ev"] in ("put", "delete"):
            writes.setdefault(r["key"], []).append((r["ts"], r["writer"], r["t_wall"]))

def side(replica):
    return "laptop1" if host_of.get(replica) == laptop1_ip else "laptops2+3"

both, lost = 0, Counter()
for key, ws in writes.items():
    during = {side(w) for ts, w, t in ws if t_unplug <= t <= t_replug}
    if len(during) < 2:
        continue                       # only one side wrote this key during the partition
    both += 1
    winner = side(max(ws)[1])          # final value = highest (ts, writer) over all writes
    for s in during - {winner}:
        lost[s] += 1
print(f"keys written on both sides during the partition: {both}")
for s in ("laptop1", "laptops2+3"):
    print(f"  final value came from the other side, for {s}'s writes: {lost[s]}")
```

The final value of each key is the write with the highest `(ts, writer)` across all logs, which is
what every converged peer holds. The partition window uses laptop 1's wall clock; T2's offsets are
milliseconds, small next to a 30 s window, so they can be ignored here.

---

## When something fails

Record what happened in the results file rather than retrying until it passes: failures are
findings. Useful facts to capture: the full `status.py` output, which peers were running, the times
of any unplug, crash or leave, and the logs from every laptop.
