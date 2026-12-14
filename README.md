# mini2

A Python library in which every process holds a full copy of one shared key-value map. Writes apply
locally and return at once; they reach other processes by push, and a periodic full-state sync with
a random peer repairs anything a push missed. Conflicts settle by last-writer-wins on a
`(Lamport timestamp, replica id)` version. Peers find each other through a seed list and track each
other with a gossip heartbeat table. There is no leader, and the copies agree eventually: reads may
be briefly stale.

## Setup

Python 3.13 on macOS (11 or later) or Windows.

```bash
# macOS
python3.13 -m venv .venv
source .venv/bin/activate

# Windows (PowerShell)
py -3.13 -m venv .venv
.venv\Scripts\activate

# both
python -m pip install -r requirements.txt
python -m pytest -q
```

## Using the library

```python
from mini2 import Node

node = Node(port=50051, seeds=["127.0.0.1:50052"], log_dir="logs")
node.start()
node.put("greeting", {"text": "hello"})   # any JSON value up to 64 KB encoded
node.get("greeting")                      # local copy; may be stale
node.incr("visits")                       # counters never lose concurrent increments
node.set_add("team", "ana")               # sets: add, remove, members
node.leave()                              # graceful: flush, final sync, announce, stop
```

## Running one peer

```bash
python peer.py --port 50051
```

The peer prints `READY <replica_id> <address>` and reads commands from stdin
(`put a 1`, `get a`, `del a`, `incr c`, `ctr c`, `sadd s x`, `smembers s`, `peers`, `hash`,
`status`, `quit`; type `help` for the full list). Operation logs go to `logs/<replica_id>.jsonl`.

Join an existing group with `--seeds host:port[,host:port...]` or `--seeds-file hosts.txt`
(one `host:port` per line; see `hosts.example.txt`). On a LAN, bind to all interfaces (the default)
and advertise the address other laptops should dial:

```bash
python peer.py --port 50051 --advertise 192.168.1.12:50051 --seeds-file hosts.txt
```

Run `python peer.py --help` for every flag, including the timing flags (`--sync-interval`,
`--heartbeat-interval`, `--fail-timeout`) and scripted workloads (`--workload random|counter`).

## Running several peers locally

```bash
python tools/launch.py --count 4
# pass flags to every peer after --, e.g. a 10 s random workload:
python tools/launch.py --count 4 -- --workload random --duration 10 --rate 20
```

Peers listen on ports 50051, 50052, ... and all use the first as their seed. Ctrl-C stops them all;
each leaves gracefully.

## Checking convergence

```bash
python tools/status.py 127.0.0.1:50051 127.0.0.1:50052 127.0.0.1:50053 127.0.0.1:50054
python tools/status.py --hosts hosts.txt --wait 15
```

Prints one row per peer (entries, tombstones, state-hash prefix, and how many peers it sees alive,
gone or left), then `CONVERGED` (exit 0) if every reachable peer has the same state hash, else
`DIVERGED` (exit 1). `--wait N` keeps polling once a second for up to N seconds.

## Running across laptops

`docs/lan-runbook.md` covers setup (fixed IPs, firewall, hosts files) and the validation sessions.
`tools/lanrun.py` runs most LAN sessions and scenarios from one laptop.
`python tools/netcheck.py --hosts hosts.txt` measures round-trip times and clock offsets to every peer.

## Spreadsheet demo

```bash
python sheet.py --local     # in two or more terminal windows of at least 80 x 24
```

A shared grid in the terminal: edits in one window light up in the others, and editing keeps working while the
network is down. Across laptops, run `python sheet.py` with the `hosts.txt` from the LAN setup.
`docs/demo-runbook.md` has the keys, the setup and a script for presenting it.

## Measuring

`docs/measurement-runbook.md` collects the baseline dataset (scenarios M1–M6). `tools/sweep.py`
runs the single-laptop scenarios and `tools/analyze.py` turns op logs into metrics; results live in
`docs/results/measure/`.
