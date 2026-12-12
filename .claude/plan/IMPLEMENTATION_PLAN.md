# Mini 2 — Baseline Implementation Plan

This file is the specification for building the Mini 2 baseline. Implement it as written.
The design document ("Mini 2 Baseline Design") explains *why*; this plan says *exactly what* to build.
Where the two differ, this plan wins. Anything the plan does not ask for is out of scope.

**Scope ends at the baseline.** No variations (digest-first sync, shared-memory transport, UDP arm,
multicast DNS), no spreadsheet application, no change counter.

---

## 1. What we are building

A Python library, `mini2`, that every application process embeds. Each process is an equal peer and
holds a **full copy** of one shared key-value map. Writes apply locally and return immediately; they
reach other peers by **push on write** (to every known live peer) and by **periodic full-state sync**
with one random peer, which repairs anything a push missed. Conflicts resolve by **last-writer-wins**
on a version `(Lamport ts, replica id)`. Membership is a **gossip-style heartbeat table** with a seed
list for discovery. There is no leader. Consistency is eventual (strong eventual consistency).

Processes can run on the same laptop or on three laptops (1 Intel macOS, 2 Windows) over an offline
wired LAN, and can join, leave gracefully, or crash at any time.

## 2. Fixed decisions (do not revisit)

| Topic | Decision |
|---|---|
| Language / runtime | Python 3.13 on all machines |
| Dependencies | `grpcio`, `grpcio-tools`, `protobuf`, `pytest`, `hypothesis` — nothing else |
| RPC style | Synchronous gRPC, server on a thread pool; background work in plain `threading.Thread`s. No asyncio. |
| Topology | Peer-to-peer, leaderless; every process is a peer |
| Replication | Full copy of the map in every process; in memory only (no disk) |
| Data model | One LWW map: `key -> Entry(value, ts, replica)` |
| Versions | `(ts, replica)` compared as a tuple; `ts` is a Lamport counter |
| Replica id | Fresh `uuid.uuid4().hex` on every process start, never reused |
| Values | JSON-encoded (`json.dumps(value, sort_keys=True, separators=(",", ":"))`, UTF-8). Max **65,536 bytes** encoded; larger raises `ValueError` |
| Deletes | Tombstones (`value=None`), never garbage-collected |
| Counters | Key convention `ctr/<name>/<replica_id>`; each replica writes only its own slot (a signed running total); value = sum of slots |
| Sets | Key convention `set/<name>/<element>`; add writes `true`, remove deletes; members = live keys under the prefix |
| Prefix scan | Not in the public API (sets and counters scan internally) |
| Push | On every write, to **all alive peers**, from a background sender queue. `put` never waits on the network |
| Sync | Every **2 s** (flag), one random alive peer, full state both ways |
| Membership | Seed list + gossip heartbeat table; rows `(replica_id, address, heartbeat, left)` merged by highest heartbeat |
| Heartbeat / timeout | **1 s** heartbeat, **5 s** failure timeout (flags). "Left" rows kept forever |
| Member table | Separate from the data map |
| Operation log | JSON lines, one file per process, wall time **and** monotonic time on every line |

## 3. Out of scope (do not build)

Variations of any kind; spreadsheet app; change notifications or change counter; prefix scan API;
persistence; tombstone or counter-slot garbage collection; authentication/TLS; asyncio; adaptive
failure detection; immediate sync on reconnect; message compression; retries beyond what is specified;
configuration files other than `hosts.txt`; any web or TUI interface.

## 4. Repository layout

Create exactly these files (more only with the reviewer's approval):

```
CLAUDE.md                    # working notes for Claude Code (kept current)
IMPLEMENTATION_PLAN.md       # this file
README.md                    # short usage (phase 4)
requirements.txt             # pinned versions (phase 0)
pytest.ini
hosts.example.txt
mini2/
  __init__.py                # exports Node, MAX_VALUE_BYTES
  replica.proto
  replica_pb2.py             # generated, committed
  replica_pb2_grpc.py        # generated, committed
  store.py                   # Entry, Store
  membership.py              # Member, Membership
  oplog.py                   # OpLog
  node.py                    # Node (public API, gRPC servicer, background threads)
peer.py                      # CLI app: REPL + scripted workloads
tools/
  gen_proto.py
  launch.py                  # start N local peers
  status.py                  # query peers, convergence check
  netcheck.py                # RTT and clock offsets across laptops (phase 5)
tests/
  helpers.py                 # wait_until, free_port, make_nodes
  test_smoke.py
  test_store.py
  test_store_properties.py
  test_membership.py
  test_membership_live.py
  test_replication.py
  test_e2e.py
docs/
  lan-runbook.md             # phase 5
  results/TEMPLATE.md        # phase 5
```

The proto lives **inside** the `mini2` package and is compiled with the repo root as the include path
(`-I.`), so the generated gRPC module imports `from mini2 import replica_pb2`. Do not move it.

## 5. Wire protocol (`mini2/replica.proto`) — use verbatim

```proto
syntax = "proto3";
package mini2;

service Replica {
  rpc Push(EntryBatch) returns (Ack);               // after local writes
  rpc Sync(EntryBatch) returns (EntryBatch);        // anti-entropy: send mine, receive yours
  rpc Join(JoinRequest) returns (Snapshot);         // full map + member table
  rpc Heartbeat(MemberTable) returns (MemberTable); // gossip the member table
  rpc Status(StatusRequest) returns (StatusReply);  // diagnostics only; not part of replication
}

message Entry {
  string key = 1;
  bytes  value = 2;     // empty when deleted
  bool   deleted = 3;
  uint64 ts = 4;
  string replica = 5;
}
message EntryBatch { repeated Entry entries = 1; }
message Ack {}

message Member {
  string replica_id = 1;
  string address = 2;   // host:port others dial
  uint64 heartbeat = 3; // incremented only by this member
  bool   left = 4;      // graceful departure (kept as a tombstone)
}
message MemberTable { repeated Member members = 1; }
message JoinRequest { Member joiner = 1; }
message Snapshot { repeated Entry entries = 1; repeated Member members = 2; }

message StatusRequest {}
message MemberStatus {
  string replica_id = 1;
  string address = 2;
  uint64 heartbeat = 3;
  string status = 4;    // "self" | "alive" | "gone" | "left"
}
message StatusReply {
  string replica_id = 1;
  string address = 2;
  string state_hash = 3;
  uint64 entry_count = 4;      // including tombstones
  uint64 tombstone_count = 5;
  uint64 clock = 6;
  double wall_time = 7;        // time.time() on the replying peer
  repeated MemberStatus members = 8;
}
```

`Status` is the one addition to the design's four RPCs. It exists only for tests and tools.

## 6. Module specifications

Use only the classes named here. Plain methods and module-level functions; no base classes,
protocols, factories, registries, config objects or dependency injection. Each class guards its own
state with one `threading.Lock`. **Never hold a lock while making an RPC.**

### 6.1 `mini2/store.py`

```python
MAX_VALUE_BYTES = 65536

@dataclass(frozen=True)
class Entry:
    value: bytes | None   # None = tombstone
    ts: int
    replica: str

class Store:
    def __init__(self, replica_id: str): ...
    replica_id: str
    clock: int                                   # read under lock

    def put(self, key: str, value) -> Entry      # JSON-encode, size check, clock += 1, store, return entry
    def delete(self, key: str) -> Entry          # tombstone with a new version
    def get(self, key: str, default=None)        # decoded JSON value; default if missing or tombstone
    def get_entry(self, key: str) -> Entry | None
    def merge(self, entries: dict[str, Entry]) -> list[str]
        # for each (k, e): replace if missing locally or (e.ts, e.replica) > (mine.ts, mine.replica);
        # always clock = max(clock, e.ts); return keys whose stored entry changed
    def snapshot(self) -> dict[str, Entry]       # shallow copy under lock
    def state_hash(self) -> str
    def counts(self) -> tuple[int, int]          # (entries incl. tombstones, tombstones)

    # conventions (implemented on top of put/delete and an internal prefix scan)
    def incr(self, name: str, delta: int = 1) -> Entry   # own slot = old slot value (or 0) + delta
    def counter(self, name: str) -> int                  # sum of live slots
    def set_add(self, name: str, element: str) -> Entry  # put set/<name>/<element> = True
    def set_remove(self, name: str, element: str) -> Entry
    def set_members(self, name: str) -> set[str]
```

Rules:
- Keys are non-empty `str`. Counter and set **names** must be non-empty and contain no `/`
  (`ValueError` otherwise). Set elements are non-empty strings and may contain `/`.
- Size check applies to the encoded bytes of `put` values: `len(encoded) > MAX_VALUE_BYTES` raises.
- `state_hash`: SHA-256 hex over keys in sorted order; for each key feed
  `json.dumps([key, e.ts, e.replica, None if e.value is None else e.value.hex()], separators=(",", ":"), ensure_ascii=True).encode("ascii") + b"\n"`.
  Identical maps give identical hashes on every OS.

### 6.2 `mini2/membership.py`

```python
@dataclass
class Member:
    replica_id: str
    address: str
    heartbeat: int
    left: bool = False

class Membership:
    def __init__(self, self_id: str, self_address: str, fail_timeout: float, now=time.monotonic): ...
    def tick(self) -> None                     # own heartbeat += 1
    def mark_self_left(self) -> None           # own left = True, heartbeat += 1
    def merge(self, rows: list[Member]) -> None
    def table(self) -> list[Member]            # copies of all rows, including self and left rows
    def status_of(self, replica_id: str) -> str   # "self" | "alive" | "gone" | "left"
    def statuses(self) -> dict[str, str]
    def alive_peers(self) -> list[Member]      # not self, not left, heartbeat rose within fail_timeout
    def gone_peers(self) -> list[Member]       # not self, not left, heartbeat stale > fail_timeout
```

Merge rule, per remote row:
- Ignore rows whose `replica_id` is our own (we are authoritative for our row).
- Accept the remote row if we have no row for it, or `remote.heartbeat > mine.heartbeat`, or the
  heartbeats are equal and `remote.left and not mine.left`.
- When a row is accepted, set its local `last_change = now()`. `last_change` is local only; it is never sent.

`now` is a parameter only so unit tests can use a fake clock.

### 6.3 `mini2/oplog.py`

```python
class OpLog:
    def __init__(self, path: str | None, replica_id: str): ...   # path None = disabled (all calls no-op)
    def write(self, ev: str, **fields) -> None
    def close(self) -> None
```

Each line is one JSON object: `{"t_wall": time.time(), "t_mono": time.monotonic(), "replica": <self id>, "ev": <ev>, ...fields}`.
Thread-safe (one lock), line-buffered, file opened in append mode with UTF-8 encoding.
File name: `<log_dir>/<replica_id>.jsonl`.

Events and fields (use exactly these names):

| ev | fields |
|---|---|
| `start` | `address`, `seeds` |
| `put` | `key`, `ts`, `writer`, `bytes` |
| `delete` | `key`, `ts`, `writer` |
| `get` | `key`, `ts`, `writer` (both `null` if missing) |
| `apply` | `key`, `ts`, `writer`, `deleted`, `source` (`"push"`, `"sync"` or `"join"`) — only when a merge changed the local entry |
| `push_send` | `peer`, `entries`, `ok`, `dropped`, `ms` |
| `sync` | `peer`, `sent`, `received`, `applied`, `ok`, `ms` (initiator side) |
| `join` | `via`, `ok`, `entries`, `members` |
| `member` | `peer`, `address`, `status` (`"alive"`, `"gone"` or `"left"`) — on each status transition |
| `leave` | `stage` (`"start"` or `"done"`) |
| `stop` | — |

`writer` is the entry's replica id (the version tiebreaker), distinct from `replica` (the logging process).

### 6.4 `mini2/node.py`

```python
PUSH_TIMEOUT = 1.0
SYNC_TIMEOUT = 5.0
HEARTBEAT_TIMEOUT = 1.0
JOIN_TIMEOUT = 2.0
PROBE_EVERY = 5          # heartbeat ticks between probe/fallback attempts
MAX_BATCH = 500          # entries per Push
SERVER_WORKERS = 16

class Node:
    def __init__(self, port: int = 0, host: str = "0.0.0.0", advertise: str | None = None,
                 seeds: list[str] = (), sync_interval: float = 2.0, heartbeat_interval: float = 1.0,
                 fail_timeout: float = 5.0, log_dir: str | None = None, drop_push_prob: float = 0.0): ...
    replica_id: str
    address: str              # advertise address; default f"127.0.0.1:{bound_port}"

    def start(self) -> None   # bind server, join via seeds, start background threads
    def stop(self) -> None    # abrupt stop: no leave announcement (used to simulate a crash)
    def leave(self) -> None   # graceful leave, then stop

    # data API (phase 3)
    def put(self, key, value) -> None
    def get(self, key, default=None)
    def delete(self, key) -> None
    def incr(self, name, delta=1) -> None
    def counter(self, name) -> int
    def set_add(self, name, element) -> None
    def set_remove(self, name, element) -> None
    def set_members(self, name) -> set[str]

    def status(self) -> dict  # same fields as StatusReply, as plain Python types
```

The gRPC servicer is a small class inside `node.py` whose methods call into the `Node`.
Channels/stubs are cached per address and reused; all are closed on `stop`.
Bind with `server.add_insecure_port(f"{host}:{port}")` and use the returned port number when `port=0`.

**Start**
1. Create `Store`, `Membership` (self row heartbeat 0), `OpLog`; bind server; log `start`.
2. For each seed (skip our own address): call `Join(JoinRequest(joiner=<self row>))` with `JOIN_TIMEOUT`.
   On the first success, merge the snapshot's entries (`source="join"`) and members; stop trying. On failure try the next one.
   If none succeed, run alone; the heartbeat loop's fallback keeps trying.
3. Start threads: sender, sync, heartbeat.

**Write path** (`put`, `delete`, `incr`, `set_add`, `set_remove`): call the store, log, put
`(key, entry)` on a `queue.Queue`, return. After `leave()` has begun, these raise `RuntimeError`.

**Sender thread**: block on the queue (0.1 s timeout so it can see the stop event); drain up to
`MAX_BATCH` items into one `EntryBatch`; for each alive peer: if `random.random() < drop_push_prob`,
skip it and log `dropped=True`; otherwise call `Push` with `PUSH_TIMEOUT`, log `push_send`, ignore
`grpc.RpcError`. Call `task_done()` for every item taken so `queue.join()` works.

**Push handler**: merge entries (`source="push"`), log each changed key as `apply`, return `Ack`.

**Sync thread**: every `sync_interval`, pick one random alive peer; send our full snapshot with
`Sync` (`SYNC_TIMEOUT`); merge the reply (`source="sync"`); log `sync`. No alive peers: do nothing.

**Sync handler**: merge the request (`source="sync"`), then reply with our full snapshot.

**Join handler**: merge the joiner's row into membership, reply with our full snapshot and member table.

**Heartbeat thread**, every `heartbeat_interval`:
1. `membership.tick()`.
2. If there are alive peers, send our table to one random alive peer with `Heartbeat`; merge the reply.
3. Every `PROBE_EVERY` ticks: if there are gone peers, send `Heartbeat` to one random gone peer (a probe);
   if there are no alive peers, try `Join` through each seed (skip self) as in Start, with a 0.5 s timeout.
4. Compare `membership.statuses()` with the previous tick's; log a `member` event for each change.

**Heartbeat handler**: merge the incoming table; reply with our table.

**Leave**: log `leave start`; refuse further writes; `queue.join()` (flush pushes); sync once with
one random alive peer; `membership.mark_self_left()`; send `Heartbeat` with our table to **every**
alive peer (ignore errors); log `leave done`; `stop()`.

**Stop**: set the stop event; join threads (timeout 2 s each); `server.stop(grace=0.5)`; close channels; log `stop`; close the log.

**Conversions** between `Entry`/`Member` and protobuf live as module-level functions in `node.py`
(`entry_to_pb`, `entry_from_pb`, `member_to_pb`, `member_from_pb`). Deleted entries are sent as
`deleted=True` with empty `value`.

### 6.5 `peer.py` (phase 4)

```
python peer.py [--port 50051] [--host 0.0.0.0] [--advertise IP:PORT]
               [--seeds a:p,b:p] [--seeds-file hosts.txt]
               [--sync-interval 2.0] [--heartbeat-interval 1.0] [--fail-timeout 5.0]
               [--log-dir logs] [--drop-push-prob 0.0] [--no-repl]
               [--workload {random,counter}] [--duration 30] [--rate 20] [--keys 100]
               [--count 1000] [--counter-name c] [--exit-after-workload]
```

- On start, print exactly one line `READY <replica_id> <address>` and flush.
- `--seeds-file`: one `host:port` per line; blank lines and `#` comments ignored.
- Workload `random`: for `--duration` seconds at `--rate` puts/s, `put(f"k/{random.randrange(keys)}", random int)`.
  Workload `counter`: `--count` calls of `incr(counter_name)` at `--rate`/s.
  When done print `WORKLOAD_DONE <n>`. With `--exit-after-workload`, call `leave()` and exit 0.
- Afterwards: REPL on stdin unless `--no-repl`; with `--no-repl`, serve until terminated.
- REPL commands (one per line; print results; errors print `ERR <message>` and continue):
  `put <key> <value>` (value parsed as JSON; if that fails, stored as a string), `get <key>`, `del <key>`,
  `incr <name> [delta]`, `ctr <name>`, `sadd <set> <elem>`, `srem <set> <elem>`, `smembers <set>`,
  `status`, `peers`, `hash`, `leave` (graceful, exit 0), `quit` (same as leave),
  `crash` (`os._exit(1)`, no leave), `help`.

### 6.6 Tools (phases 4–5)

- `tools/gen_proto.py`: runs `grpc_tools.protoc.main(["", "-I.", "--python_out=.", "--grpc_python_out=.", "mini2/replica.proto"])` from the repo root.
- `tools/launch.py --count N [--base-port 50051] [--host-ip 127.0.0.1] [-- <extra peer.py args>]`:
  starts N `peer.py --no-repl` processes with `sys.executable`; peer *i* uses port `base+i`,
  advertise `host-ip:port`, seed = peer 0's address. Prints each `READY` line; Ctrl-C terminates all.
- `tools/status.py ADDR... | --hosts FILE [--wait SECONDS]`: calls `Status` on each address and prints
  one row per peer (replica id prefix, entries, tombstones, hash prefix, counts of alive/gone/left);
  then `CONVERGED` (all reachable peers' hashes equal) or `DIVERGED`, and exits 0 or 1.
  `--wait` polls once per second until converged or the time runs out. Unreachable peers are listed and excluded.
- `tools/netcheck.py --hosts FILE [--samples 20]` (phase 5): for each address, `samples` × `Status`;
  RTT = t1 − t0; offset = remote `wall_time` − (t0 + t1)/2; report min/median RTT and the offset of the
  min-RTT sample; write `logs/offsets-<this hostname>.json`.

## 7. Phases

Work one phase at a time. **At the end of each phase, stop** and report to the reviewer (format in §8).
Do not start the next phase until the reviewer says so. Every phase's tests must pass, together with
all earlier tests, via `python -m pytest -q`.

Test conventions: never use bare `sleep` to wait for a condition. Use `tests/helpers.py::wait_until(cond, timeout)`,
which polls every 20 ms and fails with a clear message. Live tests use short timings
(sync 0.2 s, heartbeat 0.1 s, fail timeout 0.6 s) and `port=0`. The full suite should finish in under
2 minutes. Use `@settings(deadline=None)` on Hypothesis tests.

### Phase 0 — Scaffold

Build:
- Directory layout, `pytest.ini` (`testpaths = tests`), `hosts.example.txt`.
- `requirements.txt` with exact pins for the five dependencies. `grpcio` and `grpcio-tools` **must be the
  same version**, or the generated code will complain at import time. Pick versions that install as wheels on Python 3.13.
- `mini2/replica.proto` (§5), `tools/gen_proto.py`, generated `replica_pb2.py` / `replica_pb2_grpc.py`.
- Update `CLAUDE.md` with the setup and test commands for macOS and Windows.

Tests (`test_smoke.py`): `mini2.replica_pb2` and `mini2.replica_pb2_grpc` import; a `ReplicaStub`
class exists; an `Entry` message round-trips through `SerializeToString`/`FromString`.

Reviewer action: each teammate creates a venv on their laptop, installs `requirements.txt`, and runs the tests.

### Phase 1 — Store (no networking)

Build `mini2/store.py` (§6.1).

Tests, `test_store.py`:
- put/get round-trip for str, int, float, bool, list, dict, None-as-value (`put(k, None)` stores JSON `null`, distinct from delete).
- `get` of a missing key and of a deleted key returns the default.
- Delete leaves a tombstone: `counts()` reports it, and `state_hash` changes.
- A value of exactly 65,536 encoded bytes is accepted; 65,537 raises `ValueError`.
- The clock increments once per local write; merging an entry with `ts=100` raises the clock to at least 100, even when the entry is not applied.
- Merge keeps the higher version; equal `ts` is broken by replica id; an older entry arriving late is ignored; `merge` returns exactly the changed keys.
- A tombstone with a higher version beats a value, and a value with a higher version beats a tombstone.
- Counters: two stores increment (including a negative delta), merge both ways, and both read the same sum.
- Sets: add, remove, and members; a concurrent add and remove of one element converges to the higher version on both stores.
- Names containing `/` raise `ValueError`.
- `state_hash` is independent of insertion order.

Tests, `test_store_properties.py` (Hypothesis; generate random maps of entries over a small key and replica alphabet):
- Merge is commutative: A←B and B←A give equal snapshots.
- Merge is associative.
- Merge is idempotent.
- For 2–5 stores with random writes and a random merge order, merging until every store has seen every other gives identical `state_hash` everywhere.
- Counter: random increments on N stores; after full merging, every store's `counter()` equals the true total.

### Phase 2 — Membership and the node skeleton

Build `mini2/membership.py` (§6.2) and `mini2/oplog.py` (§6.3). Build `mini2/node.py` with:
- server and servicer;
- `Join`, `Heartbeat` and `Status` handlers;
- start, join via seeds, the heartbeat thread (including probes and the seed fallback), and `stop`;
- `member` and `join` logging.

`Push`, `Sync`, the data API, the sender and sync threads, and `leave` come in phase 3.
Join already returns and merges store snapshots, which are empty here.

Tests, `test_membership.py` (pure, fake clock):
- A higher heartbeat wins; an equal heartbeat with `left` wins; remote rows for our own id are ignored.
- A row whose heartbeat stops rising becomes `gone` after `fail_timeout`, and becomes `alive` again when it rises.
- Left rows are never in `alive_peers` or `gone_peers`; self is never in either.
- Hypothesis: table merge is commutative and idempotent (compare the `(replica_id, heartbeat, left)` sets).

Tests, `test_membership_live.py` (real nodes on localhost):
- A starts alone; B and C use A as their seed. Within 2 s every node lists the other two as `alive`. B learns of C even though B only contacted A.
- `Status` returns the right `replica_id`, `address`, and member statuses.
- One node is stopped with `stop()`. The others mark it `gone` within `fail_timeout` + 3 heartbeat intervals, and a `member … gone` line appears in their op logs.
- Seed fallback: D starts with `seeds=[<A's address>]` before A exists (reserve the port first). After A starts on that port, D joins within 2 s.
- An op-log file exists for each node, and every line parses as JSON with `t_wall`, `t_mono`, `replica`, `ev`.

### Phase 3 — Replication

Build the remaining parts of §6.4:
- data API and write path;
- sender thread, `Push` handler;
- sync thread, `Sync` handler;
- `drop_push_prob`;
- `leave`;
- `put`/`delete`/`get`/`apply`/`push_send`/`sync`/`leave` logging.

Tests, `test_replication.py` (3 live nodes unless stated):
- A `put` on A becomes visible on B and C within 1 s.
- With `drop_push_prob=1.0` on A, a put on A still reaches B and C, by sync, within 5 sync intervals.
- `put` returns in under 50 ms while one peer is stopped but not yet marked gone.
- A and B write the same key concurrently. All nodes converge to the same value, the one with the higher `(ts, replica)`.
- A delete propagates, and a tombstone wins over an older put.
- Each of 3 nodes increments one counter 100 times; every node reads 300.
- Sets converge across nodes.
- A node that joins after 200 writes has every key, and its `state_hash` matches the seed's right after `start()` returns.
- Leave under writes: A writes 200 keys and immediately calls `leave()`. All 200 keys are on B and C, A is `left` on both, and A's later `put` raises `RuntimeError`.
- Mixed random workload on all nodes for 2 s: after the writes stop, all `state_hash`es become equal.
- The op log contains `put` lines with versions and `apply` lines with `source`.

### Phase 4 — Peer app, tools, end-to-end tests

Build `peer.py` (§6.5), `tools/launch.py`, `tools/status.py` (§6.6), and `README.md` (setup, running
one peer, running several locally, checking convergence).

Tests, `test_e2e.py` (separate processes, started with `sys.executable`, all on localhost, fixed free ports):
- 4 peers. Two run `--workload random --duration 3 --rate 50`. Then `tools/status.py --wait 10` exits 0 (converged).
- 3 peers run `--workload counter --count 200` with the REPL enabled and stdin piped. After each prints `WORKLOAD_DONE` and `status.py --wait 10` reports converged, the test sends `ctr c` to each peer and reads `600` from every one.
- Crash: terminate one peer process. `status.py` on the others shows it `gone` within the fail timeout plus a few seconds. A new peer on a new port (new replica id) joins, and all live peers converge with it.
- REPL smoke: pipe `put a 1`, `get a`, `sadd s x`, `smembers s`, `quit` into `peer.py` and check the output lines.
- Every op-log line from every process parses and has the common fields; the count of `put` lines matches the workload count.

Reviewer action: run the full suite on the macOS laptop and on one Windows laptop.

### Phase 5 — LAN validation (baseline complete)

Build `tools/netcheck.py`, `docs/lan-runbook.md`, `docs/results/TEMPLATE.md`. Claude Code writes the
runbook and tools. The team runs the sessions on the three laptops and pastes results back for analysis.

The runbook contains:

**Checklist:**
- Python 3.13 venv with pinned requirements on each laptop.
- Fixed IP per laptop.
- Python allowed through the Windows Firewall and the macOS firewall for incoming connections.
- Sleep disabled and Wi-Fi off.
- `hosts.txt` lists one or two peers per laptop with real LAN IPs.
- Every peer is started with `--advertise <its LAN IP>:<port>`.

**Sessions** (each records commands, expected result, observed result, and logs collected):

| # | Session | Pass condition |
|---|---|---|
| T1 | Connectivity: one peer per laptop; `netcheck` from each laptop | Every pair reachable; RTTs recorded |
| T2 | Clock offsets: keep each laptop's `offsets-*.json` | Files saved with the results |
| T3 | Convergence: 2 peers per laptop, `random` workload for 30 s on all, then `status.py --wait 15` | `CONVERGED` |
| T4 | Counter: 6 peers × `--count 1000` | Every peer reads 6000 |
| T5 | Lost pushes: one peer with `--drop-push-prob 1.0` during T3's workload | Converges after writes stop |
| T6 | Crash and rejoin: `crash` one peer mid-workload, restart it | Others mark it gone; the restarted peer converges |
| T7 | Graceful leave under writes: `leave` mid-workload | Its writes present everywhere; `left` on all peers |
| T8 | Partition: unplug laptop 1 for 30 s while all laptops write; replug | Converges after replug; keys whose final value came from the other side are counted |

Phase 5 is done when T1–T8 are recorded in `docs/results/` and any failures are either fixed (within
this plan) or written up as findings for the discovery phase.

**Baseline complete** means: all tests pass on macOS and Windows; T1–T8 are recorded; `CLAUDE.md` is
current; the Deviations log below is complete.

## 8. Working rules for Claude Code

1. **This plan is the spec.** Implement it as written. If something is wrong, ambiguous, or impossible,
   stop and ask; do not redesign. If a small deviation is unavoidable (a library quirk, a platform
   difference), make the smallest change, add it to the Deviations log (§9), and call it out in the phase report.
2. **No over-abstraction.**
   - Use only the classes in §6; prefer plain functions.
   - No base classes, interfaces, factories, registries, plugin hooks, configuration classes, or dependency injection.
   - No speculative parameters or extension points. No features listed in §3.
3. **One phase at a time.**
   - At phase end, stop and report: what was built (files), tests added, the `pytest` summary line,
     deviations, open questions, and anything the reviewer should check by hand.
   - Leave the changes uncommitted unless the reviewer asks for a commit.
4. **Tests are part of the phase.** Write the listed tests (more if useful). Never skip, weaken, or
   delete a test to make it pass. If a listed test seems wrong, ask.
5. **Threads and locks.** One lock per class. Never make an RPC or block on a queue while holding a lock.
   Background threads check a shared `threading.Event` to stop.
6. **Cross-platform.**
   - Code must run unchanged on macOS and Windows.
   - Use `pathlib`, `sys.executable`, and subprocess argument lists (never `shell=True`).
   - No POSIX-only signals or APIs.
   - Open text files with `encoding="utf-8"`.
7. **Dependencies.** Only those in §2. Standard library otherwise.
8. **Keep `CLAUDE.md` current.** Update it at the end of every phase:
   - current phase and status;
   - setup and test commands;
   - platform gotchas found.
   You may edit `CLAUDE.md` freely. Edit this plan only to update the Deviations log and the phase checklist, unless the reviewer asks.

## 9. Phase checklist and deviations log

| Phase | Status | Reviewed |
|---|---|---|
| 0 Scaffold | done (4 tests pass on Windows, Python 3.13.17) | 2026-12-12 |
| 1 Store | done (72 tests pass on Windows, Python 3.13.17) | 2026-12-12 |
| 2 Membership + node skeleton | done (95 tests pass on Windows, Python 3.13.17) | 2026-12-12 |
| 3 Replication | done (107 tests pass on Windows, Python 3.13.17) | 2026-12-12 |
| 4 Peer app, tools, e2e | done (112 tests pass on Windows, Python 3.13.17, about 27 s) | 2026-12-12 |
| 5 LAN validation | tools and docs done (113 tests pass on Windows); sessions T1–T8 not yet run | tools and docs: 2026-12-12 |

Deviations (append only):

| Phase | What changed from the plan | Why | Approved by |
|---|---|---|---|
| 0 | `IMPLEMENTATION_PLAN.md` lives at `CLAUDE/plan/IMPLEMENTATION_PLAN.md`, not the repo root (§4); the design doc is saved beside it as `CLAUDE/plan/Mini 2 Baseline Design.md` | Reviewer's chosen location | Reviewer, 2026-12-12 |
| 0 | Added `.gitignore` (`__pycache__/`, `logs/`), not listed in §4 | Keep bytecode and op logs out of `git status` | Reviewer, 2026-12-12 |
| 1 | Added `.claude/skills/python-documentation/SKILL.md` (documentation standard for Claude Code), not listed in §4 | Reviewer asked for a documentation standard | Reviewer, 2026-12-12 |
| 2 | gRPC server and channels set `grpc.max_receive_message_length` / `grpc.max_send_message_length` above the 4 MB default | Full-state `Sync`/`Join` and `Push` batches of up to 500 × 64 KB entries can exceed 4 MB | Reviewer, 2026-12-12 |
| 1 | `CLAUDE/` removed; its contents moved to `.claude/` (plan and design doc now at `.claude/plan/`), replacing the Phase 0 location above | Keep all Claude Code material in one folder | Reviewer, 2026-12-12 |
| 2 | Heartbeat and probe RPC timeout is `min(HEARTBEAT_TIMEOUT, heartbeat_interval)`, not a flat `HEARTBEAT_TIMEOUT` | Windows does not refuse connections to a closed port promptly; a 1 s block on a dead peer stalled heartbeats past the 0.6 s test fail timeout and got live nodes marked gone. Unchanged at default timings. Details: `.claude/execution/deviations.md` D5 | Reviewer, 2026-12-12 |
| 2 | Channels set `grpc.max_reconnect_backoff_ms = 5000` | Default backoff grows to 120 s, so a peer returning at the same address could stay unreachable on a cached channel for minutes. Details: `.claude/execution/deviations.md` D6 | Reviewer, 2026-12-12 |
| 3 | `stop()` closes channels before joining threads (§6.4 closes them last); no new RPC starts once stop has begun | On Windows a call to a just-died peer waits out its full timeout, so threads outlived the 2 s join and stop/leave were slow; closing cancels in-flight calls. Details: `.claude/execution/deviations.md` D7 | Reviewer, 2026-12-12 |
| 6 | Measurement plan build: workload runs in a thread when the REPL is on (D8); `Node.log_event` (D9); `netcheck.py` records `local_ips` (D10); run folder names include the cell or label (D11); extra tool options `sweep.py --env/--record/--cell`, `SMOKE`, `analyze.py --whole-log` (D12) | M6 needs REPL commands mid-workload; peer-written events need the node's op log; the reference offsets file must be identifiable by IP; cells of one scenario would collide; LAN runs need the same run.json and analysis as local runs. Details: `.claude/execution/deviations.md` D8–D12 | Reviewer, 2026-12-12 |
| 6 | Fixes from the macOS validation: server sets `grpc.so_reuseport = 0` (D13); the clock-step check ignores a jump on a single op-log line (D14); `dirty` ignores untracked files (D15) | macOS let two peers share a port silently; a paused process raised a false clock step; `hosts.txt` alone made every run `dirty`. Details: `.claude/execution/deviations.md` D13-D15 | Reviewer, 2026-12-12 |
| 6 | Added `tools/lanrun.py`, which runs T1–T7 and M1, M3, M5a, M5b, M6a across the laptops (D16); T8 and M6b stay by hand | Every variation reruns these runs, and doing them by hand is slow and error-prone. Design: `.claude/plan/LAN_HELPER_DESIGN.md` | Reviewer, 2026-12-12 |
