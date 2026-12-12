# Every process keeps the whole memory, and the copies agree eventually

Mini 2 will ship a Python library in which every process on the LAN holds a full copy of a shared key-value memory. Writes apply locally without waiting for anyone, spread to the other peers in the background, and conflicts settle by CRDT last-writer-wins. There is no leader. This document fixes the baseline design, names the source of every major idea for the final report, and lists the corner cases we will probe next.

- **Status** Baseline design, draft for team review
- **Date** 9 December 2026, revised 11 December
- **Phase** 1 of 5: design, then build, discovery, research, write-up

Every process is a peer holding the full map (the four small squares stand for the same keys everywhere). No peer is in charge. The process count per laptop is illustrative: any number may run, join or leave.

Push on write Anti-entropy (periodic pairwise sync) Join (state copy)

[Use cases](#problem) [Goals](#goals) [Sourced ideas](#ideas) [Versus on-node memory](#contrast) [Architecture](#arch) [Library boundary](#boundary) [Data model](#data) [Flows](#flows) [Guarantees](#guarantees) [Communication](#rpc) [Membership](#membership) [Test bed](#env) [Discovery plan](#discovery) [Variations](#variation) [Phases](#phases) [Decisions](#decisions) [Open questions](#open) [References](#refs)

## An offline-capable spreadsheet is our primary case; social feeds are secondary

We picked use cases where a slightly stale value is acceptable but a frozen or slow app is not. The spreadsheet is the primary case: it is our main reference for applying the design and the subject of any demonstration. Social feeds stay as a secondary case for discussion; that pattern already runs on CRDT-style last-writer-wins in production.

| Use case | What users do | What it demands of the memory | Design decision it drives |
| --- | --- | --- | --- |
| **Primary: offline-capable collaborative spreadsheet** | Several people edit the same sheet. Any of them may go offline (plane, dropped Wi-Fi), keep editing, and reconnect later. | Edits never block on the network. Edits to different cells all survive. A same-cell conflict ends with one value on every peer. A reconnecting peer catches up without manual merging. | One key per cell, so only same-cell edits conflict. A cell is replaced as a whole, so last-writer-wins matches what users expect. Row and column order are stored as data, not baked into the keys. |
| **Secondary: social media feed** | Authors post, edit and delete; readers scroll timelines; many people like the same post at once | Writes never block; a post appearing a moment late is fine; deletes must stick; concurrent likes must all count | Per-key LWW, tombstone deletes, a set convention for timelines and per-replica counter slots for likes. SoundCloud's stream store Roshi uses an LWW-element-set for timestamped events[15](#r15). |

### Why the spreadsheet is an availability-first case

A peer going offline is a partition from everyone else's point of view, and in this product partitions are routine, not rare. Blocking typing until a quorum is reachable would make the product unusable, so availability wins. Convergence on reconnect provides the eventual consistency. This is the local-first model[17](#r17).

### Why last-writer-wins fits a cell

LWW is safe when one key holds one unit of user intent that is replaced whole. A cell meets that rule. A paragraph of free text does not, which is why the collaborative-text case lost work in the earlier design.

Mainstream spreadsheets coordinate edits through a central server. Ours is the leaderless, offline-first variant, which is the part we want to study.

## The baseline targets availability and convergence, not up-to-the-moment reads

### Goals

- A Python library each application process embeds; every process is an equal peer.
- Full replication: every process holds the entire key-value memory.
- Local reads and writes that never wait on the network.
- Guaranteed convergence: peers that have seen the same updates hold the same map[1](#r1).
- Any number of processes across three laptops; processes may join, leave or crash.
- Enough instrumentation to measure staleness, lost updates and convergence time.

### Non-goals for the baseline

- Linearizable (always up-to-date) reads and writes[10](#r10).
- Multi-key transactions and atomic read-modify-write (beyond the counter convention).
- Character-level text merging inside one field.
- Persistence to disk, security and authentication.
- Garbage collection of tombstones and departed peers' counter slots.
- Kernel shared memory between processes on the same laptop (planned as a [variation experiment](#variation)).
- Adaptive failure detection and zero-configuration LAN discovery (exploration and a [planned variation](#variation)).

## Each major idea has a source we can cite in the final report

CRDTs give us the merge rule and data structures. The replication pattern around them is older: optimistic replication with epidemic dissemination.

| Idea | What we take | Where it lives in our design | Source |
| --- | --- | --- | --- |
| Optimistic replication | Read and write any replica without synchronizing first; propagate in the background | Local `put`/`get` | Saito & Shapiro 2005[6](#r6); Bayou 1995[8](#r8) |
| Eventual consistency | If updates stop, every read eventually returns the last value; read-your-writes and monotonic reads as named session properties | Our stated guarantee and evaluation vocabulary | Vogels 2008[7](#r7) |
| State-based CRDT (convergent, CvRDT) | A merge that is order-insensitive, grouping-insensitive and idempotent guarantees strong eventual consistency | `merge()` | Shapiro et al. 2011[1](#r1)[2](#r2) |
| LWW register / LWW-element-set | Keep the value with the highest timestamp; ties broken by replica id | Every map entry; set convention | Shapiro et al. 2011[2](#r2) |
| Timestamped "most recent wins" | Tag each modification with a timestamp to approximate the latest update | Version on every entry | Johnson & Thomas 1975[3](#r3) |
| Logical (Lamport) clocks | A counter bumped on each event and raised to the maximum seen on receipt orders events without wall clocks | Entry version `(ts, replica)` | Lamport 1978[4](#r4) |
| G-Counter / PN-Counter | One slot per replica, summed | Counter key convention | Shapiro et al. 2011[2](#r2) |
| Direct mail and anti-entropy | Send each update to everyone immediately; periodically reconcile with a random peer to catch what was missed | Push on write; periodic `Sync` | Demers et al. 1987[5](#r5) |
| Death certificates | Represent deletes as records that spread like updates | Tombstones (`value = None`) | Demers et al. 1987[5](#r5) |
| Gossip-style failure detection | Each member increments its own heartbeat counter; tables are gossiped and merged; a counter that stops rising means failure | Membership table | van Renesse, Minsky & Hayden 1998[21](#r21) |
| Checksums before full comparison | Exchange a checksum first; compare full databases only when the checksums disagree | Digest-first sync variation | Demers et al. 1987[5](#r5) |
| Local-first software | Each device keeps a working copy, edits offline and merges on reconnect | The spreadsheet use case's offline editing | Kleppmann et al. 2019[17](#r17) |
| Fractional indexing | Order items by a sortable position; insert between two items by choosing a position between theirs | Row and column position keys (application level) | Figma 2019[16](#r16) |

Our own choices, needing no citation: one map with counters and sets as naming conventions, a fresh replica id on every process start, and the transport layout.

## We deliberately take the weaker guarantee that on-node shared memory never has to

Memory on one machine is cache-coherent: once one core sees a write, every core sees it within nanoseconds. Emulating that across a network requires every operation to wait for a majority of peers. We chose the opposite end on purpose, to study the problems a leaderless, weakly consistent system creates and how real systems handle them.

**On-node shared memory** Coherent per location; every read sees the latest write. The formal ideal is linearizability[10](#r10).

**Quorum or consensus over a network** Linearizable registers from majority quorums (ABD)[11](#r11). Every operation waits for a majority; a minority partition blocks.

**This project: eventual** Local reads and writes, background propagation, guaranteed convergence[1](#r1)[7](#r7). Never blocks; may read stale data.

Stronger, slower, blocks under partition Weaker, faster, always available

We considered and set aside a sharded, quorum-replicated design in the style of Dynamo[9](#r9); full replication removes placement and rebalancing from the baseline.

## Each peer is the application's own process with the library inside it

One peer. The membership table supplies the peer list the replicator pushes and syncs to.

| Component | Responsibility |
| --- | --- |
| **Library API** | The only thing applications import. Plain keys, helpers for counters and sets, and (proposed) change notifications. |
| **LWW store** | An in-memory dict of entries; applies local writes and merges remote ones. |
| **Lamport clock** | Produces versions for local writes; advanced by every merged entry[4](#r4). |
| **Replicator** | Pushes each new entry to all known peers; runs periodic full-state sync with one random peer[5](#r5). |
| **Membership** | A gossip-style heartbeat table: seed-list discovery, alive/left rows merged by highest heartbeat, local timeouts for crashes[21](#r21) (see [membership](#membership)). |
| **gRPC layer** | One service per peer carrying pushes, syncs, joins and heartbeats[18](#r18). |

## The library stays general, and the spreadsheet is an application on top

The library has no spreadsheet concepts. Every spreadsheet corner case is either a generic guarantee the library provides or a data-modeling choice the application makes.

### What the library provides (all generic)

| Capability | Why the spreadsheet needs it | Status in baseline |
| --- | --- | --- |
| Local `get` / `put` / `delete` with no network wait | Editing offline | Already designed |
| Versions ordered by `(Lamport ts, replica id)` | Same winner on every peer, without trusting wall clocks[4](#r4) | Already designed |
| Tombstone deletes | A cleared cell stays cleared[5](#r5) | Already designed |
| Push on write, periodic anti-entropy, snapshot on join | A reconnecting peer catches up on everything it missed[5](#r5) | Already designed. Periodic sync, not push, is what covers a peer returning from a partition (see [Flows](#flows)). |
| **Change counter** (`changes()`): a local number that goes up whenever a merge from another peer changes any key. No callbacks. | The demo polls one cheap number and re-reads cells only when it moves, instead of re-reading every cell on a timer | Decided Added only if the demo is built; the baseline has no change notifications. |
| **Structured values** (JSON-encoded) | Store a cell's formula and related fields together | Decided |

### What the application does (pure modeling)

- **Key schema** with stable IDs, not `A1`-style addresses.
- **Reading a sheet:** list the row and column sets with the set helper, then `get` each cell key. The library offers no general prefix scan, by decision, to stay minimal.
- **Row and column order** as fractional-index position keys (see [Data model](#data)).
- **Formulas:** store the formula text and recompute locally when the change counter moves. Derived values are never replicated.
- **Same-cell conflicts:** LWW working as designed. The app may show which edit won.

### How we check the boundary

The same API must support a second, unrelated example with an equally thin layer, such as cluster membership through per-node heartbeat keys. If both examples are thin layers over one API, the library is general.

### Where this could bend later

Cells whose text merges character by character would need a sequence CRDT[17](#r17). The general answer is to let the library support more than one value type behind the same replication layer, not to specialize it for spreadsheets. That is a candidate for the variation phase, not the baseline.

## The whole data model is one last-writer-wins map

Every key holds a value and a version. Merging keeps the higher version of each key, so the result is the same whatever order messages arrive in, and receiving a message twice changes nothing. Those properties make it a state-based CRDT[1](#r1).

```
@dataclass
class Entry:
    value: bytes | None      # None = deleted (tombstone)
    ts: int                  # Lamport counter
    replica: str             # tiebreaker; fresh UUID per process start

class Store:
    def __init__(self, replica_id):
        self.id, self.clock, self.entries = replica_id, 0, {}

    def put(self, key, value):
        self.clock += 1
        e = Entry(value, self.clock, self.id)
        self.entries[key] = e
        return e                              # replicator pushes it to peers

    def get(self, key):
        e = self.entries.get(key)
        return None if e is None else e.value

    def delete(self, key):
        return self.put(key, None)

    def merge(self, remote):                  # remote: dict[str, Entry]
        for k, e in remote.items():
            mine = self.entries.get(k)
            if mine is None or (e.ts, e.replica) > (mine.ts, mine.replica):
                self.entries[k] = e
            self.clock = max(self.clock, e.ts)
```

### Counters and sets are naming conventions, not new types

Plain last-writer-wins loses concurrent read-modify-writes. Two conventions avoid that without new code paths.

| Need | Key pattern | Why it is safe | Source |
| --- | --- | --- | --- |
| Counter | `ctr/<name>/<replica_id>`; each replica writes only its own slot; value is the sum of all slots | Each slot has exactly one writer, so it never conflicts | G-/PN-Counter[2](#r2) |
| Set | `set/<name>/<element>`; add writes a marker, remove deletes | Different elements never conflict; add vs remove of one element is settled by LWW | LWW-element-set[2](#r2)[15](#r15) |
| Plain variable | Any other key | Last writer wins; correct when one process writes at a time | LWW register[2](#r2) |

### How the use cases map onto keys

**Social feed**

- `post/<author>/<post_id>`: post body; edits are LWW, deletes are tombstones
- `set/timeline:<author>/<post_id>`: an author's posts; a reader builds a feed by reading the timelines they follow, as Roshi does[15](#r15)
- `set/follows:<user>/<target>`: the follow graph
- `ctr/likes:<post_id>/<replica_id>`: like count without lost increments

**Offline-capable spreadsheet**

- `sheet/<sheet>/cell/<rowID>/<colID>`: cell contents (a literal value or formula text). Edits are LWW, and clearing a cell writes a tombstone.
- `set/rows:<sheet>/<rowID>` and `set/cols:<sheet>/<colID>`: which rows and columns exist
- `sheet/<sheet>/row/<rowID>/pos` and `…/col/<colID>/pos`: a sortable position for display order, using fractional indexing[16](#r16)
- Row and column IDs are random and never reused. Display labels (`A`, `7`) are computed by sorting on `pos`.

### Inserting a row changes no existing key

Inserting a row between rows at positions `p1` and `p2` creates a new row ID, adds it to the row set, and writes a position between `p1` and `p2`. No existing key changes, so the insert cannot collide with concurrent cell edits. If two peers insert at the same spot, the positions may tie, and the row ID breaks the tie the same way everywhere.

Positions should be variable-length strings, not floats. Repeated inserts at the same spot halve the gap each time and run out of float precision after about 50 inserts.

Two people typing in the same cell will lose one person's text: the cell is one value. That is a known limitation to observe, not fix, in the baseline.

## A write returns immediately and reaches everyone by push, or by sync if the push is lost

Between A's push and the sync, a read on C returns the old value. That stale-read window is one of the things we will measure.

### Join

1. Start with a fresh replica id and an empty map.
2. Contact any known peer and request a snapshot: its full map and peer list.
3. Merge the snapshot; raise the clock to the highest version seen.
4. Add your row to the member table; as tables are gossiped, others learn your address and start pushing. Periodic sync catches anything sent during the join.

### Leave and crash

- No data needs moving: every surviving peer already holds the whole map.
- A write a crashed peer had not yet pushed to anyone is lost; anything that reached one peer spreads from there.
- Membership only decides who receives pushes and syncs. A stale peer list slows delivery but cannot corrupt data, because merging is idempotent.
- **Graceful leave:** the leaving peer flushes pending pushes and runs a final sync before announcing `left`, so a clean exit loses no writes.
- **Returning from a partition:** pushes sent while a peer was unreachable are lost, but the next periodic sync exchanges full state in both directions, so the peer catches up and its offline edits spread. Peers marked `gone` stay on an occasional-probe list, and a peer with no reachable members falls back to the seed list (see [membership](#membership)).

## What callers can rely on, and what they cannot

### Guaranteed

- **Availability:** local writes and reads succeed even when every other peer is unreachable[6](#r6).
- **Read-your-writes** within one process: writes apply locally first[7](#r7).
- **Monotonic reads** within one process: merges only replace an entry with a higher version[7](#r7).
- **Same winner everywhere:** every peer orders versions by `(ts, replica)`[3](#r3)[4](#r4).
- **Convergence:** peers that have merged the same entries hold identical maps[1](#r1), and anti-entropy eventually delivers every entry to every connected peer[5](#r5).

### Not guaranteed

- A read on one peer sees a write just made on another (stale reads are allowed).
- Both of two concurrent writes to one key survive: one silently wins.
- "Last" means highest Lamport version, which may differ from wall-clock order.
- Ordering across keys: separate pushes can arrive out of order, so one peer may see a later write before an earlier one to a different key.
- Atomic multi-key updates, transactions, compare-and-swap.
- Bounded staleness: convergence has no deadline, only a likely range we will measure[13](#r13).

## Four RPCs carry everything, and the transport is our choice, not the CRDT's

CRDTs specify the merge, not the network. A state-based CRDT needs only that every replica's state eventually reaches every other, directly or through others, tolerating loss, duplication and reordering[1](#r1). Our push-plus-sync transport satisfies that, following direct mail and anti-entropy[5](#r5).

```
service Replica {
  rpc Push(EntryBatch) returns (Ack);          // after each local write
  rpc Sync(EntryBatch) returns (EntryBatch);   // anti-entropy: send mine, receive yours
  rpc Join(JoinRequest) returns (Snapshot);    // full map + known peers
  rpc Heartbeat(MemberTable) returns (MemberTable);  // gossip the membership table
}

message Entry {
  string key = 1;
  bytes  value = 2;
  bool   deleted = 3;
  uint64 ts = 4;
  string replica = 5;
}
message EntryBatch { repeated Entry entries = 1; }

message Member {
  string replica_id = 1;
  string address = 2;     // host:port
  uint64 heartbeat = 3;   // incremented only by this member
  bool   left = 4;        // graceful departure (tombstone)
}
message MemberTable { repeated Member members = 1; }
```

## Membership is itself a small CRDT: a seed list plus a gossip-style heartbeat table

Processes find the group through a seed list and track each other with a gossip-style heartbeat table[21](#r21). Each member owns one row and is the only one who writes it; peers merge tables by keeping the row with the higher heartbeat. That rule is order-insensitive and safe to repeat, so membership converges the same way the data does.

| Field in each row | Meaning |
| --- | --- |
| `replica_id` | The member's fresh UUID for this process run |
| `address` | `host:port` others dial |
| `heartbeat` | A counter only this member increments, once per heartbeat interval |
| `status` | `alive` or `left` |

### How each event works

- **Discovery:** a process starts with a seed list (one address on the command line, or `hosts.txt`). Any running peer can be a seed.
- **Join:** contact a seed; receive the data snapshot and the member table; add your own row. Your row spreads as tables are gossiped, and others start pushing to you.
- **Heartbeat:** every interval, increment your own counter and send your table to one random member, which merges it and replies with its own.
- **Graceful leave:** flush pending pushes, run one final sync, set your row to `left` with a higher heartbeat, and gossip it. Others drop you at once and keep the row as a tombstone so stale gossip cannot bring you back.
- **Crash:** your counter stops rising. After a timeout, each peer locally marks you `gone`: no more pushes, but an occasional probe. If your heartbeat rises again, you are alive again.
- **Empty peer list** (for example after a long disconnect): fall back to the seed list and rejoin.

### Why this design

- No leader and no registry: every peer holds the same table and can admit newcomers.
- Reuses the replication pattern we already build: single-writer rows, a max-merge, periodic exchange.
- Separates leave from crash, as production gossip systems do (HashiCorp memberlist tracks alive, suspect, dead and left[22](#r22)): retry peers that may return, never retry peers that left.

### Questions to explore

- How short can the timeout be before slow peers are falsely marked gone? An adaptive detector such as phi accrual[24](#r24), or SWIM's indirect probes[14](#r14), may help.
- We keep the table separate from the shared map (see [Decisions](#decisions)). Storing it as `member/<replica_id>` keys would merge correctly, but sync depends on membership, and per-second heartbeats would keep digest-first hashes from matching.
- How fast do tombstoned rows accumulate under churn?

## Python on three laptops over an offline wired LAN

| Item | Plan |
| --- | --- |
| Language and libraries | Python 3 with `grpcio` and `grpcio-tools`[18](#r18); Hypothesis for property tests[19](#r19) |
| Machines | Laptop 1: macOS (Intel). Laptops 2 and 3: Windows. |
| Network | Wired Ethernet through an offline router; fixed IP per laptop (static or DHCP reservation) |
| Processes | Any number per laptop, each on its own port; run natively, not in containers, so peers address each other directly |
| Day-one checks | Allow Python through the Windows and macOS firewalls; bind servers to `0.0.0.0`; disable sleep and Wi-Fi during runs |

## Discovery will try to break the baseline in twenty specific ways

Each row is a hypothesis about how the baseline behaves. In the discovery phase we trigger it, record what happens, then research why.

| Corner case | What we expect | How we trigger it | What we record |
| --- | --- | --- | --- |
| Concurrent writes, same key | One value survives everywhere; the other is lost | Two peers write one key within a push window | Lost-update rate against write rate |
| Stale read | Another peer briefly returns the old value | Write on A while C reads in a tight loop | Staleness window distribution[13](#r13) |
| Lost push | The peer stays stale until the next sync | Drop pushes to one peer on purpose | Convergence time against sync interval[5](#r5) |
| Partition and heal | Both sides keep writing; LWW settles conflicts on reconnect | Unplug a laptop, write on both sides, reconnect | Keys overwritten at heal; time to converge |
| Delete against concurrent update | The higher version wins, so a delete can be undone or an edit erased | Delete on A while B updates the same key | Which wins; tombstone count[5](#r5) |
| Lamport order vs wall clock | A write later in real time can lose | A busy peer with a high clock against an idle one | Count of order inversions[4](#r4) |
| Replica id reused after restart | Counter increments are swallowed | Restart a peer with its old id, deliberately | Counter error; confirms the fresh-id rule |
| Join under heavy writes | The joiner converges via snapshot plus later syncs | Start a process mid-workload | Joiner's time to converge |
| Graceful leave under writes | The leaver's writes all survive; others drop it at once | Run `leave` on a peer mid-workload | Lost writes (expected: none); time until others stop pushing to it |
| False failure suspicion | A paused peer is marked gone, then alive again when it resumes | Suspend a process longer than the timeout, then resume it | False suspicions; time to be marked alive again |
| Crash right after a write | Some peers have the write and some do not, until sync | Kill the writer immediately after `put` | Convergence; any lost writes |
| Out-of-order delivery | An older entry arriving late is ignored | Delay and reorder pushes | Wrong final values (expected: none) |
| Metadata growth | Tombstones and dead counter slots accumulate | Long run with churn and deletes | Map size over time |
| Sync cost | Bytes per sync grow with total keys, not with recent writes | Grow the keyspace at a fixed write rate | Bytes per round; baseline for the [digest-first variation](#variation) |
| Same-cell text merging | One editor's text is lost | Two editors type in one cell's text at once | Lost edits; motivates sequence CRDTs[17](#r17) |
| Offline editing session | Edits on both sides survive except same-cell conflicts; all peers converge after reconnect | Unplug one laptop, edit different cells plus one shared cell on both sides, reconnect | Cells overwritten at heal; time to converge |
| Concurrent row insert at the same position | Both rows appear in the same order on every peer | Two partitioned peers insert between the same two rows | Order agreement across peers |
| Row delete vs. concurrent cell edit | The row stays deleted, and the edited cell is orphaned (it exists but has no row) | Delete a row on A while B edits a cell in it during a partition | Count of orphaned cells; the demo hides them rather than deleting or restoring |
| Formula convergence | Formulas give the same result everywhere once inputs converge | Edit cells a formula depends on from several peers | Mismatched results (expected: none after convergence) |
| Position precision | Float positions run out after repeated inserts at one spot | Insert 60+ rows at the same position | Point of failure; confirms the string-position decision |

### How we check correctness

- **Property tests on `merge`** with Hypothesis[19](#r19): merging in either order, in any grouping, or twice must give the same map[1](#r1).
- **Convergence check:** stop writes, wait a few sync rounds, compare a hash of every peer's map.
- **Counter check:** N peers each increment K times under churn; the final sum must be N × K.
- **Operation log:** every put and get with timestamps and results, for staleness measurement[13](#r13).

## Three variations we expect to run once the baseline works

Both keep the baseline's semantics and change one mechanism, so each can be measured with the baseline as the control. Neither is part of the baseline build.

### Variation 1: digest-first sync

Before a full-state sync, the two peers exchange a state hash: SHA-256 over every entry sorted by key, including versions and tombstones. Matching hashes mean identical maps, so the round ends after a few dozen bytes. A mismatch falls back to the baseline's full exchange, so no difference is ever skipped. Demers et al. describe the same idea for anti-entropy: exchange checksums first and compare full databases only when they disagree[5](#r5).

| Situation | Expected effect |
| --- | --- |
| Quiet periods (peers already converged) | Large saving: a hash comparison instead of two full maps per round |
| Steady writes | Little or no saving: hashes rarely match, so a round becomes a hash exchange plus the full exchange |
| Correctness | Unchanged: any mismatch triggers the full exchange |

### What it needs

- The state hash the POC already computes for convergence checks, with sorted keys and explicit UTF-8 encoding so every OS gets identical bytes.
- A hash-only request: a small `Digest` RPC, or a hash field on `Sync` answered with "same" or the full map.
- A cached hash, recomputed only after a write or a merge that changed something.

We chose this over delta sync[12](#r12): delta sync needs per-peer acknowledgment tracking and buffer cleanup that dynamic membership complicates, while digest-first keeps full-state sync's self-repair.

### What we measure

- Bytes and CPU per sync round, baseline vs. digest-first, during quiet and write-heavy periods, as the map grows.
- Share of rounds that end at the hash.
- Convergence time, which should not change.

**Hypothesis to test:** large savings when the system is quiet, little under steady writes.

### Variation 2: shared-memory transport between processes on the same laptop

Everything is held constant except how pushes between processes on the same laptop travel. The baseline already sends every push over gRPC, so it serves as the control.

|  | A: uniform gRPC (baseline) | U: plain UDP on-host (optional, undecided) | B: shared memory + doorbell on-host |
| --- | --- | --- | --- |
| **Same-host push** | Localhost gRPC | One UDP packet per batch | Writer's shared-memory ring, then a UDP doorbell |
| **Cross-host push** | gRPC | gRPC | gRPC |
| **Anti-entropy sync** | gRPC | gRPC | gRPC |
| **Merge and guarantees** | Unchanged | Unchanged | Unchanged |
| **What it isolates** | Control | The cost of gRPC itself (A vs. U) | What shared memory adds beyond a raw socket (U vs. B) |

Sync stays on gRPC in every arm. The fast path then never has to be perfectly reliable: anything it misses (ring overflow, a lost doorbell, a writer crash) is caught by the existing sync. Arm U is optional and not yet decided. Without it, a win for B could not be attributed to shared memory rather than to skipping gRPC overhead. If included, its sockets set a larger send buffer so one datagram holds up to about 64 KB on every laptop (macOS otherwise caps datagrams near 9 KB), and it does no chunking.

### What arm B adds

- **Host identity in membership,** so a writer knows which peers share its laptop.
- **One push function** that picks shared memory or gRPC per peer; no deeper framework.
- **One ring per writer,** named after its replica id. A single writer per ring needs no shared lock, which matters because Python's locks cannot be shared between independently started processes.
- **Doorbell:** after writing, the writer sends the new sequence number over localhost UDP. Readers block on it with a timeout of about 50 ms, then poll ring headers, so a lost doorbell costs one timeout.
- **Torn-read check:** each slot carries its sequence number; a reader re-checks it after reading and retries if it changed.
- **Fallback:** a reader that falls more than a ring behind, finds a ring missing, or hears no doorbells uses gRPC `Sync`.

### Platform constraints

- Python's `multiprocessing.shared_memory` attaches to a named segment from unrelated processes on macOS and Windows[20](#r20).
- Independently started processes should pass `track=False` (Python 3.13+); otherwise the first to exit can delete a segment others still use[20](#r20).
- Windows deletes a segment once every handle to it is closed, so a ring disappears with its writer; readers then fall back to sync[20](#r20).
- Python offers no memory fences. Publishing the slot before the header relies on x86 store ordering, which holds on our Intel Mac and (likely) the Windows laptops.

### What we measure

- Same-host delivery latency and stale-read window by **batch size** (one push carrying many entries, since single values are capped at 64 KB): 64 B, 1 KB, 8 KB, 64 KB and 1 MB. Arm U, if included, runs up to 64 KB and is marked not applicable at 1 MB.
- Write rates of 10, 100 and 1,000 per second, for each batch size.
- A POC check on each laptop: localhost datagrams of growing size, with and without the larger send buffer, to confirm the real limits.
- Throughput and CPU use under sustained writes.
- Correctness parity: convergence and counter checks must match in every arm.
- Failure behavior: writer crash mid-write, ring overflow, a stalled reader.

**Hypothesis to test:** for cell-sized values (tens to hundreds of bytes), B gains little over U, because Python's fixed cost per message outweighs the saved kernel copy. B should pull ahead for larger batches, and above about 64 KB, where one datagram cannot hold the batch, only A and B compete.

### Variation 3: multicast DNS discovery

The baseline finds the group through a seed list, which someone must type or keep in `hosts.txt`. This variation lets processes advertise themselves as a service on the LAN and browse for each other with multicast DNS service discovery, the mechanism behind Bonjour. In Python, `python-zeroconf` provides it and is Bonjour and Avahi compatible[23](#r23). Only discovery changes: once found, peers join and gossip the member table exactly as in the baseline.

### What it needs

- Each process registers a service record (name, address, port, replica id) and browses for the same service type.
- A newly found address is treated like a seed: join through it if the process has no peers yet, otherwise just add it as a contact.
- The seed list stays as a fallback when multicast is blocked.
- Firewall rules on macOS and Windows that allow mDNS traffic, and an offline router that passes multicast.

### What we measure

- Time from process start to first peer found, versus the seed list.
- Reliability across macOS and Windows, including after a laptop's IP address changes.
- Behavior when multicast is blocked: does the seed-list fallback take over cleanly?

**Hypothesis to test:** zero-configuration joins with no loss of reliability, provided the router and firewalls pass multicast.

## We are in phase one of five

1. **Design** This document: use cases, baseline design, sources, discovery plan.
2. **Baseline build** Store, replicator, membership table, gRPC service, tests and logging.
3. **Discovery** Run the corner cases on the three laptops; measure and record.
4. **Research** Explain each finding from the literature; run the three planned variations.
5. **Write-up** Final report citing this document's references.

## Decisions so far: thirty-five made by the team, one still open

Decided agreed by the team. The one open question, whether to include the plain-UDP arm, is listed under [Open questions](#open).

| Decision | Choice | Status | Reason |
| --- | --- | --- | --- |
| Language | Python | Decided | Team choice; fast iteration on mixed macOS and Windows machines |
| Topology | Peer-to-peer, leaderless | Decided | The subject of the study |
| Replication | Full copy in every process | Decided | Off-node analogue of shared memory; no placement or rebalancing |
| Consistency | Eventual (strong eventual) | Decided | Explore weaker guarantees on purpose[1](#r1)[7](#r7) |
| Data model | LWW key-value map | Decided | Simplest CRDT; fits both use cases[2](#r2) |
| Motivating case | Offline-capable collaborative spreadsheet as the primary case and demonstration reference; social feeds kept as a secondary case for discussion | Decided | A cell is replaced whole, so LWW matches user intent; offline editing makes partitions routine[17](#r17) |
| Example program | Spreadsheet demo built on the public API only, if time permits | Decided | Shows the library is general; dropped without affecting the library if time runs out |
| Prefix scan | Not included | Decided | Keeps the library minimal; apps enumerate keys through the set helper |
| Value encoding | JSON-encoded structured values | Decided | Related fields written together |
| Ordering keys | Fractional indexing with string positions (application level, not the library) | Decided | Row and column inserts become plain key writes[16](#r16) |
| Membership | Seed-list discovery plus a gossip-style heartbeat table; rows carry alive/left status and merge by highest heartbeat | Decided | Leaderless, reuses the CRDT merge pattern, separates leave from crash[21](#r21) |
| Merge style | State-based (send entries or full map) | Decided | Tolerates loss and duplicates[1](#r1) |
| Versions | `(Lamport ts, replica id)` | Decided | No reliance on clocks across machines[3](#r3)[4](#r4) |
| Dissemination | Push on write plus periodic full-state sync (chosen over delta sync) | Decided | Fast typical delivery, sync as backstop; full state avoids per-peer bookkeeping[5](#r5) |
| Replica id | Fresh UUID every process start | Decided | Prevents swallowed counter increments |
| Deletes | Tombstones, never collected | Decided | Simple and correct[5](#r5) |
| Counters and sets | Key conventions on the one map | Decided | No new types[2](#r2) |
| Transport | gRPC with four RPCs | Decided | Meets the two-way RPC requirement[18](#r18) |
| Storage | In memory only | Decided | A restarted peer recovers from others |
| Deployment | Library embedded in each application process | Decided | Each process is a peer; no daemon to manage |
| Digest-first sync (variation) | Exchange a state hash before each full-state sync; skip the exchange when hashes match | Decided | Planned variation; cuts the cost of quiet rounds without changing semantics[5](#r5) |
| Multicast DNS discovery (variation) | Advertise and browse a LAN service with `python-zeroconf`; seed list as fallback | Decided | Planned variation; joins without typing addresses[23](#r23) |
| On-host transport (variation) | Compare gRPC and shared memory + doorbell for same-host pushes; a plain-UDP control arm is optional and undecided | Decided | Measures what on-node shared memory adds to an off-node design[20](#r20) |
| Change notifications | None in the baseline; a local change counter only if the demo is built | Decided | Keeps the library minimal and avoids callback threading entirely |
| Python version | 3.13 on all three laptops | Decided | `SharedMemory(track=False)` for variation 2 needs 3.13 or later[20](#r20) |
| gRPC style | Synchronous gRPC with a thread pool; replicator and heartbeat run as background threads | Decided | Easier to read and debug than asyncio at about ten peers |
| Sync timing | One random peer every 2 s, set by a command-line flag | Decided | Bounds how long a missed push stays missing; tunable during discovery[5](#r5) |
| Push targets | Every known peer, sent from a background queue so `put` never waits | Decided | Simpler than forwarding (no duplicate suppression) at LAN scale[5](#r5) |
| Maximum value size | 64 KB; larger writes are rejected with a clear error | Decided | Full-state sync resends every value each round; keeps syncs well under gRPC's 4 MB default message limit |
| Heartbeat and timeout | 1 s heartbeat, 5 s failure timeout, tuned in discovery; "left" rows kept indefinitely | Decided | Covers several gossip rounds plus pauses on a busy laptop[21](#r21) |
| Member table location | Separate from the shared map | Decided | Membership must work before sync can; per-second heartbeats in the map would keep digest-first hashes from ever matching |
| Orphaned cells (demo) | Hidden when rendering; never deleted or restored automatically; counted in discovery | Decided | Automatic cleanup is itself a write that can race; restoring overrides someone's delete |
| Demo interface | Terminal grid printed on a `show` command, plus REPL commands such as `set A1 42` | Decided | Standard library only and identical on macOS and Windows |
| Transport sweep (variation 2) | Batch sizes 64 B, 1 KB, 8 KB, 64 KB and 1 MB at 10, 100 and 1,000 writes per second; if the UDP arm runs, a larger send buffer, no chunking, and 64 KB as its top size | Decided | Values are capped at 64 KB, so large sizes must be batches; chunking adds complexity off the experiment's point |
| Operation log format | The POC plan's JSON lines, plus a monotonic timestamp and the measured clock offsets between laptops | Decided | Lets cross-laptop delays be corrected for clock skew |

## One open question for the team

- **Plain-UDP arm in variation 2:** include it as a control, or compare only gRPC and shared memory + doorbell? Without it, a win for shared memory cannot be separated from simply skipping gRPC overhead. The sweep settings already cover it if it runs.

## References

1. 1 Shapiro, Preguiça, Baquero, Zawirski. Conflict-free Replicated Data Types. INRIA Research Report RR-7687, 2011. [https://hal.sorbonne-universite.fr/inria-00609399v1](https://hal.sorbonne-universite.fr/inria-00609399v1)
2. 2 Shapiro, Preguiça, Baquero, Zawirski. A comprehensive study of Convergent and Commutative Replicated Data Types. INRIA RR-7506, 2011. [https://hal.inria.fr/inria-00555588](https://hal.inria.fr/inria-00555588)
3. 3 Johnson, Thomas. The Maintenance of Duplicate Databases. RFC 677, 1975. [https://www.rfc-editor.org/rfc/rfc677](https://www.rfc-editor.org/rfc/rfc677)
4. 4 Lamport. Time, Clocks, and the Ordering of Events in a Distributed System. CACM 21(7), 1978. [https://www.microsoft.com/en-us/research/publication/time-clocks-ordering-events-distributed-system](https://www.microsoft.com/en-us/research/publication/time-clocks-ordering-events-distributed-system)
5. 5 Demers et al. Epidemic Algorithms for Replicated Database Maintenance. PODC 1987. [https://none.cs.umass.edu/\~shenoy/courses/fall04/readings/demers.pdf](https://none.cs.umass.edu/~shenoy/courses/fall04/readings/demers.pdf)
6. 6 Saito, Shapiro. Optimistic Replication. ACM Computing Surveys 37(1), 2005. [https://pages.cs.wisc.edu/\~remzi/Classes/739/Papers/optimistic-survey.pdf](https://pages.cs.wisc.edu/~remzi/Classes/739/Papers/optimistic-survey.pdf)
7. 7 Vogels. Eventually Consistent. ACM Queue, October 2008. [https://queue.acm.org/detail.cfm?id=1466448](https://queue.acm.org/detail.cfm?id=1466448)
8. 8 Terry et al. Managing Update Conflicts in Bayou, a Weakly Connected Replicated Storage System. SOSP 1995. [https://courses.cs.washington.edu/courses/cse452/22wi/papers/terry-et-al-bayou.pdf](https://courses.cs.washington.edu/courses/cse452/22wi/papers/terry-et-al-bayou.pdf)
9. 9 DeCandia et al. Dynamo: Amazon's Highly Available Key-value Store. SOSP 2007. [https://www.allthingsdistributed.com/2007/10/amazons_dynamo.html](https://www.allthingsdistributed.com/2007/10/amazons_dynamo.html)
10. 10 Herlihy, Wing. Linearizability: A Correctness Condition for Concurrent Objects. ACM TOPLAS 12(3), 1990. [https://www.cs.columbia.edu/\~wing/publications/HerlihyWing90.pdf](https://www.cs.columbia.edu/~wing/publications/HerlihyWing90.pdf)
11. 11 Attiya, Bar-Noy, Dolev. Sharing Memory Robustly in Message-Passing Systems. JACM 42(1), 1995. [https://groups.csail.mit.edu/tds/papers/Attiya/TM-423.pdf](https://groups.csail.mit.edu/tds/papers/Attiya/TM-423.pdf)
12. 12 Almeida, Shoker, Baquero. Delta State Replicated Data Types. JPDC 111, 2018. [https://arxiv.org/abs/1603.01529](https://arxiv.org/abs/1603.01529)
13. 13 Bailis et al. Probabilistically Bounded Staleness for Practical Partial Quorums. VLDB 2012. [https://vldb.org/pvldb/vol5/p776_peterbailis_vldb2012.pdf](https://vldb.org/pvldb/vol5/p776_peterbailis_vldb2012.pdf)
14. 14 Das, Gupta, Motivala. SWIM: Scalable Weakly-consistent Infection-style Process Group Membership Protocol. DSN 2002. [https://courses.grainger.illinois.edu/cs425/fa2022/dsn02-SWIM.pdf](https://courses.grainger.illinois.edu/cs425/fa2022/dsn02-SWIM.pdf)
15. 15 SoundCloud Engineering. Roshi: a CRDT system for timestamped events. 2014. [https://developers.soundcloud.com/blog/roshi-a-crdt-system-for-timestamped-events](https://developers.soundcloud.com/blog/roshi-a-crdt-system-for-timestamped-events)
16. 16 Wallace (Figma). How Figma's multiplayer technology works. 2019. [https://www.figma.com/blog/how-figmas-multiplayer-technology-works/](https://www.figma.com/blog/how-figmas-multiplayer-technology-works/)
17. 17 Kleppmann, Wiggins, van Hardenberg, McGranaghan. Local-first software: you own your data, in spite of the cloud. Onward! 2019. [https://inkandswitch.com/local-first/](https://inkandswitch.com/local-first/)
18. 18 gRPC Authors. gRPC for Python: documentation and quick start. [https://grpc.io/docs/languages/python/](https://grpc.io/docs/languages/python/)
19. 19 Hypothesis: property-based testing for Python. Documentation. [https://hypothesis.readthedocs.io/](https://hypothesis.readthedocs.io/)
20. 20 Python Software Foundation. multiprocessing.shared_memory: shared memory for direct access across processes. Python 3 documentation. [https://docs.python.org/3/library/multiprocessing.shared_memory.html](https://docs.python.org/3/library/multiprocessing.shared_memory.html)
21. 21 van Renesse, Minsky, Hayden. A Gossip-Style Failure Detection Service. Middleware 1998 (Cornell TR 98-1687). [https://ecommons.cornell.edu/bitstream/handle/1813/7341/98-1687.pdf](https://ecommons.cornell.edu/bitstream/handle/1813/7341/98-1687.pdf)
22. 22 HashiCorp. memberlist: Go library for gossip-based cluster membership and failure detection (SWIM-based). [https://github.com/hashicorp/memberlist](https://github.com/hashicorp/memberlist)
23. 23 python-zeroconf: pure Python multicast DNS service discovery (Bonjour/Avahi compatible). [https://pypi.org/project/zeroconf/](https://pypi.org/project/zeroconf/)
24. 24 Hayashibara, Défago, Yared, Katayama. The φ Accrual Failure Detector. JAIST IS-RR-2004-010, 2004. [https://dspace.jaist.ac.jp/dspace/handle/10119/4784](https://dspace.jaist.ac.jp/dspace/handle/10119/4784)
