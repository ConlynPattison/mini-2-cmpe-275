"""The peer: public API, gRPC service, and background threads (plan §6.4).

A Node embeds one Store (the data), one Membership (the member table) and one OpLog, serves the
Replica gRPC service, and runs background threads that talk to other peers. Every peer is equal;
there is no leader.

Replication: a local write applies to the Store at once and is queued; the sender thread pushes
queued entries to every alive peer. Every sync interval, the sync thread exchanges full state with
one random alive peer, which repairs any lost push. A joining node copies a seed's full map. All
merges use the Store's last-writer-wins rule, so duplicated, reordered or late messages are
harmless and every connected peer converges once writes stop.

With `transport="shm"`, pushes to peers on the same laptop go through a shared-memory ring instead of
gRPC, and a UDP doorbell wakes those peers (shared-memory plan §6). Everything else, including sync,
still uses gRPC, and a peer that cannot use the ring gets gRPC pushes as before. With the default
`transport="grpc"` none of that exists and the node behaves exactly like the baseline.

Threads and locks: each of Store, Membership, OpLog and Node guards its own state with one lock,
and no RPC is ever made while holding any of them. Remote failures (timeouts, unreachable peers)
are caught and ignored; the next heartbeat or sync retries, so an unreachable peer never blocks
local work or corrupts data.
"""
import json
import os
import platform
import queue
import random
import socket
import threading
import time
import uuid
from concurrent import futures
from pathlib import Path

import grpc
from google.protobuf.message import DecodeError

from mini2 import replica_pb2 as pb
from mini2 import replica_pb2_grpc as pb_grpc
from mini2.membership import Member, Membership
from mini2.oplog import OpLog
from mini2.ring import RING_CAPACITY, RingReader, RingWriter
from mini2.store import Entry, Store

PUSH_TIMEOUT = 1.0
SYNC_TIMEOUT = 5.0
HEARTBEAT_TIMEOUT = 1.0
JOIN_TIMEOUT = 2.0
FALLBACK_JOIN_TIMEOUT = 0.5  # seed fallback from the heartbeat thread (plan §6.4, heartbeat step 3)
PROBE_EVERY = 5  # heartbeat ticks between probe/fallback attempts
MAX_BATCH = 500  # entries per Push
SERVER_WORKERS = 16

# Shared-memory transport (shared-memory plan §6.4)
DOORBELL_WAIT = 0.05  # longest wait for a doorbell before checking the rings anyway
RING_CHECK_EVERY = 0.5  # seconds between looking for new rings to read and for peers that left
RECORDS_PER_PASS = 64  # records read from one ring before moving to the next

# gRPC rejects messages over 4 MB by default; full-state Sync/Join and 500-entry Push batches of
# values up to 64 KB can exceed that. -1 removes the limit (plan §9; .claude/execution/deviations.md D4).
GRPC_OPTIONS = [("grpc.max_receive_message_length", -1), ("grpc.max_send_message_length", -1)]

# gRPC sets SO_REUSEPORT where the OS has it, so on macOS a second peer could bind a port already in
# use and silently take its traffic. Off, the second bind fails, as it does on Windows
# (plan §9; .claude/execution/deviations.md D13).
SERVER_OPTIONS = GRPC_OPTIONS + [("grpc.so_reuseport", 0)]

# gRPC's reconnect backoff grows to 120 s by default, so a cached channel to a peer that comes back
# at the same address (partition heal, restart on the same port) could stay failed for minutes.
# Capping it near the default fail timeout lets probes see the peer again within seconds
# (plan §9; .claude/execution/deviations.md D6).
MAX_RECONNECT_BACKOFF_MS = 5000
CHANNEL_OPTIONS = GRPC_OPTIONS + [("grpc.max_reconnect_backoff_ms", MAX_RECONNECT_BACKOFF_MS)]


def entry_to_pb(key: str, entry: Entry) -> pb.Entry:
    """Convert a store entry to its wire form; tombstones go out as deleted=True with empty value."""
    if entry.value is None:
        return pb.Entry(key=key, deleted=True, ts=entry.ts, replica=entry.replica)
    return pb.Entry(key=key, value=entry.value, deleted=False, ts=entry.ts, replica=entry.replica)


def entry_from_pb(msg: pb.Entry) -> tuple[str, Entry]:
    """Convert a wire entry to (key, Entry); deleted=True becomes a tombstone (value None)."""
    return msg.key, Entry(None if msg.deleted else bytes(msg.value), msg.ts, msg.replica)


def entries_from_pb(msgs) -> dict[str, Entry]:
    """Convert wire entries to the dict Store.merge takes, keeping the higher version of a repeated key."""
    out: dict[str, Entry] = {}
    for msg in msgs:
        key, entry = entry_from_pb(msg)
        mine = out.get(key)
        if mine is None or (entry.ts, entry.replica) > (mine.ts, mine.replica):
            out[key] = entry
    return out


def member_to_pb(member: Member) -> pb.Member:
    """Convert a member row to its wire form."""
    return pb.Member(replica_id=member.replica_id, address=member.address,
                     heartbeat=member.heartbeat, left=member.left)


def member_from_pb(msg: pb.Member) -> Member:
    """Convert a wire member row to a Member."""
    return Member(msg.replica_id, msg.address, msg.heartbeat, msg.left)


class _Servicer(pb_grpc.ReplicaServicer):
    """The Replica gRPC service; each method runs on a server pool thread and calls into the Node."""

    def __init__(self, node: "Node"):
        self._node = node

    def Push(self, request, context):
        return self._node._on_push(request)

    def Sync(self, request, context):
        return self._node._on_sync(request)

    def Join(self, request, context):
        return self._node._on_join(request)

    def Heartbeat(self, request, context):
        return self._node._on_heartbeat(request)

    def Status(self, request, context):
        s = self._node.status()
        members = [pb.MemberStatus(**m) for m in s["members"]]
        return pb.StatusReply(**{**s, "members": members})


class Node:
    """One peer: a full local copy of the shared map plus the threads that keep it in sync.

    The constructor only records settings; `start()` binds the server and joins the group.

    Args:
        port: Port to listen on; 0 picks a free port.
        host: Interface to bind. "0.0.0.0" accepts connections from the LAN.
        advertise: "host:port" other peers dial to reach us. Defaults to "127.0.0.1:<bound port>",
            which only works on one machine; LAN peers must pass their LAN address.
        seeds: "host:port" addresses to join through. Our own advertised address is skipped.
        sync_interval: Seconds between anti-entropy rounds.
        heartbeat_interval: Seconds between heartbeat ticks.
        fail_timeout: Seconds without a heartbeat rise before a peer is considered gone.
        log_dir: Directory for the op log `<replica_id>.jsonl`; None disables logging.
        drop_push_prob: Probability of skipping each push to each peer, to simulate lost pushes in
            tests and discovery runs. Sync still repairs what was skipped.
        stats_interval: Seconds between `stats` op-log events (CPU, map size, outbox, membership
            counts) for offline measurement; 0 disables the stats thread (measurement plan §5.1).
        run_label: Free-form label recorded in the `start` event, so analysis can tell runs apart.
        transport: "grpc" (the baseline) or "shm": pushes to peers on the same laptop go through shared
            memory. Peers with different settings work together, using gRPC between them.

    Raises:
        ValueError: transport is not one of the two names.
    """

    def __init__(self, port: int = 0, host: str = "0.0.0.0", advertise: str | None = None,
                 seeds: list[str] = (), sync_interval: float = 2.0, heartbeat_interval: float = 1.0,
                 fail_timeout: float = 5.0, log_dir: str | None = None, drop_push_prob: float = 0.0,
                 stats_interval: float = 0.0, run_label: str | None = None,
                 transport: str = "grpc"):
        if transport not in ("grpc", "shm"):
            raise ValueError(f"transport must be 'grpc' or 'shm', got {transport!r}")
        self.replica_id = uuid.uuid4().hex  # fresh every process start, never reused
        self.address: str | None = advertise  # final value set by start() once the port is bound
        self._port = port
        self._host = host
        self._seeds = list(seeds)
        self._sync_interval = sync_interval
        self._heartbeat_interval = heartbeat_interval
        self._fail_timeout = fail_timeout
        self._log_dir = log_dir
        self._drop_push_prob = drop_push_prob
        self._stats_interval = stats_interval
        self._run_label = run_label
        self._transport = transport

        # Guards _channels, _readers and the lifecycle flags. Local writes also hold it from the _leaving
        # check through the enqueue, so once leave() sets _leaving no write can slip in behind its flush.
        self._lock = threading.Lock()
        self._channels: dict[str, tuple[grpc.Channel, pb_grpc.ReplicaStub]] = {}
        self._started = False
        self._stopped = False
        self._leaving = False
        self._outbox: queue.Queue[tuple[str, Entry]] = queue.Queue()  # local writes awaiting push
        self._stop_event = threading.Event()
        self._threads: list[threading.Thread] = []
        self._server: grpc.Server | None = None
        self._store = Store(self.replica_id)
        self._membership: Membership | None = None
        self._oplog = OpLog(None, self.replica_id)

        # Shared-memory transport; all unused with transport="grpc".
        self._ring: RingWriter | None = None
        self._readers: dict[str, RingReader] = {}  # rings of other local peers; changed by the ring thread
        self._bad_rings: set[str] = set()  # unreadable rings, not to be opened again; ring thread only
        self._bell: socket.socket | None = None  # receives doorbells
        # Doorbells are sent on a second socket: on Windows, sending to a peer that has just died makes
        # the next receive on the same socket fail (shared-memory plan §6.3).
        self._ringer: socket.socket | None = None
        self._sync_requests: queue.Queue[str | None] = queue.Queue()  # writers that overran us
        self._sync_wanted: set[str] = set()  # the ids now in _sync_requests, so each waits only once

    # --- lifecycle ----------------------------------------------------------------------------

    def start(self) -> None:
        """Bind the server, join the group through the seeds, and start the background threads.

        Seeds are tried in order and the first that answers supplies the initial map and member
        table. If none answers, the node runs alone and the heartbeat thread keeps retrying the
        seeds. Returns once the join attempt is over; other peers learn of us through gossip.

        Raises:
            RuntimeError: start() was already called, the port could not be bound, or transport="shm" on
                a processor other than x86-64.
        """
        if self._transport == "shm" and platform.machine().lower() not in ("amd64", "x86_64"):
            raise RuntimeError(f"transport='shm' relies on x86-64 memory ordering, not {platform.machine()}")
        with self._lock:
            if self._started:
                raise RuntimeError("Node.start() called twice")
            self._started = True

        server = grpc.server(futures.ThreadPoolExecutor(max_workers=SERVER_WORKERS), options=SERVER_OPTIONS)
        pb_grpc.add_ReplicaServicer_to_server(_Servicer(self), server)
        bound = server.add_insecure_port(f"{self._host}:{self._port}")
        if bound == 0:
            raise RuntimeError(f"could not bind {self._host}:{self._port}")
        self._server = server
        self.address = self.address or f"127.0.0.1:{bound}"
        self._membership = Membership(self.replica_id, self.address, self._fail_timeout)
        if self._log_dir is not None:
            self._oplog = OpLog(str(Path(self._log_dir) / f"{self.replica_id}.jsonl"), self.replica_id)
        self._oplog.write("start", address=self.address, seeds=self._seeds, label=self._run_label,
                          transport=self._transport)
        if self._transport == "shm":
            self._open_ring()
        server.start()

        self._join_via_seeds(JOIN_TIMEOUT)

        shm = self._transport == "shm"
        loops = [("sender", self._sender_loop), ("sync", self._sync_loop_shm if shm else self._sync_loop),
                 ("heartbeat", self._heartbeat_loop)]
        if shm:
            loops.append(("ring", self._ring_loop))
        if self._stats_interval > 0:
            loops.append(("stats", self._stats_loop))
        for name, target in loops:
            thread = threading.Thread(target=target, name=f"{name}-{self.replica_id[:8]}", daemon=True)
            self._threads.append(thread)
            thread.start()

    def leave(self) -> None:
        """Leave the group gracefully, then stop.

        Order matters (plan §6.4): refuse new writes, flush every queued push, run one final sync
        with a random alive peer, then mark our row left and announce it to every alive peer. A
        clean leave therefore loses no write that reached the local store, and other peers stop
        sending to us at once instead of waiting for the failure timeout. Announcement failures are
        ignored; gossip spreads the left row anyway. Safe to call more than once.
        """
        with self._lock:
            if self._leaving:
                return
            self._leaving = True
            running = self._started and not self._stopped
        if not running:
            self.stop()
            return
        self._oplog.write("leave", stage="start")
        self._outbox.join()
        alive = self._membership.alive_peers()
        if alive:
            self._sync_with(random.choice(alive), reason="leave")
        self._membership.mark_self_left()
        for peer in self._membership.alive_peers():
            self._send_heartbeat(peer.address)
        self._oplog.write("leave", stage="done")
        self.stop()

    def stop(self) -> None:
        """Stop abruptly, without announcing departure; other peers will mark us gone (a crash).

        Queued pushes that have not been sent are dropped; peers recover them only if they reached
        someone else. Safe to call more than once and before start().
        """
        with self._lock:
            if self._stopped or not self._started:
                self._stopped = True
                return
            self._stopped = True  # from here on _call() makes no new RPCs
            channels = [channel for channel, _ in self._channels.values()]
            self._channels.clear()
        self._stop_event.set()
        self._sync_requests.put(None)  # wakes _sync_loop_shm
        # Channels close before the threads are joined (plan §6.4 closes them last): closing cancels
        # in-flight calls, which on Windows could otherwise wait out a full timeout on a dead peer
        # and outlast the 2 s join (plan §9; .claude/execution/deviations.md D7).
        for channel in channels:
            channel.close()
        for thread in self._threads:
            thread.join(timeout=2.0)
        if self._server is not None:
            self._server.stop(grace=0.5).wait()
        if self._ring is not None and not any(thread.is_alive() for thread in self._threads):
            self._close_rings()
        self._oplog.write("stop")
        self._oplog.close()

    # --- data API -----------------------------------------------------------------------------
    # Writes apply locally and return without waiting on the network; peers receive them by push,
    # or by sync if a push is lost. Reads return the local copy, which may be stale.

    def _local_write(self, write) -> None:
        """Apply write() to the store, log it, and queue the entry for push.

        Raises:
            RuntimeError: leave() has begun.
        """
        with self._lock:
            if self._leaving:
                raise RuntimeError("node is leaving; writes are refused")
            key, entry = write()
            self._outbox.put((key, entry))  # unbounded queue: never blocks under the lock
        if entry.value is None:
            self._oplog.write("delete", key=key, ts=entry.ts, writer=entry.replica)
        else:
            self._oplog.write("put", key=key, ts=entry.ts, writer=entry.replica, bytes=len(entry.value))

    def put(self, key: str, value) -> None:
        """Write a JSON-encodable value under key.

        Raises:
            ValueError: The key is empty or not a str, or the encoded value exceeds MAX_VALUE_BYTES.
            TypeError: The value is not JSON-serializable.
            RuntimeError: leave() has begun.
        """
        self._local_write(lambda: (key, self._store.put(key, value)))

    def get(self, key: str, default=None):
        """Return the local value for key, or default if it is missing or deleted.

        Logs a `get` event with the version read (ts and writer are null when the key is unknown),
        so staleness can be measured offline.
        """
        entry = self._store.get_entry(key)
        self._oplog.write("get", key=key, ts=None if entry is None else entry.ts,
                          writer=None if entry is None else entry.replica)
        if entry is None or entry.value is None:
            return default
        return json.loads(entry.value)

    def delete(self, key: str) -> None:
        """Delete key by writing a tombstone.

        Raises:
            ValueError: The key is empty or not a str.
            RuntimeError: leave() has begun.
        """
        self._local_write(lambda: (key, self._store.delete(key)))

    def incr(self, name: str, delta: int = 1) -> None:
        """Add delta (which may be negative) to this replica's slot of counter name.

        Logged as a `put` of the slot key `ctr/<name>/<replica_id>`.

        Raises:
            ValueError: The name is empty, not a str, or contains "/".
            RuntimeError: leave() has begun.
        """
        self._local_write(lambda: (f"ctr/{name}/{self.replica_id}", self._store.incr(name, delta)))

    def counter(self, name: str) -> int:
        """Return the sum of all replicas' slots for counter name in the local copy (may be stale).

        Raises:
            ValueError: The name is empty, not a str, or contains "/".
        """
        return self._store.counter(name)

    def set_add(self, name: str, element: str) -> None:
        """Add element to set name. Logged as a `put` of `set/<name>/<element>`.

        Raises:
            ValueError: Bad name or element (see Store.set_add).
            RuntimeError: leave() has begun.
        """
        self._local_write(lambda: (f"set/{name}/{element}", self._store.set_add(name, element)))

    def set_remove(self, name: str, element: str) -> None:
        """Remove element from set name. Logged as a `delete` of `set/<name>/<element>`.

        Raises:
            ValueError: Bad name or element (see Store.set_remove).
            RuntimeError: leave() has begun.
        """
        self._local_write(lambda: (f"set/{name}/{element}", self._store.set_remove(name, element)))

    def set_members(self, name: str) -> set[str]:
        """Return the members of set name in the local copy (may be stale).

        Raises:
            ValueError: The name is empty, not a str, or contains "/".
        """
        return self._store.set_members(name)

    # --- diagnostics --------------------------------------------------------------------------

    def log_event(self, ev: str, **fields) -> None:
        """Append an application event to this node's op log (no-op when logging is disabled).

        Lets the embedding application record events the library cannot see, such as workload
        stages, operator marks and crashes (measurement plan §5.1). Event names used by the
        library itself (§6.3 of the implementation plan) must not be reused for other meanings.
        """
        self._oplog.write(ev, **fields)

    def status(self) -> dict:
        """Return this node's local state with the same fields as StatusReply, as plain Python types.

        `members` is a list of dicts with replica_id, address, heartbeat and status
        ("self", "alive", "gone" or "left" as seen by this node).
        """
        entry_count, tombstone_count = self._store.counts()
        statuses = self._membership.statuses()
        members = [{"replica_id": m.replica_id, "address": m.address, "heartbeat": m.heartbeat,
                    "status": statuses[m.replica_id]} for m in self._membership.table()]
        return {
            "replica_id": self.replica_id,
            "address": self.address,
            "state_hash": self._store.state_hash(),
            "entry_count": entry_count,
            "tombstone_count": tombstone_count,
            "clock": self._store.clock,
            "wall_time": time.time(),
            "members": members,
        }

    # --- outgoing RPCs (never called while holding a lock) -------------------------------------

    def _call(self, address: str, method: str, request, timeout: float):
        """Make one RPC to address on its cached channel; return the reply, or None on any failure.

        The channel is created on first use and reused. Returns None without calling once stop()
        has begun, and when stop() closes the channel mid-call (the call is cancelled, or the
        channel is already closed). Callers treat None as "peer unreachable this round".
        """
        with self._lock:
            if self._stopped:
                return None
            cached = self._channels.get(address)
            if cached is None:
                channel = grpc.insecure_channel(address, options=CHANNEL_OPTIONS)
                cached = (channel, pb_grpc.ReplicaStub(channel))
                self._channels[address] = cached
        try:
            return getattr(cached[1], method)(request, timeout=timeout)
        except grpc.RpcError:
            return None
        except ValueError:  # "Cannot invoke RPC on closed channel": stop() closed it after the lookup
            return None

    def _self_row(self) -> Member:
        return next(m for m in self._membership.table() if m.replica_id == self.replica_id)

    def _join_via_seeds(self, timeout: float) -> bool:
        """Try Join through each seed except ourselves; merge the first snapshot that arrives.

        Each attempt is logged as a `join` event. Returns True if a seed answered.
        """
        for seed in self._seeds:
            if seed == self.address:
                continue
            request = pb.JoinRequest(joiner=member_to_pb(self._self_row()))
            snapshot = self._call(seed, "Join", request, timeout)
            if snapshot is None:
                self._oplog.write("join", via=seed, ok=False, entries=0, members=0, bytes=0)
                continue
            self._merge_entries(entries_from_pb(snapshot.entries), source="join")
            self._membership.merge([member_from_pb(m) for m in snapshot.members])
            self._oplog.write("join", via=seed, ok=True, entries=len(snapshot.entries),
                              members=len(snapshot.members), bytes=snapshot.ByteSize())
            return True
        return False

    def _send_heartbeat(self, address: str) -> bool:
        """Gossip our table to one peer and merge its reply. Returns False if the call failed.

        The call is capped at one heartbeat interval. Windows does not refuse a connection to a
        closed port promptly (the call runs to its deadline), so a longer wait on a dead peer would
        stall our own heartbeat past other peers' fail timeout and get us falsely marked gone
        (plan §9; .claude/execution/deviations.md D5).
        """
        request = pb.MemberTable(members=[member_to_pb(m) for m in self._membership.table()])
        reply = self._call(address, "Heartbeat", request, min(HEARTBEAT_TIMEOUT, self._heartbeat_interval))
        if reply is None:
            return False
        self._membership.merge([member_from_pb(m) for m in reply.members])
        return True

    def _push_batch(self, items: list[tuple[str, Entry]]) -> None:
        """Push one batch of local writes to every alive peer, one call per peer.

        Each peer is skipped with probability drop_push_prob. Failures are logged and otherwise
        ignored: the periodic sync delivers anything a push missed.
        """
        batch = pb.EntryBatch(entries=[entry_to_pb(k, e) for k, e in items])
        size = batch.ByteSize()  # once per batch; logged for measurement (measurement plan §5.1)
        peers = self._membership.alive_peers()
        if self._ring is not None:
            peers = self._push_through_ring(batch, size, peers)
        for peer in peers:
            if random.random() < self._drop_push_prob:
                self._oplog.write("push_send", peer=peer.replica_id, entries=len(items), ok=False,
                                  dropped=True, ms=0.0, bytes=0, via="grpc")
                continue
            started = time.monotonic()
            ok = self._call(peer.address, "Push", batch, PUSH_TIMEOUT) is not None
            self._oplog.write("push_send", peer=peer.replica_id, entries=len(items), ok=ok, dropped=False,
                              ms=round((time.monotonic() - started) * 1000, 3), bytes=size, via="grpc")

    def _sync_with(self, peer: Member, reason: str = "periodic") -> bool:
        """Run one anti-entropy round: send our full map to peer, merge the full map it returns.

        Logs a `sync` event (initiator side) with its reason: "periodic", "overrun" or "leave". Returns
        False if the call failed; the next round retries with another random peer.
        """
        snapshot = self._store.snapshot()
        request = pb.EntryBatch(entries=[entry_to_pb(k, e) for k, e in snapshot.items()])
        started = time.monotonic()
        reply = self._call(peer.address, "Sync", request, SYNC_TIMEOUT)
        ms = round((time.monotonic() - started) * 1000, 3)
        if reply is None:
            self._oplog.write("sync", peer=peer.replica_id, sent=len(snapshot), received=0, applied=0,
                              ok=False, ms=ms, sent_bytes=request.ByteSize(), received_bytes=0,
                              reason=reason)
            return False
        applied = self._merge_entries(entries_from_pb(reply.entries), source="sync")
        self._oplog.write("sync", peer=peer.replica_id, sent=len(snapshot), received=len(reply.entries),
                          applied=len(applied), ok=True, ms=ms, sent_bytes=request.ByteSize(),
                          received_bytes=reply.ByteSize(), reason=reason)
        return True

    # --- background threads -------------------------------------------------------------------

    def _sender_loop(self) -> None:
        """Drain the outbox in batches of up to MAX_BATCH and push each batch to all alive peers.

        task_done() is called for every item taken, even if pushing failed, so leave() can wait for
        the outbox to empty with queue.join(). The 0.1 s get timeout lets the loop notice stop.
        """
        while not self._stop_event.is_set():
            try:
                items = [self._outbox.get(timeout=0.1)]
            except queue.Empty:
                continue
            while len(items) < MAX_BATCH:
                try:
                    items.append(self._outbox.get_nowait())
                except queue.Empty:
                    break
            try:
                self._push_batch(items)
            finally:
                for _ in items:
                    self._outbox.task_done()

    def _sync_loop(self) -> None:
        """Every sync interval, sync with one random alive peer; do nothing when none is alive."""
        while not self._stop_event.wait(self._sync_interval):
            alive = self._membership.alive_peers()
            if alive:
                self._sync_with(random.choice(alive))

    def _stats_loop(self) -> None:
        """Every stats interval, log a `stats` event for offline measurement (measurement plan §5.1).

        Purely observational: reads counters under each component's own lock, makes no RPCs, and
        holds no lock while logging. CPU times are cumulative for the whole process.
        """
        while not self._stop_event.wait(self._stats_interval):
            times = os.times()
            entries, tombstones = self._store.counts()
            statuses = list(self._membership.statuses().values())
            self._oplog.write("stats", cpu_user=times.user, cpu_sys=times.system, entries=entries,
                              tombstones=tombstones, value_bytes=self._store.value_bytes(),
                              clock=self._store.clock, outbox=self._outbox.qsize(),
                              alive=statuses.count("alive"), gone=statuses.count("gone"),
                              left=statuses.count("left"))

    def _heartbeat_loop(self) -> None:
        """Every heartbeat interval: tick, gossip, occasionally probe and fall back, log changes.

        Every PROBE_EVERY ticks, one random gone peer is probed (so a recovered peer becomes alive
        again), and if no peer is alive the seeds are retried, which rejoins after a long
        disconnect or when we started before any seed was up.
        """
        ticks = 0
        previous: dict[str, str] = {}
        while not self._stop_event.wait(self._heartbeat_interval):
            ticks += 1
            self._membership.tick()
            alive = self._membership.alive_peers()
            if alive:
                self._send_heartbeat(random.choice(alive).address)
            if ticks % PROBE_EVERY == 0:
                gone = self._membership.gone_peers()
                if gone:
                    self._send_heartbeat(random.choice(gone).address)
                if not self._membership.alive_peers():
                    self._join_via_seeds(FALLBACK_JOIN_TIMEOUT)
            previous = self._log_member_changes(previous)

    def _log_member_changes(self, previous: dict[str, str]) -> dict[str, str]:
        """Log a `member` event for each peer whose status differs from the previous tick's.

        A peer seen for the first time counts as a change. Returns the current statuses.
        """
        current = self._membership.statuses()
        changed = [rid for rid, status in current.items() if status != "self" and previous.get(rid) != status]
        if changed:
            addresses = {m.replica_id: m.address for m in self._membership.table()}
            for rid in changed:
                self._oplog.write("member", peer=rid, address=addresses[rid], status=current[rid])
        return current

    # --- shared-memory transport (shared-memory plan §6); unused with transport="grpc" ---------

    def _open_ring(self) -> None:
        """Create our ring and doorbell. Called before serving, so a peer that finds us finds the ring."""
        self._bell = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._bell.bind(("127.0.0.1", 0))  # loopback only: no data and no firewall prompt
        self._bell.settimeout(DOORBELL_WAIT)
        self._ringer = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._ringer.setblocking(False)
        self._ring = RingWriter(self.replica_id, self._bell.getsockname()[1], RING_CAPACITY)
        self._log_ring("created")

    def _close_rings(self) -> None:
        """Release all shared memory and sockets. Only after every thread that uses them has ended."""
        for reader in self._readers.values():
            reader.close()
        self._readers.clear()
        self._ring.close()
        self._bell.close()
        self._ringer.close()

    def _log_ring(self, state: str, peer: str | None = None, lost_bytes: int = 0) -> None:
        self._oplog.write("ring", state=state, peer=peer, lost_bytes=lost_bytes)

    def _push_through_ring(self, batch: pb.EntryBatch, size: int, peers: list[Member]) -> list[Member]:
        """Write the batch to our ring once for all peers that read it; return the peers left for gRPC.

        Runs on the sender thread. A ring push is not acknowledged: `ok` in its push_send lines means
        written, and `ms` does not include the receiver's merge, unlike for gRPC. A reader that misses
        it is repaired by a sync. All peers are returned if the batch is too large for the ring.
        """
        with self._lock:  # the ring thread closes readers under this lock
            ports = {peer.replica_id: reader.doorbell_port for peer in peers
                     if (reader := self._readers.get(peer.replica_id)) and reader.lists(self.replica_id)}
        if not ports:
            return peers
        # One roll for all of them: a single write serves every reader.
        dropped = random.random() < self._drop_push_prob
        started = time.monotonic()
        if not dropped:
            if not self._ring.write(batch.SerializeToString()):
                self._log_ring("oversize")
                return peers
            self._ring_doorbells(ports.values())
        ms = round((time.monotonic() - started) * 1000, 3)
        for peer in ports:
            self._oplog.write("push_send", peer=peer, entries=len(batch.entries), ok=not dropped,
                              dropped=dropped, ms=0.0 if dropped else ms, bytes=0 if dropped else size,
                              via="shm")
        return [peer for peer in peers if peer.replica_id not in ports]

    def _ring_doorbells(self, ports) -> None:
        """Wake the peers waiting on these local UDP ports. The packet's content means nothing.

        Errors are ignored: a peer that misses its doorbell looks at the rings within DOORBELL_WAIT.
        """
        for port in ports:
            try:
                self._ringer.sendto(b"!", ("127.0.0.1", port))
            except OSError:
                pass

    def _ring_loop(self) -> None:
        """Read the other local peers' rings, waiting for a doorbell when there is nothing new.

        Never makes an RPC: while waiting for one, the rings would overrun us. However the loop ends, it
        first withdraws from every ring, so that the writers go back to gRPC.
        """
        next_check = 0.0
        try:
            while not self._stop_event.is_set():
                if time.monotonic() >= next_check:
                    self._update_rings()
                    next_check = time.monotonic() + RING_CHECK_EVERY
                # A list, not any(...) directly: every ring must get its turn in every pass.
                if not any([self._read_ring(peer) for peer in list(self._readers)]):
                    try:
                        self._bell.recv(16)
                    except OSError:  # includes the timeout
                        pass
        except Exception:
            self._log_ring("failed")
            raise  # a bug: let threading print it
        finally:
            for peer in self._readers:
                self._ring.remove_source(peer)

    def _update_rings(self) -> None:
        """Start reading the rings of new local peers and finish with those of peers that left.

        A peer on the same laptop has the same IP in its address. One without a ring (it uses gRPC, or is
        still starting) is tried again next time. Rings of `gone` peers stay open: the peer may only have
        been paused, and an open ring costs almost nothing.
        """
        statuses = self._membership.statuses()
        for peer in [p for p in self._readers if statuses[p] == "left"]:
            # It announced `left` after its last write, so once the ring is empty nothing can follow.
            while peer in self._readers and self._read_ring(peer):
                pass
            if peer in self._readers:
                self._drop_ring(peer, "detached")
        our_ip = self.address.rsplit(":", 1)[0]
        for member in self._membership.alive_peers():
            peer = member.replica_id
            if member.address.rsplit(":", 1)[0] != our_ip or peer in self._readers or peer in self._bad_rings:
                continue
            try:
                reader = RingReader(peer)
            except (OSError, ValueError):
                continue
            with self._lock:
                self._readers[peer] = reader
            # After opening, never before: the peer stops using gRPC for us as soon as it sees this, and
            # opening is what fixes the position from which we read.
            self._ring.add_source(peer)
            self._log_ring("attached", peer)

    def _read_ring(self, peer: str) -> bool:
        """Merge up to RECORDS_PER_PASS batches from one peer's ring; return False if it had nothing new.

        If the writer overran us, the skipped batches are fetched by asking the sync thread for a sync
        with that peer. Our position is already past them, and a peer stores an entry before pushing it,
        so a sync started from now on covers everything skipped. An unreadable ring is abandoned for good.
        """
        reader = self._readers[peer]
        lost_before = reader.lost_bytes
        merged = 0
        try:
            while merged < RECORDS_PER_PASS and (data := reader.read()) is not None:
                entries = entries_from_pb(pb.EntryBatch.FromString(data).entries)
                self._merge_entries(entries, source="push", via="shm")
                merged += 1
        except (ValueError, DecodeError):
            self._bad_rings.add(peer)
            self._drop_ring(peer, "failed")
            self._request_sync(peer)
            return True
        lost = reader.lost_bytes - lost_before
        if lost:
            self._log_ring("overrun", peer, lost)
            self._request_sync(peer)
        return merged > 0 or lost > 0

    def _drop_ring(self, peer: str, state: str) -> None:
        """Stop reading a peer's ring and log why; the peer uses gRPC for us from then on."""
        self._ring.remove_source(peer)
        with self._lock:
            reader = self._readers.pop(peer)
            reader.close()
        self._log_ring(state, peer)

    def _request_sync(self, peer: str) -> None:
        """Ask the sync thread for a sync with this peer, unless one is already waiting."""
        if peer not in self._sync_wanted:
            self._sync_wanted.add(peer)
            self._sync_requests.put(peer)

    def _sync_loop_shm(self) -> None:
        """Do what `_sync_loop` does, and also sync at once with a peer whose ring overran us.

        Requested syncs do not shift the periodic ones.
        """
        due = time.monotonic() + self._sync_interval
        while not self._stop_event.is_set():
            # Checked first, so that a steady stream of requests cannot hold up the periodic sync.
            if time.monotonic() >= due:
                alive = self._membership.alive_peers()
                if alive:
                    self._sync_with(random.choice(alive))
                due = time.monotonic() + self._sync_interval
            try:
                wanted = self._sync_requests.get(timeout=max(0.0, due - time.monotonic()))
            except queue.Empty:
                continue
            # Before the sync starts: an overrun from here on may not be covered by it and must ask again.
            self._sync_wanted.discard(wanted)
            peer = next((m for m in self._membership.alive_peers() if m.replica_id == wanted), None)
            if peer is not None:  # otherwise it died; the periodic syncs with others have to do
                self._sync_with(peer, reason="overrun")

    # --- merging remote data ------------------------------------------------------------------

    def _merge_entries(self, entries: dict[str, Entry], source: str, via: str | None = None) -> list[str]:
        """Merge remote entries into the store and log an `apply` event for each changed key.

        via names the transport of a push ("grpc" or "shm") and is logged only for pushes.
        """
        changed = self._store.merge(entries)
        extra = {} if via is None else {"via": via}
        for key in changed:
            entry = entries[key]
            self._oplog.write("apply", key=key, ts=entry.ts, writer=entry.replica,
                              deleted=entry.value is None, source=source, **extra)
        return changed

    # --- gRPC handlers (run on server pool threads) --------------------------------------------

    def _on_push(self, request: pb.EntryBatch) -> pb.Ack:
        """Merge pushed entries; stale or duplicate entries are ignored by the merge rule."""
        self._merge_entries(entries_from_pb(request.entries), source="push", via="grpc")
        return pb.Ack()

    def _on_sync(self, request: pb.EntryBatch) -> pb.EntryBatch:
        """Merge the initiator's full map, then reply with ours (taken after the merge)."""
        self._merge_entries(entries_from_pb(request.entries), source="sync")
        return pb.EntryBatch(entries=[entry_to_pb(k, e) for k, e in self._store.snapshot().items()])

    def _on_join(self, request: pb.JoinRequest) -> pb.Snapshot:
        """Admit a joiner: record its row, then reply with our full map and member table."""
        self._membership.merge([member_from_pb(request.joiner)])
        entries = [entry_to_pb(k, e) for k, e in self._store.snapshot().items()]
        members = [member_to_pb(m) for m in self._membership.table()]
        return pb.Snapshot(entries=entries, members=members)

    def _on_heartbeat(self, request: pb.MemberTable) -> pb.MemberTable:
        """Merge a gossiped table and reply with ours."""
        self._membership.merge([member_from_pb(m) for m in request.members])
        return pb.MemberTable(members=[member_to_pb(m) for m in self._membership.table()])
