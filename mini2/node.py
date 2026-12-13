"""The peer: public API, gRPC service, and background threads (plan §6.4).

A Node embeds one Store (the data), one Membership (the member table) and one OpLog, serves the
Replica gRPC service, and runs background threads that talk to other peers. Every peer is equal;
there is no leader.

Replication: a local write applies to the Store at once and is queued; the sender thread pushes
queued entries to every alive peer. Every sync interval, the sync thread exchanges full state with
one random alive peer, which repairs any lost push. In digest mode (Variation 1) a round first
compares the two maps' state hashes and runs the full exchange only if they differ. A joining node
copies a seed's full map. All merges use the Store's last-writer-wins rule, so duplicated,
reordered or late messages are harmless and every connected peer converges once writes stop.

Threads and locks: each of Store, Membership, OpLog and Node guards its own state with one lock,
and no RPC is ever made while holding any of them. Remote failures (timeouts, unreachable peers)
are caught and ignored; the next heartbeat or sync retries, so an unreachable peer never blocks
local work or corrupts data.
"""
import json
import os
import queue
import random
import threading
import time
import uuid
from concurrent import futures
from pathlib import Path

import grpc

from mini2 import replica_pb2 as pb
from mini2 import replica_pb2_grpc as pb_grpc
from mini2.membership import Member, Membership
from mini2.oplog import OpLog
from mini2.store import Entry, Store

PUSH_TIMEOUT = 1.0
SYNC_TIMEOUT = 5.0
HEARTBEAT_TIMEOUT = 1.0
JOIN_TIMEOUT = 2.0
FALLBACK_JOIN_TIMEOUT = 0.5  # seed fallback from the heartbeat thread (plan §6.4, heartbeat step 3)
PROBE_EVERY = 5  # heartbeat ticks between probe/fallback attempts
MAX_BATCH = 500  # entries per Push
SERVER_WORKERS = 16
SYNC_MODES = ("full", "digest")  # V1 plan §6.1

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

    def Digest(self, request, context):
        return self._node._on_digest(request)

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
        sync_mode: "full" (the baseline: every sync round exchanges the whole map both ways) or
            "digest" (Variation 1: a round first sends our 32-byte state hash with the `Digest` RPC
            and ends there if the peer's hash matches; otherwise the full exchange runs unchanged).
            Fingerprints are checked only in the periodic sync rounds and in leave()'s final sync
            (V1 plan §6.3). Either mode answers `Digest` calls. Every peer in a group must run code
            that has the `Digest` RPC: an older peer fails each digest round, which is not retried as
            a full sync (V1 plan §6.4).

    Raises:
        ValueError: sync_mode is not "full" or "digest".
    """

    def __init__(self, port: int = 0, host: str = "0.0.0.0", advertise: str | None = None,
                 seeds: list[str] = (), sync_interval: float = 2.0, heartbeat_interval: float = 1.0,
                 fail_timeout: float = 5.0, log_dir: str | None = None, drop_push_prob: float = 0.0,
                 stats_interval: float = 0.0, run_label: str | None = None, sync_mode: str = "full"):
        if sync_mode not in SYNC_MODES:
            raise ValueError(f"sync_mode must be one of {SYNC_MODES}, got {sync_mode!r}")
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
        self._sync_mode = sync_mode

        # Guards _channels and the lifecycle flags. Local writes also hold it from the _leaving check
        # through the enqueue, so once leave() sets _leaving no write can slip in behind its flush.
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

    # --- lifecycle ----------------------------------------------------------------------------

    def start(self) -> None:
        """Bind the server, join the group through the seeds, and start the background threads.

        Seeds are tried in order and the first that answers supplies the initial map and member
        table. If none answers, the node runs alone and the heartbeat thread keeps retrying the
        seeds. Returns once the join attempt is over; other peers learn of us through gossip.

        Raises:
            RuntimeError: start() was already called, or the port could not be bound.
        """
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
                          sync_mode=self._sync_mode)
        server.start()

        self._join_via_seeds(JOIN_TIMEOUT)

        loops = [("sender", self._sender_loop), ("sync", self._sync_loop),
                 ("heartbeat", self._heartbeat_loop)]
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
            # Fingerprint check 2 of 2 in digest mode (V1 plan §6.3). Writes are already refused, so
            # a match proves the peer holds every write of ours.
            self._sync_with(random.choice(alive))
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
        # Channels close before the threads are joined (plan §6.4 closes them last): closing cancels
        # in-flight calls, which on Windows could otherwise wait out a full timeout on a dead peer
        # and outlast the 2 s join (plan §9; .claude/execution/deviations.md D7).
        for channel in channels:
            channel.close()
        for thread in self._threads:
            thread.join(timeout=2.0)
        if self._server is not None:
            self._server.stop(grace=0.5).wait()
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
        for peer in self._membership.alive_peers():
            if random.random() < self._drop_push_prob:
                self._oplog.write("push_send", peer=peer.replica_id, entries=len(items), ok=False,
                                  dropped=True, ms=0.0, bytes=0)
                continue
            started = time.monotonic()
            ok = self._call(peer.address, "Push", batch, PUSH_TIMEOUT) is not None
            self._oplog.write("push_send", peer=peer.replica_id, entries=len(items), ok=ok, dropped=False,
                              ms=round((time.monotonic() - started) * 1000, 3), bytes=size)

    def _sync_with(self, peer: Member) -> bool:
        """Run one anti-entropy round with peer; in digest mode, compare state hashes first.

        Full mode sends our full map and merges the full map the peer returns. Digest mode first
        sends our cached state hash with the `Digest` RPC: on a match the maps were identical when
        each side hashed, so the round ends; on a mismatch the full exchange runs unchanged. A
        write that races the comparison still arrives by push or a later round (V1 plan §4).

        Logs one `sync` event (initiator side) whose fields are fixed by plan §6.3 and V1 plan §7.
        `ms` is the time spent hashing and in the RPCs (excluding building the request), so it is
        comparable between modes. Returns False if a call failed; a failed `Digest` call is not
        retried as a full `Sync` (V1 plan §6.4), and the next round tries another random peer.
        """
        digest_match, digest_bytes, hash_ms, digest_ms = None, 0, 0.0, 0.0
        if self._sync_mode == "digest":
            started = time.monotonic()
            digest = self._store.digest()
            hash_ms = round((time.monotonic() - started) * 1000, 3)
            request = pb.DigestRequest(digest=digest, replica=self.replica_id)
            reply = self._call(peer.address, "Digest", request, SYNC_TIMEOUT)
            digest_ms = (time.monotonic() - started) * 1000
            digest_bytes = request.ByteSize() + (0 if reply is None else reply.ByteSize())
            if reply is None or reply.match:
                self._oplog.write("sync", peer=peer.replica_id, sent=0, received=0, applied=0,
                                  ok=reply is not None, ms=round(digest_ms, 3), sent_bytes=0,
                                  received_bytes=0, digest_match=None if reply is None else True,
                                  digest_bytes=digest_bytes, hash_ms=hash_ms)
                return reply is not None
            digest_match = False

        snapshot = self._store.snapshot()
        request = pb.EntryBatch(entries=[entry_to_pb(k, e) for k, e in snapshot.items()])
        started = time.monotonic()
        reply = self._call(peer.address, "Sync", request, SYNC_TIMEOUT)
        ms = round(digest_ms + (time.monotonic() - started) * 1000, 3)
        digest_fields = {"digest_match": digest_match, "digest_bytes": digest_bytes, "hash_ms": hash_ms}
        if reply is None:
            self._oplog.write("sync", peer=peer.replica_id, sent=len(snapshot), received=0, applied=0,
                              ok=False, ms=ms, sent_bytes=request.ByteSize(), received_bytes=0,
                              **digest_fields)
            return False
        applied = self._merge_entries(entries_from_pb(reply.entries), source="sync")
        self._oplog.write("sync", peer=peer.replica_id, sent=len(snapshot), received=len(reply.entries),
                          applied=len(applied), ok=True, ms=ms, sent_bytes=request.ByteSize(),
                          received_bytes=reply.ByteSize(), **digest_fields)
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
        """Every sync interval, sync with one random alive peer; do nothing when none is alive.

        In digest mode each round is fingerprint check 1 of 2 (V1 plan §6.3).
        """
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

    # --- merging remote data ------------------------------------------------------------------

    def _merge_entries(self, entries: dict[str, Entry], source: str) -> list[str]:
        """Merge remote entries into the store and log an `apply` event for each changed key."""
        changed = self._store.merge(entries)
        for key in changed:
            entry = entries[key]
            self._oplog.write("apply", key=key, ts=entry.ts, writer=entry.replica,
                              deleted=entry.value is None, source=source)
        return changed

    # --- gRPC handlers (run on server pool threads) --------------------------------------------

    def _on_push(self, request: pb.EntryBatch) -> pb.Ack:
        """Merge pushed entries; stale or duplicate entries are ignored by the merge rule."""
        self._merge_entries(entries_from_pb(request.entries), source="push")
        return pb.Ack()

    def _on_sync(self, request: pb.EntryBatch) -> pb.EntryBatch:
        """Merge the initiator's full map, then reply with ours (taken after the merge)."""
        self._merge_entries(entries_from_pb(request.entries), source="sync")
        return pb.EntryBatch(entries=[entry_to_pb(k, e) for k, e in self._store.snapshot().items()])

    def _on_digest(self, request: pb.DigestRequest) -> pb.DigestReply:
        """Answer a fingerprint check: does the initiator's state hash equal ours?

        Answers in either sync mode, so a full-mode peer can serve a digest-mode one. Logs one
        `digest_served` event (V1 plan §7). Nothing is merged; on a mismatch the initiator follows
        with a full `Sync`.
        """
        started = time.monotonic()
        match = request.digest == self._store.digest()
        hash_ms = round((time.monotonic() - started) * 1000, 3)
        self._oplog.write("digest_served", peer=request.replica, match=match, hash_ms=hash_ms)
        return pb.DigestReply(match=match)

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
