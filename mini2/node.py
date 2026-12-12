"""The peer: public API, gRPC service, and background threads (plan §6.4).

A Node embeds one Store (the data), one Membership (the member table) and one OpLog, serves the
Replica gRPC service, and runs background threads that talk to other peers. Every peer is equal;
there is no leader.

Threads and locks: each of Store, Membership, OpLog and Node guards its own state with one lock,
and no RPC is ever made while holding any of them. Remote failures (timeouts, unreachable peers)
are caught and ignored; the next heartbeat or sync retries, so an unreachable peer never blocks
local work or corrupts data.

Phase 2 provides start, join via seeds, membership gossip, failure detection, Status and stop.
Push, Sync, the data API and leave arrive in phase 3.
"""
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

# gRPC rejects messages over 4 MB by default; full-state Sync/Join and 500-entry Push batches of
# values up to 64 KB can exceed that. -1 removes the limit (plan §9; .claude/execution/deviations.md D4).
GRPC_OPTIONS = [("grpc.max_receive_message_length", -1), ("grpc.max_send_message_length", -1)]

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
    """The Replica gRPC service; each method runs on a server pool thread and calls into the Node.

    Push and Sync are not implemented until phase 3; the generated base class answers them with
    UNIMPLEMENTED.
    """

    def __init__(self, node: "Node"):
        self._node = node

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
        sync_interval: Seconds between anti-entropy rounds (phase 3).
        heartbeat_interval: Seconds between heartbeat ticks.
        fail_timeout: Seconds without a heartbeat rise before a peer is considered gone.
        log_dir: Directory for the op log `<replica_id>.jsonl`; None disables logging.
        drop_push_prob: Probability of skipping each push to each peer, for tests (phase 3).
    """

    def __init__(self, port: int = 0, host: str = "0.0.0.0", advertise: str | None = None,
                 seeds: list[str] = (), sync_interval: float = 2.0, heartbeat_interval: float = 1.0,
                 fail_timeout: float = 5.0, log_dir: str | None = None, drop_push_prob: float = 0.0):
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

        self._lock = threading.Lock()  # guards _channels, _started and _stopped
        self._channels: dict[str, tuple[grpc.Channel, pb_grpc.ReplicaStub]] = {}
        self._started = False
        self._stopped = False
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

        server = grpc.server(futures.ThreadPoolExecutor(max_workers=SERVER_WORKERS), options=GRPC_OPTIONS)
        pb_grpc.add_ReplicaServicer_to_server(_Servicer(self), server)
        bound = server.add_insecure_port(f"{self._host}:{self._port}")
        if bound == 0:
            raise RuntimeError(f"could not bind {self._host}:{self._port}")
        self._server = server
        self.address = self.address or f"127.0.0.1:{bound}"
        self._membership = Membership(self.replica_id, self.address, self._fail_timeout)
        if self._log_dir is not None:
            self._oplog = OpLog(str(Path(self._log_dir) / f"{self.replica_id}.jsonl"), self.replica_id)
        self._oplog.write("start", address=self.address, seeds=self._seeds)
        server.start()

        self._join_via_seeds(JOIN_TIMEOUT)

        heartbeat = threading.Thread(target=self._heartbeat_loop, name=f"heartbeat-{self.replica_id[:8]}",
                                     daemon=True)
        self._threads.append(heartbeat)
        heartbeat.start()

    def stop(self) -> None:
        """Stop abruptly, without announcing departure; other peers will mark us gone (a crash).

        Safe to call more than once and before start().
        """
        with self._lock:
            if self._stopped or not self._started:
                self._stopped = True
                return
            self._stopped = True
        self._stop_event.set()
        for thread in self._threads:
            thread.join(timeout=2.0)
        if self._server is not None:
            self._server.stop(grace=0.5).wait()
        with self._lock:
            channels = [channel for channel, _ in self._channels.values()]
            self._channels.clear()
        for channel in channels:
            channel.close()
        self._oplog.write("stop")
        self._oplog.close()

    # --- diagnostics --------------------------------------------------------------------------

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

    def _stub(self, address: str) -> pb_grpc.ReplicaStub:
        """Return the cached stub for address, creating its channel on first use."""
        with self._lock:
            cached = self._channels.get(address)
            if cached is None:
                channel = grpc.insecure_channel(address, options=CHANNEL_OPTIONS)
                cached = (channel, pb_grpc.ReplicaStub(channel))
                self._channels[address] = cached
            return cached[1]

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
            try:
                snapshot = self._stub(seed).Join(request, timeout=timeout)
            except grpc.RpcError:
                self._oplog.write("join", via=seed, ok=False, entries=0, members=0)
                continue
            self._merge_entries(entries_from_pb(snapshot.entries), source="join")
            self._membership.merge([member_from_pb(m) for m in snapshot.members])
            self._oplog.write("join", via=seed, ok=True, entries=len(snapshot.entries),
                              members=len(snapshot.members))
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
        timeout = min(HEARTBEAT_TIMEOUT, self._heartbeat_interval)
        try:
            reply = self._stub(address).Heartbeat(request, timeout=timeout)
        except grpc.RpcError:
            return False
        self._membership.merge([member_from_pb(m) for m in reply.members])
        return True

    # --- background threads -------------------------------------------------------------------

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
