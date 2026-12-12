"""Group membership: a gossip-style heartbeat table (plan §6.2).

Each process owns one row, `(replica_id, address, heartbeat, left)`, and is the only one that
increments its heartbeat. Peers gossip whole tables and keep, per replica id, the row with the
higher heartbeat; at equal heartbeats a `left` row wins. That merge is order-insensitive and
idempotent, so tables converge the same way the data map does.

Failure detection is local: a peer whose heartbeat has not risen for longer than `fail_timeout`
is "gone" here, and "alive" again as soon as a higher heartbeat arrives. Gone peers keep their rows
and are probed occasionally. A "left" row marks a graceful departure and is kept forever, so stale
gossip cannot bring that peer back. The table is separate from the data map.
"""
import dataclasses
import threading
import time
from dataclasses import dataclass


@dataclass
class Member:
    """One row of the member table, as gossiped between peers."""

    replica_id: str
    address: str  # host:port that other peers dial
    heartbeat: int  # incremented only by the member itself
    left: bool = False


class Membership:
    """This process's view of the member table, including its own row.

    One `threading.Lock` guards the rows and their local `last_change` times. `last_change` is the
    local time a row was last accepted; it is never sent. Methods make no calls out and are safe
    from any thread.

    Args:
        fail_timeout: Seconds a peer's heartbeat may stay unchanged before the peer counts as gone.
        now: Monotonic clock; a parameter only so unit tests can use a fake clock.
    """

    def __init__(self, self_id: str, self_address: str, fail_timeout: float, now=time.monotonic):
        self.self_id = self_id
        self._fail_timeout = fail_timeout
        self._now = now
        self._lock = threading.Lock()
        self._rows: dict[str, Member] = {self_id: Member(self_id, self_address, 0)}
        self._last_change: dict[str, float] = {self_id: now()}

    def tick(self) -> None:
        """Increment our own heartbeat by one."""
        with self._lock:
            self._rows[self.self_id].heartbeat += 1

    def mark_self_left(self) -> None:
        """Mark our own row as left, with a higher heartbeat so the change wins everywhere."""
        with self._lock:
            row = self._rows[self.self_id]
            row.left = True
            row.heartbeat += 1

    def merge(self, rows: list[Member]) -> None:
        """Merge remote rows into the table.

        A remote row replaces ours when we have no row for that id, when its heartbeat is higher,
        or when heartbeats are equal and only the remote row is marked left. Rows for our own id
        are ignored: we are the only authority on our row. Accepted rows are copied, so callers may
        reuse their objects.
        """
        with self._lock:
            now = self._now()
            for remote in rows:
                if remote.replica_id == self.self_id:
                    continue
                mine = self._rows.get(remote.replica_id)
                if (mine is None
                        or remote.heartbeat > mine.heartbeat
                        or (remote.heartbeat == mine.heartbeat and remote.left and not mine.left)):
                    self._rows[remote.replica_id] = dataclasses.replace(remote)
                    self._last_change[remote.replica_id] = now

    def table(self) -> list[Member]:
        """Return copies of all rows, including our own and left rows."""
        with self._lock:
            return [dataclasses.replace(row) for row in self._rows.values()]

    def _status(self, replica_id: str, now: float) -> str:
        # Caller holds the lock.
        if replica_id == self.self_id:
            return "self"
        if self._rows[replica_id].left:
            return "left"
        return "gone" if now - self._last_change[replica_id] > self._fail_timeout else "alive"

    def status_of(self, replica_id: str) -> str:
        """Return "self", "alive", "gone" or "left" for a known replica id, as seen locally.

        Raises:
            KeyError: The replica id is not in the table.
        """
        with self._lock:
            return self._status(replica_id, self._now())

    def statuses(self) -> dict[str, str]:
        """Return the status of every row, keyed by replica id."""
        with self._lock:
            now = self._now()
            return {rid: self._status(rid, now) for rid in self._rows}

    def _peers_with(self, status: str) -> list[Member]:
        with self._lock:
            now = self._now()
            return [dataclasses.replace(row) for rid, row in self._rows.items()
                    if self._status(rid, now) == status]

    def alive_peers(self) -> list[Member]:
        """Return copies of the rows of peers whose heartbeat rose within fail_timeout.

        Never includes our own row or left rows.
        """
        return self._peers_with("alive")

    def gone_peers(self) -> list[Member]:
        """Return copies of the rows of peers whose heartbeat has been stale for over fail_timeout.

        Never includes our own row or left rows.
        """
        return self._peers_with("gone")
