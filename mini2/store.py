"""The replicated data: one last-writer-wins (LWW) map from key to Entry.

Every peer holds a full copy. A version is `(ts, replica)` compared as a tuple, where `ts` is a
Lamport counter and `replica` is the writing process's id; distinct writes never share a version,
because each process numbers its own writes from one counter. Merging keeps the higher version of
each key, which makes the map a state-based CRDT: merges are commutative, associative and
idempotent, so peers that have seen the same entries hold identical maps.

Deletes are tombstones (`value=None`) that are never collected. Counters and sets are key
conventions on the same map (plan §2, §6.1); there is no public prefix scan.

All reads return this process's local copy, which may be stale relative to other peers.
"""
import hashlib
import json
import threading
from dataclasses import dataclass

MAX_VALUE_BYTES = 65536


@dataclass(frozen=True)
class Entry:
    """One versioned value in the map.

    `value` holds the JSON-encoded bytes, or None for a tombstone. `put(key, None)` stores the JSON
    text `null`, which is a live value, not a tombstone.
    """

    value: bytes | None
    ts: int
    replica: str


def encode_value(value) -> bytes:
    """Encode a JSON-serializable value exactly as plan §2 specifies.

    Sorted keys and compact separators make equal values encode to equal bytes on every peer. The
    default `ensure_ascii=True` escapes non-ASCII text as `\\uXXXX`, so such characters count 6
    bytes each toward MAX_VALUE_BYTES.

    Raises:
        TypeError: The value is not JSON-serializable.
    """
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _check_key(key) -> None:
    if not isinstance(key, str) or not key:
        raise ValueError(f"key must be a non-empty str, got {key!r}")


def _check_name(name) -> None:
    # A name without "/" keeps the "ctr/<name>/" and "set/<name>/" prefixes unambiguous.
    if not isinstance(name, str) or not name or "/" in name:
        raise ValueError(f"name must be a non-empty str without '/', got {name!r}")


def _check_element(element) -> None:
    if not isinstance(element, str) or not element:
        raise ValueError(f"set element must be a non-empty str, got {element!r}")


def _hash_entries(snapshot: dict[str, Entry]) -> bytes:
    """Return the SHA-256 of snapshot in the plan §6.1 byte format.

    One ASCII JSON line `[key, ts, replica, hex value or null]` per entry, sorted by key. The format
    is fixed: peers and tools compare these hashes across versions of the code.
    """
    h = hashlib.sha256()
    for key in sorted(snapshot):
        e = snapshot[key]
        row = [key, e.ts, e.replica, None if e.value is None else e.value.hex()]
        h.update(json.dumps(row, separators=(",", ":"), ensure_ascii=True).encode("ascii") + b"\n")
    return h.digest()


class Store:
    """The local copy of the LWW map, with its Lamport clock.

    One `threading.Lock` guards the entries, `clock` and the digest cache (`_gen`, `_digest_cache`,
    `_digest_gen`), so a local write's version and its stored entry are always assigned together.
    Every method takes the lock itself and makes no calls out, so it is safe to call from any thread
    (application, gRPC handler, sender, sync or heartbeat) but must not be called while already
    holding this store's lock.

    `clock` is public for status reporting; read it under the lock when exactness matters.
    """

    def __init__(self, replica_id: str):
        self.replica_id = replica_id
        self.clock = 0
        self._entries: dict[str, Entry] = {}
        self._lock = threading.Lock()
        # Digest cache (V1 plan §5): _gen counts changes to _entries; the cache is valid only while
        # _digest_gen == _gen.
        self._gen = 0
        self._digest_cache: bytes | None = None
        self._digest_gen = 0

    def _write(self, key: str, data: bytes | None) -> Entry:
        """Store data under key with the next local version. The caller must hold the lock."""
        self.clock += 1
        entry = Entry(data, self.clock, self.replica_id)
        self._entries[key] = entry
        self._gen += 1
        return entry

    def _scan(self, prefix: str) -> dict[str, Entry]:
        """Return the live (non-tombstone) entries whose key starts with prefix.

        Internal only: the plan keeps prefix scans out of the public API (§3).
        """
        with self._lock:
            return {k: e for k, e in self._entries.items() if k.startswith(prefix) and e.value is not None}

    def put(self, key: str, value) -> Entry:
        """Write a JSON-encodable value under key with a new local version.

        The clock advances by one and the new entry outranks every version this store has seen.
        Nothing is sent to other peers here; the caller queues the returned entry for push.

        Raises:
            ValueError: The key is empty or not a str, or the encoded value exceeds MAX_VALUE_BYTES.
            TypeError: The value is not JSON-serializable.
        """
        _check_key(key)
        data = encode_value(value)
        if len(data) > MAX_VALUE_BYTES:
            raise ValueError(f"encoded value is {len(data)} bytes; the limit is {MAX_VALUE_BYTES}")
        with self._lock:
            return self._write(key, data)

    def delete(self, key: str) -> Entry:
        """Write a tombstone for key with a new local version.

        A tombstone is written even when the key is missing locally, so the delete still wins over
        any lower-versioned write to that key that arrives later.

        Raises:
            ValueError: The key is empty or not a str.
        """
        _check_key(key)
        with self._lock:
            return self._write(key, None)

    def get(self, key: str, default=None):
        """Return the decoded local value for key, or default if it is missing or deleted.

        The result reflects only this store's copy and may be stale.
        """
        entry = self.get_entry(key)
        if entry is None or entry.value is None:
            return default
        return json.loads(entry.value)

    def get_entry(self, key: str) -> Entry | None:
        """Return the stored entry for key, including tombstones, or None if the key is unknown."""
        with self._lock:
            return self._entries.get(key)

    def merge(self, entries: dict[str, Entry]) -> list[str]:
        """Merge remote entries, keeping the higher (ts, replica) version of each key.

        The clock is raised to every incoming ts, even for entries that lose, so later local writes
        outrank everything this store has seen. Merging is idempotent and order-insensitive, so
        duplicated, reordered or stale batches are harmless.

        Returns:
            The keys whose stored entry changed, in the order they were applied.
        """
        changed = []
        with self._lock:
            for key, entry in entries.items():
                mine = self._entries.get(key)
                if mine is None or (entry.ts, entry.replica) > (mine.ts, mine.replica):
                    self._entries[key] = entry
                    changed.append(key)
                if entry.ts > self.clock:
                    self.clock = entry.ts
            # A merge that changes nothing (a duplicate push, a sync with an equal map) keeps the cache.
            if changed:
                self._gen += 1
        return changed

    def snapshot(self) -> dict[str, Entry]:
        """Return a shallow copy of every entry, including tombstones.

        Entries are immutable, so the copy is safe to send or merge elsewhere without the lock.
        """
        with self._lock:
            return dict(self._entries)

    def digest(self) -> bytes:
        """Return the 32-byte SHA-256 state hash, recomputing it only if the map changed since the last call.

        The hash covers every key, version and tombstone in the byte format fixed by plan §6.1, so
        identical maps give identical digests on every peer and OS; digest-mode sync compares these
        bytes across peers (V1 plan §4).

        Hashing a copy happens outside the lock, because it takes about 140 ms at 50,000 keys and
        would otherwise block every write and merge. The result is cached only if no change happened
        meanwhile, so a slow hash of an old copy never overwrites a newer cache. A digest returned
        while writes are in progress is that of a recent snapshot, not necessarily the current map.
        """
        with self._lock:
            if self._digest_cache is not None and self._digest_gen == self._gen:
                return self._digest_cache
            snap = dict(self._entries)
            gen = self._gen
        digest = _hash_entries(snap)
        with self._lock:
            if self._gen == gen:
                self._digest_cache = digest
                self._digest_gen = gen
        return digest

    def state_hash(self) -> str:
        """Return the state hash as hex: `digest().hex()`.

        The output is byte-for-byte that of `baseline-v3`. Tools compare these hashes to decide
        convergence; changing the format breaks comparisons with peers running older code.
        """
        return self.digest().hex()

    def value_bytes(self) -> int:
        """Return the total length of all live stored values (tombstones count 0), for measurement."""
        with self._lock:
            return sum(len(e.value) for e in self._entries.values() if e.value is not None)

    def counts(self) -> tuple[int, int]:
        """Return (entries including tombstones, tombstones)."""
        with self._lock:
            tombstones = sum(1 for e in self._entries.values() if e.value is None)
            return len(self._entries), tombstones

    # Counter convention: key ctr/<name>/<replica_id>. Each replica writes only its own slot, a
    # signed running total, so slots never conflict and no increment is lost (a PN-counter).

    def incr(self, name: str, delta: int = 1) -> Entry:
        """Add delta (which may be negative) to this replica's slot of counter name.

        Returns:
            The new entry for this replica's slot.

        Raises:
            ValueError: The name is empty, not a str, or contains "/".
        """
        _check_name(name)
        key = f"ctr/{name}/{self.replica_id}"
        # Read-modify-write of our own slot must be atomic, or two threads can lose an increment.
        with self._lock:
            old = self._entries.get(key)
            current = 0 if old is None or old.value is None else json.loads(old.value)
            return self._write(key, encode_value(current + delta))

    def counter(self, name: str) -> int:
        """Return the sum of every replica's slot for counter name, as known locally.

        Slots from other replicas reflect the last increments merged here, so the sum may be stale.
        Slots of departed or restarted replicas are kept forever and still count.

        Raises:
            ValueError: The name is empty, not a str, or contains "/".
        """
        _check_name(name)
        return sum(json.loads(e.value) for e in self._scan(f"ctr/{name}/").values())

    # Set convention: key set/<name>/<element>. Add writes true, remove writes a tombstone, so
    # different elements never conflict and add-versus-remove of one element is settled by LWW.

    def set_add(self, name: str, element: str) -> Entry:
        """Add element to set name by writing `true` under its key.

        Raises:
            ValueError: The name is empty, not a str, or contains "/", or the element is empty or
                not a str. Elements may contain "/".
        """
        _check_name(name)
        _check_element(element)
        return self.put(f"set/{name}/{element}", True)

    def set_remove(self, name: str, element: str) -> Entry:
        """Remove element from set name by writing a tombstone under its key.

        Raises:
            ValueError: As for set_add.
        """
        _check_name(name)
        _check_element(element)
        return self.delete(f"set/{name}/{element}")

    def set_members(self, name: str) -> set[str]:
        """Return the elements of set name that are live in the local copy.

        Raises:
            ValueError: The name is empty, not a str, or contains "/".
        """
        _check_name(name)
        prefix = f"set/{name}/"
        return {k[len(prefix):] for k in self._scan(prefix)}
