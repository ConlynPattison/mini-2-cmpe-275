"""A ring buffer in shared memory: one writer, any number of readers, no locks (shared-memory plan §6.1).

Each peer owns one ring and writes every push batch into it once; the other peers on the same laptop
read it from there. The writer never waits. A reader that falls more than one ring behind loses the
records it missed, notices, and continues with new ones; the caller repairs the gap with a sync.

Safety without locks rests on three things, all required:
- every header word has exactly one writing process, the ring's owner;
- header words are single aligned 8-byte accesses through `memoryview.cast("Q")`. `struct` writes byte
  by byte and lets a reader see half of an update;
- x86-64 makes stores visible in program order. Python offers no memory fences, so this is not safe on
  ARM; `Node` refuses to use the ring there.

The layout below is shared between processes, so every peer on a laptop must run the same version.

    word 0       magic number, set last, so a half-built ring is never used
    word 1       capacity in bytes
    word 2       reserved: the writer may be overwriting anything before this position
    word 3       committed: records are complete up to this position
    word 4       number of source slots in use (the highest ever used)
    word 5       the owner's doorbell port
    words 16-511 source slots, two words each: the replica ids whose rings the owner reads

`reserved` and `committed` count bytes since the ring was created and never wrap. A record is an 8-byte
length and a payload, padded to 8 bytes, and may wrap around the end of the ring.
"""
from multiprocessing import shared_memory

RING_CAPACITY = 64 * 1024 * 1024  # bytes of record space; must be a multiple of 8
HEADER_BYTES = 4096
MAX_SOURCES = 248

_MAGIC = 0x6D696E69325F7631  # "mini2_v1"; change it whenever the layout changes
_MAGIC_WORD, _CAPACITY, _RESERVED, _COMMITTED, _SOURCE_COUNT, _DOORBELL = range(6)
_FIRST_SOURCE = 16


def ring_name(replica_id: str) -> str:
    """Return the shared-memory name of a peer's ring.

    Shortened to 26 characters: macOS rejects names longer than about 31, and a full id has 32.
    """
    return "m2" + replica_id[:24]


def _id_words(replica_id: str) -> tuple[int, int]:
    return int(replica_id[:16], 16), int(replica_id[16:], 16)


def _record_size(payload_size: int) -> int:
    return (8 + payload_size + 7) // 8 * 8


class RingWriter:
    """The peer's own ring, created here and removed by `close()`.

    `write()` is for one thread only (the node's sender), and the source methods for one thread only (its
    ring thread); the two may run at the same time because they touch different words. `close()` must
    come after both threads have stopped.

    Args:
        replica_id: The owner's id, 32 hex characters.
        doorbell_port: UDP port on 127.0.0.1 where the owner waits for new data in other rings.
        capacity: Bytes of record space, a multiple of 8. Smaller rings are for tests.
    """

    def __init__(self, replica_id: str, doorbell_port: int, capacity: int = RING_CAPACITY):
        if capacity <= 0 or capacity % 8:
            raise ValueError(f"capacity must be a positive multiple of 8, got {capacity}")
        # Tracked on purpose: on macOS a name outlives its process, and Python's tracker removes it if
        # the owner crashes. Windows removes the memory itself once no process has it open.
        self._shm = shared_memory.SharedMemory(name=ring_name(replica_id), create=True,
                                               size=HEADER_BYTES + capacity)
        self._words = self._shm.buf[:HEADER_BYTES].cast("Q")
        self._data = self._shm.buf[HEADER_BYTES:HEADER_BYTES + capacity]
        self._capacity = capacity
        self._position = 0
        self._words[_CAPACITY] = capacity
        self._words[_DOORBELL] = doorbell_port
        self._words[_MAGIC_WORD] = _MAGIC  # last: readers ignore the ring until this is set

    def write(self, data: bytes) -> bool:
        """Append one record, overwriting the oldest ones when the ring is full.

        Never blocks and never fails because of a reader. Returns False, writing nothing, if the record
        would take more than half the ring; such a record would leave readers almost no time to copy it.
        """
        size = _record_size(len(data))
        if size > self._capacity // 2:
            return False
        end = self._position + size
        # The order of these three steps is the protocol: announce what may be overwritten, copy, publish.
        self._words[_RESERVED] = end
        self._copy_in(self._position, len(data).to_bytes(8, "little"))
        self._copy_in(self._position + 8, data)
        self._words[_COMMITTED] = end
        self._position = end
        return True

    def _copy_in(self, position: int, data: bytes) -> None:
        at = position % self._capacity
        first = min(len(data), self._capacity - at)
        if first == len(data):
            self._data[at:at + first] = data
        else:
            view = memoryview(data)  # slicing bytes would copy a large batch once more
            self._data[at:at + first] = view[:first]
            self._data[:len(data) - first] = view[first:]

    def add_source(self, replica_id: str) -> bool:
        """Announce that the owner now reads replica_id's ring, so that peer stops pushing to it over gRPC.

        Call this only after opening the ring with `RingReader`, which fixes the reading position;
        otherwise a batch written in between would be missed. Returns False if all slots are taken, and
        then that peer simply keeps using gRPC.
        """
        high, low = _id_words(replica_id)
        free = None
        for slot in range(MAX_SOURCES):
            at = _FIRST_SOURCE + 2 * slot
            if slot >= self._words[_SOURCE_COUNT] or self._words[at] == 0:
                free = slot if free is None else free
                if slot >= self._words[_SOURCE_COUNT]:
                    break
            elif self._words[at] == high and self._words[at + 1] == low:
                return True
        if free is None:
            return False
        at = _FIRST_SOURCE + 2 * free
        # The first word goes last: until it is set, the slot matches nobody.
        self._words[at + 1] = low
        self._words[at] = high
        self._words[_SOURCE_COUNT] = max(self._words[_SOURCE_COUNT], free + 1)
        return True

    def remove_source(self, replica_id: str) -> None:
        """Announce that the owner no longer reads replica_id's ring. Does nothing if it was not listed."""
        high, low = _id_words(replica_id)
        for at in range(_FIRST_SOURCE, _FIRST_SOURCE + 2 * self._words[_SOURCE_COUNT], 2):
            if self._words[at] == high and self._words[at + 1] == low:
                self._words[at] = 0

    def close(self) -> None:
        """Remove the ring. Readers that have it open can still read what was written."""
        self._words.release()  # SharedMemory.close() fails while views into it exist
        self._data.release()
        self._shm.close()
        self._shm.unlink()


class RingReader:
    """One process's view of another peer's ring, starting at the newest record.

    For one thread only (the node's ring thread), except that `lists()` and `doorbell_port` may be used
    from any thread while the reader is open. Keeps working after the owner exits or crashes.

    Attributes:
        lost_bytes: Total bytes of records skipped because the writer overran this reader. When it
            grows, the missing writes have to be fetched with a sync.
        doorbell_port: UDP port on 127.0.0.1 where the ring's owner waits for its doorbell.

    Raises:
        FileNotFoundError: The peer has no ring, for example because it uses gRPC only.
        ValueError: The ring exists but is not ready, or has another layout.
    """

    def __init__(self, replica_id: str):
        # Untracked: otherwise Python would remove the ring when the first reader exits.
        self._shm = shared_memory.SharedMemory(name=ring_name(replica_id), track=False)
        self._words = self._shm.buf[:HEADER_BYTES].cast("Q")
        capacity = self._words[_CAPACITY]
        # The OS may round the segment up to whole pages, so its size is only an upper limit.
        if self._words[_MAGIC_WORD] != _MAGIC or HEADER_BYTES + capacity > self._shm.size:
            self._words.release()
            self._shm.close()
            raise ValueError(f"ring of {replica_id} is not ready or has another layout")
        self._data = self._shm.buf[HEADER_BYTES:HEADER_BYTES + capacity]
        self._capacity = capacity
        self._position = self._words[_COMMITTED]
        self.lost_bytes = 0
        self.doorbell_port = self._words[_DOORBELL]

    def read(self) -> bytes | None:
        """Return the next record, or None if there is nothing new.

        Also returns None when the writer has overrun this reader: `lost_bytes` then grows and reading
        continues with the next record written.

        Raises:
            ValueError: The ring is corrupt. This reader cannot be used any more.
        """
        committed = self._words[_COMMITTED]
        if committed == self._position:
            return None
        size = int.from_bytes(self._copy_out(self._position, 8), "little")
        plausible = self._position + _record_size(size) <= committed
        data = self._copy_out(self._position + 8, size) if plausible else b""
        # Must come after the copy: it tells whether the writer may have been overwriting what we just
        # copied. This is what makes reading safe without a lock (plan §6.1, step 3).
        if self._words[_RESERVED] - self._position > self._capacity:
            committed = self._words[_COMMITTED]
            self.lost_bytes += committed - self._position
            self._position = committed
            return None
        if not plausible:
            raise ValueError(f"corrupt ring: record of {size} bytes at position {self._position}")
        self._position += _record_size(size)
        return data

    def _copy_out(self, position: int, size: int) -> bytes:
        at = position % self._capacity
        first = min(size, self._capacity - at)
        if first == size:
            return bytes(self._data[at:at + size])
        return b"".join((self._data[at:at + first], self._data[:size - first]))

    def drained(self) -> bool:
        """Return True if every record written so far has been read or skipped."""
        return self._words[_COMMITTED] == self._position

    def lists(self, replica_id: str) -> bool:
        """Return True if the ring's owner currently reads replica_id's ring."""
        high, low = _id_words(replica_id)
        return any(self._words[at] == high and self._words[at + 1] == low
                   for at in range(_FIRST_SOURCE, _FIRST_SOURCE + 2 * self._words[_SOURCE_COUNT], 2))

    def close(self) -> None:
        """Stop using the ring. Does not affect its owner or other readers."""
        self._words.release()
        self._data.release()
        self._shm.close()
