"""Tests for the shared-memory ring (shared-memory plan §8, S1).

Some tests set header words directly, to create states that otherwise exist only for an instant in the
middle of a write by another process.
"""
import subprocess
import sys
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

import pytest
from hypothesis import given, settings, strategies as st

from helpers import wait_until
from mini2 import ring
from mini2.ring import HEADER_BYTES, MAX_SOURCES, RING_CAPACITY, RingReader, RingWriter, ring_name

ROOT = Path(__file__).resolve().parent.parent
RESERVED, COMMITTED = 2, 3

# A separate process that owns a ring. Record n holds n followed by n % 256 repeated, so damage shows.
WRITER = """
import sys, time
from mini2.ring import RingWriter
writer = RingWriter(sys.argv[1], 1, int(sys.argv[2]))
def record(n): return n.to_bytes(8, "little") + bytes([n % 256]) * (8, 100, 1000, 9000, 60000)[n % 5]
print("ready", flush=True)
command = sys.stdin.readline().split()
if command[0] == "flood":
    n, end = 0, time.perf_counter() + float(command[1])
    while time.perf_counter() < end:
        assert writer.write(record(n))
        n += 1
    print(n, flush=True)
else:
    writer.write(record(0))
    writer.write(record(1))
    start = writer._position
    writer._words[2] = start + 9016                   # reserved, but the copy never finishes
    writer._copy_in(start, (9008).to_bytes(8, "little") + bytes(4000))
    print("partial", flush=True)
sys.stdin.readline()
writer.close()
"""


def record(n: int) -> bytes:
    """Return what the WRITER process writes as its record n."""
    return n.to_bytes(8, "little") + bytes([n % 256]) * (8, 100, 1000, 9000, 60000)[n % 5]


@contextmanager
def ring_pair(capacity: int, readers: int = 1):
    """Yield a writer and a list of readers opened before anything is written; closes them all."""
    replica_id = uuid.uuid4().hex
    writer = RingWriter(replica_id, 1, capacity)
    opened = []
    try:
        for _ in range(readers):
            opened.append(RingReader(replica_id))
        yield writer, opened
    finally:
        for reader in opened:
            reader.close()
        writer.close()


def reader_of(writer: RingWriter) -> RingReader:
    """Open another reader on a writer's ring."""
    return RingReader(writer._shm.name[2:])


@contextmanager
def writer_process(capacity: int):
    """Yield (process, replica id) for a WRITER process that is ready; kills it on exit."""
    replica_id = uuid.uuid4().hex
    # stderr is dropped: on macOS Python warns there when it cleans up after a killed owner.
    proc = subprocess.Popen([sys.executable, "-c", WRITER, replica_id, str(capacity)], cwd=ROOT,
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                            text=True, encoding="utf-8")
    try:
        assert proc.stdout.readline() == "ready\n"
        yield proc, replica_id
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)
        proc.stdin.close()
        proc.stdout.close()


def tell(proc: subprocess.Popen, command: str) -> None:
    proc.stdin.write(command + "\n")
    proc.stdin.flush()


# --- round trips ------------------------------------------------------------------------------------

def test_round_trip_at_every_size_up_to_the_limit():
    with ring_pair(1024) as (writer, (reader,)):
        assert reader.read() is None and reader.drained()
        for size in range(1, 505):  # 504 + the 8-byte length is exactly half the ring
            data = bytes([size % 251]) * size
            assert writer.write(data)
            assert not reader.drained()
            assert reader.read() == data
            assert reader.read() is None and reader.drained()
        assert reader.lost_bytes == 0


def test_a_record_larger_than_half_the_ring_is_refused():
    with ring_pair(1024) as (writer, (reader,)):
        assert not writer.write(bytes(505))
        assert reader.read() is None
        assert writer.write(b"still works") and reader.read() == b"still works"


def test_a_full_size_batch_fits_the_default_ring():
    # MAX_BATCH (500) entries of the largest value, plus room for keys, ids and framing.
    with ring_pair(RING_CAPACITY) as (writer, (reader,)):
        batch = bytes(500 * (65536 + 200))
        assert writer.write(batch)
        assert reader.read() == batch


@settings(deadline=None, max_examples=200)
@given(st.lists(st.one_of(st.integers(min_value=0, max_value=120), st.none()), max_size=60))
def test_a_reader_sees_an_ordered_subset_and_accounts_for_the_rest(steps):
    """Writes of random sizes (numbers) mixed with reads (None), on a ring that wraps constantly."""
    with ring_pair(256) as (writer, (reader,)):
        written, seen, read_bytes = [], [], 0
        for step in [*steps, None, None]:
            if step is not None:
                written.append(len(written).to_bytes(2, "little") + bytes([len(written) % 251]) * step)
                assert writer.write(written[-1]) == (8 + len(written[-1]) <= 128)
                if 8 + len(written[-1]) > 128:
                    written[-1] = None
                continue
            data = reader.read()
            if data is not None:
                number = int.from_bytes(data[:2], "little")
                assert data == written[number] and (not seen or number > seen[-1])
                seen.append(number)
                read_bytes += (8 + len(data) + 7) // 8 * 8
        while (data := reader.read()) is not None:
            read_bytes += (8 + len(data) + 7) // 8 * 8
        assert read_bytes + reader.lost_bytes == writer._position


# --- several readers, overrun -----------------------------------------------------------------------

def test_every_reader_gets_every_record_in_order():
    with ring_pair(64 * 1024, readers=5) as (writer, readers):
        for start in range(0, 1000, 10):  # about 2.5 MB in all, so the ring wraps many times
            batch = [record(5 * n + n % 4) for n in range(start, start + 10)]
            assert all(writer.write(data) for data in batch)
            for reader in readers:
                assert [reader.read() for _ in range(11)] == [*batch, None]
        assert all(r.lost_bytes == 0 for r in readers)


def test_a_reader_starts_at_the_newest_record():
    with ring_pair(1024) as (writer, (early,)):
        writer.write(b"before")
        late = reader_of(writer)
        writer.write(b"after")
        assert [early.read(), early.read()] == [b"before", b"after"]
        assert [late.read(), late.read()] == [b"after", None]
        late.close()


def test_an_overrun_reader_reports_the_loss_and_resumes():
    with ring_pair(1024, readers=2) as (writer, (slow, fast)):
        for n in range(20):
            writer.write(bytes([n]) * 92)  # 104 bytes each: 20 of them are twice the ring
            assert fast.read() == bytes([n]) * 92
        assert slow.read() is None
        assert slow.lost_bytes == 20 * 104 and slow.drained()
        writer.write(b"next")
        assert slow.read() == b"next" and fast.read() == b"next"
        assert fast.lost_bytes == 0


def test_exactly_one_ring_behind_is_not_an_overrun():
    with ring_pair(1024) as (writer, (reader,)):
        for n in range(8):
            writer.write(bytes([n]) * 120)  # 128 bytes each: exactly fills the ring
        assert [reader.read() for _ in range(8)] == [bytes([n]) * 120 for n in range(8)]
        assert reader.lost_bytes == 0


def test_a_record_being_overwritten_during_the_copy_is_discarded():
    # The instant plan §6.1 step 3 exists for: the writer has reserved space over the oldest record and
    # is copying, but has not committed, so `committed` alone still looks fine.
    with ring_pair(1024) as (writer, (reader,)):
        for n in range(8):
            writer.write(bytes([n]) * 120)
        writer._words[RESERVED] = writer._position + 128
        writer._copy_in(writer._position, (120).to_bytes(8, "little") + b"half of the new record")
        assert reader.read() is None
        assert reader.lost_bytes == 1024


def test_an_impossible_length_is_reported_as_corruption():
    with ring_pair(1024) as (writer, (reader,)):
        writer.write(b"x" * 100)
        writer._copy_in(0, (2**40).to_bytes(8, "little"))
        with pytest.raises(ValueError, match="corrupt"):
            reader.read()


# --- two processes ----------------------------------------------------------------------------------

def test_no_damaged_records_when_another_process_floods_a_small_ring():
    with writer_process(256 * 1024) as (proc, replica_id):
        reader = RingReader(replica_id)
        written = []
        waiter = threading.Thread(target=lambda: written.append(int(proc.stdout.readline())), daemon=True)
        waiter.start()
        tell(proc, "flood 3")
        good, newest, deadline = 0, -1, time.monotonic() + 30
        while waiter.is_alive() or not reader.drained():
            assert time.monotonic() < deadline, "the flood did not end"
            data = reader.read()
            if data is None:
                continue
            n = int.from_bytes(data[:8], "little")
            assert data == record(n) and n > newest
            newest, good = n, good + 1
            if good % 50 == 0:
                time.sleep(0.002)  # a slow reader, so that it is overrun; not a wait for a condition
        assert good > 100 and reader.lost_bytes > 0 and written[0] > good, (good, reader.lost_bytes)
        reader.close()


def test_a_writer_killed_mid_record_leaves_only_whole_records():
    with writer_process(64 * 1024) as (proc, replica_id):
        reader = RingReader(replica_id)
        tell(proc, "partial")
        assert proc.stdout.readline() == "partial\n"
        proc.kill()
        proc.wait(timeout=10)
        assert [reader.read(), reader.read(), reader.read()] == [record(0), record(1), None]
        assert reader.drained() and reader.lost_bytes == 0
        reader.close()

        def gone() -> bool:
            try:
                RingReader(replica_id).close()
                return False
            except FileNotFoundError:
                return True

        wait_until(gone, timeout=10.0, message="the killed writer's ring to be removed")


# --- opening, header, sources -----------------------------------------------------------------------

def test_opening_a_missing_ring_fails_cleanly():
    with pytest.raises(FileNotFoundError):
        RingReader(uuid.uuid4().hex)


def test_opening_a_ring_that_is_not_ready_fails_and_can_be_retried():
    with ring_pair(1024, readers=0) as (writer, _):
        magic = writer._words[0]
        writer._words[0] = 0
        with pytest.raises(ValueError, match="not ready"):
            reader_of(writer)
        writer._words[0] = magic
        reader_of(writer).close()


def test_names_fit_macos_and_capacity_is_checked():
    assert len(ring_name(uuid.uuid4().hex)) == 26
    for capacity in (0, -8, 1001):
        with pytest.raises(ValueError, match="multiple of 8"):
            RingWriter(uuid.uuid4().hex, 1, capacity)


def test_a_closed_ring_is_gone_but_open_readers_can_finish():
    replica_id = uuid.uuid4().hex
    writer = RingWriter(replica_id, 1, 1024)
    reader = RingReader(replica_id)
    writer.write(b"last words")
    writer.close()
    assert reader.read() == b"last words"
    reader.close()
    with pytest.raises(FileNotFoundError):
        RingReader(replica_id)


def test_a_reader_process_exiting_does_not_remove_the_ring():
    # Only macOS can fail here: Python's tracker would delete the ring if the reader were tracked.
    with ring_pair(1024) as (writer, (reader,)):
        code = "import sys; from mini2.ring import RingReader; RingReader(sys.argv[1])"
        subprocess.run([sys.executable, "-c", code, writer._shm.name[2:]], cwd=ROOT, check=True, timeout=30)
        reader_of(writer).close()


def test_doorbell_port_and_source_list():
    replica_id, a, b = (uuid.uuid4().hex for _ in range(3))
    writer = RingWriter(replica_id, 54321, 1024)
    reader = RingReader(replica_id)
    try:
        assert reader.doorbell_port == 54321
        assert not reader.lists(a)
        assert writer.add_source(a) and writer.add_source(b) and writer.add_source(a)
        assert reader.lists(a) and reader.lists(b) and not reader.lists(a[:16] + b[16:])
        writer.remove_source(a)
        writer.remove_source(uuid.uuid4().hex)  # unknown: no effect
        assert not reader.lists(a) and reader.lists(b)
        assert writer.write(bytes(400)) and reader.lists(b)  # records never touch the header
    finally:
        reader.close()
        writer.close()


def test_the_source_list_fills_up_and_reuses_free_slots():
    with ring_pair(1024) as (writer, (reader,)):
        ids = [uuid.uuid4().hex for _ in range(MAX_SOURCES)]
        assert all(writer.add_source(i) for i in ids)
        assert ring._FIRST_SOURCE + 2 * MAX_SOURCES <= HEADER_BYTES // 8
        extra = uuid.uuid4().hex
        assert not writer.add_source(extra) and not reader.lists(extra)
        assert all(reader.lists(i) for i in ids)
        writer.remove_source(ids[7])
        assert writer.add_source(extra)
        assert reader.lists(extra) and not reader.lists(ids[7]) and reader.lists(ids[-1])
