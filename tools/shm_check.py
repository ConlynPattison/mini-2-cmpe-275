"""Check that this laptop supports what the shared-memory ring relies on (shared-memory plan §8, S0).

Run once on each OS before anything is built on the ring:

    python tools/shm_check.py

Prints one PASS or FAIL line per check and exits 0 only if all pass; takes about 15 seconds. If a check
fails, stop: the design has to change first. The ring protocol (plan §6.1) is written out here in its
simplest form, apart from the library, so this tests the platform and not `mini2/ring.py`.

The helper processes are this same file started with a role name as its first argument.
"""
import json
import platform
import secrets
import socket
import statistics
import subprocess
import sys
import time
from multiprocessing import shared_memory

MAGIC = 0x6D696E6932
HEADER_BYTES = 4096
PLANNED_CAPACITY = 64 * 1024 * 1024
DOORBELL_WAIT = 0.05
RESERVED, COMMITTED, SENT_AT = 2, 3, 6  # header words; 0 is the magic number, 1 the capacity


# --- the ring protocol, in miniature ----------------------------------------------------------------

def ring_name() -> str:
    """Return a fresh name of the planned length: `m2` plus 24 hex characters."""
    return "m2" + secrets.token_hex(12)


def open_ring(name: str, capacity: int, create: bool = False) -> tuple:
    """Open or create a ring; return (segment, header words, data bytes).

    Only the owner is tracked. Python's tracker deletes a segment when the process that registered it
    dies, which is right for the owner on macOS and wrong for a reader.
    """
    if create:
        shm = shared_memory.SharedMemory(name=name, create=True, size=HEADER_BYTES + capacity)
    else:
        shm = shared_memory.SharedMemory(name=name, track=False)
    # cast("Q") reads and writes each aligned word in one 8-byte access; struct does it byte by byte.
    return shm, shm.buf[:HEADER_BYTES].cast("Q"), shm.buf[HEADER_BYTES:HEADER_BYTES + capacity]


def close_ring(ring: tuple) -> None:
    """Release the views, then close; SharedMemory.close() fails while views are alive."""
    shm, words, data = ring
    words.release()
    data.release()
    shm.close()


def copy_in(data, position: int, payload: bytes) -> None:
    at = position % len(data)
    first = min(len(payload), len(data) - at)
    data[at:at + first] = payload[:first]
    data[:len(payload) - first] = payload[first:]


def copy_out(data, position: int, size: int) -> bytes:
    at = position % len(data)
    first = min(size, len(data) - at)
    return bytes(data[at:at + first]) + bytes(data[:size - first])


def record(number: int, size: int) -> bytes:
    """Return a record whose content is fixed by its number, so a reader can spot damaged bytes."""
    body = size.to_bytes(8, "little") + number.to_bytes(8, "little") + bytes([number % 256]) * size
    return body + bytes(-len(body) % 8)


def write(ring: tuple, position: int, payload: bytes) -> int:
    """Append one record and return the new end: reserve, copy, commit, in that order."""
    _, words, data = ring
    end = position + len(payload)
    words[RESERVED] = end
    copy_in(data, position, payload)
    words[COMMITTED] = end
    return end


# --- helper processes -------------------------------------------------------------------------------

def role_writer(name: str, capacity: int) -> None:
    """Own a ring and obey stdin: `flood <seconds>`, `partial` (then get killed) or `quit`."""
    ring = open_ring(name, capacity, create=True)
    words = ring[1]
    words[1] = capacity
    words[0] = MAGIC
    position = write(ring, 0, record(0, 100))
    print("ready", flush=True)
    for line in sys.stdin:
        command = line.split()
        if command[0] == "flood":
            number, sizes = 1, (8, 100, 1000, 9000, 65536)
            end = time.perf_counter() + float(command[1])
            while time.perf_counter() < end:
                position = write(ring, position, record(number, sizes[number * 7 % 5]))
                number += 1
            print(position, flush=True)
        elif command[0] == "partial":
            payload = record(1, 50_000)
            words[RESERVED] = position + len(payload)
            copy_in(ring[2], position, payload[:20_000])
            print("partial", flush=True)
        else:
            break
    close_ring(ring)
    ring[0].unlink()


def role_opener(name: str, capacity: int) -> None:
    """Open an existing ring like an unrelated peer would, check its first record, and exit."""
    ring = open_ring(name, capacity)
    expected = record(0, 100)
    print("ok" if ring[1][0] == MAGIC and copy_out(ring[2], 0, len(expected)) == expected else "damaged",
          flush=True)
    close_ring(ring)


def role_listener(name: str, capacity: int, count: int) -> None:
    """Wait on a doorbell and report how long after each write it noticed the new data."""
    ring = open_ring(name, capacity)
    words = ring[1]
    seen, delays = words[COMMITTED], []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as bell:
        bell.bind(("127.0.0.1", 0))
        bell.settimeout(DOORBELL_WAIT)
        print(bell.getsockname()[1], flush=True)
        give_up = time.monotonic() + 30
        while len(delays) < count and time.monotonic() < give_up:
            if words[COMMITTED] != seen:
                seen = words[COMMITTED]
                delays.append((time.monotonic_ns() - words[SENT_AT]) / 1e6)
                continue
            try:
                bell.recv(16)
            except TimeoutError:
                pass
    print(json.dumps(delays), flush=True)
    close_ring(ring)


def start(role: str, *args, quiet: bool = False) -> subprocess.Popen:
    """Start this file in a helper role. quiet hides stderr, for a process that is going to be killed."""
    return subprocess.Popen([sys.executable, __file__, role, *map(str, args)], stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL if quiet else None, text=True,
                            encoding="utf-8")


def send(proc: subprocess.Popen, command: str) -> None:
    proc.stdin.write(command + "\n")
    proc.stdin.flush()


# --- checks: each returns (passed, detail) ----------------------------------------------------------

def check_processor() -> tuple[bool, str]:
    """The lock-free protocol needs x86-64, where stores become visible in program order."""
    return platform.machine().lower() in ("amd64", "x86_64"), platform.machine()


def check_open_by_name() -> tuple[bool, str]:
    """Two unrelated processes open a full-size ring in turn; the first exiting must not delete it."""
    name = ring_name()
    writer = start("writer", name, PLANNED_CAPACITY)
    writer.stdout.readline()
    answers = []
    for _ in range(2):
        opener = start("opener", name, PLANNED_CAPACITY)
        answers.append(opener.communicate(timeout=30)[0].strip() or "failed to open")
    send(writer, "quit")
    writer.wait(timeout=30)
    return answers == ["ok", "ok"], f"{len(name)}-character name, 64 MiB: {', '.join(answers)}"


def stress(recheck: bool) -> tuple[int, int, int]:
    """Read slowly from a small ring while its writer floods it; return (good, overrun, damaged)."""
    name, capacity = ring_name(), 256 * 1024
    writer = start("writer", name, capacity)
    writer.stdout.readline()
    ring = open_ring(name, capacity)
    _, words, data = ring
    position = words[COMMITTED]
    good = overrun = damaged = 0
    newest = -1
    send(writer, "flood 4")
    idle_since = time.perf_counter()
    while time.perf_counter() - idle_since < 1.0:
        committed = words[COMMITTED]
        if committed == position:
            time.sleep(0)
            continue
        idle_since = time.perf_counter()
        size = int.from_bytes(copy_out(data, position, 8), "little")
        plausible = size <= 65536
        payload = copy_out(data, position, len(record(0, size))) if plausible else b""
        # The step under test: was the writer already overwriting what we just copied?
        if recheck and words[RESERVED] - position > capacity:
            overrun += 1
            position = words[COMMITTED]
            continue
        number = int.from_bytes(payload[8:16], "little")
        if not plausible or payload != record(number, size) or number <= newest:
            damaged += 1
            position = words[COMMITTED]
            continue
        newest, good, position = number, good + 1, position + len(payload)
        if good % 50 == 0:
            time.sleep(0.002)
    close_ring(ring)
    send(writer, "quit")
    writer.wait(timeout=30)
    return good, overrun, damaged


def check_protocol() -> tuple[bool, str]:
    """An overrun reader never accepts damaged data."""
    good, overrun, damaged = stress(recheck=True)
    return damaged == 0 and overrun > 0 and good > 0, f"{good} good, {overrun} overruns, {damaged} damaged"


def check_protocol_control() -> tuple[bool, str]:
    """Without the re-check, damage must show up; otherwise the check above proves nothing."""
    good, _, damaged = stress(recheck=False)
    return damaged > 0, f"{good} good, {damaged} damaged (damage expected here)"


def check_killed_writer() -> tuple[bool, str]:
    """After a kill, finished records stay readable, the unfinished one is invisible, the name goes away."""
    name, capacity = ring_name(), 256 * 1024
    writer = start("writer", name, capacity, quiet=True)
    writer.stdout.readline()
    ring = open_ring(name, capacity)
    send(writer, "partial")
    writer.stdout.readline()
    writer.kill()
    writer.wait(timeout=30)
    expected = record(0, 100)
    readable = copy_out(ring[2], 0, len(expected)) == expected
    hidden = ring[1][COMMITTED] == len(expected) < ring[1][RESERVED]
    close_ring(ring)
    gone, deadline = False, time.monotonic() + 10
    while not gone and time.monotonic() < deadline:
        try:
            close_ring(open_ring(name, capacity))
            time.sleep(0.05)
        except FileNotFoundError:
            gone = True
    return readable and hidden and gone, f"readable={readable}, unfinished hidden={hidden}, cleaned up={gone}"


def doorbell_delays(ring_bell: bool, count: int) -> list[float]:
    """Return how many ms after each write an idle process noticed it."""
    name, capacity = ring_name(), 64 * 1024
    ring = open_ring(name, capacity, create=True)
    listener = start("listener", name, capacity, count)
    port = int(listener.stdout.readline())
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
        for i in range(count):
            time.sleep(0.02 if ring_bell else 0.13)  # long enough for the listener to go back to waiting
            ring[1][SENT_AT] = time.monotonic_ns()
            ring[1][COMMITTED] = i + 1
            if ring_bell:
                sender.sendto(b"!", ("127.0.0.1", port))
    delays = json.loads(listener.communicate(timeout=60)[0])
    close_ring(ring)
    ring[0].unlink()
    return delays


def check_doorbell() -> tuple[bool, str]:
    """A doorbell wakes a waiting process far sooner than its own 50 ms check would."""
    delays = doorbell_delays(ring_bell=True, count=200)
    median, worst = statistics.median(delays), max(delays)
    return len(delays) == 200 and median < 5, f"median {median:.3f} ms, worst {worst:.1f} ms"


def check_lost_doorbell() -> tuple[bool, str]:
    """With no doorbell at all, the reader's own check still finds every write."""
    delays = doorbell_delays(ring_bell=False, count=20)
    return len(delays) == 20 and max(delays) < 250, f"{len(delays)} of 20 found, worst {max(delays):.0f} ms"


def check_closed_doorbell() -> tuple[bool, str]:
    """Ringing a peer that just died breaks neither sending to others nor our own doorbell."""
    with (socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as bell,
          socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender):
        bell.bind(("127.0.0.1", 0))
        bell.settimeout(1.0)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as dead:
            dead.bind(("127.0.0.1", 0))
            closed = dead.getsockname()
        heard = 0
        for _ in range(20):
            for address in (closed, bell.getsockname()):
                try:
                    sender.sendto(b"!", address)
                except OSError:
                    pass  # the library ignores send errors too
            try:
                heard += len(bell.recv(16))
            except OSError:
                pass
    return heard == 20, f"{heard} of 20 doorbells heard"


CHECKS = [("processor is x86-64", check_processor),
          ("open a ring by name", check_open_by_name),
          ("no damaged records under overrun", check_protocol),
          ("the damage test can fail", check_protocol_control),
          ("writer killed mid-record", check_killed_writer),
          ("doorbell wakes a reader", check_doorbell),
          ("lost doorbell", check_lost_doorbell),
          ("ringing a dead peer", check_closed_doorbell)]


def main() -> int:
    """Run every check and return 0 if all passed, 1 otherwise."""
    print(f"{platform.platform()}, Python {platform.python_version()}")
    failures = 0
    for title, check in CHECKS:
        try:
            passed, detail = check()
        except Exception as exc:  # report it as a failed check and still run the others
            passed, detail = False, f"{type(exc).__name__}: {exc}"
        failures += not passed
        print(f"{'PASS' if passed else 'FAIL'}  {title}: {detail}", flush=True)
    print("ALL PASS" if not failures else f"{failures} FAILED: do not build on this platform yet")
    return 1 if failures else 0


if __name__ == "__main__":
    if len(sys.argv) > 1:
        roles = {"writer": role_writer, "opener": role_opener, "listener": role_listener}
        roles[sys.argv[1]](sys.argv[2], *map(int, sys.argv[3:]))
    else:
        sys.exit(main())
