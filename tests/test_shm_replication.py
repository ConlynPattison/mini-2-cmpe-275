"""Live tests of the shared-memory transport (shared-memory plan §8, S2).

Several tests set a very long sync interval. Sync repairs any lost push within a fraction of a second at
the fast test timings, so it would otherwise hide a push that the ring lost.
"""
import inspect
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

import helpers
import test_replication
from helpers import free_port, make_nodes, start_node, wait_until
from mini2 import Node, node as node_module
from mini2.ring import RingReader
from test_replication import converged, log_records, wait_all_alive

ROOT = Path(__file__).resolve().parent.parent
NO_SYNC = 60.0  # seconds; longer than any test


def attached(nodes: list[Node]) -> bool:
    """Return True if every node reads, and is read by, every other one."""
    return all(p.replica_id in n._readers and n._readers[p.replica_id].lists(n.replica_id)
               for n in nodes for p in nodes if p is not n)


def wait_attached(nodes: list[Node]) -> None:
    wait_all_alive(nodes)
    wait_until(lambda: attached(nodes), timeout=3.0, message="every ring to be read by every other node")


def events(log_dir: Path, node: Node, ev: str) -> list[dict]:
    """Return one kind of event from node's op log."""
    return [r for r in log_records(log_dir, node) if r["ev"] == ev]


def ring_states(log_dir: Path, node: Node) -> list[str]:
    return [r["state"] for r in events(log_dir, node, "ring")]


def has_ring(replica_id: str) -> bool:
    """Return True if a ring with this owner can still be opened."""
    try:
        RingReader(replica_id).close()
        return True
    except FileNotFoundError:
        return False


# --- the baseline's guarantees, over shared memory ---------------------------------------------------

@pytest.mark.parametrize("name", [n for n in vars(test_replication) if n.startswith("test_")])
def test_baseline_replication_tests_pass_over_shm(name, tmp_path, monkeypatch):
    monkeypatch.setitem(helpers.FAST, "transport", "shm")  # the defaults of every node a helper starts
    test = getattr(test_replication, name)
    test(**({"tmp_path": tmp_path} if "tmp_path" in inspect.signature(test).parameters else {}))


# --- which transport is used ------------------------------------------------------------------------

def test_grpc_transport_adds_nothing():
    with make_nodes(2) as (a, b):
        wait_all_alive([a, b])
        assert (a._ring, a._bell, a._ringer, a._readers) == (None, None, None, {})
        assert [t.name.split("-")[0] for t in a._threads] == ["sender", "sync", "heartbeat"]
        assert not has_ring(a.replica_id)


def test_each_peer_gets_the_transport_it_can_use(tmp_path):
    with make_nodes(2, transport="shm", log_dir=tmp_path) as (a, b):
        seeds = [a.address]
        plain = start_node(seeds=seeds, log_dir=tmp_path)
        port = free_port()  # reachable, but the IP in its address differs: as if on another laptop
        remote = start_node(seeds=seeds, log_dir=tmp_path, transport="shm", port=port,
                            advertise=f"localhost:{port}")
        try:
            wait_all_alive([a, b, plain, remote])
            wait_attached([a, b])
            a.put("k", 1)
            wait_until(lambda: all(n.get("k") == 1 for n in (b, plain, remote)), timeout=2.0,
                       message="everyone gets the write")
            wait_until(lambda: len(events(tmp_path, a, "push_send")) == 3, timeout=2.0,
                       message="three pushes")
            sent = {r["peer"]: r["via"] for r in events(tmp_path, a, "push_send")}
            assert sent == {b.replica_id: "shm", plain.replica_id: "grpc", remote.replica_id: "grpc"}
            for node, via in ((b, "shm"), (plain, "grpc"), (remote, "grpc")):
                (applied,) = [r for r in events(tmp_path, node, "apply") if r["key"] == "k"]
                assert (applied["source"], applied["via"]) == ("push", via)
            plain.put("back", 2)  # and a gRPC peer's writes reach shared-memory peers
            wait_until(lambda: a.get("back") == b.get("back") == 2, timeout=2.0, message="the reply")
        finally:
            plain.stop()
            remote.stop()
        assert [events(tmp_path, n, "start")[0]["transport"] for n in (a, plain)] == ["shm", "grpc"]


def test_transport_is_validated(monkeypatch):
    with pytest.raises(ValueError, match="transport"):
        Node(transport="udp")
    monkeypatch.setattr(node_module.platform, "machine", lambda: "arm64")
    with pytest.raises(RuntimeError, match="x86-64"):
        start_node(transport="shm")


# --- doorbell ---------------------------------------------------------------------------------------

def delivery_ms(log_dir: Path, writer: Node, reader: Node) -> list[float]:
    """Return the write-to-apply time of every write of writer that reader applied."""
    written = {r["ts"]: r["t_mono"] for r in events(log_dir, writer, "put")}
    return [(r["t_mono"] - written[r["ts"]]) * 1000 for r in events(log_dir, reader, "apply")
            if r["writer"] == writer.replica_id and r.get("via") == "shm"]


def write_one_by_one(a: Node, b: Node, count: int) -> None:
    """Write count values, each only after the previous one arrived, so that b is idle every time."""
    for i in range(count):
        a.put("k", i)
        wait_until(lambda: b.get("k") == i, timeout=2.0, message=f"write {i}")


def test_a_doorbell_wakes_an_idle_peer(tmp_path):
    with make_nodes(2, transport="shm", log_dir=tmp_path, sync_interval=NO_SYNC) as (a, b):
        wait_attached([a, b])
        write_one_by_one(a, b, 20)
        delays = delivery_ms(tmp_path, a, b)
        assert len(delays) == 20 and statistics.median(delays) < 10, delays


def test_writes_arrive_without_any_doorbell(tmp_path, monkeypatch):
    with make_nodes(2, transport="shm", log_dir=tmp_path, sync_interval=NO_SYNC) as (a, b):
        wait_attached([a, b])
        monkeypatch.setattr(a, "_ring_doorbells", lambda ports: None)
        write_one_by_one(a, b, 10)
        delays = delivery_ms(tmp_path, a, b)
        assert len(delays) == 10 and max(delays) < 500, delays
        assert statistics.median(delays) > 2, delays  # or the test above proves nothing about doorbells


# --- nothing is lost --------------------------------------------------------------------------------

def test_no_write_is_lost_while_peers_join_and_attach(tmp_path):
    # With sync off, any write that falls between the gRPC and the ring path stays missing.
    stop, count = threading.Event(), 0
    nodes = [start_node(transport="shm", log_dir=tmp_path, sync_interval=NO_SYNC)]

    def write() -> None:
        nonlocal count
        while not stop.wait(0.001):
            nodes[0].put(f"k/{count}", count)
            count += 1

    writer = threading.Thread(target=write)
    writer.start()
    try:
        for _ in range(3):
            nodes.append(start_node(seeds=[nodes[0].address], transport="shm", log_dir=tmp_path,
                                    sync_interval=NO_SYNC))
            wait_until(lambda: attached([nodes[0], nodes[-1]]), timeout=3.0, message="the newcomer to attach")
        stop.set()
        writer.join()
        wait_until(lambda: converged(nodes), timeout=5.0, message="every node to have every write")
        assert count > 100 and nodes[0].status()["entry_count"] == count
        via = {r["via"] for n in nodes[1:] for r in events(tmp_path, n, "apply") if r["source"] == "push"}
        assert via == {"grpc", "shm"}  # the switch really happened while writes were flowing
    finally:
        stop.set()
        writer.join()
        for node in nodes:
            node.stop()


def test_a_ring_is_opened_before_it_is_announced(tmp_path, monkeypatch):
    # The other way round, writes between the two steps would reach neither the ring reader nor gRPC.
    opened, order = set(), []
    open_reader, announce = node_module.RingReader, node_module.RingWriter.add_source

    def reader(replica_id: str) -> RingReader:
        ring = open_reader(replica_id)
        opened.add(replica_id)
        return ring

    def add_source(ring, replica_id: str) -> bool:
        order.append(replica_id in opened)
        return announce(ring, replica_id)

    monkeypatch.setattr(node_module, "RingReader", reader)
    monkeypatch.setattr(node_module.RingWriter, "add_source", add_source)
    a = start_node(transport="shm")  # one reader of A at a time, so `opened` is unambiguous
    b = start_node(transport="shm", seeds=[a.address])
    try:
        wait_attached([a, b])
        assert order == [True, True]
    finally:
        a.stop()
        b.stop()


def test_an_overrun_reader_syncs_with_the_writer(tmp_path, monkeypatch):
    monkeypatch.setattr(node_module, "RING_CAPACITY", 64 * 1024)
    with make_nodes(2, transport="shm", log_dir=tmp_path, sync_interval=NO_SYNC) as (a, b):
        wait_attached([a, b])
        resume, read = threading.Event(), b._read_ring
        monkeypatch.setattr(b, "_read_ring", lambda peer: resume.wait(10) and read(peer))
        for i in range(40):  # 160 KB in all, one batch each: merged, they would be too large for this ring
            a.put(f"k/{i}", "x" * 4000)
            wait_until(lambda: a._outbox.unfinished_tasks == 0, timeout=5.0, message="A to push it")
        resume.set()
        wait_until(lambda: converged([a, b]), timeout=5.0, message="B to catch up")
        overruns = [r for r in events(tmp_path, b, "ring") if r["state"] == "overrun"]
        assert overruns and overruns[0]["peer"] == a.replica_id and overruns[0]["lost_bytes"] > 64 * 1024
        wait_until(lambda: events(tmp_path, b, "sync"), timeout=2.0, message="the sync to be logged")
        assert {(r["reason"], r["peer"]) for r in events(tmp_path, b, "sync")} == {("overrun", a.replica_id)}


def test_requested_syncs_do_not_hold_up_periodic_ones(tmp_path, monkeypatch):
    with make_nodes(2, transport="shm", log_dir=tmp_path) as (a, b):
        wait_attached([a, b])
        sync, again = b._sync_with, threading.Event()
        again.set()

        def sync_and_ask_again(peer, reason="periodic") -> bool:
            if again.is_set():
                b._request_sync(a.replica_id)  # so there is always another request waiting
            return sync(peer, reason)

        def periodic() -> int:
            return len([r for r in events(tmp_path, b, "sync") if r["reason"] == "periodic"])

        monkeypatch.setattr(b, "_sync_with", sync_and_ask_again)
        b._request_sync(a.replica_id)
        wait_until(lambda: any(r["reason"] == "overrun" for r in events(tmp_path, b, "sync")), timeout=2.0,
                   message="the requested syncs to start")
        seen = periodic()
        wait_until(lambda: periodic() >= seen + 3, timeout=3.0, message="periodic syncs to go on")
        again.clear()


def test_an_oversize_batch_goes_over_grpc(tmp_path, monkeypatch):
    monkeypatch.setattr(node_module, "RING_CAPACITY", 64 * 1024)
    with make_nodes(2, transport="shm", log_dir=tmp_path, sync_interval=NO_SYNC) as (a, b):
        wait_attached([a, b])
        a.put("big", "x" * 60_000)
        wait_until(lambda: b.get("big") is not None, timeout=2.0, message="the large value")
        a.put("small", 1)
        wait_until(lambda: b.get("small") == 1, timeout=2.0, message="the small value")
        assert {r["key"]: r["via"] for r in events(tmp_path, b, "apply")} == {"big": "grpc", "small": "shm"}
        assert "oversize" in ring_states(tmp_path, a)


def test_an_unreadable_ring_falls_back_to_grpc(tmp_path):
    with make_nodes(2, transport="shm", log_dir=tmp_path, sync_interval=NO_SYNC) as (a, b):
        wait_attached([a, b])
        a._ring.write(b"\xff\xff\xff not a batch")
        wait_until(lambda: "failed" in ring_states(tmp_path, b), timeout=2.0,
                   message="B to give up on the ring")
        a.put("after", 1)
        wait_until(lambda: b.get("after") == 1, timeout=2.0, message="the write to arrive anyway")
        b.put("other way", 2)  # B's own ring is fine
        wait_until(lambda: a.get("other way") == 2, timeout=2.0, message="B's write")
        assert [r["via"] for r in events(tmp_path, b, "apply") if r["key"] == "after"] == ["grpc"]
        assert all(thread.is_alive() for thread in b._threads)


# --- leaving, crashing, cleaning up -----------------------------------------------------------------

def test_a_leaving_peers_last_writes_arrive_through_its_ring(tmp_path):
    with make_nodes(3, transport="shm", log_dir=tmp_path, sync_interval=NO_SYNC) as (a, b, c):
        wait_attached([a, b, c])
        for i in range(300):
            a.put(f"w/{i}", i)
        a.leave()
        wait_until(lambda: converged([b, c]) and b.status()["entry_count"] == 300, timeout=3.0,
                   message="B and C to have all 300 writes")
        wait_until(lambda: all(a.replica_id not in n._readers for n in (b, c)), timeout=3.0,
                   message="B and C to close A's ring")
        assert "detached" in ring_states(tmp_path, b)
        assert not has_ring(a.replica_id)
        b.put("still", "works")
        wait_until(lambda: c.get("still") == "works", timeout=2.0, message="B and C to go on")


def test_what_a_departed_peer_left_in_its_ring_is_still_read(tmp_path, monkeypatch):
    with make_nodes(2, transport="shm", log_dir=tmp_path, sync_interval=NO_SYNC) as (a, b):
        wait_attached([a, b])
        update, read, departing = b._update_rings, b._read_ring, threading.Event()

        def update_rings() -> None:
            departing.set()
            update()
            departing.clear()

        # B's normal passes read nothing, and A skips its final sync: only the last look at the ring of a
        # peer that has left can deliver these writes.
        monkeypatch.setattr(b, "_read_ring", lambda peer: departing.is_set() and read(peer))
        monkeypatch.setattr(b, "_update_rings", update_rings)
        monkeypatch.setattr(a, "_sync_with", lambda peer, reason: False)
        for i in range(10):
            a.put(f"w/{i}", i)
        a.leave()
        wait_until(lambda: b.status()["entry_count"] == 10, timeout=3.0, message="B to read A's last writes")


def test_a_killed_process_loses_nothing_it_put_in_the_ring(tmp_path):
    with make_nodes(1, transport="shm", log_dir=tmp_path, sync_interval=NO_SYNC) as (survivor,):
        cmd = [sys.executable, str(ROOT / "peer.py"), "--port", "0", "--host", "127.0.0.1",
               "--transport", "shm", "--seeds", survivor.address, "--log-dir", str(tmp_path),
               "--sync-interval", "60",
               "--heartbeat-interval", "0.1", "--fail-timeout", "0.6", "--workload", "random",
               "--rate", "300", "--keys", "100000", "--duration", "60"]
        # stderr is dropped: on macOS Python warns there when it cleans up after a killed owner.
        victim = subprocess.Popen(cmd, cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.DEVNULL, text=True, encoding="utf-8")
        try:
            victim_id = victim.stdout.readline().split()[1]
            from_victim = lambda: [r for r in events(tmp_path, survivor, "apply")  # noqa: E731
                                   if r["writer"] == victim_id and r.get("via") == "shm"]
            wait_until(lambda: len(from_victim()) > 100, timeout=20.0, message="writes through the ring")
        finally:
            victim.kill()
            victim.wait(timeout=10)
            victim.stdin.close()
            victim.stdout.close()
        wait_until(lambda: any(m["status"] == "gone" for m in survivor.status()["members"]), timeout=5.0,
                   message="the survivor to notice the crash")
        text = (tmp_path / f"{victim_id}.jsonl").read_text(encoding="utf-8")
        sent = text.count('"ev":"push_send"')
        assert sent > 100 and len({r["ts"] for r in events(tmp_path, survivor, "apply")
                                   if r["writer"] == victim_id}) >= sent
        survivor.put("alone", 1)  # and the survivor's own writes do not wait for the dead peer
    wait_until(lambda: not has_ring(victim_id), timeout=10.0, message="the dead peer's ring to disappear")


def test_starting_and_stopping_leaves_nothing_behind():
    ids = []
    for _ in range(5):
        with make_nodes(3, transport="shm") as nodes:
            wait_attached(nodes)
            ids += [n.replica_id for n in nodes]
        assert not any(t.is_alive() for n in nodes for t in n._threads)
    assert not any(has_ring(i) for i in ids)


def test_stop_is_prompt_when_a_local_peer_has_just_died():
    with make_nodes(3, transport="shm") as (a, b, c):
        wait_attached([a, b, c])
        c.stop()
        started = time.monotonic()
        a.stop()
        assert time.monotonic() - started < 2.0
