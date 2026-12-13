"""Live replication tests (plan phase 3): push, sync, join, conflicts, counters, sets, leave.

The last section covers Variation 1's digest sync mode (V1 plan §9): quiet rounds end at the
fingerprint, mismatches still repair, leave() loses nothing, and full mode logs no digest activity.
"""
import json
import random
import threading
import time

import grpc
import pytest

from helpers import FAST, make_nodes, start_node, wait_until
from mini2 import Node, replica_pb2, replica_pb2_grpc
from mini2.store import encode_value

SYNC = FAST["sync_interval"]


def all_alive(nodes: list[Node]) -> bool:
    """Return True if every node sees every other node alive."""
    for n in nodes:
        view = {m["replica_id"]: m["status"] for m in n.status()["members"]}
        if any(view.get(p.replica_id) != "alive" for p in nodes if p is not n):
            return False
    return True


def wait_all_alive(nodes: list[Node]) -> None:
    wait_until(lambda: all_alive(nodes), timeout=2.0, message="all nodes see each other alive")


def converged(nodes: list[Node]) -> bool:
    """Return True if every node reports the same state hash."""
    return len({n.status()["state_hash"] for n in nodes}) == 1


def log_records(log_dir, node: Node) -> list[dict]:
    """Parse node's op log."""
    path = log_dir / f"{node.replica_id}.jsonl"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_put_reaches_all_peers_within_one_second():
    with make_nodes(3) as (a, b, c):
        wait_all_alive([a, b, c])
        a.put("greeting", {"text": "hello"})
        assert a.get("greeting") == {"text": "hello"}  # read-your-writes, immediately
        wait_until(lambda: b.get("greeting") == c.get("greeting") == {"text": "hello"}, timeout=1.0,
                   message="B and C see A's put")


def test_lost_pushes_are_repaired_by_sync(tmp_path):
    a = start_node(drop_push_prob=1.0, log_dir=tmp_path)
    b = start_node(seeds=[a.address])
    c = start_node(seeds=[a.address])
    try:
        wait_all_alive([a, b, c])
        a.put("k", "via-sync")
        wait_until(lambda: b.get("k") == c.get("k") == "via-sync", timeout=5 * SYNC,
                   message="B and C get A's put by sync within 5 sync intervals")
        pushes = [r for r in log_records(tmp_path, a) if r["ev"] == "push_send"]
        assert pushes and all(r["dropped"] and not r["ok"] for r in pushes)
    finally:
        for n in (a, b, c):
            n.stop()


def test_put_does_not_wait_for_an_unreachable_peer():
    with make_nodes(3) as (a, b, c):
        wait_all_alive([a, b, c])
        c.stop()
        assert any(m["status"] == "alive" for m in a.status()["members"] if m["replica_id"] == c.replica_id)
        durations = []
        for i in range(20):
            started = time.perf_counter()
            a.put(f"k{i}", i)
            durations.append(time.perf_counter() - started)
        assert max(durations) < 0.050, f"slowest put took {max(durations) * 1000:.1f} ms"
        wait_until(lambda: b.get("k19") == 19, timeout=2.0, message="B still receives A's writes")


def test_concurrent_writes_converge_to_highest_version(tmp_path):
    with make_nodes(3, log_dir=tmp_path) as (a, b, c):
        wait_all_alive([a, b, c])
        barrier = threading.Barrier(2)

        def write(node: Node, value: str) -> None:
            barrier.wait()
            node.put("contested", value)

        threads = [threading.Thread(target=write, args=(a, "from-a")),
                   threading.Thread(target=write, args=(b, "from-b"))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        versions = {}
        for node, value in ((a, "from-a"), (b, "from-b")):
            put = next(r for r in log_records(tmp_path, node) if r["ev"] == "put" and r["key"] == "contested")
            versions[(put["ts"], put["writer"])] = value
        winner = versions[max(versions)]
        wait_until(lambda: a.get("contested") == b.get("contested") == c.get("contested") == winner,
                   timeout=2.0, message=f"all nodes converge to the higher version ({winner})")
        wait_until(lambda: converged([a, b, c]), timeout=2.0, message="state hashes equal")


def test_delete_propagates_and_tombstone_beats_older_put():
    with make_nodes(3) as (a, b, c):
        wait_all_alive([a, b, c])
        a.put("k", "v")
        wait_until(lambda: c.get("k") == "v", timeout=1.0, message="put reaches C")
        b.delete("k")
        wait_until(lambda: all(n.get("k", "MISSING") == "MISSING" for n in (a, b, c)), timeout=1.0,
                   message="delete reaches every node")
        assert c.status()["tombstone_count"] == 1

        # An older put arrives late (e.g. a delayed push): the tombstone's higher version must win.
        stale = replica_pb2.Entry(key="k", value=encode_value("stale"), ts=1, replica="0" * 32)
        with grpc.insecure_channel(c.address) as channel:
            replica_pb2_grpc.ReplicaStub(channel).Push(replica_pb2.EntryBatch(entries=[stale]), timeout=2.0)
        assert c.get("k", "MISSING") == "MISSING"
        wait_until(lambda: converged([a, b, c]), timeout=2.0, message="state hashes equal")


def test_counter_increments_from_all_nodes_sum_everywhere():
    with make_nodes(3) as nodes:
        wait_all_alive(nodes)
        threads = [threading.Thread(target=lambda n=n: [n.incr("hits") for _ in range(100)]) for n in nodes]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        wait_until(lambda: [n.counter("hits") for n in nodes] == [300, 300, 300], timeout=2.0,
                   message="every node reads 300")


def test_sets_converge_across_nodes():
    with make_nodes(3) as (a, b, c):
        wait_all_alive([a, b, c])
        a.set_add("team", "ana")
        b.set_add("team", "bo")
        c.set_add("team", "cy")
        c.set_add("team", "path/with/slashes")
        wait_until(lambda: a.set_members("team") == {"ana", "bo", "cy", "path/with/slashes"}, timeout=1.0,
                   message="A sees every add")
        a.set_remove("team", "bo")
        expected = {"ana", "cy", "path/with/slashes"}
        wait_until(lambda: all(n.set_members("team") == expected for n in (a, b, c)), timeout=1.0,
                   message="every node sees the same members after a remove")


def test_late_joiner_matches_seed_right_after_start():
    with make_nodes(3) as (a, b, c):
        wait_all_alive([a, b, c])
        for i in range(200):
            a.put(f"k/{i}", i)
        a.delete("k/0")
        d = start_node(seeds=[a.address])
        try:
            assert d.status()["state_hash"] == a.status()["state_hash"]
            assert all(d.get(f"k/{i}") == i for i in range(1, 200))
            assert d.get("k/0", "MISSING") == "MISSING"
        finally:
            d.stop()


def test_join_and_push_larger_than_grpc_default_limit():
    # 80 values of ~60 KB is ~4.8 MB: above gRPC's 4 MB default (plan §9, deviation D4).
    with make_nodes(2) as (a, b):
        wait_all_alive([a, b])
        big = "x" * 60_000
        for i in range(80):
            a.put(f"big/{i}", f"{i}:{big}")
        wait_until(lambda: b.status()["state_hash"] == a.status()["state_hash"], timeout=5.0,
                   message="B receives ~4.8 MB of pushes")
        d = start_node(seeds=[a.address])
        try:
            assert d.status()["state_hash"] == a.status()["state_hash"]
            assert d.get("big/79") == f"79:{big}"
        finally:
            d.stop()


def test_leave_under_writes_loses_nothing(tmp_path):
    with make_nodes(3, log_dir=tmp_path) as (a, b, c):
        wait_all_alive([a, b, c])
        for i in range(200):
            a.put(f"w/{i}", i)
        a.leave()

        wait_until(lambda: all(n.get(f"w/{i}") == i for n in (b, c) for i in range(200)), timeout=1.0,
                   message="all 200 keys on B and C")

        def sees_left(n: Node) -> bool:
            return any(m["replica_id"] == a.replica_id and m["status"] == "left"
                       for m in n.status()["members"])

        wait_until(lambda: sees_left(b) and sees_left(c), timeout=1.0, message="A is left on B and C")
        for write in (lambda: a.put("late", 1), lambda: a.delete("w/0"), lambda: a.incr("c"),
                      lambda: a.set_add("s", "x"), lambda: a.set_remove("s", "x")):
            with pytest.raises(RuntimeError):
                write()
        events = [r for r in log_records(tmp_path, a) if r["ev"] in ("leave", "stop")]
        stages = [(r["ev"], r.get("stage")) for r in events]
        assert stages == [("leave", "start"), ("leave", "done"), ("stop", None)]


def test_mixed_random_workload_converges():
    with make_nodes(3) as nodes:
        wait_all_alive(nodes)
        stop_at = time.monotonic() + 2.0

        def workload(node: Node, seed: int) -> None:
            rng = random.Random(seed)
            while time.monotonic() < stop_at:
                op = rng.random()
                key = f"m/{rng.randrange(30)}"
                if op < 0.6:
                    node.put(key, rng.randrange(1000))
                elif op < 0.75:
                    node.delete(key)
                elif op < 0.9:
                    node.incr("ops", rng.choice([1, -1, 5]))
                else:
                    (node.set_add if rng.random() < 0.6 else node.set_remove)("tags", f"t{rng.randrange(5)}")

        threads = [threading.Thread(target=workload, args=(n, i)) for i, n in enumerate(nodes)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        wait_until(lambda: converged(nodes), timeout=5.0, message="all state hashes equal after writes stop")
        assert len({n.counter("ops") for n in nodes}) == 1


def test_op_log_records_versions_and_sources(tmp_path):
    with make_nodes(3, log_dir=tmp_path) as (a, b, c):
        wait_all_alive([a, b, c])
        a.put("k", "v")
        a.get("k")
        a.get("missing")
        a.delete("k")
        wait_until(lambda: b.get("k", "MISSING") == "MISSING", timeout=1.0, message="delete reaches B")
        wait_until(lambda: any(r["ev"] == "sync" for r in log_records(tmp_path, b)), timeout=1.0,
                   message="B logs a sync round")
    recs_a = log_records(tmp_path, a)
    put = next(r for r in recs_a if r["ev"] == "put")
    assert put["key"] == "k" and put["ts"] >= 1 and put["writer"] == a.replica_id and put["bytes"] == 3
    gets = [r for r in recs_a if r["ev"] == "get"]
    assert (gets[0]["ts"], gets[0]["writer"]) == (put["ts"], a.replica_id)
    assert (gets[1]["key"], gets[1]["ts"], gets[1]["writer"]) == ("missing", None, None)
    delete = next(r for r in recs_a if r["ev"] == "delete")
    assert delete["ts"] > put["ts"] and delete["writer"] == a.replica_id
    assert any(r["ev"] == "push_send" and r["ok"] for r in recs_a)

    applies = [r for r in log_records(tmp_path, b) if r["ev"] == "apply" and r["key"] == "k"]
    assert applies and all(r["source"] in ("push", "sync", "join") for r in applies)
    last = applies[-1]
    assert (last["ts"], last["writer"], last["deleted"]) == (delete["ts"], a.replica_id, True)
    sync = next(r for r in log_records(tmp_path, b) if r["ev"] == "sync")
    assert {"peer", "sent", "received", "applied", "ok", "ms"} <= sync.keys()


# --- Variation 1: digest-first sync (V1 plan §6, §7) --------------------------------------------

DIGEST = {"sync_mode": "digest"}


def records(log_dir, nodes: list[Node], ev: str) -> list[dict]:
    """Return every op-log record of type ev from the given nodes' logs."""
    return [r for n in nodes for r in log_records(log_dir, n) if r["ev"] == ev]


def test_unknown_sync_mode_raises():
    with pytest.raises(ValueError):
        Node(sync_mode="bogus")


def test_digest_mode_quiet_rounds_end_at_the_fingerprint(tmp_path):
    with make_nodes(3, log_dir=tmp_path, **DIGEST) as nodes:
        wait_all_alive(nodes)
        for i in range(20):
            nodes[i % 3].put(f"q/{i}", i)
        wait_until(lambda: converged(nodes), timeout=2.0, message="state hashes equal")
        quiet_from = {n.replica_id: len(log_records(tmp_path, n)) for n in nodes}

        def quiet_matches(n: Node) -> list[dict]:
            return [r for r in log_records(tmp_path, n)[quiet_from[n.replica_id]:]
                    if r["ev"] == "sync" and r["digest_match"] is True]

        wait_until(lambda: all(quiet_matches(n) for n in nodes), timeout=10 * SYNC,
                   message="every node logs a sync round that ended at the fingerprint")
        for n in nodes:
            for r in quiet_matches(n):
                assert r["ok"] and r["sent"] == r["received"] == r["applied"] == 0
                assert r["sent_bytes"] == r["received_bytes"] == 0
                # 32-byte hash + 32-char replica id + a 2-byte reply: about 70 bytes in all.
                assert 60 < r["digest_bytes"] < 100
                assert r["hash_ms"] >= 0
        assert {r["sync_mode"] for r in records(tmp_path, nodes, "start")} == {"digest"}
        served = records(tmp_path, nodes, "digest_served")
        assert any(r["match"] for r in served)
        assert {r["peer"] for r in served} <= {n.replica_id for n in nodes}


def test_digest_mode_lost_pushes_are_repaired_by_a_mismatch_round(tmp_path):
    a = start_node(drop_push_prob=1.0, log_dir=tmp_path, **DIGEST)
    b = start_node(seeds=[a.address], log_dir=tmp_path, **DIGEST)
    c = start_node(seeds=[a.address], log_dir=tmp_path, **DIGEST)
    try:
        wait_all_alive([a, b, c])
        a.put("k", "via-sync")
        wait_until(lambda: b.get("k") == c.get("k") == "via-sync", timeout=5 * SYNC,
                   message="B and C get A's put by sync within 5 sync intervals")
        mismatches = [r for r in records(tmp_path, [a, b, c], "sync") if r["digest_match"] is False]
        assert mismatches and any(r["ok"] and r["sent"] > 0 and r["sent_bytes"] > 0 for r in mismatches)
        assert all(r["digest_bytes"] > 0 for r in mismatches)
    finally:
        for n in (a, b, c):
            n.stop()


def test_digest_mode_mixed_random_workload_converges():
    with make_nodes(3, **DIGEST) as nodes:
        wait_all_alive(nodes)
        stop_at = time.monotonic() + 2.0

        def workload(node: Node, seed: int) -> None:
            rng = random.Random(seed)
            while time.monotonic() < stop_at:
                op = rng.random()
                key = f"m/{rng.randrange(30)}"
                if op < 0.6:
                    node.put(key, rng.randrange(1000))
                elif op < 0.75:
                    node.delete(key)
                elif op < 0.9:
                    node.incr("ops", rng.choice([1, -1, 5]))
                else:
                    (node.set_add if rng.random() < 0.6 else node.set_remove)("tags", f"t{rng.randrange(5)}")

        threads = [threading.Thread(target=workload, args=(n, i)) for i, n in enumerate(nodes)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        wait_until(lambda: converged(nodes), timeout=5.0, message="all state hashes equal after writes stop")
        assert len({n.counter("ops") for n in nodes}) == 1


def test_digest_mode_leave_under_writes_loses_nothing(tmp_path):
    with make_nodes(3, log_dir=tmp_path, **DIGEST) as (a, b, c):
        wait_all_alive([a, b, c])
        for i in range(200):
            a.put(f"w/{i}", i)
        a.leave()
        wait_until(lambda: all(n.get(f"w/{i}") == i for n in (b, c) for i in range(200)), timeout=1.0,
                   message="all 200 keys on B and C")
        # leave()'s final sync is fingerprint check 2 (V1 plan §6.3): it must have run in digest mode.
        recs = log_records(tmp_path, a)
        start, done = (i for i, r in enumerate(recs) if r["ev"] == "leave")
        final = [r for r in recs[start:done] if r["ev"] == "sync"]
        assert final and final[-1]["ok"] and final[-1]["digest_match"] is not None


def test_full_mode_logs_no_digest_activity(tmp_path):
    with make_nodes(3, log_dir=tmp_path) as nodes:
        wait_all_alive(nodes)
        nodes[0].put("k", 1)
        wait_until(lambda: len(records(tmp_path, nodes, "sync")) >= 3, timeout=10 * SYNC,
                   message="three sync rounds logged")
    syncs = records(tmp_path, nodes, "sync")
    assert all(r["digest_match"] is None and r["digest_bytes"] == 0 and r["hash_ms"] == 0 for r in syncs)
    assert records(tmp_path, nodes, "digest_served") == []
    assert {r["sync_mode"] for r in records(tmp_path, nodes, "start")} == {"full"}


@pytest.mark.parametrize("mode", ["full", "digest"])
def test_digest_rpc_is_answered_in_either_mode(mode):
    with make_nodes(1, sync_mode=mode) as (a,):
        a.put("k", 1)
        mine = bytes.fromhex(a.status()["state_hash"])
        with grpc.insecure_channel(a.address) as channel:
            stub = replica_pb2_grpc.ReplicaStub(channel)
            same = stub.Digest(replica_pb2.DigestRequest(digest=mine, replica="t" * 32), timeout=2.0)
            other = stub.Digest(replica_pb2.DigestRequest(digest=b"\0" * 32, replica="t" * 32), timeout=2.0)
        assert same.match is True and other.match is False
