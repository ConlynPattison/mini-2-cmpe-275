"""Live membership tests (plan phase 2): real nodes on localhost joining, gossiping and failing."""
import json
import time

import grpc
import pytest

from helpers import FAST, free_port, make_nodes, start_node, wait_until
from mini2 import Node, replica_pb2, replica_pb2_grpc


def sees(observer: Node, peers: list[Node], status: str) -> bool:
    """Return True if observer reports every peer in peers with the given status."""
    view = {m["replica_id"]: m["status"] for m in observer.status()["members"]}
    return all(view.get(p.replica_id) == status for p in peers)


def log_lines(log_dir, node: Node) -> list[dict]:
    """Parse every line of node's op log."""
    path = log_dir / f"{node.replica_id}.jsonl"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_nodes_discover_each_other_through_one_seed(tmp_path):
    with make_nodes(3, log_dir=tmp_path) as (a, b, c):
        # B and C only ever contacted A; B must learn of C (and C of B) through gossip.
        wait_until(lambda: all(sees(n, [p for p in (a, b, c) if p is not n], "alive") for n in (a, b, c)),
                   timeout=2.0, message="every node sees the other two alive")


def test_status_rpc_reports_identity_and_members():
    with make_nodes(3) as (a, b, c):
        wait_until(lambda: sees(a, [b, c], "alive"), timeout=2.0, message="A sees B and C alive")
        with grpc.insecure_channel(a.address) as channel:
            before = time.time()
            reply = replica_pb2_grpc.ReplicaStub(channel).Status(replica_pb2.StatusRequest(), timeout=2.0)
        assert reply.replica_id == a.replica_id
        assert reply.address == a.address
        statuses = {m.replica_id: m.status for m in reply.members}
        assert statuses == {a.replica_id: "self", b.replica_id: "alive", c.replica_id: "alive"}
        addresses = {m.replica_id: m.address for m in reply.members}
        assert addresses == {n.replica_id: n.address for n in (a, b, c)}
        assert reply.entry_count == reply.tombstone_count == reply.clock == 0
        assert reply.state_hash == a.status()["state_hash"]
        assert abs(reply.wall_time - before) < 5.0


def test_stopped_node_is_marked_gone(tmp_path):
    with make_nodes(3, log_dir=tmp_path) as (a, b, c):
        wait_until(lambda: sees(a, [b, c], "alive") and sees(b, [a, c], "alive"),
                   timeout=2.0, message="A and B see the others alive")
        started = time.monotonic()
        c.stop()
        limit = FAST["fail_timeout"] + 3 * FAST["heartbeat_interval"]
        wait_until(lambda: sees(a, [c], "gone") and sees(b, [c], "gone"),
                   timeout=max(0.0, limit - (time.monotonic() - started)),
                   message="A and B mark C gone within fail_timeout + 3 heartbeats")
        assert sees(a, [b], "alive") and sees(b, [a], "alive")

        def logged_gone(observer: Node) -> bool:
            return any(r["ev"] == "member" and r["peer"] == c.replica_id and r["status"] == "gone"
                       for r in log_lines(tmp_path, observer))

        # The member line is written on the observer's next heartbeat tick after the change.
        wait_until(lambda: logged_gone(a) and logged_gone(b), timeout=1.0,
                   message="a member ... gone line in A's and B's op logs")


def test_seed_fallback_joins_when_seed_appears_later(tmp_path):
    port = free_port()
    d = start_node(seeds=[f"127.0.0.1:{port}"], log_dir=tmp_path)
    a = None
    try:
        assert [m["status"] for m in d.status()["members"]] == ["self"]
        a = start_node(port=port, log_dir=tmp_path)
        assert a.address == f"127.0.0.1:{port}"
        wait_until(lambda: sees(d, [a], "alive") and sees(a, [d], "alive"), timeout=2.0,
                   message="D joins A through the seed fallback")
        joins = [r for r in log_lines(tmp_path, d) if r["ev"] == "join"]
        assert joins[0]["ok"] is False
        assert any(r["ok"] and r["via"] == a.address for r in joins)
    finally:
        d.stop()
        if a is not None:
            a.stop()


def test_op_log_lines_parse_with_common_fields(tmp_path):
    with make_nodes(3, log_dir=tmp_path) as nodes:
        # member lines are written on heartbeat ticks, so wait for them as well as for liveness.
        wait_until(lambda: all(sees(n, [p for p in nodes if p is not n], "alive") for n in nodes)
                   and all(any(r["ev"] == "member" for r in log_lines(tmp_path, n)) for n in nodes),
                   timeout=2.0, message="all nodes alive, with member lines logged")
    for node in nodes:  # stopped: logs are closed and complete
        records = log_lines(tmp_path, node)
        for r in records:
            assert {"t_wall", "t_mono", "replica", "ev"} <= r.keys()
            assert r["replica"] == node.replica_id
        events = [r["ev"] for r in records]
        assert events[0] == "start" and events[-1] == "stop"
        assert records[0]["address"] == node.address
        assert "member" in events
    a, b, _ = nodes
    assert not any(r["ev"] == "join" for r in log_lines(tmp_path, a))  # A had no seeds
    join = next(r for r in log_lines(tmp_path, b) if r["ev"] == "join")
    assert join["ok"] is True and join["via"] == a.address and join["members"] >= 2


def test_stop_is_idempotent_and_safe_before_start():
    Node().stop()
    node = start_node()
    node.stop()
    node.stop()


def test_second_node_on_the_same_port_is_refused():
    # Without grpc.so_reuseport=0, macOS lets both bind and splits traffic between them (D13).
    with make_nodes(1) as [first]:
        port = int(first.address.rsplit(":", 1)[1])
        with pytest.raises(RuntimeError):
            start_node(port=port)
    with make_nodes(1, port=port) as [again]:  # the port is usable again once the first node stops
        assert again.address == first.address


def test_log_dir_none_writes_nothing(tmp_path):
    with make_nodes(2):
        pass
    assert list(tmp_path.iterdir()) == []
