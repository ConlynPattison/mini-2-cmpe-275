"""Phase 0 smoke tests: the generated gRPC code imports and the messages serialize."""
from mini2 import replica_pb2, replica_pb2_grpc


def test_generated_modules_import():
    assert replica_pb2.DESCRIPTOR.package == "mini2"
    assert replica_pb2_grpc is not None


def test_replica_stub_exists():
    assert isinstance(replica_pb2_grpc.ReplicaStub, type)


def test_entry_round_trip():
    e = replica_pb2.Entry(key="k/1", value=b'{"a":1}', deleted=False, ts=42, replica="abc123")
    back = replica_pb2.Entry.FromString(e.SerializeToString())
    assert back == e
    fields = (back.key, back.value, back.deleted, back.ts, back.replica)
    assert fields == ("k/1", b'{"a":1}', False, 42, "abc123")


def test_tombstone_entry_round_trip():
    e = replica_pb2.Entry(key="gone", deleted=True, ts=2**63, replica="r")
    back = replica_pb2.Entry.FromString(e.SerializeToString())
    assert back.deleted and back.value == b"" and back.ts == 2**63
