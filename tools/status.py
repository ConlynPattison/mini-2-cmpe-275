"""Query peers with the Status RPC and report whether they have converged (plan §6.6).

Prints one row per peer, then `CONVERGED` (every reachable peer has the same state hash) or
`DIVERGED`, and exits 0 or 1. Unreachable peers are listed and left out of the comparison; if no peer
is reachable the result is DIVERGED. The row format and the final word are parsed by tests.

Examples:
    python tools/status.py 127.0.0.1:50051 127.0.0.1:50052
    python tools/status.py --hosts hosts.txt --wait 15
"""
import argparse
import sys
import time
from pathlib import Path

import grpc

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # run from anywhere: find mini2
from mini2 import replica_pb2 as pb  # noqa: E402
from mini2 import replica_pb2_grpc as pb_grpc  # noqa: E402

STATUS_TIMEOUT = 2.0


def read_hosts(path: str) -> list[str]:
    """Return the host:port lines of a hosts file, skipping blank lines and # comments."""
    lines = Path(path).read_text(encoding="utf-8").splitlines()
    return [line.strip() for line in lines if line.strip() and not line.strip().startswith("#")]


def query(address: str) -> pb.StatusReply | None:
    """Call Status on one peer; return None if it does not answer within STATUS_TIMEOUT."""
    with grpc.insecure_channel(address) as channel:
        try:
            return pb_grpc.ReplicaStub(channel).Status(pb.StatusRequest(), timeout=STATUS_TIMEOUT)
        except grpc.RpcError:
            return None


def poll(addresses: list[str]) -> tuple[dict[str, pb.StatusReply | None], bool]:
    """Query every address once; return the replies and whether the reachable peers agree."""
    replies = {address: query(address) for address in addresses}
    hashes = {r.state_hash for r in replies.values() if r is not None}
    return replies, len(hashes) == 1


def format_row(address: str, reply: pb.StatusReply | None) -> str:
    """Format one peer's row; member counts exclude the peer itself."""
    if reply is None:
        return f"{'-' * 8}  {address:<21}  UNREACHABLE"
    counts = {"alive": 0, "gone": 0, "left": 0}
    for m in reply.members:
        if m.status in counts:
            counts[m.status] += 1
    return (f"{reply.replica_id[:8]}  {address:<21}  entries={reply.entry_count} "
            f"tombstones={reply.tombstone_count} hash={reply.state_hash[:12]} "
            f"alive={counts['alive']} gone={counts['gone']} left={counts['left']}")


def main(argv: list[str] | None = None) -> int:
    """Print the status table and verdict; return 0 if converged, 1 otherwise."""
    p = argparse.ArgumentParser(description="Check mini2 peers for convergence.")
    p.add_argument("addresses", nargs="*", help="host:port of each peer")
    p.add_argument("--hosts", help="file with one host:port per line")
    p.add_argument("--wait", type=float, default=0.0,
                   help="poll once per second for up to this many seconds until converged")
    args = p.parse_args(argv)
    addresses = list(args.addresses) + (read_hosts(args.hosts) if args.hosts else [])
    if not addresses:
        p.error("give peer addresses or --hosts FILE")

    deadline = time.monotonic() + args.wait
    replies, ok = poll(addresses)
    while not ok and time.monotonic() < deadline:
        time.sleep(1.0)
        replies, ok = poll(addresses)

    for address, reply in replies.items():
        print(format_row(address, reply))
    print("CONVERGED" if ok else "DIVERGED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
