"""Measure round-trip times and clock offsets to every peer in a hosts file (plan §6.6).

For each address, one warm-up Status call opens the connection, then `--samples` timed calls follow.
For each sample, RTT = t1 - t0 (monotonic) and offset = remote wall_time - local wall-clock midpoint
of the call. The offset of the minimum-RTT sample is reported, because the shortest round trip
bounds the error best (at most half that RTT). A positive offset means the remote clock is ahead.

Results print as a table and are written to `logs/offsets-<this hostname>.json` (relative to the
current directory), so op-log `t_wall` values from different laptops can be corrected for skew. The
file also lists `local_ips`: the addresses in the hosts file that belong to this machine.

Example:
    python tools/netcheck.py --hosts hosts.txt --samples 20
"""
import argparse
import json
import socket
import statistics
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


def local_ips(addresses: list[str]) -> list[str]:
    """Return the IPs among addresses that belong to this machine.

    Binding a socket to an IP succeeds only if the IP is assigned to a local interface, which works
    the same on macOS and Windows. analyze.py uses this to find the reference laptop's own file.
    """
    found = set()
    for ip in {a.rsplit(":", 1)[0] for a in addresses}:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.bind((ip, 0))
            found.add(ip)
        except OSError:
            pass
    return sorted(found)


def measure(address: str, samples: int) -> dict:
    """Return RTT and offset statistics for one peer, or {"reachable": False} if it does not answer.

    Values are in milliseconds. A sample whose call fails is skipped; the peer counts as reachable
    if the warm-up and at least one sample succeed.
    """
    with grpc.insecure_channel(address) as channel:
        stub = pb_grpc.ReplicaStub(channel)
        try:
            warm = stub.Status(pb.StatusRequest(), timeout=STATUS_TIMEOUT)  # connection setup, untimed
        except grpc.RpcError:
            return {"reachable": False}
        results = []  # (rtt_s, offset_s)
        for _ in range(samples):
            t0_wall, t0 = time.time(), time.perf_counter()
            try:
                reply = stub.Status(pb.StatusRequest(), timeout=STATUS_TIMEOUT)
            except grpc.RpcError:
                continue
            rtt = time.perf_counter() - t0
            results.append((rtt, reply.wall_time - (t0_wall + rtt / 2)))
    if not results:
        return {"reachable": False}
    rtts = [r for r, _ in results]
    best_rtt, best_offset = min(results)
    return {
        "reachable": True,
        "replica_id": warm.replica_id,
        "samples": len(results),
        "rtt_min_ms": round(best_rtt * 1000, 3),
        "rtt_median_ms": round(statistics.median(rtts) * 1000, 3),
        "offset_ms": round(best_offset * 1000, 3),
        "offset_error_ms": round(best_rtt * 1000 / 2, 3),
    }


def main(argv: list[str] | None = None) -> int:
    """Measure every peer, print a table, write the offsets file, and return 0 if all were reachable."""
    p = argparse.ArgumentParser(description="Measure RTT and clock offsets to mini2 peers.")
    p.add_argument("--hosts", required=True, help="file with one host:port per line")
    p.add_argument("--samples", type=int, default=20)
    args = p.parse_args(argv)

    host = socket.gethostname()
    addresses = read_hosts(args.hosts)
    report = {"host": host, "local_ips": local_ips(addresses), "measured_at": time.time(),
              "samples_requested": args.samples, "peers": {}}
    print(f"from {host}, {args.samples} samples per peer")
    print(f"{'address':<21}  {'replica':<8}  {'rtt min':>9}  {'rtt median':>10}  {'offset':>10}  {'+/-':>7}")
    for address in addresses:
        result = measure(address, args.samples)
        report["peers"][address] = result
        if result["reachable"]:
            print(f"{address:<21}  {result['replica_id'][:8]:<8}  {result['rtt_min_ms']:>7.2f}ms  "
                  f"{result['rtt_median_ms']:>8.2f}ms  {result['offset_ms']:>8.2f}ms  "
                  f"{result['offset_error_ms']:>5.2f}ms")
        else:
            print(f"{address:<21}  UNREACHABLE")

    out = Path("logs") / f"offsets-{host}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {out}")
    return 0 if all(r["reachable"] for r in report["peers"].values()) else 1


if __name__ == "__main__":
    sys.exit(main())
