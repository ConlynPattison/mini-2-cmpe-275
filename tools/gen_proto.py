"""Regenerate mini2/replica_pb2.py and mini2/replica_pb2_grpc.py from mini2/replica.proto.

Run after editing the proto: `python tools/gen_proto.py`. The generated files are committed.
"""
import os
import sys
from pathlib import Path

from grpc_tools import protoc

ROOT = Path(__file__).resolve().parent.parent


def main() -> int:
    """Compile the proto from the repo root and return protoc's exit code (0 on success)."""
    # The repo root must be the include path (-I.) so the generated gRPC module imports
    # `from mini2 import replica_pb2` rather than a top-level `replica_pb2` (plan §4).
    os.chdir(ROOT)
    return protoc.main(["", "-I.", "--python_out=.", "--grpc_python_out=.", "mini2/replica.proto"])


if __name__ == "__main__":
    sys.exit(main())
