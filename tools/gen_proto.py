"""Regenerate mini2/replica_pb2.py and mini2/replica_pb2_grpc.py from mini2/replica.proto.

The repo root is the include path (-I.), so the generated gRPC module imports
`from mini2 import replica_pb2`.
"""
import os
import sys
from pathlib import Path

from grpc_tools import protoc

ROOT = Path(__file__).resolve().parent.parent


def main() -> int:
    os.chdir(ROOT)
    return protoc.main(["", "-I.", "--python_out=.", "--grpc_python_out=.", "mini2/replica.proto"])


if __name__ == "__main__":
    sys.exit(main())
