"""Shared helpers for live tests: polling waits, free ports, and groups of started nodes.

Live tests use short timings (plan §7) and bind to 127.0.0.1 so no firewall prompt appears on
Windows or macOS.
"""
import socket
import time
from contextlib import contextmanager

from mini2 import Node

FAST = {"sync_interval": 0.2, "heartbeat_interval": 0.1, "fail_timeout": 0.6}


def wait_until(cond, timeout: float, message: str = "") -> None:
    """Poll cond() every 20 ms until it returns true.

    This is the only sanctioned way for tests to wait on a condition (plan §7); the short sleep
    here is the polling interval, not a guess at how long the system needs.

    Raises:
        AssertionError: cond() stayed false for timeout seconds; the message names what was awaited.
    """
    deadline = time.monotonic() + timeout
    while not cond():
        if time.monotonic() >= deadline:
            raise AssertionError(f"timed out after {timeout:.2f}s waiting for: {message or cond}")
        time.sleep(0.02)


def free_port() -> int:
    """Return a localhost port that was free a moment ago.

    The port is released before returning, so another process could take it first; tests use this
    only to learn a port number before the server that will use it exists.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_node(**kwargs) -> Node:
    """Start a node on 127.0.0.1 with the fast test timings, overridable by kwargs."""
    node = Node(**{"host": "127.0.0.1", **FAST, **kwargs})
    node.start()
    return node


@contextmanager
def make_nodes(count: int, **kwargs):
    """Start count nodes, the first alone and the rest seeded with it; stop them all on exit.

    Yields the list of nodes in start order. Extra kwargs go to every Node.
    """
    nodes: list[Node] = []
    try:
        nodes.append(start_node(**kwargs))
        for _ in range(count - 1):
            nodes.append(start_node(seeds=[nodes[0].address], **kwargs))
        yield nodes
    finally:
        for node in nodes:
            node.stop()
