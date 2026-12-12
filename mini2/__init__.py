"""mini2: a peer-to-peer replicated key-value memory.

Every process that embeds this library holds a full copy of one shared map. Writes apply locally
and reach other peers in the background; copies agree eventually (last-writer-wins). See the
implementation plan in `.claude/plan/` for the full design.
"""
from mini2.node import Node
from mini2.store import MAX_VALUE_BYTES

__all__ = ["Node", "MAX_VALUE_BYTES"]
