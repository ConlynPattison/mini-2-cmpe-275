"""mini2: a peer-to-peer replicated key-value memory.

Every process that embeds this library holds a full copy of one shared map. Writes apply locally
and reach other peers in the background; copies agree eventually (last-writer-wins). See the
implementation plan in `.claude/plan/` for the full design.

`Node` is exported here once `node.py` exists (phase 2).
"""
from mini2.store import MAX_VALUE_BYTES

__all__ = ["MAX_VALUE_BYTES"]
