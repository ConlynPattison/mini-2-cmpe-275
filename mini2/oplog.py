"""The per-process operation log: one JSON object per line (plan §6.3).

Every line carries `t_wall` (time.time()), `t_mono` (time.monotonic()), `replica` (the logging
process's id) and `ev` (the event name), plus the event's own fields. Event names and field names
are fixed by plan §6.3; the analysis and convergence tools parse them, so do not rename them.
"""
import json
import threading
import time
from pathlib import Path


class OpLog:
    """Append-only JSON-lines log for one process.

    One `threading.Lock` serializes writes so lines from different threads never interleave.
    The file is line-buffered, so each line reaches the OS as soon as it is written and survives
    the process being killed. With `path=None` the log is disabled and every call is a no-op.
    """

    def __init__(self, path: str | None, replica_id: str):
        self._replica_id = replica_id
        self._lock = threading.Lock()
        self._file = None
        if path is not None:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            # newline="\n" keeps the bytes identical on macOS and Windows for the analysis scripts.
            self._file = open(path, "a", encoding="utf-8", buffering=1, newline="\n")

    def write(self, ev: str, **fields) -> None:
        """Append one event line. Does nothing if the log is disabled or already closed."""
        record = {"t_wall": time.time(), "t_mono": time.monotonic(), "replica": self._replica_id, "ev": ev}
        record.update(fields)
        line = json.dumps(record, separators=(",", ":")) + "\n"
        with self._lock:
            if self._file is not None:
                self._file.write(line)

    def close(self) -> None:
        """Close the file. Later writes are silently dropped, so late background threads are harmless."""
        with self._lock:
            if self._file is not None:
                self._file.close()
                self._file = None
