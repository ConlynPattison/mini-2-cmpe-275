---
name: python-documentation
description: Write or revise Python docstrings, comments, and type hints in this repo. Use when adding
  or changing Python code under mini2/, tools/, tests/, or peer.py, when asked to document code, or
  when reviewing code for documentation quality.
---

# Python documentation

Documentation here serves two readers: teammates extending or debugging the library during the
discovery and variation phases, and whoever writes the final report and needs to know what the
code guarantees and what it assumed. Write for both.

## Docstrings

Follow PEP 257. No formatter is installed (see "Formatting" below), so the layout is on you too.

- **Every module, public class, and public function gets a docstring.** Private helpers (`_name`)
  need one only when their behavior is not obvious from the name and signature.
- **The first line is a one-sentence summary** in the imperative mood ("Merge remote entries",
  not "Merges" or "This method merges"), ending with a period. Class and module summaries may be
  noun phrases ("The replicated data: one last-writer-wins map.").
- **The body says what the signature cannot**: behavior on edge cases, side effects (clock
  advances, log lines written, items queued for push), what happens when something fails, and why
  the function exists if that is not obvious. Do not restate parameter types already in the hints.
- **Use Google-style sections only when they add information:** `Args:` when a parameter's meaning
  or valid range is not clear from its name and type, `Returns:` when the return value has
  structure or special cases, `Raises:` for every exception a caller is expected to handle.

```python
def merge(self, entries: dict[str, Entry]) -> list[str]:
    """Merge remote entries, keeping the higher (ts, replica) version of each key.

    The clock is raised to every incoming ts, even for entries that lose, so later local writes
    outrank everything this store has seen. Merging is idempotent and order-insensitive.

    Returns:
        The keys whose stored entry changed, in the order they were applied.
    """
```

```python
def put(self, key: str, value) -> Entry:
    """Write a JSON-encodable value under key with a new local version.

    Raises:
        ValueError: The key is empty or not a str, or the encoded value exceeds MAX_VALUE_BYTES.
    """
```

## Comments

- **Explain why, not what.** The code already says what it does. Comment the constraint, the
  reason a simpler approach does not work, or the library or platform behavior being worked around.
- **Link the reason when it lives elsewhere**: a plan section (`IMPLEMENTATION_PLAN.md §6.4`), a
  Deviations-log row, a gRPC or Python issue.
- **No commented-out code.** Delete it; git keeps the history.
- **Keep comments true.** When changing code, update or remove the comments that describe it.

```python
# Read-modify-write of our own slot must be atomic, or two threads can lose an increment.
with self._lock:
```

```python
# gRPC rejects messages over 4 MB by default; full-state Sync can exceed that (plan §9).
options = [("grpc.max_receive_message_length", -1)]
```

## Type hints

- Annotate every public function's parameters and return type, including `-> None`. Leave a
  parameter unannotated only when it genuinely accepts anything (for example, a JSON-encodable
  `value`), and say so in the docstring.
- Use built-in generics and `|` unions (`list[str]`, `bytes | None`); the project targets Python 3.13.
- Use the dataclasses the plan names (`Entry`, `Member`) for structured data rather than
  `dict[str, Any]`. Do not add new classes for documentation's sake; the plan fixes the class list.

## Project-specific expectations

mini2 is a replicated, multi-threaded, eventually consistent library. These assumptions must be
written down where the code relies on them:

- **Consistency.** Say when a result reflects only local state and may be stale (every read does).
  Never describe a read or a write as "the latest" or "committed everywhere".
- **Versions and merge rules.** When code compares, creates, or replaces versions, state the rule:
  `(ts, replica)` compared as a tuple, ties impossible for distinct writes, the clock raised on merge.
- **Threads and locks.** In a class docstring, say which lock guards which state. On a method,
  say which thread calls it (gRPC handler, sender, sync, or heartbeat thread) when that matters,
  and note any method that must not be called while holding a lock. No RPC is made under a lock.
- **Failure behavior.** Document what happens on an RPC error or timeout (ignored, logged, retried
  by the next sync or heartbeat), on an unreachable seed, and after `leave()` or `stop()`.
  Unreachable peers must never corrupt data or block a local write; say how the code ensures that.
- **Wire and log formats.** Where code produces protobuf messages, op-log events, the state hash,
  or CLI output that tests or tools parse, say that the format is fixed by the plan and cite the
  section, so later changes do not silently break other peers or the analysis scripts.
- **Cross-platform.** When code does something only because of macOS or Windows behavior (paths,
  process termination, sockets, encodings), say which platform and why.

## READMEs

The plan's layout has one root `README.md` (phase 4): setup, running one peer, running several
locally, checking convergence. Do not add READMEs to `mini2/`, `tools/`, or `tests/`; module
docstrings cover them.

## Formatting

The plan limits dependencies to `grpcio`, `grpcio-tools`, `protobuf`, `pytest` and `hypothesis`,
so `black` and `docformatter` are not available. Do not install them or add them to
`requirements.txt` without the reviewer's approval. Instead:

- Match the style of the surrounding code; keep lines at most 110 characters.
- Wrap docstring bodies by hand at the same width, with a blank line after the summary line.
- After editing, run `python -m pytest -q` to confirm nothing broke, and review the diff.
