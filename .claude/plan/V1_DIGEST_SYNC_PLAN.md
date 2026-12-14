# Mini 2: Variation 1 (Digest-First Sync) Implementation Plan

This file is the specification for building Variation 1. Implement it as written. The design doc
("Mini 2 Baseline Design", section "Variation 1: digest-first sync") explains *why*; this plan says
*exactly what* to build. `CLAUDE.md` still governs how code is written (keep it simple, the
`python-documentation` skill, no RPC while holding a lock, `wait_until` not `sleep`, macOS and Windows).

**Status:** approved by the reviewer (Cameron), 2026-12-13.

---

## 1. What we are building, in one paragraph

Today every sync round sends the whole map both ways, even when the two peers already hold
identical maps. In digest mode, the peer that starts a round first sends a **fingerprint** of its
map: the 32-byte SHA-256 `state_hash` the library already computes. The other peer compares it with
its own fingerprint. If they match, the maps are identical and the round ends after about 100 bytes.
If they differ, the round continues as the baseline's full exchange, unchanged. A runtime flag,
`--sync-mode full|digest`, chooses the behavior, so one build runs both arms.

This is an **examination**, not a promise of speed. The design's hypothesis (large savings when
quiet, little or none under steady writes, no change in convergence) is what we test; any outcome
is a result.

## 2. Fixed decisions (agreed with the reviewer, 2026-12-13)

| Topic | Decision |
|---|---|
| Branch | All work on a new branch `var-1-digest-sync`, created from tag `baseline-v3`. Nothing is committed to or merged into `main` until the reviewer says so. |
| Mismatch fallback | **Pure.** A mismatch runs the baseline's full two-way `Sync`, unchanged. No partial or diff exchange. |
| Digest construction | **Cached full hash (option A).** The fingerprint is exactly today's `state_hash` (same bytes, same format), cached and recomputed only after the map changed. No incremental hash. |
| Message shape | A **new, separate `Digest` RPC** (§4). `Sync` is not modified. |
| Arms | One build, both arms, chosen at runtime by `--sync-mode full|digest` (default `full`). |
| Fingerprint check locations | (1) every periodic sync round, (2) the final sync in `leave()`. Nowhere else (§6.3). |
| Op log | New fields on `sync`, including `digest_match` and `digest_bytes`, plus one new responder-side event (§7). Fields are added, never renamed. |
| Measurement | M2 and M1 are required. M6 (a and b) is **optional** (§10). Scenario parameters are frozen and reused unchanged. |
| Dependencies | None added. SHA-256 comes from Python's standard `hashlib`. |

## 3. Out of scope (do not build)

Incremental or set hashes (AdHash, XOR); hash-then-diff or any partial exchange; Merkle trees;
changing `Sync`, `Push`, `Join` or `Heartbeat`; using the digest for `Join` or push; changing timings,
timeouts, thread roles or merge rules; adaptive sync intervals; compression; a fallback that retries
a failed `Digest` call as a full `Sync` (§6.4 explains why).

## 4. Protocol change (`mini2/replica.proto`)

Add one RPC and two messages. Nothing existing changes.

```proto
service Replica {
  ...                                                // Push, Sync, Join, Heartbeat, Status unchanged
  rpc Digest(DigestRequest) returns (DigestReply);   // digest-first sync: compare fingerprints
}

message DigestRequest {
  bytes  digest  = 1;   // initiator's state hash: the 32 raw bytes of SHA-256
  string replica = 2;   // initiator's replica id, so the responder can log who asked
}
message DigestReply {
  bool match = 1;       // true if the responder's state hash equals request.digest
}
```

Regenerate `replica_pb2.py` and `replica_pb2_grpc.py` with `python tools/gen_proto.py` and commit them.

**What each side does in one round (digest mode):**

```
Initiator A (sync thread)                     Responder B (gRPC pool thread)
-------------------------                     ------------------------------
d = store.digest()          (cached hash)
Digest(d, A's id)  ---------------------->    mine = store.digest()
                                              match = (d == mine)
                   <----------------------    reply match; log digest_served
match == True:  log sync(digest_match=true); round over
match == False: Sync(full map) ---------->    unchanged baseline handler
                   <----------------------    full map
                merge; log sync(digest_match=false)
```

Why this is safe: a match means both maps were identical when each side hashed. A write made just
before or after the comparison still reaches the other peer by push, or by a later round. Writes
only cause mismatches, which run the full exchange. So the variation never skips a needed
exchange, except on a SHA-256 collision (chance about 2⁻¹²⁸, ignored).

## 5. Store changes (`mini2/store.py`)

Add a cached digest to `Store`.

- New private state, guarded by the existing lock: `_gen: int` (starts at 0, +1 on every change to
  `_entries`), `_digest_cache: bytes | None`, `_digest_gen: int`.
- `_write()` increments `_gen`. `merge()` increments `_gen` once **only if** `changed` is non-empty.
  A merge that changes nothing (for example a duplicate push) keeps the cache.
- New public method:

  ```python
  def digest(self) -> bytes:
      """Return the 32-byte SHA-256 state hash, recomputing it only if the map changed since the last call."""
  ```

  Steps: under the lock, if `_digest_cache` is set and `_digest_gen == _gen`, return it; otherwise
  copy the entries and remember `gen = _gen`, then **release the lock**. Hash the copy (the existing
  byte format from plan §6.1). Then re-take the lock and store the result only if `_gen` is still
  `gen`. Return the hash either way.
  - Hashing happens outside the lock because it takes about 140 ms at 50,000 keys and would block
    every write and merge.
  - The generation check stops a slow hash of an old copy from overwriting a newer cache.
- `state_hash()` becomes `return self.digest().hex()`. Its output is byte-for-byte unchanged, so
  `status.py`, the REPL `hash` command and every existing test keep working. The hashing loop moves
  into a private helper `_hash_entries(snapshot) -> bytes` used by `digest()`.

## 6. Node changes (`mini2/node.py`)

### 6.1 Constructor and start

- New argument `sync_mode: str = "full"`. Values `"full"` and `"digest"`; anything else raises
  `ValueError` in the constructor. Document it in the class docstring.
- The `start` op-log event gains a `sync_mode` field, so every log records its arm.
- No new constant: the `Digest` call uses `SYNC_TIMEOUT`, so a call to a dead-but-not-yet-gone peer
  costs the same as in the baseline. That keeps the two arms comparable.

### 6.2 `_sync_with(peer)`

The body splits into two steps:

1. **Digest step (digest mode only).** `t = monotonic()`; `d = store.digest()`;
   `hash_ms = elapsed`. Call `Digest(DigestRequest(digest=d, replica=self.replica_id))` with
   `SYNC_TIMEOUT`. Set `digest_bytes = request.ByteSize() + reply.ByteSize()` (request only if the
   call failed).
   - Call failed: log `sync` with `ok=false`, `digest_match=null`, and return False.
   - `reply.match` is true: log `sync` with `ok=true`, `digest_match=true`, `sent=0`, `received=0`,
     `applied=0`, `sent_bytes=0`, `received_bytes=0`, and return True.
   - `reply.match` is false: go on to step 2, carrying `digest_bytes` and `hash_ms`.
2. **Full exchange.** The existing code, unchanged. Its `sync` line adds `digest_match` (false in
   digest mode, null in full mode), `digest_bytes` (0 in full mode) and `hash_ms` (0 in full mode).
   `ms` covers the whole round, digest step included.

### 6.3 Fingerprint check locations (documented in code and README)

| # | Where | When | Notes |
|---|---|---|---|
| 1 | `_sync_loop` → `_sync_with` | Every `sync_interval` (2 s), one random alive peer | The main use |
| 2 | `leave()` → `_sync_with` | Once, after the outbox is flushed and writes are refused | Safe: no write can happen after the fingerprint is taken, so a match proves the peer already holds every one of our writes |
| — | `_on_digest` (responder) | Whenever a peer asks | Answers checks 1 and 2 on the other side |

Not checked: `Join` (the newcomer's map is empty, so it could never match), push, heartbeat fallback.

### 6.4 `Digest` handler

`_on_digest(request)`: `match = request.digest == self._store.digest()`; log `digest_served`
(§7); return `DigestReply(match=match)`. Add `Digest` to `_Servicer`. The handler answers in either
mode, so a full-mode peer can still answer a digest-mode peer.

**Mixed code is not supported.** A peer on `baseline-v3` has no `Digest` handler, so it answers
`UNIMPLEMENTED`. `_call` turns that into a failed round, and the round is not retried as a full
`Sync`. Every peer in a run must run this branch. A retry would hide a misconfigured run instead of
showing it, which is why it is out of scope.

### 6.5 Data path untouched

`put`/`get`/`delete`/counters/sets, push, membership and `Join` do not change.

## 7. Op-log additions (plan §6.3 table, append only)

| ev | new fields | meaning |
|---|---|---|
| `start` | `sync_mode` | `"full"` or `"digest"` |
| `sync` | `digest_match` | `true` = round ended at the fingerprint; `false` = mismatch, full exchange ran; `null` = full mode, or the `Digest` call failed |
| `sync` | `digest_bytes` | `ByteSize()` of the `Digest` request plus reply; 0 in full mode |
| `sync` | `hash_ms` | Time to get the local fingerprint (near 0 when cached); 0 in full mode |
| `digest_served` (new, responder side) | `peer`, `match`, `hash_ms` | One line per `Digest` call answered |

Existing fields keep their meaning: `sent_bytes` and `received_bytes` count only the `Sync` messages.
Total bytes for a round are `sent_bytes + received_bytes + digest_bytes`.

## 8. App and tool changes

### 8.1 `peer.py`
`--sync-mode {full,digest}` (default `full`), passed to `Node`. Add it to `--help` text and the
module docstring example.

### 8.2 Running the digest arm (`tools/sweep.py`, `tools/lanrun.py`)

Today `--arm` only names the results folder (`docs/results/measure/<scenario>/<arm>/...`). It now
also picks the peers' sync mode:

- `sweep.py` gets one table, `ARM_FLAGS = {"baseline": [], "digest": ["--sync-mode", "digest"]}`.
  `--arm` choices become its keys, so a typo like `digset` fails instead of silently running the
  baseline under the wrong label. Local runs append `ARM_FLAGS[arm]` to every peer's arguments, and
  `run.json` records them as it already records peer args.
- `lanrun.py run --arm digest` puts `arm` in the `run` dict it sends to each laptop's agent.
  `peer_flags()` appends `sweep.ARM_FLAGS[run["arm"]]`, so all six peers get the flag. The agents must
  run this branch too (§10.1).
- `SCENARIOS` and `REPEATS` do not change. The scenario parameters stay frozen.

### 8.3 `tools/analyze.py`
Add to each `sync_cost` segment (busy and quiet), without renaming anything:
- `digest_rounds`: rounds whose `digest_match` is not null.
- `digest_match_rounds` and `digest_match_share` (matches ÷ digest rounds; null if there are none).
- `digest_bytes_total`.
- `hash_ms_p50` and `hash_ms_p95`.
- `bytes_total`, `bytes_per_round_*` and `bytes_per_s` now include `digest_bytes`. A baseline log
  has no such field and counts 0, so its numbers do not change.

Add a top-level `sync_mode` (from `start` events; `"mixed"` with a flag if the peers disagree,
`null` for older logs). Print one extra line per segment in the text summary: `digest match
share`. Old baseline logs must still analyze with identical results.

## 9. Tests

All existing tests (160 at `baseline-v3`) must still pass unchanged. That shows full mode still
behaves as the baseline. New tests:

**`tests/test_store.py`**
- `digest()` equals `bytes.fromhex(state_hash())`, and the empty store's value is fixed.
- The cache is invalidated by put, delete, incr, set_add/remove, and a merge that changes an entry.
- A merge that changes nothing keeps the cache (`_digest_gen == _gen` afterwards).
- Concurrency: one thread writes while another calls `digest()` repeatedly. After the writer stops,
  `digest()` equals a fresh hash of `snapshot()`.

**`tests/test_store_properties.py`** (Hypothesis)
- For any sequence of writes, merges and `digest()` calls, `digest()` always equals a from-scratch
  hash of the current snapshot.

**`tests/test_replication.py`** (live, fast timings)
- `Node(sync_mode="bogus")` raises `ValueError`.
- Digest mode, three converged quiet nodes: within a few intervals their `sync` lines show
  `digest_match=true`, `sent=0` and `sent_bytes=0`.
- Digest mode with `drop_push_prob=1.0` on the writer: a put still reaches the others (a mismatch
  makes the full exchange run) within 5 sync intervals.
- Digest mode mixed random workload: all `state_hash`es become equal after writes stop.
- Digest mode `leave()` under writes loses nothing (same check as the existing leave test).
- Full mode: `sync` lines carry `digest_match=null`, `digest_bytes=0`, and no `digest_served` lines
  appear.

**`tests/test_e2e.py`**: `peer.py --sync-mode digest` starts, and `--sync-mode bogus` exits with an error.
**`tests/test_measure.py` / `tests/test_lanrun.py`**: arm `digest` adds the flag to every peer; an
unknown arm is rejected.
**`tests/test_analyze.py`**: synthetic logs with digest fields give the right share and byte totals;
a baseline log gives the same result as before.

## 10. Measurement

### 10.1 Before running
- Collect the baseline dataset first, from `baseline-v3`, exactly as the runbook says. This branch
  changes nothing about that.
- Then every laptop runs `git fetch && git checkout var-1-digest-sync`, then `python -m pytest -q`.
  No new packages are needed.
- Do not mix laptops on different code (§6.4).

### 10.2 Scenarios

| Scenario | Status | Command (laptop 1) | Answers |
|---|---|---|---|
| **M2** map size vs sync cost | **Required** | `python tools/sweep.py --scenario M2 --arm digest --repeats 3` | Quiet-round bytes, CPU and `hash_ms` as the map grows (1k, 10k, 50k keys) |
| **M1** steady state | **Required** | `python tools/lanrun.py run --scenario M1 --arm digest` | Busy vs quiet on the real LAN; does the extra check cost anything under constant writes? |
| **M6a** crash | *Optional* | `python tools/lanrun.py run --scenario M6a --arm digest` | Does skipping syncs change catch-up after a crash? (Expected: no) |
| **M6b** partition | *Optional* | by hand, as the runbook's M6b, with `--sync-mode digest` on every peer | Partition heal time unchanged? |

Results land in `docs/results/measure/<scenario>/digest/`, next to the `baseline/` folder.

### 10.3 What to compare (baseline vs digest, per scenario)
- Sync bytes per round and per second, busy and quiet.
- `digest_match_share`, busy and quiet. Expected: near 0 busy, near 1 quiet.
- CPU per second, busy and quiet; `hash_ms` p50/p95 by map size.
- Convergence time and delivery latency. Expected: unchanged.

Report the medians and min–max across repeats, as for the baseline summary. Write
`docs/results/measure/V1_SUMMARY.md` once the data exists.

## 11. Build phases

Each phase ends with the usual report from `CLAUDE.md` (files changed, tests added, `pytest`
summary, deviations, open questions).

| Phase | Work |
|---|---|
| V1.0 | Create the branch from `baseline-v3`; commit this plan |
| V1.1 | `store.py` digest and cache, plus store and property tests |
| V1.2 | Proto + regenerate, `node.py` (mode, digest step, handler, logs), `peer.py` flag, replication and e2e tests |
| V1.3 | `sweep.py` / `lanrun.py` arm flags, `analyze.py` fields, their tests |
| V1.4 | Docs: `README.md` (flag, arms, check locations, mixed-code warning), `CLAUDE.md` status and gotchas, `docs/measurement-runbook.md` (digest arm section), `.claude/execution/deviations.md` (V1 entries), §12 below |

## 12. Deviations log (append only)

| Phase | What changed from this plan | Why | Approved by |
|---|---|---|---|
| V1.0-V1.4 | Nothing. Interpretations where the plan is loose (`ms` in digest mode, `hash_ms` percentiles, failed-`Digest` log fields, arm defaults) are in `.claude/execution/deviations.md`, "Variation 1". | — | — |
| Measurement | M2 was also run on the Mac, and the optional M6a and M6b were not run. | M2 has no baseline on the Mac, so those runs only support laptop 2's. Data collection ended 2026-12-13. | Reviewer, 2026-12-13 |

## 13. Concepts in this variation (for the report)

- **Anti-entropy with checksums.** Demers et al. (1987) compare checksums before comparing whole
  databases. This variation is that idea with one checksum for the whole map.
- **Why a match is trustworthy.** The hash covers every key, version and tombstone in a fixed byte
  order, so equal maps give equal hashes on every OS, and different maps give different hashes except
  with negligible probability.
- **Where the cost moves.** Bytes on the wire move to CPU for hashing. Caching makes quiet rounds
  nearly free, but under steady writes the cache is always stale, so each round hashes the whole map
  (O(n)) and then runs the full exchange as well. Measuring `hash_ms` makes that trade-off visible.
- **The road not taken.** An incremental hash (AdHash, Bellare and Micciancio 1997) would make the
  fingerprint O(1) per write. A diff exchange would shrink mismatch rounds. Both were left out to
  keep V1 simple; the report can name them as future work.
