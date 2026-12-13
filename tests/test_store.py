"""Unit tests for the LWW store (plan phase 1): values, size limit, clock, merge rule, counters, sets.

Also the cached digest of Variation 1 (V1 plan §5): equal to the state hash, invalidated by every
change, kept by a merge that changes nothing, and never stale after concurrent writes.
"""
import hashlib
import json
import threading

import pytest

from mini2 import MAX_VALUE_BYTES
from mini2 import store as store_module
from mini2.store import Entry, Store, encode_value


def e(value, ts: int, replica: str) -> Entry:
    """Build an Entry holding value JSON-encoded, or a tombstone when value is None."""
    return Entry(None if value is None else encode_value(value), ts, replica)


# --- put / get / delete ---------------------------------------------------------------

@pytest.mark.parametrize("value", ["hello", "", "ünïcødé ✓", 0, -7, 2**70, 3.25, True, False,
                                   [1, "two", None], {"b": 1, "a": [True, {"c": None}]}])
def test_put_get_round_trip(value):
    s = Store("r1")
    s.put("k", value)
    assert s.get("k") == value
    assert type(s.get("k")) is type(value)


def test_put_none_is_json_null_not_delete():
    s = Store("r1")
    s.put("k", None)
    assert s.get("k", default="DEFAULT") is None
    assert s.get_entry("k").value == b"null"
    assert s.counts() == (1, 0)


def test_put_returns_stored_entry():
    s = Store("r1")
    entry = s.put("k", {"x": 1})
    assert entry == Entry(b'{"x":1}', 1, "r1")
    assert s.get_entry("k") == entry


def test_get_missing_returns_default():
    s = Store("r1")
    assert s.get("nope") is None
    assert s.get("nope", default=42) == 42
    assert s.get_entry("nope") is None


def test_get_deleted_returns_default():
    s = Store("r1")
    s.put("k", 1)
    s.delete("k")
    assert s.get("k") is None
    assert s.get("k", default="gone") == "gone"


def test_delete_leaves_tombstone():
    s = Store("r1")
    s.put("k", 1)
    s.put("other", 2)
    before = s.state_hash()
    tomb = s.delete("k")
    assert tomb.value is None and tomb.ts == 3 and tomb.replica == "r1"
    assert s.get_entry("k") == tomb
    assert s.counts() == (2, 1)
    assert s.state_hash() != before


def test_delete_of_missing_key_writes_tombstone():
    s = Store("r1")
    s.delete("k")
    assert s.counts() == (1, 1)


@pytest.mark.parametrize("bad", ["", None, 5, b"k"])
def test_bad_keys_raise(bad):
    s = Store("r1")
    with pytest.raises(ValueError):
        s.put(bad, 1)
    with pytest.raises(ValueError):
        s.delete(bad)


# --- size limit -----------------------------------------------------------------------

def test_value_of_exactly_max_bytes_is_accepted():
    value = "a" * (MAX_VALUE_BYTES - 2)  # JSON adds two quote characters
    assert len(encode_value(value)) == MAX_VALUE_BYTES == 65536
    s = Store("r1")
    s.put("k", value)
    assert s.get("k") == value


def test_value_one_byte_over_max_raises():
    value = "a" * (MAX_VALUE_BYTES - 1)
    assert len(encode_value(value)) == 65537
    s = Store("r1")
    with pytest.raises(ValueError):
        s.put("k", value)
    assert s.get_entry("k") is None
    assert s.clock == 0


def test_size_limit_counts_encoded_bytes_not_characters():
    # Each "é" is escaped by json.dumps to é (6 bytes).
    value = "é" * (MAX_VALUE_BYTES // 6 + 1)  # ~11k characters, ~64 KB once escaped
    assert len(encode_value(value)) > MAX_VALUE_BYTES
    with pytest.raises(ValueError):
        Store("r1").put("k", value)


# --- Lamport clock --------------------------------------------------------------------

def test_clock_increments_once_per_local_write():
    s = Store("r1")
    assert s.clock == 0
    assert s.put("a", 1).ts == 1
    assert s.delete("a").ts == 2
    assert s.incr("c").ts == 3
    assert s.set_add("s", "x").ts == 4
    assert s.set_remove("s", "x").ts == 5
    assert s.clock == 5


def test_reads_do_not_advance_clock():
    s = Store("r1")
    s.put("a", 1)
    s.get("a"), s.get_entry("a"), s.snapshot(), s.state_hash(), s.counts(), s.counter("c"), s.set_members("s")
    assert s.clock == 1


def test_merge_raises_clock_when_applied():
    s = Store("r1")
    s.merge({"k": e(1, 100, "r2")})
    assert s.clock >= 100
    assert s.put("j", 1).ts == 101


def test_merge_raises_clock_even_when_not_applied():
    s = Store("r1")
    s.merge({"k": e("winner", 150, "r9")})
    # Force the clock below the stored version so only the not-applied path can raise it.
    s.clock = 0
    changed = s.merge({"k": e("loser", 100, "r2")})
    assert changed == []
    assert s.get("k") == "winner"
    assert s.clock >= 100


def test_merge_never_lowers_clock():
    s = Store("r1")
    for i in range(10):
        s.put(f"k{i}", i)
    s.merge({"x": e(1, 3, "r2")})
    assert s.clock == 10


# --- merge rule -----------------------------------------------------------------------

def test_merge_keeps_higher_version():
    s = Store("r1")
    s.merge({"k": e("old", 5, "r2")})
    assert s.merge({"k": e("new", 6, "r2")}) == ["k"]
    assert s.get("k") == "new"


def test_equal_ts_broken_by_replica_id():
    s = Store("r1")
    s.merge({"k": e("from-a", 7, "aaa")})
    assert s.merge({"k": e("from-b", 7, "bbb")}) == ["k"]
    assert s.get("k") == "from-b"
    assert s.merge({"k": e("from-a", 7, "aaa")}) == []
    assert s.get("k") == "from-b"


def test_older_entry_arriving_late_is_ignored():
    s = Store("r1")
    s.merge({"k": e("new", 9, "r2")})
    assert s.merge({"k": e("old", 3, "r3")}) == []
    assert s.get("k") == "new"


def test_local_write_beats_everything_seen():
    s = Store("r1")
    s.merge({"k": e("remote", 50, "zzzz")})
    s.put("k", "local")
    assert s.get_entry("k").ts == 51
    assert s.merge({"k": e("remote", 50, "zzzz")}) == []
    assert s.get("k") == "local"


def test_merge_returns_exactly_the_changed_keys():
    s = Store("r1")
    s.merge({"same": e(1, 5, "r2"), "older": e(1, 5, "r2"), "newer": e(1, 5, "r2")})
    changed = s.merge({
        "same": e(1, 5, "r2"),     # identical: not changed
        "older": e(2, 4, "r2"),    # lower version: not changed
        "newer": e(3, 6, "r2"),    # higher version: changed
        "fresh": e(4, 1, "r3"),    # missing locally: changed
    })
    assert sorted(changed) == ["fresh", "newer"]


def test_merge_empty_batch():
    s = Store("r1")
    assert s.merge({}) == []
    assert s.clock == 0


def test_tombstone_with_higher_version_beats_value():
    s = Store("r1")
    s.merge({"k": e("v", 5, "r2")})
    assert s.merge({"k": e(None, 6, "r3")}) == ["k"]
    assert s.get("k") is None
    assert s.counts() == (1, 1)


def test_value_with_higher_version_beats_tombstone():
    s = Store("r1")
    s.merge({"k": e(None, 5, "r2")})
    assert s.merge({"k": e("back", 6, "r3")}) == ["k"]
    assert s.get("k") == "back"
    assert s.counts() == (1, 0)


def test_older_tombstone_loses_to_value():
    s = Store("r1")
    s.merge({"k": e("v", 8, "r2")})
    assert s.merge({"k": e(None, 7, "r3")}) == []
    assert s.get("k") == "v"


def test_snapshot_is_a_copy():
    s = Store("r1")
    s.put("a", 1)
    snap = s.snapshot()
    s.put("b", 2)
    assert set(snap) == {"a"}
    snap["c"] = e(3, 1, "x")
    assert s.get_entry("c") is None


# --- state hash -----------------------------------------------------------------------

def test_state_hash_independent_of_insertion_order():
    entries = {f"k{i}": e(i, i + 1, f"r{i % 3}") for i in range(20)}
    entries["dead"] = e(None, 4, "r1")
    a, b = Store("a"), Store("b")
    for key in sorted(entries):
        a.merge({key: entries[key]})
    for key in sorted(entries, reverse=True):
        b.merge({key: entries[key]})
    assert a.state_hash() == b.state_hash()


def test_state_hash_known_value():
    # Pins the exact byte format of plan §6.1: peers on different OSes must produce equal hashes.
    import hashlib
    import json
    s = Store("r1")
    s.merge({"b": e(None, 2, "r2"), "a": e({"x": 1}, 1, "r1")})
    expected = hashlib.sha256(
        json.dumps(["a", 1, "r1", b'{"x":1}'.hex()], separators=(",", ":")).encode("ascii") + b"\n"
        + json.dumps(["b", 2, "r2", None], separators=(",", ":")).encode("ascii") + b"\n"
    ).hexdigest()
    assert s.state_hash() == expected


def test_state_hash_of_empty_store():
    assert Store("a").state_hash() == Store("b").state_hash()


def test_state_hash_sees_version_differences():
    a, b = Store("a"), Store("b")
    a.merge({"k": e(1, 1, "r1")})
    b.merge({"k": e(1, 2, "r1")})
    assert a.state_hash() != b.state_hash()


def test_state_hash_handles_non_ascii_keys():
    a, b = Store("a"), Store("b")
    a.merge({"ключ": e("значение", 1, "r1")})
    b.merge({"ключ": e("значение", 1, "r1")})
    assert a.state_hash() == b.state_hash()


# --- digest cache (V1 plan §5) -------------------------------------------------------------

EMPTY_SHA256 = bytes.fromhex("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")


def fresh_hash(s: Store) -> bytes:
    """Hash s's snapshot from scratch in the plan §6.1 format, independently of the store's code."""
    h = hashlib.sha256()
    snap = s.snapshot()
    for key in sorted(snap):
        x = snap[key]
        row = [key, x.ts, x.replica, None if x.value is None else x.value.hex()]
        h.update(json.dumps(row, separators=(",", ":")).encode("ascii") + b"\n")
    return h.digest()


def test_digest_is_the_raw_state_hash():
    s = Store("r1")
    s.merge({"b": e(None, 2, "r2"), "a": e({"x": 1}, 1, "r1")})
    assert s.digest() == bytes.fromhex(s.state_hash()) == fresh_hash(s)
    assert len(s.digest()) == 32


def test_digest_of_empty_store_is_sha256_of_nothing():
    assert Store("a").digest() == EMPTY_SHA256
    assert Store("a").state_hash() == EMPTY_SHA256.hex()


def test_digest_is_cached_while_nothing_changes():
    s = Store("r1")
    s.put("k", 1)
    first = s.digest()
    s.get("k"), s.snapshot(), s.counts(), s.state_hash()
    assert s.digest() is first


@pytest.mark.parametrize("change", [
    lambda s: s.put("new", 1),
    lambda s: s.put("k", 2),
    lambda s: s.delete("k"),
    lambda s: s.delete("never-seen"),
    lambda s: s.incr("c"),
    lambda s: s.set_add("s", "x"),
    lambda s: s.set_remove("s", "y"),
    lambda s: s.merge({"k": e(9, 100, "r9")}),
    lambda s: s.merge({"other": e(9, 1, "r9")}),
], ids=["put-new", "put-overwrite", "delete", "delete-missing", "incr", "set_add", "set_remove",
        "merge-newer", "merge-new-key"])
def test_every_change_invalidates_the_cache(change):
    s = Store("r1")
    s.put("k", 1)
    before = s.digest()
    assert s._digest_gen == s._gen
    change(s)
    assert s._digest_gen != s._gen
    after = s.digest()
    assert after != before
    assert after == fresh_hash(s)
    assert s._digest_gen == s._gen


def test_merge_that_changes_nothing_keeps_the_cache():
    s = Store("r1")
    s.put("k", 1)
    s.merge({"m": e(2, 5, "r2")})
    cached = s.digest()
    gen = s._gen
    assert s.merge(s.snapshot()) == []                 # duplicate of what we hold
    assert s.merge({"m": e(0, 1, "r0")}) == []         # older version loses
    assert s.merge({}) == []
    assert s._gen == gen and s._digest_gen == gen
    assert s.digest() is cached


def test_hash_of_old_copy_does_not_overwrite_newer_cache(monkeypatch):
    # Simulates a write that lands while digest() hashes outside the lock.
    s = Store("r1")
    s.put("k", 1)
    real = store_module._hash_entries

    def hash_while_someone_writes(snapshot):
        s.put("late", 2)
        return real(snapshot)

    monkeypatch.setattr(store_module, "_hash_entries", hash_while_someone_writes)
    stale = s.digest()
    monkeypatch.setattr(store_module, "_hash_entries", real)
    assert s._digest_cache is None                   # the old copy's hash was not cached
    assert stale != fresh_hash(s)
    assert s.digest() == fresh_hash(s)


def test_digest_is_correct_after_concurrent_writes():
    s = Store("r1")
    done = threading.Event()
    errors = []

    def writer():
        try:
            for i in range(3000):
                s.put(f"k{i % 200}", i)
                if i % 3 == 0:
                    s.delete(f"k{(i * 7) % 200}")
                if i % 5 == 0:
                    s.merge({f"m{i % 50}": e(i, i + 1, "r2")})
        except Exception as exc:  # surfaced by the assert below
            errors.append(exc)
        finally:
            done.set()

    t = threading.Thread(target=writer)
    t.start()
    reads = 0
    while not done.is_set():
        assert len(s.digest()) == 32
        reads += 1
    t.join()
    assert not errors
    assert reads > 0
    assert s.digest() == fresh_hash(s)
    assert s.state_hash() == fresh_hash(s).hex()


# --- counters -------------------------------------------------------------------------

def test_counter_of_unknown_name_is_zero():
    assert Store("r1").counter("c") == 0


def test_counter_single_store():
    s = Store("r1")
    s.incr("c")
    s.incr("c", 5)
    s.incr("c", -2)
    assert s.counter("c") == 4
    assert s.get("ctr/c/r1") == 4


def test_counters_converge_across_two_stores():
    a, b = Store("a"), Store("b")
    for _ in range(3):
        a.incr("likes")
    a.incr("likes", -1)
    b.incr("likes", 10)
    b.incr("likes", -4)
    a.merge(b.snapshot())
    b.merge(a.snapshot())
    assert a.counter("likes") == b.counter("likes") == 2 + 6


def test_counter_increments_after_merge_keep_counting():
    a, b = Store("a"), Store("b")
    a.incr("c", 2)
    b.merge(a.snapshot())
    b.incr("c", 3)
    a.incr("c", 1)
    a.merge(b.snapshot())
    b.merge(a.snapshot())
    assert a.counter("c") == b.counter("c") == 6


def test_counters_with_different_names_are_independent():
    s = Store("r1")
    s.incr("a", 2)
    s.incr("ab", 5)
    assert s.counter("a") == 2
    assert s.counter("ab") == 5


# --- sets -----------------------------------------------------------------------------

def test_set_add_remove_members():
    s = Store("r1")
    assert s.set_members("tags") == set()
    s.set_add("tags", "x")
    s.set_add("tags", "y")
    s.set_add("tags", "x")
    assert s.set_members("tags") == {"x", "y"}
    s.set_remove("tags", "x")
    assert s.set_members("tags") == {"y"}
    assert s.get("set/tags/y") is True


def test_set_elements_may_contain_slash():
    s = Store("r1")
    s.set_add("paths", "a/b/c")
    assert s.set_members("paths") == {"a/b/c"}


def test_sets_with_prefix_names_are_independent():
    s = Store("r1")
    s.set_add("a", "1")
    s.set_add("ab", "2")
    assert s.set_members("a") == {"1"}
    assert s.set_members("ab") == {"2"}


def test_concurrent_add_and_remove_converge_to_higher_version():
    a, b = Store("a"), Store("b")
    a.set_add("s", "x")
    b.merge(a.snapshot())
    # Concurrent: A adds again, B removes. B's clock is higher, so the remove wins.
    b.incr("pad")  # advance B's clock past A's
    a_add = a.set_add("s", "x")
    b_rm = b.set_remove("s", "x")
    assert (b_rm.ts, b_rm.replica) > (a_add.ts, a_add.replica)
    a.merge(b.snapshot())
    b.merge(a.snapshot())
    assert a.set_members("s") == b.set_members("s") == set()


def test_concurrent_add_and_remove_add_wins_with_higher_version():
    a, b = Store("a"), Store("b")
    b.set_add("s", "x")
    a.merge(b.snapshot())
    a.incr("pad")
    b_rm = b.set_remove("s", "x")
    a_add = a.set_add("s", "x")
    assert (a_add.ts, a_add.replica) > (b_rm.ts, b_rm.replica)
    a.merge(b.snapshot())
    b.merge(a.snapshot())
    assert a.set_members("s") == b.set_members("s") == {"x"}


def test_concurrent_add_and_remove_equal_ts_broken_by_replica():
    a, b = Store("a"), Store("b")
    a_add = a.set_add("s", "x")  # ts 1, replica "a"
    b_rm = b.set_remove("s", "x")  # ts 1, replica "b" -> wins
    assert a_add.ts == b_rm.ts == 1
    a.merge(b.snapshot())
    b.merge(a.snapshot())
    assert a.set_members("s") == b.set_members("s") == set()


# --- name validation ------------------------------------------------------------------

@pytest.mark.parametrize("bad", ["a/b", "/", "x/", "", None])
def test_bad_names_raise(bad):
    s = Store("r1")
    for call in (lambda: s.incr(bad), lambda: s.counter(bad), lambda: s.set_add(bad, "x"),
                 lambda: s.set_remove(bad, "x"), lambda: s.set_members(bad)):
        with pytest.raises(ValueError):
            call()
    assert s.clock == 0


@pytest.mark.parametrize("bad", ["", None, 3])
def test_bad_set_elements_raise(bad):
    s = Store("r1")
    with pytest.raises(ValueError):
        s.set_add("s", bad)
    with pytest.raises(ValueError):
        s.set_remove("s", bad)
