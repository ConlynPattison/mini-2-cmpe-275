"""Property tests (plan phase 1): the LWW map is a state-based CRDT.

Merge must be commutative, associative and idempotent, and stores that have all seen each other must
end with identical maps and counters, whatever the order of writes and merges. The cached digest of
Variation 1 (V1 plan §5) must always equal a from-scratch hash of the current map.
"""
import hashlib
import json

from hypothesis import given, settings, strategies as st

from mini2.store import Entry, Store

KEYS = ["a", "b", "c", "d", "e"]
REPLICAS = ["r1", "r2", "r3"]


def make_entry(key: str, ts: int, replica: str) -> Entry:
    """Build the one entry a real system could hold for this (key, ts, replica) version.

    A version identifies exactly one write, so the value (or tombstone) is derived from it.
    Generating different values for one version would describe something that cannot happen, and
    would make merge look non-commutative when the tie is broken by "keep mine".
    """
    if (ts + int(replica[1:])) % 4 == 0:
        return Entry(None, ts, replica)
    return Entry(json.dumps(f"{key}:{ts}:{replica}").encode("utf-8"), ts, replica)


entry_maps = st.dictionaries(
    st.sampled_from(KEYS),
    st.tuples(st.integers(min_value=1, max_value=6), st.sampled_from(REPLICAS)),
    max_size=len(KEYS),
).map(lambda d: {k: make_entry(k, ts, r) for k, (ts, r) in d.items()})


def store_from(entries: dict[str, Entry]) -> Store:
    """Return a fresh store holding exactly the given entries."""
    s = Store("self")
    s.merge(entries)
    return s


@settings(deadline=None)
@given(entry_maps, entry_maps)
def test_merge_is_commutative(a, b):
    ab = store_from(a)
    ab.merge(b)
    ba = store_from(b)
    ba.merge(a)
    assert ab.snapshot() == ba.snapshot()
    assert ab.state_hash() == ba.state_hash()


@settings(deadline=None)
@given(entry_maps, entry_maps, entry_maps)
def test_merge_is_associative(a, b, c):
    left = store_from(a)
    left.merge(b)
    left.merge(c)

    bc = store_from(b)
    bc.merge(c)
    right = store_from(a)
    right.merge(bc.snapshot())

    assert left.snapshot() == right.snapshot()


@settings(deadline=None)
@given(entry_maps, entry_maps)
def test_merge_is_idempotent(a, b):
    s = store_from(a)
    s.merge(b)
    snap = s.snapshot()
    assert s.merge(b) == []
    assert s.merge(snap) == []
    assert s.snapshot() == snap


def ops_for(n: int) -> st.SearchStrategy:
    """Generate up to 40 operations on n stores, interleaving writes and pairwise merges.

    Each operation is ("put", i, key, value), ("del", i, key), or ("merge", i, j), where a merge
    copies store j's snapshot into store i.
    """
    store = st.integers(min_value=0, max_value=n - 1)
    put = st.tuples(st.just("put"), store, st.sampled_from(KEYS), st.integers(-100, 100))
    delete = st.tuples(st.just("del"), store, st.sampled_from(KEYS))
    merge = st.tuples(st.just("merge"), store, store)
    return st.lists(st.one_of(put, delete, merge), max_size=40)


def all_pairs_in_random_order(n: int) -> st.SearchStrategy:
    """Generate every ordered pair (i, j), i != j, of n stores in a random order.

    Merging along all of them means every store merges directly from every other once. That is
    enough to converge: the highest version of each key stays on its holder until every other
    store has merged from it.
    """
    pairs = [(i, j) for i in range(n) for j in range(n) if i != j]
    return st.permutations(pairs)


@st.composite
def scenario(draw) -> tuple:
    """Generate (n stores, interleaved write/merge ops, final all-pairs merge order)."""
    n = draw(st.integers(min_value=2, max_value=5))
    return n, draw(ops_for(n)), draw(all_pairs_in_random_order(n))


@settings(deadline=None)
@given(scenario())
def test_stores_converge_after_everyone_sees_everyone(sc):
    n, ops, final_pairs = sc
    stores = [Store(f"s{i}") for i in range(n)]
    for op in ops:
        if op[0] == "put":
            stores[op[1]].put(op[2], op[3])
        elif op[0] == "del":
            stores[op[1]].delete(op[2])
        else:
            stores[op[1]].merge(stores[op[2]].snapshot())
    # Every store merges directly from every other store once, in a random order.
    for i, j in final_pairs:
        stores[i].merge(stores[j].snapshot())
    hashes = {s.state_hash() for s in stores}
    assert len(hashes) == 1


@st.composite
def counter_scenario(draw) -> tuple:
    """Generate (n stores, interleaved increment/merge ops, final all-pairs merge order)."""
    n = draw(st.integers(min_value=2, max_value=5))
    store = st.integers(min_value=0, max_value=n - 1)
    incr = st.tuples(st.just("incr"), store, st.integers(-5, 5))
    merge = st.tuples(st.just("merge"), store, store)
    ops = draw(st.lists(st.one_of(incr, merge), max_size=60))
    return n, ops, draw(all_pairs_in_random_order(n))


@settings(deadline=None)
@given(counter_scenario())
def test_counter_equals_true_total_after_full_merge(sc):
    n, ops, final_pairs = sc
    stores = [Store(f"s{i}") for i in range(n)]
    total = 0
    for op in ops:
        if op[0] == "incr":
            stores[op[1]].incr("c", op[2])
            total += op[2]
        else:
            stores[op[1]].merge(stores[op[2]].snapshot())
    for i, j in final_pairs:
        stores[i].merge(stores[j].snapshot())
    assert [s.counter("c") for s in stores] == [total] * n


def scratch_hash(s: Store) -> bytes:
    """Hash s's snapshot from scratch in the plan §6.1 format, independently of the store's cache."""
    h = hashlib.sha256()
    snap = s.snapshot()
    for key in sorted(snap):
        e = snap[key]
        row = [key, e.ts, e.replica, None if e.value is None else e.value.hex()]
        h.update(json.dumps(row, separators=(",", ":")).encode("ascii") + b"\n")
    return h.digest()


digest_ops = st.lists(st.one_of(
    st.tuples(st.just("put"), st.sampled_from(KEYS), st.integers(-100, 100)),
    st.tuples(st.just("del"), st.sampled_from(KEYS)),
    st.tuples(st.just("incr"), st.integers(-5, 5)),
    st.tuples(st.just("merge"), entry_maps),
    st.tuples(st.just("digest"),),
), max_size=40)


@settings(deadline=None)
@given(digest_ops)
def test_digest_always_equals_a_from_scratch_hash(ops):
    s = Store("self")  # not in REPLICAS, so local writes never reuse a generated version
    for op in ops:
        if op[0] == "put":
            s.put(op[1], op[2])
        elif op[0] == "del":
            s.delete(op[1])
        elif op[0] == "incr":
            s.incr("c", op[1])
        elif op[0] == "merge":
            s.merge(op[1])
        else:
            assert s.digest() == scratch_hash(s)
    assert s.digest() == scratch_hash(s)
    assert s.state_hash() == scratch_hash(s).hex()
