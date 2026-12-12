"""Unit tests for the member table (plan phase 2), using a fake clock."""
from hypothesis import given, settings, strategies as st

from mini2.membership import Member, Membership

TIMEOUT = 5.0


def make(now_box: list[float] | None = None) -> tuple[Membership, list[float]]:
    """Return a Membership for "me" whose clock reads now_box[0], and the box to advance it."""
    box = now_box if now_box is not None else [100.0]
    return Membership("me", "127.0.0.1:1", TIMEOUT, now=lambda: box[0]), box


def rows(m: Membership) -> dict[str, tuple[str, int, bool]]:
    """Return {replica_id: (address, heartbeat, left)} for every row."""
    return {r.replica_id: (r.address, r.heartbeat, r.left) for r in m.table()}


# --- merge rule -----------------------------------------------------------------------

def test_new_row_is_accepted():
    m, _ = make()
    m.merge([Member("p", "h:2", 3)])
    assert rows(m)["p"] == ("h:2", 3, False)
    assert m.status_of("p") == "alive"


def test_higher_heartbeat_wins():
    m, _ = make()
    m.merge([Member("p", "h:2", 3)])
    m.merge([Member("p", "h:2", 4)])
    assert rows(m)["p"][1] == 4


def test_lower_or_equal_heartbeat_is_ignored():
    m, _ = make()
    m.merge([Member("p", "old:1", 5)])
    m.merge([Member("p", "new:1", 4)])
    m.merge([Member("p", "new:1", 5)])
    assert rows(m)["p"] == ("old:1", 5, False)


def test_equal_heartbeat_with_left_wins():
    m, _ = make()
    m.merge([Member("p", "h:2", 5)])
    m.merge([Member("p", "h:2", 5, left=True)])
    assert rows(m)["p"] == ("h:2", 5, True)
    assert m.status_of("p") == "left"


def test_equal_heartbeat_does_not_undo_left():
    m, _ = make()
    m.merge([Member("p", "h:2", 5, left=True)])
    m.merge([Member("p", "h:2", 5, left=False)])
    assert m.status_of("p") == "left"


def test_remote_rows_for_own_id_are_ignored():
    m, _ = make()
    m.merge([Member("me", "evil:9", 999, left=True)])
    assert rows(m)["me"] == ("127.0.0.1:1", 0, False)
    assert m.status_of("me") == "self"


def test_merge_copies_rows():
    m, _ = make()
    row = Member("p", "h:2", 1)
    m.merge([row])
    row.heartbeat = 50
    assert rows(m)["p"][1] == 1


def test_table_returns_copies_including_self_and_left():
    m, _ = make()
    m.merge([Member("p", "h:2", 1), Member("q", "h:3", 1, left=True)])
    table = m.table()
    assert {r.replica_id for r in table} == {"me", "p", "q"}
    table[0].heartbeat = 1234
    assert 1234 not in {r.heartbeat for r in m.table()}


# --- own row --------------------------------------------------------------------------

def test_tick_increments_own_heartbeat():
    m, _ = make()
    m.tick()
    m.tick()
    assert rows(m)["me"] == ("127.0.0.1:1", 2, False)


def test_mark_self_left_raises_heartbeat():
    m, _ = make()
    m.tick()
    m.mark_self_left()
    assert rows(m)["me"] == ("127.0.0.1:1", 2, True)
    assert m.status_of("me") == "self"


# --- failure detection ----------------------------------------------------------------

def test_stale_row_becomes_gone_then_alive_when_heartbeat_rises():
    m, now = make()
    m.merge([Member("p", "h:2", 1)])
    now[0] += TIMEOUT  # exactly at the timeout: still alive
    assert m.status_of("p") == "alive"
    now[0] += 0.001
    assert m.status_of("p") == "gone"
    assert [r.replica_id for r in m.gone_peers()] == ["p"]
    assert m.alive_peers() == []

    m.merge([Member("p", "h:2", 1)])  # same heartbeat: no rise, stays gone
    assert m.status_of("p") == "gone"

    m.merge([Member("p", "h:2", 2)])
    assert m.status_of("p") == "alive"
    assert [r.replica_id for r in m.alive_peers()] == ["p"]
    assert m.gone_peers() == []


def test_only_rises_reset_the_timer():
    m, now = make()
    m.merge([Member("p", "h:2", 1)])
    for _ in range(10):
        now[0] += 1.0
        m.merge([Member("p", "h:2", 1)])  # repeated stale gossip
    assert m.status_of("p") == "gone"


def test_left_rows_and_self_are_never_alive_or_gone():
    m, now = make()
    m.merge([Member("live", "h:2", 1), Member("bye", "h:3", 1, left=True)])
    assert {r.replica_id for r in m.alive_peers()} == {"live"}
    assert m.gone_peers() == []
    now[0] += TIMEOUT * 10
    assert {r.replica_id for r in m.gone_peers()} == {"live"}
    assert m.alive_peers() == []
    assert m.statuses() == {"me": "self", "live": "gone", "bye": "left"}


def test_left_row_stays_left_forever():
    m, now = make()
    m.merge([Member("bye", "h:3", 4, left=True)])
    now[0] += 1e6
    m.merge([Member("bye", "h:3", 3)])  # stale gossip from before the leave
    assert m.status_of("bye") == "left"


# --- CRDT properties ------------------------------------------------------------------

member_rows = st.lists(
    st.builds(Member,
              replica_id=st.sampled_from(["me", "a", "b", "c"]),
              address=st.sampled_from(["h:1", "h:2"]),
              heartbeat=st.integers(min_value=0, max_value=5),
              left=st.booleans()),
    max_size=8,
)


def key_set(m: Membership) -> set[tuple[str, int, bool]]:
    """Return the (replica_id, heartbeat, left) set the plan compares for table equality."""
    return {(r.replica_id, r.heartbeat, r.left) for r in m.table()}


@settings(deadline=None)
@given(member_rows, member_rows)
def test_table_merge_is_commutative(a, b):
    ab, _ = make()
    ab.merge(a)
    ab.merge(b)
    ba, _ = make()
    ba.merge(b)
    ba.merge(a)
    assert key_set(ab) == key_set(ba)


@settings(deadline=None)
@given(member_rows, member_rows)
def test_table_merge_is_idempotent(a, b):
    m, _ = make()
    m.merge(a)
    m.merge(b)
    once = key_set(m)
    m.merge(b)
    m.merge(a)
    m.merge(m.table())
    assert key_set(m) == once
