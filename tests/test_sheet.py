"""Tests for the spreadsheet demo (SPREADSHEET_DEMO_DESIGN.md §9): keys, changes, drawing, live windows.

A window is tested without a terminal: `press` and `refresh` are what its loop calls, and `render` returns
the screen as text.
"""
import re
import socket
import time
from types import SimpleNamespace

import pytest

import sheet
from helpers import free_port, make_nodes, wait_until
from sheet import PREFIX, Sheet, decode_keys, find_changes, fit, is_cut_off, name_peers, peer_states
from test_replication import wait_all_alive

HOSTS = ["10.0.0.1:50051", "10.0.0.2:50051", "10.0.0.3:50051",
         "10.0.0.1:50052", "10.0.0.2:50052", "10.0.0.3:50052"]


def window(node, name: str = "1a") -> Sheet:
    """Return a window on node that has read the grid once."""
    view = Sheet(name, {node.address: name}, "grpc")
    sheet.refresh(view, node, time.monotonic())
    return view


def type_keys(view: Sheet, node, *keys: str) -> None:
    """Press keys the way the main loop does; a key of several characters is either a name or text."""
    names = {*sheet.ESCAPES.values(), *sheet.CONTROLS.values()}
    for key in keys:
        for part in [key] if key in names else key:
            assert sheet.press(view, node, part)
            sheet.refresh(view, node, time.monotonic())


def plain(view: Sheet) -> list[str]:
    """Return the screen without its colors."""
    return [re.sub(r"\x1b\[[0-9;]*m", "", line) for line in sheet.render(view, 80, 24)]


# --- which peer -------------------------------------------------------------------------------------

def test_names_follow_the_hosts_file_order():
    assert list(name_peers(HOSTS).values()) == ["1a", "2a", "3a", "1b", "2b", "3b"]
    assert list(name_peers(sheet.LOCAL_ADDRESSES).values()) == ["1a", "1b", "1c", "1d", "1e", "1f"]


def test_the_next_window_takes_the_next_free_address():
    names = name_peers([f"127.0.0.1:{free_port()}" for _ in range(2)])
    first = sheet.start_node(names, list(names), "grpc")
    try:
        second = sheet.start_node(names, list(names), "grpc")
        try:
            assert [names[first.address], names[second.address]] == ["1a", "1b"]
            wait_until(lambda: any(m["status"] == "alive" for m in first.status()["members"]), timeout=5.0,
                       message="the first window to see the second")
            with pytest.raises(RuntimeError, match="1a, 1b"):
                sheet.start_node(names, list(names), "grpc")
        finally:
            second.stop()
    finally:
        first.stop()


def test_choosing_from_a_hosts_file(tmp_path):
    hosts = tmp_path / "hosts.txt"
    parse = lambda *extra: sheet.argparse.Namespace(  # noqa: E731
        **{"hosts": str(hosts), "local": False, "peer": None, **dict(extra)})
    assert sheet.choose(parse())[1] == sheet.LOCAL_ADDRESSES  # no file: run locally
    hosts.write_text("127.0.0.1:50051\n192.0.2.7:50051\n127.0.0.1:50052\n", encoding="utf-8")
    assert sheet.choose(parse())[1] == ["127.0.0.1:50051", "127.0.0.1:50052"]
    assert sheet.choose(parse(("peer", "2a")))[1] == ["192.0.2.7:50051"]
    with pytest.raises(ValueError, match="no peer '9z'"):
        sheet.choose(parse(("peer", "9z")))
    hosts.write_text("192.0.2.7:50051\n", encoding="utf-8")  # an address reserved for documentation
    with pytest.raises(ValueError, match="--local"):
        sheet.choose(parse())
    assert sheet.choose(parse(("local", True)))[1] == sheet.LOCAL_ADDRESSES


def test_peer_states_and_being_cut_off():
    names = name_peers(HOSTS)

    def states(**statuses) -> dict[str, str]:
        by_name = {name: address for address, name in names.items()}
        rows = [{"address": by_name["1a"], "status": "self"}]
        for name, history in statuses.items():
            rows += [{"address": by_name[name.lstrip("p")], "status": s} for s in history.split()]
        return peer_states(rows, names, "1a")

    restarted = states(p1b="gone alive", p2a="gone left", p3a="alive gone")
    assert restarted == {"1a": "you", "1b": "online", "2a": "left", "3a": "online", "2b": "absent",
                         "3b": "absent"}
    assert not is_cut_off(states(), "1a")  # alone so far
    assert not is_cut_off(states(p1b="alive", p2a="gone", p3a="alive"), "1a")
    assert is_cut_off(states(p1b="alive", p2a="gone", p3a="gone"), "1a")  # only our own laptop is left
    assert not is_cut_off(states(p2a="left", p3a="left"), "1a")  # they said goodbye


# --- keys -------------------------------------------------------------------------------------------

def test_decode_keys():
    assert decode_keys("a\x1b[A\x1bOB\x1b[3~\r\x7f\x1b") == ["a", "up", "down", "delete", "enter",
                                                             "backspace", "escape"]
    assert decode_keys("é€\x11") == ["é", "€", "quit"]
    # Function keys, paste markers, color codes and control characters must not type anything.
    assert decode_keys("\x1b[200~x\x1b[31m\x07\x1b[201~\x1bOP\x1b[15~") == ["x"]


def test_windows_arrow_keys(monkeypatch):
    """Windows sends an arrow as two characters, and kbhit() does not report the second one."""
    typed = ["a", "\xe0H", "\xe0P", "\xe0K", "\xe0M", "\xe0S", "\x00H", "\x00;", "\r", "\x11", "\xe0H"]
    held_back = []

    def getwch() -> str:
        if held_back:
            return held_back.pop()
        first, *rest = typed.pop(0)
        held_back.extend(rest)
        return first

    keyboard = SimpleNamespace(kbhit=lambda: bool(typed), getwch=getwch)
    monkeypatch.setattr(sheet, "msvcrt", keyboard, raising=False)
    monkeypatch.setattr(sheet, "os", SimpleNamespace(name="nt"))
    keys = []
    for _ in range(20):  # more reads than there are keys
        keys += decode_keys(sheet.read_input(0.0))
    assert keys == ["a", "up", "down", "left", "right", "delete", "up", "enter", "quit", "up"]


def test_editing_a_cell():
    with make_nodes(1) as (node,):
        view = window(node)
        type_keys(view, node, "Cables", "enter")
        assert node.get(PREFIX + "A1") == {"v": "Cables", "by": "1a"} and view.selected == "A2"
        type_keys(view, node, "12", "right")  # an arrow also saves
        assert node.get(PREFIX + "A2") == {"v": "12", "by": "1a"} and view.selected == "B2"
        type_keys(view, node, "oops", "escape")
        assert node.get(PREFIX + "B2") is None and view.editing is None

        type_keys(view, node, "up", "left")
        clock = node.status()["clock"]
        type_keys(view, node, "enter", "enter")  # opened and saved unchanged: no write
        assert node.status()["clock"] == clock and view.selected == "A2"
        type_keys(view, node, "up", "enter", "backspace", "enter")
        assert node.get(PREFIX + "A1")["v"] == "Cable"

        type_keys(view, node, "up", "delete")
        assert node.get(PREFIX + "A1") is None and node.status()["tombstone_count"] == 1
        type_keys(view, node, "delete")  # already empty: no second tombstone
        assert node.status()["clock"] == clock + 2
        assert not sheet.press(view, node, "quit")


def test_the_cursor_stays_on_the_grid_and_text_is_limited():
    with make_nodes(1) as (node,):
        view = window(node)
        type_keys(view, node, "up", "left")
        assert view.selected == "A1"
        type_keys(view, node, *["down"] * 20, *["right"] * 20)
        assert view.selected == "F10"
        type_keys(view, node, "x" * 100, "enter")
        assert len(node.get(PREFIX + "F10")["v"]) == sheet.MAX_TEXT


# --- changes and drawing ----------------------------------------------------------------------------

def test_find_changes():
    old = {"A1": ("1", "1a"), "B1": ("2", "1a"), "C1": ("3", "1a")}
    new = {"A1": ("1", "1a"), "B1": ("9", "2a"), "D1": ("4", "2a")}
    assert find_changes(old, new) == [("B1", "changed"), ("C1", "cleared"), ("D1", "added")]
    assert find_changes(new, new) == []


def test_changes_light_up_for_a_while_but_not_on_joining():
    with make_nodes(1) as (node,):
        node.put(PREFIX + "A1", {"v": "old", "by": "2a"})
        view = window(node)
        assert view.lit == {} and not view.feed and "old" in plain(view)[4]
        node.put(PREFIX + "A1", {"v": "new", "by": "2a"})
        node.put(PREFIX + "B1", {"v": "7", "by": "3a"})
        now = time.monotonic()
        sheet.refresh(view, node, now)
        assert {cell: kind for cell, (kind, _) in view.lit.items()} == {"A1": "changed", "B1": "added"}
        assert "~new" in plain(view)[4] and "+        7" in plain(view)[4]
        assert any("2a  changed A1   old → new" in line for line in plain(view))
        node.delete(PREFIX + "B1")
        sheet.refresh(view, node, now + 1)
        assert view.lit["B1"][0] == "cleared" and "│-" in plain(view)[4]
        sheet.refresh(view, node, now + sheet.HIGHLIGHT + 0.1)
        assert set(view.lit) == {"B1"}  # A1 has expired, the clear came later
        sheet.refresh(view, node, now + 1 + sheet.HIGHLIGHT + 0.1)
        assert view.lit == {}


def test_every_screen_fits_the_window():
    with make_nodes(1) as (node,):
        for cell in sheet.CELLS:
            node.put(PREFIX + cell, {"v": "日本語 long text " * 3, "by": "1a"})
        view = window(node)
        for cell in sheet.CELLS:
            node.put(PREFIX + cell, {"v": "y" * 60, "by": "1a"})
        sheet.refresh(view, node, time.monotonic())
        view.peers = {name: "absent" for name in name_peers(HOSTS).values()}
        view.cut_off, view.editing = True, "z" * 60
        screen = plain(view)
        assert len(screen) == sheet.MIN_HEIGHT <= 24 and sheet.MIN_WIDTH <= 80
        assert max(len(line) for line in screen) <= 80
        assert {len(line) for line in screen[4:14]} == {sheet.MIN_WIDTH}  # the grid's edges line up
        assert screen[-1].rstrip().endswith("Ctrl-Q quit")
        small = sheet.render(view, 40, 10)
        assert len(small) <= 10 and max(map(len, small)) < 40


def test_fit_counts_terminal_columns():
    assert fit("abc", 5) == "abc  " and fit("42", 5, right=True) == "   42"
    assert fit("abcdef", 5) == "abcd…"
    assert fit("日本語", 5) == "日本…" and fit("日本語", 6) == "日本語"


def test_text_from_others_cannot_control_the_terminal():
    with make_nodes(1) as (node,):
        node.put(PREFIX + "A1", {"v": "\x1b[2Jboo\r\n", "by": "\x1b[31m2a"})
        node.put(PREFIX + "B1", 42)  # not written by this program
        node.put(PREFIX + "C1", None)
        view = window(node)
        assert view.cells == {"A1": ("[2Jboo", "[31m2a"), "B1": ("42", "?")}
        assert "\x1b[2J" not in "".join(sheet.render(view, 80, 24))


# --- several windows --------------------------------------------------------------------------------

def refresh_all(pairs) -> None:
    for view, node in pairs:
        sheet.refresh(view, node, time.monotonic())


@pytest.mark.parametrize("transport", ["grpc", "shm"])
def test_an_edit_appears_in_the_other_windows(transport):
    with make_nodes(3, transport=transport) as nodes:
        wait_all_alive(nodes)
        pairs = [(window(node, name), node) for node, name in zip(nodes, ("1a", "1b", "1c"))]
        type_keys(*pairs[0], "hello", "enter")

        def arrived(kind: str) -> bool:
            refresh_all(pairs)
            return all(view.lit.get("A1", ("",))[0] == kind for view, _ in pairs)

        wait_until(lambda: arrived("added"), timeout=2.0, message="the edit to light up everywhere")
        assert all(view.cells["A1"] == ("hello", "1a") for view, _ in pairs)
        type_keys(*pairs[1], "delete")
        wait_until(lambda: arrived("cleared"), timeout=2.0, message="the clear to light up everywhere")
        for view, _ in pairs:
            view.status_due = 0.0
        refresh_all(pairs)
        assert len({view.code for view, _ in pairs}) == 1


def test_both_sides_of_a_partition_keep_editing_and_then_agree(monkeypatch):
    """The demo's main scene, with the network cut simulated by making every RPC fail."""
    with make_nodes(2) as (a, b):
        wait_all_alive([a, b])
        names = {a.address: "1a", b.address: "2a"}
        left, right = Sheet("1a", names, "grpc"), Sheet("2a", names, "grpc")
        pairs = [(left, a), (right, b)]
        refresh_all(pairs)
        with monkeypatch.context() as cut:
            for node in (a, b):
                cut.setattr(node, "_call", lambda *args, **kwargs: None)

            def both_cut_off() -> bool:
                left.status_due = right.status_due = 0.0
                refresh_all(pairs)
                return left.cut_off and right.cut_off

            wait_until(both_cut_off, timeout=5.0, message="both windows to say they are cut off")
            type_keys(left, a, "both-1", "enter", "only-1", "enter", "more", "enter")
            type_keys(right, b, "both-2", "right", "only-2", "enter")
            assert left.code != right.code

        def agree() -> bool:
            left.status_due = right.status_due = 0.0
            refresh_all(pairs)
            return left.cells == right.cells and left.code == right.code and not left.cut_off

        wait_until(agree, timeout=10.0, message="both windows to show the same grid")
        # "both" was the first write after the cut on both sides, so the replica id broke the tie.
        assert left.cells["A1"][0] in ("both-1", "both-2")
        assert (left.cells["A2"][0], left.cells["B1"][0]) == ("only-1", "only-2")
        assert "B1" in left.lit and "A2" in right.lit  # the missed edits light up


def test_answers():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        assert sheet.answers(f"127.0.0.1:{listener.getsockname()[1]}")
    assert not sheet.answers(f"127.0.0.1:{free_port()}")
