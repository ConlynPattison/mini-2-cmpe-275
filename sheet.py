"""A shared spreadsheet in the terminal, built on mini2 (demo; .claude/plan/SPREADSHEET_DEMO_DESIGN.md).

Run the same command once per terminal window, on every laptop:

    python sheet.py

Each window is one peer with its own full copy of the grid. An edit applies locally at once and reaches
the others by push or sync, so editing keeps working while the network is down. Cells light up for a
moment when they change, whoever changed them.

The demo uses only the public API of `Node`. The library has no change notifications, so the main loop
reads all cells ten times a second and compares them with the previous values. What is on the screen is
always this process's local copy and may be behind the others; when two windows show the same sheet code,
their copies are identical.

Cells are stored under `sheet/demo/cell/<name>` as `{"v": <text>, "by": <writer's name>}`. Clearing a cell
deletes its key.

Examples:
    python sheet.py                     # find this laptop in hosts.txt, or run locally without one
    python sheet.py --local             # ignore hosts.txt: all windows on this machine
    python sheet.py --peer 2b           # choose the peer instead of taking the first free one
"""
import argparse
import os
import platform
import re
import socket
import sys
import time
import unicodedata
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path

# Before gRPC is loaded: its messages about unreachable peers are expected here and would fill the log.
os.environ.setdefault("GRPC_VERBOSITY", "NONE")

from mini2 import Node  # noqa: E402
from peer import read_hosts  # noqa: E402
from tools.netcheck import local_ips  # noqa: E402

if os.name == "nt":
    import ctypes
    import msvcrt
else:
    import select
    import termios
    import tty

ROOT = Path(__file__).resolve().parent
COLUMNS, ROWS = "ABCDEF", 10
CELLS = [f"{column}{row}" for row in range(1, ROWS + 1) for column in COLUMNS]
PREFIX = "sheet/demo/cell/"
LOCAL_ADDRESSES = [f"127.0.0.1:{port}" for port in range(50051, 50057)]

POLL_EVERY = 0.1  # seconds between reads of the grid
STATUS_EVERY = 1.0  # seconds between updates of the peer line
HIGHLIGHT = 2.5  # seconds a changed cell stays lit
PROBE_TIMEOUT = 0.3  # Windows does not refuse connections to closed ports promptly (finding F1)

CELL_WIDTH = 11  # one mark, nine characters of text, one mark
MAX_TEXT = 60  # characters in one cell
FEED_LINES = 5
MIN_WIDTH, MIN_HEIGHT = 5 + len(COLUMNS) * (CELL_WIDTH + 1), 23

# Terminal styles (SGR codes)
BOLD, DIM, REVERSE = "1", "90", "7"
GREEN, YELLOW, RED, CYAN = "32", "33", "31", "36"
# How each kind of change looks: mark, cell style, style in the list of changes
KINDS = {"added": ("+", "1;30;42", GREEN), "changed": ("~", "1;30;43", YELLOW),
         "cleared": ("-", "1;97;41", RED)}
PEER_LOOKS = {"you": ("●", CYAN), "online": ("●", GREEN), "offline": ("○", RED), "left": ("–", DIM),
              "absent": ("·", DIM)}
HELP = "Arrows move  Type to edit  Enter save  Esc cancel  Del clear  Ctrl-Q quit"

ESCAPES = {"\x1b[A": "up", "\x1b[B": "down", "\x1b[C": "right", "\x1b[D": "left", "\x1b[3~": "delete"}
CONTROLS = {"\r": "enter", "\n": "enter", "\t": "tab", "\x1b": "escape", "\x7f": "backspace",
            "\x08": "backspace", "\x03": "quit", "\x11": "quit"}
# What Windows reports after a \x00 or \xe0 prefix, as the sequences other terminals send
WINDOWS_KEYS = {"H": "\x1b[A", "P": "\x1b[B", "M": "\x1b[C", "K": "\x1b[D", "S": "\x1b[3~"}


@dataclass
class Sheet:
    """Everything one window shows. Used by the main thread only.

    `cells` maps a cell name to (text, writer), without the empty cells; None until the first read.
    """

    me: str
    names: dict[str, str]  # address -> peer name, in hosts-file order
    transport: str
    cells: dict[str, tuple[str, str]] | None = None
    lit: dict[str, tuple[str, float]] = field(default_factory=dict)  # cell -> (kind, time it ends)
    feed: deque = field(default_factory=lambda: deque(maxlen=FEED_LINES))  # (style, line), newest first
    row: int = 0
    column: int = 0
    editing: str | None = None  # the text typed so far, or None when only moving around
    peers: dict[str, str] = field(default_factory=dict)  # name -> a key of PEER_LOOKS
    cut_off: bool = False
    code: str = ""
    status_due: float = 0.0

    @property
    def selected(self) -> str:
        """Return the name of the cell under the cursor."""
        return f"{COLUMNS[self.column]}{self.row + 1}"


# --- which peer this window is ----------------------------------------------------------------------

def name_peers(addresses: list[str]) -> dict[str, str]:
    """Return {address: name}: laptops numbered and their processes lettered in file order (1a, 2a, 1b)."""
    laptops: dict[str, int] = {}
    names = {}
    for address in addresses:
        ip = address.rsplit(":", 1)[0]
        laptop = laptops.setdefault(ip, len(laptops) + 1)
        letter = chr(ord("a") + sum(other.rsplit(":", 1)[0] == ip for other in names))
        names[address] = f"{laptop}{letter}"
    return names


def answers(address: str) -> bool:
    """Return True if something accepts connections at address."""
    ip, port = address.rsplit(":", 1)
    try:
        socket.create_connection((ip, int(port)), timeout=PROBE_TIMEOUT).close()
        return True
    except OSError:
        return False


def start_node(names: dict[str, str], candidates: list[str], transport: str) -> Node:
    """Start a node on the first candidate address that is free and join the others.

    Addresses that answer are tried first as seeds, because waiting for ones that are not running yet
    takes up to two seconds each. All of them stay in the list: the library goes back to it when it has
    lost everyone.

    Raises:
        RuntimeError: Every candidate is in use.
    """
    with ThreadPoolExecutor(max_workers=len(names)) as pool:
        running = dict(zip(names, pool.map(answers, names)))
    seeds = sorted(names, key=lambda address: not running[address])  # stable: keeps the file's order
    for address in candidates:
        if running[address]:
            continue
        ip, port = address.rsplit(":", 1)
        # Loopback only when running locally, so that no firewall asks.
        host = ip if ip.startswith("127.") else "0.0.0.0"
        node = Node(port=int(port), host=host, advertise=address, seeds=seeds, transport=transport)
        try:
            node.start()
            return node
        except RuntimeError:  # another window took the port a moment ago
            node.stop()
        except BaseException:  # Ctrl-C while joining
            node.stop()
            raise
    raise RuntimeError(f"already running here: {', '.join(names[a] for a in candidates)}")


# --- the grid ---------------------------------------------------------------------------------------

def clean(text: str) -> str:
    """Drop characters that do not print. Text from other peers must not be able to control the terminal."""
    return "".join(ch for ch in text if ch.isprintable())


def read_cells(node: Node) -> dict[str, tuple[str, str]]:
    """Return the non-empty cells of the local copy as {cell: (text, writer)}."""
    cells = {}
    for cell in CELLS:
        value = node.get(PREFIX + cell)
        if isinstance(value, dict):
            cells[cell] = (clean(str(value.get("v", ""))), clean(str(value.get("by", "?"))))
        elif value is not None:  # written by something else, such as peer.py
            cells[cell] = (clean(str(value)), "?")
    return cells


def find_changes(old: dict, new: dict) -> list[tuple[str, str]]:
    """Return (cell, kind) for every cell that differs, in grid order; kind is a key of KINDS."""
    changes = []
    for cell in CELLS:
        before, after = old.get(cell), new.get(cell)
        if before != after:
            changes.append((cell, "added" if before is None else "cleared" if after is None else "changed"))
    return changes


def peer_states(members: list[dict], names: dict[str, str], me: str) -> dict[str, str]:
    """Return {peer name: state} for the peer line, from `Node.status()["members"]`.

    A restarted process is a new member at the same address, and the old row stays `gone` forever. So any
    alive row counts first, and otherwise the one that was learned last.
    """
    states = {name: "absent" for name in names.values()}
    for member in members:
        name = names.get(member["address"], member["address"])
        state = {"alive": "online", "gone": "offline", "left": "left", "self": "you"}[member["status"]]
        if states.get(name) != "online":
            states[name] = state
    states[me] = "you"
    return states


def is_cut_off(states: dict[str, str], me: str) -> bool:
    """Return True if peers are missing and nobody is left on another laptop (or at all, with one laptop).

    Two processes on an unplugged laptop still see each other, and should still report being cut off.
    """
    laptop = me.rstrip("abcdefghijklmnopqrstuvwxyz")
    seen = {name: state for name, state in states.items() if state in ("online", "offline")}
    others = {name: state for name, state in seen.items() if not name.startswith(laptop)} or seen
    return bool(others) and "online" not in others.values()


def refresh(sheet: Sheet, node: Node, now: float) -> None:
    """Read the local copy and note what changed since the last read; now is a time.monotonic() value.

    The first read only sets the starting point, so joining does not light up the whole grid.
    """
    cells = read_cells(node)
    changes = [] if sheet.cells is None else find_changes(sheet.cells, cells)
    for cell, kind in changes:
        sheet.lit[cell] = (kind, now + HIGHLIGHT)
        before = sheet.cells.get(cell, ("", ""))[0]
        after, writer = cells.get(cell, ("", ""))  # a cleared cell does not say who cleared it
        text = {"added": after, "changed": f"{before} → {after}", "cleared": before}[kind]
        sheet.feed.appendleft((KINDS[kind][2], f"{time.strftime('%H:%M:%S')}  {writer:<3} {kind:<8}{cell:<4} "
                                               f"{text}"))
    sheet.cells = cells
    sheet.lit = {cell: (kind, end) for cell, (kind, end) in sheet.lit.items() if end > now}
    if changes or now >= sheet.status_due:
        status = node.status()
        sheet.peers = peer_states(status["members"], sheet.names, sheet.me)
        sheet.cut_off = is_cut_off(sheet.peers, sheet.me)
        sheet.code = status["state_hash"][:6]
        sheet.status_due = now + STATUS_EVERY


# --- keys -------------------------------------------------------------------------------------------

def decode_keys(text: str) -> list[str]:
    """Split terminal input into keys: single characters as they are, other keys by name.

    Unknown escape sequences are dropped, so that a stray function key does not type into a cell.
    """
    keys = []
    for token in re.findall(r"\x1b(?:\[[0-9;?]*[@-~]|O.)|.", text, re.DOTALL):
        if len(token) > 1:
            token = token.replace("\x1bO", "\x1b[")  # arrows in the terminal's "application" mode
            if token in ESCAPES:
                keys.append(ESCAPES[token])
        elif token in CONTROLS:
            keys.append(CONTROLS[token])
        elif token.isprintable():
            keys.append(token)
    return keys


def save(sheet: Sheet, node: Node) -> None:
    """Write the text being edited to the selected cell, if it differs; empty text clears the cell."""
    text, sheet.editing = sheet.editing.strip(), None
    current = sheet.cells.get(sheet.selected)
    if not text:
        clear(sheet, node)
    elif current is None or current[0] != text:
        node.put(PREFIX + sheet.selected, {"v": text, "by": sheet.me})


def clear(sheet: Sheet, node: Node) -> None:
    """Delete the selected cell. Does nothing if it is empty, to avoid pointless tombstones."""
    if sheet.selected in sheet.cells:
        node.delete(PREFIX + sheet.selected)


def press(sheet: Sheet, node: Node, key: str) -> bool:
    """Handle one key; return False when it asks to quit. Writes return without waiting for the network."""
    moves = {"up": (-1, 0), "down": (1, 0), "left": (0, -1), "right": (0, 1), "tab": (0, 1)}
    if key == "quit":
        return False
    if key in moves or (key == "enter" and sheet.editing is not None):
        if sheet.editing is not None:
            save(sheet, node)
        down, right = moves.get(key, (1, 0))  # like other spreadsheets, Enter continues below
        sheet.row = min(max(sheet.row + down, 0), ROWS - 1)
        sheet.column = min(max(sheet.column + right, 0), len(COLUMNS) - 1)
    elif key == "enter":
        sheet.editing = sheet.cells.get(sheet.selected, ("", ""))[0]
    elif key == "escape":
        sheet.editing = None
    elif key in ("delete", "backspace"):  # the key labelled "delete" on a Mac sends backspace
        if sheet.editing is None:
            clear(sheet, node)
        elif key == "backspace":
            sheet.editing = sheet.editing[:-1]
    elif len(key) == 1:
        sheet.editing = ((sheet.editing or "") + key)[:MAX_TEXT]
    return True


# --- drawing ----------------------------------------------------------------------------------------

def paint(text: str, style: str) -> str:
    return f"\x1b[{style}m{text}\x1b[0m"


def char_width(ch: str) -> int:
    """Return how many terminal columns a character takes."""
    if unicodedata.combining(ch):
        return 0
    return 2 if unicodedata.east_asian_width(ch) in "WF" else 1


def fit(text: str, width: int, right: bool = False) -> str:
    """Pad or shorten text to exactly width columns; shortened text ends in an ellipsis."""
    used = sum(map(char_width, text))
    if used > width:
        kept, used = "", 1
        for ch in text:
            if used + char_width(ch) > width:
                break
            kept, used = kept + ch, used + char_width(ch)
        text = kept + "…"
    padding = " " * (width - used)
    return padding + text if right else text + padding


def is_number(text: str) -> bool:
    return re.fullmatch(r"[-+]?[0-9][0-9.,]*%?", text) is not None


def draw_cell(sheet: Sheet, cell: str) -> str:
    """Return one cell, CELL_WIDTH wide, with its highlight and cursor.

    The marks + ~ - repeat what the color says, for projectors and color-blind viewers.
    """
    here = cell == sheet.selected
    text = sheet.cells.get(cell, ("", ""))[0]
    if here and sheet.editing is not None:  # show the end of a long text, where the typing happens
        return paint("[" + fit(sheet.editing[-(CELL_WIDTH - 3):] + "_", CELL_WIDTH - 2) + "]", "1;" + REVERSE)
    body = fit(text, CELL_WIDTH - 2, right=is_number(text))
    mark, end = ("[", "]") if here else (" ", " ")
    if cell in sheet.lit:
        mark, style, _ = KINDS[sheet.lit[cell][0]]
        return paint(mark + body + end, style)
    return paint(mark + body + end, REVERSE) if here else mark + body + end


def render(sheet: Sheet, width: int, height: int) -> list[str]:
    """Return the whole screen as lines, at most height of them."""
    if width < MIN_WIDTH or height < MIN_HEIGHT:
        return ["Please enlarge this window.", f"It is {width} x {height}.",
                f"It needs {MIN_WIDTH} x {MIN_HEIGHT}."][:height]
    title = f" MINI2 SHEET    you are {sheet.me}    transport: {sheet.transport}"
    lines = [paint(fit(title, MIN_WIDTH - 14) + f"sheet {sheet.code:<8}", "1;" + REVERSE)]
    peers = [paint(f"{PEER_LOOKS[state][0]} {name} {state}", PEER_LOOKS[state][1])
             for name, state in sheet.peers.items()]
    gap = "  " if sum(len(name) + len(state) + 5 for name, state in sheet.peers.items()) < MIN_WIDTH else " "
    lines.append(" " + gap.join(peers))
    warning = fit(" CUT OFF from the others: edits are kept here and sent when they return", MIN_WIDTH)
    lines.append(paint(warning, "1;30;43") if sheet.cut_off else "")
    lines.append(paint("    " + "".join(" " + column.center(CELL_WIDTH) for column in COLUMNS), BOLD))
    edge = paint("│", DIM)
    for row in range(1, ROWS + 1):
        lines.append(paint(f" {row:>2} ", BOLD) + edge
                     + edge.join(draw_cell(sheet, f"{column}{row}") for column in COLUMNS) + edge)
    lines.append("")
    feed = [paint(fit(" " + line, MIN_WIDTH), style) for style, line in sheet.feed]
    lines += feed + [""] * (FEED_LINES - len(feed)) + [""]
    if sheet.editing is not None:
        lines.append(paint(f" {sheet.selected}: ", BOLD) + sheet.editing + paint(" ", REVERSE))
    else:
        text, writer = sheet.cells.get(sheet.selected, ("", ""))
        author = paint(f"   by {writer}", DIM) if text else ""
        lines.append(paint(f" {sheet.selected}: ", BOLD) + text + author)
    lines.append(paint(fit(HELP, MIN_WIDTH), DIM))
    return lines


# --- the terminal -----------------------------------------------------------------------------------

@contextmanager
def quiet_stderr(path: Path):
    """Send everything written to stderr, also by gRPC's own code, to a file instead of over the grid."""
    path.parent.mkdir(parents=True, exist_ok=True)
    sys.stderr.flush()
    saved = os.dup(2)
    with open(path, "w", encoding="utf-8") as log:
        os.dup2(log.fileno(), 2)
    try:
        yield
    finally:
        sys.stderr.flush()
        os.dup2(saved, 2)
        os.close(saved)


@contextmanager
def full_screen():
    """Switch to a second screen without cursor or line wrapping, with keys delivered one at a time.

    Everything is put back on exit, also after an error.
    """
    if os.name == "nt":
        kernel = ctypes.windll.kernel32
        kernel.GetStdHandle.restype = ctypes.c_void_p  # a handle does not fit the default int
        handle, mode = ctypes.c_void_p(kernel.GetStdHandle(-11)), ctypes.c_ulong()
        kernel.GetConsoleMode(handle, ctypes.byref(mode))
        kernel.SetConsoleMode(handle, mode.value | 0x0004)  # older consoles ignore escape codes otherwise
    else:
        saved = termios.tcgetattr(0)
        tty.setcbreak(0)
        mode = termios.tcgetattr(0)
        mode[0] &= ~termios.IXON  # otherwise the terminal keeps Ctrl-Q for itself
        termios.tcsetattr(0, termios.TCSANOW, mode)
    sys.stdout.write("\x1b[?1049h\x1b[?25l\x1b[?7l")
    sys.stdout.flush()
    try:
        yield
    finally:
        sys.stdout.write("\x1b[0m\x1b[?7h\x1b[?25h\x1b[?1049l")
        sys.stdout.flush()
        if os.name == "nt":
            kernel.SetConsoleMode(handle, mode.value)
        else:
            termios.tcsetattr(0, termios.TCSAFLUSH, saved)


def read_input(timeout: float) -> str | None:
    """Return what was typed within timeout seconds, "" if nothing, or None if the terminal is gone."""
    if os.name == "nt":
        deadline = time.monotonic() + timeout
        while not msvcrt.kbhit():
            if time.monotonic() >= deadline:
                return ""
            time.sleep(0.01)
        text = ""
        while msvcrt.kbhit():
            ch = msvcrt.getwch()
            if ch in "\x00\xe0":
                # The first half of an arrow or Delete. Do not ask kbhit() for the second half: getwch() holds
                # it back where kbhit() does not look. A typed letter à looks the same and takes the next key.
                ch = WINDOWS_KEYS.get(msvcrt.getwch(), "")
            text += ch
        return text
    if not select.select([0], [], [], timeout)[0]:
        return ""
    data = os.read(0, 4096)
    return data.decode("utf-8", errors="ignore") if data else None


def show(lines: list[str]) -> None:
    """Write the whole screen in one go; each line clears what was left of the old one."""
    sys.stdout.write("\x1b[H" + "\r\n".join(line + "\x1b[K" for line in lines) + "\x1b[J")
    sys.stdout.flush()


def run(sheet: Sheet, node: Node) -> None:
    """Read the grid, draw, and handle keys until the user quits."""
    drawn = None
    next_poll = 0.0
    while True:
        now = time.monotonic()
        if now >= next_poll:
            refresh(sheet, node, now)
            next_poll = now + POLL_EVERY
        size = os.get_terminal_size()
        screen = (size, render(sheet, *size))
        if screen != drawn:
            show(screen[1])
            drawn = screen
        text = read_input(max(0.0, next_poll - time.monotonic()))
        if text is None:
            return
        for key in decode_keys(text):
            if not press(sheet, node, key):
                return
            # At once, so that the next key sees this one's effect.
            refresh(sheet, node, time.monotonic())


def choose(args: argparse.Namespace) -> tuple[dict[str, str], list[str]]:
    """Return ({address: name}, addresses this window may take), from the options and the hosts file.

    Raises:
        ValueError: No address fits; the message says what to do.
    """
    hosts = Path(args.hosts)
    local = args.local or not hosts.exists()
    names = name_peers(LOCAL_ADDRESSES if local else read_hosts(str(hosts)))
    if args.peer:
        chosen = [address for address, name in names.items() if name == args.peer]
        if not chosen:
            raise ValueError(f"no peer {args.peer!r}; there are {', '.join(names.values())}")
        return names, chosen
    mine = set(local_ips(list(names)))
    candidates = [address for address in names if address.rsplit(":", 1)[0] in mine]
    if not candidates:
        raise ValueError(f"none of the addresses in {hosts} belongs to this machine. Check the cable and the "
                         "fixed IP, or use --local to run on this machine only.")
    return names, candidates


def main(argv: list[str] | None = None) -> int:
    """Run one window of the spreadsheet and return the exit code."""
    p = argparse.ArgumentParser(description="A shared spreadsheet in the terminal. Start it once per window.")
    p.add_argument("--local", action="store_true", help="ignore the hosts file and run on this machine only")
    p.add_argument("--hosts", default=str(ROOT / "hosts.txt"), help="file with one host:port per line")
    p.add_argument("--peer", help="which peer to be, for example 2b (default: the first free one here)")
    p.add_argument("--transport", choices=["shm", "grpc"],
                   help="how to push to peers on this laptop (default: shm where the processor allows it)")
    args = p.parse_args(argv)
    if not (sys.stdin.isatty() and sys.stdout.isatty()):
        p.error("run this in a terminal window")
    sys.stdout.reconfigure(encoding="utf-8")
    x86 = platform.machine().lower() in ("amd64", "x86_64")
    if args.transport == "shm" and not x86:
        p.error("--transport shm needs an x86-64 processor; use grpc")
    transport = args.transport or ("shm" if x86 else "grpc")

    log = ROOT / "logs" / f"sheet-{os.getpid()}.log"
    try:
        names, candidates = choose(args)
        print("joining... (a few seconds if the others are not running yet)", flush=True)
        with quiet_stderr(log):
            node = start_node(names, candidates, transport)
            try:
                with full_screen():
                    run(Sheet(names[node.address], names, transport), node)
            finally:
                print("leaving...", flush=True)
                node.leave()
    except (ValueError, RuntimeError) as exc:
        print(f"sheet.py: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        pass
    if log.exists() and log.stat().st_size == 0:
        log.unlink()
    return 0


if __name__ == "__main__":
    sys.exit(main())
