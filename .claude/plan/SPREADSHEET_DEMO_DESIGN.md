# Spreadsheet demo: design

**Status:** approved and built 2026-12-13 (steps 1 and 2 of §9, checked on the Mac only). Windows and step 3, the LAN
with a
cable pull, still need the team's laptops.

**Branch:** `variation/shared-memory`.

## 1. Purpose

A small shared spreadsheet that runs in the terminal. Each process shows the same grid, anyone can edit any cell, and
edits appear on the other screens as they arrive. It should let an audience see four things without explanation:

| What the audience sees | What it shows about `mini2` |
|---|---|
| A cell typed on one screen lights up on all the others | Writes spread to every process, on the same laptop and across laptops |
| A laptop is unplugged and people keep typing on it | Local writes never wait for the network |
| The cable goes back in and the missed edits light up on both sides | Sync repairs whatever was missed |
| Two people edit the same cell while apart, and every screen settles on the same value | Conflicts resolve the same way everywhere |

**The demo will not make shared memory look faster than gRPC.** Both deliver in milliseconds (medians of 0.6 and 6.4 ms
on the same laptop in M1), which nobody can see. The measured results make that case. The demo shows that the library
works and that nothing is lost.

## 2. Scope

**In the first version:**
- a fixed grid of 6 columns (A–F) and 10 rows, which fits an 80×24 terminal;
- add, change and clear a cell;
- live updates, with temporary color on cells that changed;
- a line showing which processes are reachable, and a short list of recent changes;
- the same start command on every machine.

**Not in the first version:** formulas, inserting or resizing rows and columns, several sheets, saving to disk, undo,
mouse support, showing other people's cursors.

**No changes to `mini2/` or `peer.py`.** The shared-memory results come from the code tagged `shm-v1`, and the
variation plan
(§9) requires a new tag and new data if measured code changes. The demo uses only the library's public API.

## 3. What it looks like

```
 MINI2 SHEET    you are 1a    transport: shm                  sheet 7f3a9c
 ● 1a you  ● 2a online  ○ 3a offline  ● 1b online  ● 2b online  · 3b absent

          A           B           C           D           E           F
  1 │ Item      │ Qty       │ Owner     │           │           │           │
  2 │ Cables    │         4 │ Ana       │           │           │           │
  3 │ Router    │[1_       ]│ Bo        │           │           │           │
  4 │ Laptops   │~        3 │+Cy        │           │           │           │
  5 │           │           │-          │           │           │           │
  …
 10 │           │           │           │           │           │           │

 12:04:31  2a  changed B4   2 → 3
 12:04:30  2b  added   C4   Cy
 12:04:28      cleared C5   old text

 B3: 1
Arrows move  Type to edit  Enter save  Esc cancel  Del clear  Ctrl-Q quit
```

- **`sheet 7f3a9c`** is the start of the state hash of this process's copy. When all screens show the same code, all
  copies are identical. During a partition the codes differ, and after it they match again.
- **Names** such as `2a` mean laptop 2, first process. They come from the order of `hosts.txt`.
- **Peer words:** `offline` stopped answering, `left` quit properly, `absent` has not been seen yet.
- **When no other laptop is reachable**, the third line turns yellow: `CUT OFF from the others: edits are kept here and
  sent when they return`. The other process on the same laptop does not count, because an unplugged laptop's two
  processes can still see each other. With only one laptop, it appears when no other process is reachable.
- **Long values** are cut to the cell width. The edit line shows the full value of the selected cell. A value can have
  60 characters.

### Color for changes

| Change | Color for 2.5 seconds | Mark |
|---|---|---|
| Added | green | `+` |
| Changed | yellow | `~` |
| Cleared | red | `-` |

The marks keep the meaning clear on a projector and for people who cannot tell red from green. Your own edits light up
the same way.

This is cheap: the demo already compares old and new values to find changes, so color only
needs a small table of "cell, kind of change, time it ends".

## 4. How to start it

The same command on every machine, once per terminal window:

```bash
python sheet.py
```

It works out which peer it is:
1. Read `hosts.txt`, the file the LAN tools already use.
2. Keep the addresses that belong to this machine.
3. Take the first one whose port is free. The second window therefore becomes the laptop's second process.

Without a `hosts.txt`, it uses ports 50051–50056 on `127.0.0.1`, so the demo also runs on one laptop with no setup.

| Option | Use |
|---|---|
| `--local` | Ignore `hosts.txt` and run on this machine only |
| `--peer 2b` | Choose the peer by name, if automatic detection fails |
| `--transport grpc` | Use the baseline transport. The default is `shm` on x86-64 processors, and `grpc` on others |

Setup is the same as for the LAN runs (`docs/lan-runbook.md`): Python 3.13 with the pinned packages, fixed IPs, and the
firewall rule for ports 50051–50060.

The demo first checks which addresses answer and uses those as the first seeds, so joining a running group is quick.
Starting
the very first window can take several seconds, so the screen says `joining...`.

## 5. How the grid is stored

One key per cell, as the baseline design doc proposes, with fixed names because the grid does not change size:

```
sheet/demo/cell/B3   →   {"v": "42", "by": "2a"}
```

- **Add or change** is `node.put(...)`. `by` is the writer's name, so other screens can say who made the edit.
- **Clear** is `node.delete(...)`, which leaves a tombstone, so an older edit cannot bring the value back. The public
  API does not say who deleted a key, so the list of changes shows no name for a clear.
- **Values are text.** Numbers are only right-aligned.

Two people editing different cells never conflict. For the same cell, the last writer wins.

## 6. How changes reach the screen

The library has no change notifications, so the demo has to find changes itself. Options:

| Option | For | Against |
|---|---|---|
| **A. Read all 60 cells 10 times a second and compare with the last values** (recommended) | Public API only; no library change; works the same for both transports | A change can appear up to 0.1 s late; two quick edits to a cell show only the last |
| B. Add the `changes()` counter from the design doc and read cells only when it moves | Less work when nothing happens | Changes the library (§2); still has to read and compare |
| C. Have the library call the demo on each change | Immediate | Changes the library; adds threading problems the design doc chose to avoid |

Option A costs little: an idle window used about 3% of one core on the Intel Mac (one 10-second check, with two windows
open), including the library's own threads. The demo runs with the operation log off.

**One loop does everything,** with no threads beyond the library's own:
1. Handle any key presses. Waiting for the next read ends as soon as a key arrives, so typing feels immediate.
2. Every 0.1 s, read the cells, compare, and record what changed.
3. Once a second, and after every change, read `node.status()` for the peer line and the sheet code.
4. If anything on the screen changed, or a color has expired, draw it again.

The first read after joining sets the starting values without color, so a new process does not light up the whole grid.
After a partition heals, every cell that differs does light up, which is what we want to show.

### Drawing

Each redraw writes the whole screen as one block of text, using standard terminal color and cursor codes. At this size
that
should not flicker, and it avoids tracking which parts changed.

It needs no new package. Python's `curses` is not included on Windows, so reading single keys needs a short piece of
code
for each system (`msvcrt` on Windows, `termios` on macOS). `textual` or `rich` would save that code but add a
dependency to
install on all three offline laptops.

**This replaces an earlier decision** (approved 2026-12-13). The baseline design doc chose a grid printed by a `show`
command, with edits typed as
`set A1 42`. A screen that redraws itself would overwrite a half-typed command, so this version uses arrow keys and
typing
into the cell.

## 7. Behavior to expect during the demo

- **After unplugging,** other screens show the laptop as offline after about 6 seconds. Edits work throughout.
- **After reconnecting,** allow 10–20 seconds (the LAN runbook's estimate) before the screens agree. This is not
  instant.
- **The winner of a same-cell conflict is not always the latest edit.** Versions come from a logical clock, so the
  side that made
  more edits while apart usually wins. This is correct, and worth saying aloud before someone asks.
- **Closing a window is a crash; Ctrl-Q is a clean exit.** After a crash the others show `offline` about 6 seconds
  later. After a
  clean exit they show `left` almost at once.
- **The sheet exists only in memory.** It is gone once the last process exits. Edits made offline are lost if every
  process that has them exits before reconnecting.

### Main risk: unplugging the cable is untested

The cable-pull tests (T8 and M6b) have no recorded results. One thing could spoil the demo: when the link drops, macOS
may remove the laptop's IP address. Two processes on that Mac could then stop seeing each other, even with shared
memory,
because a peer gets pushes only while its heartbeats arrive, and those use gRPC over that address. When the Mac's
network adapter dropped for 6 seconds during an M1 run, some writes between its own two processes took seconds to
arrive.

Each process would still accept edits and catch up later, so the main point stands. We should rehearse this early and,
if it
happens, unplug a Windows laptop instead (after checking that it behaves better).

## 8. Suggested demo script (about 4 minutes)

1. Start two windows on each laptop with the same command. The peer line fills in.
2. Type in a few cells on different laptops. They light up everywhere.
3. Clear a cell. It flashes red on every screen.
4. Unplug one laptop. Edit different cells on both sides, and one cell on both sides.
5. Plug it back in. Both sides light up with the missed edits, the shared cell settles on one value, and the sheet
codes match.
6. Close one window without quitting, show it as offline, then start it again. It returns with the full grid.

## 9. Files and steps

```
sheet.py                  # the demo, one file, next to peer.py (about 550 lines)
tests/test_sheet.py       # finding changes, color expiry, drawing, key handling, choosing a peer,
                          # live updates with both transports, and a simulated partition
docs/demo-runbook.md      # setup and the script above
```

| Step | Done when |
|---|---|
| 1. Grid and editing | One process can add, change and clear cells on macOS and Windows, and the terminal is restored on exit |
| 2. Live updates and color | Two or more windows on one laptop show each other's changes, with both transports |
| 3. LAN | The whole script runs on three laptops, including the cable pull |

Step 2 is done, and step 1 on macOS. Step 3 should be tried soon, because of the risk in §7.

## 10. Decisions and open questions

**Decided** (reviewer, 2026-12-13):
- Arrow keys and typing into cells replace the `set A1 42` commands decided earlier.
- A cleared cell shows no name in the list of changes. Clearing stays a real delete, so the demo shows tombstones.
- We will try the cable pull and check how it behaves (§7). It is meant to be part of the demo if the rehearsal works.

- `mini2/` stays unchanged, and changes are found by reading the cells (§6, option A).
- Standard library only.
- Color shows the kind of change, not the writer.
- 6 × 10 cells, text only.
- Two processes per laptop.

**Still open:** the date of the demo, and which laptop to unplug (decided by the rehearsal in `docs/demo-runbook.md`).
