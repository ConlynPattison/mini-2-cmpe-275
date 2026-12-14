# Spreadsheet demo runbook

How to set up, rehearse and present `sheet.py`, the shared spreadsheet. Design:
`.claude/plan/SPREADSHEET_DEMO_DESIGN.md`.

Checked so far: several windows on the Intel Mac, with both transports. **Not checked yet: Windows, three laptops
together, and pulling a cable.** Do the rehearsal below well before the demo.

## Try it on one laptop

With the venv active, run this in two or more terminal windows of at least 80 × 24:

```bash
python sheet.py --local
```

Type in one window and watch the others. Each window takes the next free port from 50051 to 50056.

| Key | Effect |
|---|---|
| Arrows, Tab | Move; also saves the cell being edited |
| Any text | Start a new value for the cell |
| Enter | Edit the current value; when editing, save and move down |
| Esc | Cancel the edit |
| Delete or Backspace | Clear the cell |
| Ctrl-Q or Ctrl-C | Leave properly |

Use Terminal on macOS and Windows Terminal on Windows. VS Code's built-in terminal may keep Ctrl-Q for itself.

## Set up three laptops

1. Put the same commit of `variation/shared-memory` on every laptop and install the requirements.
2. Follow "Checklist (once, before T1)" in `docs/lan-runbook.md`: fixed IPs, Wi-Fi off, sleep disabled, firewall, and
   an identical `hosts.txt` with two addresses per laptop.
3. Stop anything else on ports 50051–50060, such as `peer.py` or `lanrun.py agent`.
4. On laptop 1 run `python sheet.py`. When the grid appears, run the same command in a second window, then twice
   on each other laptop.

Each window finds its own address in `hosts.txt`. `2a` is the first process on the second laptop in that file. The
first window can take several seconds to start, because it waits for peers that are not running yet.

Ready when every window shows all six peers as `online` (itself as `you`) and the same `sheet` code at the top right.
Then wait a few more seconds before typing. An edit made at the moment a window joins can take about 2 s to reach it,
because the first push may miss and the next sync brings the edit.

## Rehearse the cable pull first

When a link drops, the operating system may take the IP address away. The two windows on that laptop could then lose
each other as well. Each would still accept edits and catch up later, but the scene is less clear. So try it on
the Mac and on a Windows laptop, and note for each:

| Check | Mac | Windows |
|---|---|---|
| Both windows show `CUT OFF` (expect about 6 s) | | |
| The two windows still show each other as `online` | | |
| Edits still work in both | | |
| After plugging in, all sheet codes match (expect 10–20 s) | | |
| Nobody had to restart a window | | |

Unplug the laptop that behaves better. If neither does well, connect one laptop through a second small switch and pull
the cable between the two switches: the laptop's own link then stays up. This is an idea we have not tried.

## Script (about 4 minutes)

| Do | Point out |
|---|---|
| 1. Show all windows | Six processes, no server. Each has its own full copy, and the codes match |
| 2. Type in cells on different laptops | Green `+` is new, yellow `~` is changed. The list below says who did it |
| 3. Clear a cell | Red `-` everywhere |
| 4. Unplug one laptop and wait for `CUT OFF` | Its windows say so; the others show its peers as `offline` |
| 5. Edit different cells on both sides, then the same cell on both sides | Typing is as fast as before. The codes now differ |
| 6. Plug it back in and keep talking for 10–20 s | Missed edits light up on both sides, the shared cell settles on one value, the codes match |
| 7. Close one window with the mouse, then start it again | `offline` after about 6 s. It returns under the same name with the full grid |

**Who wins the shared cell?** Not always the latest edit. Versions come from a logical clock that counts writes, not from
the time of day. The side that made more edits while apart usually wins. To make it predictable, make several
more edits on the side that should win *before* it edits the shared cell.

**Do not claim that this shows shared memory being faster.** Both transports deliver faster than anyone can see. The
measurements in `docs/results/measure/SHM-REPORT.md` make that case.

Keep at least one window open throughout: the grid exists only in memory.

## If something goes wrong

| Symptom | Try |
|---|---|
| `none of the addresses in ... belongs to this machine` | Check the cable and the fixed IP, then `hosts.txt` |
| `already running here: ...` | All of this laptop's ports answer. Close old windows and peers |
| The wrong name, or none is detected | `python sheet.py --peer 2b` |
| `Please enlarge this window` | Make the window larger, or the font smaller |
| Another laptop stays `absent` or `offline` | Firewall, or a different `hosts.txt`. Test with `python tools/netcheck.py --hosts hosts.txt` |
| Anything odd that may involve shared memory | Restart that window with `--transport grpc`; windows with different transports work together |
| The LAN fails completely | `python sheet.py --local` on one laptop; do steps 1–3 and 7 |
| A window ended with an error | Look at its newest `logs/sheet-*.log` |
