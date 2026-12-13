"""Run LAN sessions T1-T7 and scenarios M1, M3, M5a, M5b and M6a across three laptops.

Design: .claude/plan/LAN_HELPER_DESIGN.md (deviation D16). Two modes:
- `agent` runs on every laptop. It starts and stops peers on that laptop and returns their output
  and logs. It decides nothing.
- `run` is the coordinator, on laptop 1. It drives all three agents, including laptop 1's own,
  checks the result, and stores it in the folders the runbooks use.

The two talk HTTP with JSON bodies. A request names a scenario and a peer index, never a command
line or a path: the agent builds the command from its own copy of the code. It answers only the
`--allow` address and touches only processes it started. There is no password, so use it only on the
offline LAN and stop the agents afterwards.

Peer index is the line number in hosts.txt (from 0): laptops 1, 2, 3, then 1, 2, 3 again. The
cable-pull tests (T8, M6b) are not here; people run them by hand.

Examples:
    python tools/lanrun.py agent --laptop 2 --allow 192.168.1.11
    python tools/lanrun.py run --check
    python tools/lanrun.py run --session T1 T2 T3 T4 T5 T6 T7
    python tools/lanrun.py run --scenario M1 M3 M5a M5b M6a
    python tools/lanrun.py run --scenario M3 --cell rate10 --repeat 2
    python tools/lanrun.py run --scenario M1 M6a --transport grpc shm
"""
import argparse
import base64
import io
import json
import os
import re
import socket
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))  # find sweep and netcheck when imported by tests
import netcheck  # noqa: E402
import sweep  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
AGENT_PORT = 50060  # inside the runbook's firewall rule (50051-50060)
LAPTOPS = (1, 2, 3)
CONNECT_TIMEOUT = 5.0  # a laptop that is off or unplugged must not hold up the coordinator
READY_TIMEOUT = 45.0  # peer 0 may spend 10 s or more on seeds that are not up yet
EXIT_TIMEOUT = 30.0
EVENT_AT = 20.0  # seconds into a run: M5b join, M6a crash, T6 kill, T7 leave
MEMBERS_TIMEOUT = 30.0
SETTLE = 10.0  # M5a: seconds to keep running once every peer sees the others

REPEATS = {"M1": 3, "M3": 3, "M5a": 5, "M5b": 3, "M6a": 3}  # measurement plan §7

T7_WRITES = {"t7/a": "1", "t7/b": "2", "t7/c": "3"}
COMMANDS = {"crash", "quit", "leave", "ctr c", *(f"put {k} {v}" for k, v in T7_WRITES.items()),
            *(f"get {k}" for k in T7_WRITES)}  # the only REPL lines an agent will send


def _random(duration: int) -> list[str]:
    return ["--workload", "random", "--duration", str(duration), "--rate", "20"]


# Flags of each LAN-runbook session: the default for every peer, then exceptions by peer index.
# "restart" holds the flags of T6's restarted peer.
SESSIONS = {
    "T1": {"peers": 3, "all": []},
    "T2": {"peers": 3, "all": []},
    "T3": {"peers": 6, "all": _random(30)},
    "T4": {"peers": 6, "all": ["--workload", "counter", "--count", "1000", "--rate", "50"]},
    "T5": {"peers": 6, "all": _random(30), 5: [*_random(30), "--drop-push-prob", "1.0"]},
    "T6": {"peers": 6, "all": _random(60), "restart": _random(20)},
    "T7": {"peers": 6, "all": _random(60), 4: []},
}

PASS_CONDITIONS = {
    "T1": "every laptop sees three peers with alive=2, and netcheck reaches every address",
    "T2": "each laptop's clock offsets to every peer are saved",
    "T3": "CONVERGED, six rows, each alive=5 gone=0 left=0",
    "T4": "every peer prints 6000",
    "T5": "CONVERGED; laptop 3 :50052 dropped every push and its writes arrived by sync",
    "T6": "the killed peer is marked gone by the other five; after a restart with a new replica id, "
          "CONVERGED with six rows",
    "T7": "CONVERGED; five rows show left=1; the leaver's three writes are readable",
}


# --- what to run (shared by both modes) --------------------------------------------------------

def run_label(run: dict) -> str:
    """Return a run's label: `T3`, `M1-r2` or `M3-rate10-r2` (measurement runbook, Naming)."""
    if run["kind"] in SESSIONS or run["kind"] == "probe":
        return run["kind"]
    return f"{run['kind']}{'-' + run['cell'] if run.get('cell') else ''}-r{run['repeat']}"


def run_peers(run: dict, hosts: list[str], probe_hosts: list[str]) -> list[str]:
    """Return the addresses of a run's peers, in peer-index order."""
    if run["kind"] == "probe":
        return probe_hosts
    return hosts[:SESSIONS[run["kind"]]["peers"]] if run["kind"] in SESSIONS else hosts


def peer_flags(run: dict, index: int, restart: bool = False) -> list[str]:
    """Return one peer's scenario flags.

    Measurement flags come from sweep.SCENARIOS, so they are defined in one place.

    Raises:
        ValueError: The scenario, cell or repeat is not one this tool runs.
    """
    kind, cell, repeat = run["kind"], run.get("cell"), run.get("repeat")
    if kind == "probe":
        return []
    if kind in SESSIONS:
        spec = SESSIONS[kind]
        return spec["restart"] if restart else spec.get(index, spec["all"])
    if kind not in REPEATS:
        raise ValueError(f"unknown scenario {kind!r}")
    spec = sweep.SCENARIOS[kind]
    if (cell not in spec["cells"]) if "cells" in spec else (cell is not None):
        raise ValueError(f"unknown cell {cell!r} for {kind}")
    if not isinstance(repeat, int) or repeat < 1:
        raise ValueError("repeat must be a positive integer")
    roles = list((spec["cells"][cell] if cell else spec["roles"]).values())
    return roles[1] if kind == "M5b" and index == 5 else roles[0]  # M5b: five writers, one joiner


def workload_time(flags: list[str]) -> tuple[float, str | None]:
    """Return (seconds the workload and linger last, the line that ends them); (0, None) if no workload."""
    opts = dict(zip(flags[::2], flags[1::2]))  # every flag in the tables takes one value
    if "--workload" not in opts:
        return 0.0, None
    linger = float(opts.get("--linger", 0))
    busy = (int(opts["--count"]) / float(opts["--rate"]) if opts["--workload"] == "counter"
            else float(opts["--duration"]))
    return busy + linger, "LINGER_DONE" if linger else "WORKLOAD_DONE"


# --- agent --------------------------------------------------------------------------------------

def log_folder(state: dict, run: dict) -> Path:
    """Return the run's op-log folder on this laptop.

    Raises:
        ValueError: The stamp is not digits and a dash, so it could not have come from a coordinator.
    """
    if not re.fullmatch(r"\d{8}-\d{6}", str(run.get("stamp"))):
        raise ValueError("bad run stamp")
    return state["log_root"] / f"{run['stamp']}-{run_label(run)}"


def op_info(state: dict, req: dict) -> dict:
    """Describe this laptop, for the preflight check and the run's environment file."""
    own = [a for i, a in enumerate(state["hosts"]) if i % 3 + 1 == state["laptop"]]
    own += state["probe_hosts"][state["laptop"] - 1:state["laptop"]]
    busy = []
    for address in own:
        ip, port = address.rsplit(":", 1)
        # Connect rather than bind: a port with only finished connections is free for a peer, but a
        # plain bind would report it as busy.
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(0.5)
            if s.connect_ex((ip, int(port))) == 0:
                busy.append(address)
    return {"laptop": state["laptop"], "local_ips": netcheck.local_ips(own), "busy": busy,
            "hosts": state["hosts"], "probe_hosts": state["probe_hosts"],
            "started_commit": state["commit"], "environment": sweep.environment()}


def op_start(state: dict, req: dict) -> dict:
    """Start one peer and return once it prints READY.

    Raises:
        ValueError: The request does not name a known run, or the peer belongs to another laptop.
        RuntimeError: The peer is already running, or it did not become ready.
    """
    run, index, restart = req["run"], req["index"], bool(req.get("restart"))
    if run["kind"] not in {*SESSIONS, *REPEATS, "probe"}:
        raise ValueError(f"unknown scenario {run['kind']!r}")
    if run.get("transport") not in (None, *sweep.TRANSPORTS):
        raise ValueError(f"unknown transport {run['transport']!r}")
    addresses = run_peers(run, state["hosts"], state["probe_hosts"])
    if not isinstance(index, int) or not 0 <= index < len(addresses) or index % 3 + 1 != state["laptop"]:
        raise ValueError(f"peer {index} does not belong to laptop {state['laptop']}")
    flags = peer_flags(run, index, restart)
    ip, port = addresses[index].rsplit(":", 1)
    cmd = [sys.executable, str(ROOT / "peer.py"), "--port", port, "--advertise", addresses[index],
           "--seeds", ",".join(addresses), "--log-dir", str(log_folder(state, run)),
           "--run-label", run_label(run), *flags, *sweep.transport_flags(run.get("transport"))]
    if run["kind"] in REPEATS:
        cmd += ["--seed", str(run["repeat"] * 100 + index)]
    if ip.startswith("127."):
        cmd += ["--host", ip]  # tests only: no firewall prompt
    key = str(index)
    with state["lock"]:
        old = state["peers"].get(key)
        if old and old["proc"].poll() is None:
            raise RuntimeError(f"peer {index} is already running")
        # The REPL stays on (no --no-repl): `quit` is a graceful leave that works on every OS, while a
        # script cannot reliably send Ctrl-C to one process on Windows.
        proc = subprocess.Popen(cmd, cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True, encoding="utf-8")
        peer = {"proc": proc, "lines": [], "command": ["python", "peer.py", *cmd[2:]]}
        state["peers"][key] = peer

    def pump() -> None:
        for line in proc.stdout:
            peer["lines"].append(line.rstrip("\n"))

    threading.Thread(target=pump, daemon=True).start()
    deadline = time.monotonic() + READY_TIMEOUT
    while time.monotonic() < deadline:
        ready = next((line for line in peer["lines"] if line.startswith("READY ")), None)
        if ready:
            return {"replica_id": ready.split()[1], "command": peer["command"]}
        if proc.poll() is not None:
            time.sleep(0.2)  # let the pump read the error message
            break
        time.sleep(0.02)
    raise RuntimeError(f"peer {index} did not print READY: {peer['lines'][-3:]}")


def find_peer(state: dict, req: dict) -> dict:
    """Return the peer a request names; raises ValueError if this agent did not start it."""
    peer = state["peers"].get(str(req["index"]))
    if peer is None:
        raise ValueError(f"peer {req['index']} was not started by this agent")
    return peer


def op_lines(state: dict, req: dict) -> dict:
    """Return a peer's output so far and its exit code (None while it runs)."""
    peer = find_peer(state, req)
    return {"lines": list(peer["lines"]), "exit_code": peer["proc"].poll()}


def op_send(state: dict, req: dict) -> dict:
    """Send one permitted REPL line and return the reply; for quit, leave and crash, wait for the exit.

    Raises:
        ValueError: The line is not in COMMANDS.
        RuntimeError: The peer has exited, or did not exit in time when told to.
    """
    if req["command"] not in COMMANDS:
        raise ValueError(f"command {req['command']!r} is not permitted")
    peer = find_peer(state, req)
    seen = len(peer["lines"])
    try:
        peer["proc"].stdin.write(req["command"] + "\n")
        peer["proc"].stdin.flush()
    except OSError as exc:
        raise RuntimeError(f"peer {req['index']} has exited") from exc
    if req["command"] in ("quit", "leave", "crash"):
        try:
            peer["proc"].wait(timeout=EXIT_TIMEOUT)
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(f"peer {req['index']} did not exit after {req['command']}") from exc
    deadline = time.monotonic() + 5.0
    while len(peer["lines"]) == seen and time.monotonic() < deadline and req["command"] != "crash":
        time.sleep(0.02)
    return {"reply": peer["lines"][seen:], "exit_code": peer["proc"].poll()}


def op_kill(state: dict, req: dict) -> dict:
    """Hard-kill one peer: a crash with no leave and no `crash` event (T6)."""
    proc = find_peer(state, req)["proc"]
    proc.kill()
    proc.wait(timeout=EXIT_TIMEOUT)
    return {"t_wall": time.time()}


def op_netcheck(state: dict, req: dict) -> dict:
    """Run status.py and netcheck.py on this laptop against a run's peers.

    netcheck.py writes `logs/offsets-<hostname>.json` under its working directory, so it runs in a
    temporary one and the file is returned instead.
    """
    addresses = run_peers(req["run"], state["hosts"], state["probe_hosts"])
    with tempfile.TemporaryDirectory() as tmp:
        hosts = Path(tmp) / "hosts.txt"
        hosts.write_text("\n".join(addresses) + "\n", encoding="utf-8")
        result = run_tool("netcheck.py", "--hosts", str(hosts), "--samples", "20", cwd=tmp)
        files = list((Path(tmp) / "logs").glob("offsets-*.json"))
        if not files:
            raise RuntimeError(f"netcheck.py failed: {result.stderr[-500:]}")
        offsets = json.loads(files[0].read_text(encoding="utf-8"))
    return {"offsets": offsets, "table": result.stdout, "reached_all": result.returncode == 0,
            "status": run_tool("status.py", *addresses).stdout}


def op_logs(state: dict, req: dict) -> dict:
    """Return a run's op logs from this laptop as a base64 zip (empty if the run wrote none)."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for f in sorted(log_folder(state, req["run"]).glob("*.jsonl")):
            archive.write(f, f.name)
    return {"zip": base64.b64encode(buffer.getvalue()).decode("ascii")}


def op_reset(state: dict, req: dict) -> dict:
    """Kill every peer this agent started that is still running, and forget them all."""
    with state["lock"]:
        peers = list(state["peers"].values())
        state["peers"].clear()
    running = [p["proc"] for p in peers if p["proc"].poll() is None]
    for proc in running:
        proc.kill()
    for proc in running:
        proc.wait(timeout=EXIT_TIMEOUT)
    return {"killed": len(running)}


OPS = {"info": op_info, "start": op_start, "lines": op_lines, "send": op_send, "kill": op_kill,
       "netcheck": op_netcheck, "logs": op_logs, "reset": op_reset}


class AgentHandler(BaseHTTPRequestHandler):
    """Answer `POST /<operation>`: 200 with the result, 400 for a refused or failed request."""

    def do_POST(self) -> None:
        state = self.server.state
        if self.client_address[0] != state["allow"]:
            self.reply(403, {"error": f"{self.client_address[0]} is not allowed"})
            return
        try:
            length = int(self.headers.get("Content-Length", 0))
            if not 0 < length <= 10_000:  # real requests are a few hundred bytes
                raise ValueError("bad request size")
            req = json.loads(self.rfile.read(length))
            op = OPS.get(self.path.strip("/"))
            if op is None:
                raise ValueError(f"unknown operation {self.path!r}")
            self.reply(200, op(state, req))
        except Exception as exc:  # the coordinator records it; one bad request must not stop the agent
            self.reply(400, {"error": f"{type(exc).__name__}: {exc}"})

    def reply(self, code: int, body: dict) -> None:
        """Send body as JSON."""
        data = json.dumps(body).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, format: str, *args) -> None:
        """Drop the default line per request; main prints what matters."""


def make_agent(laptop: int, allow: str, hosts: list[str], probe_hosts: list[str], log_root: Path,
               port: int = AGENT_PORT) -> ThreadingHTTPServer:
    """Return a bound agent server for one laptop; the caller runs serve_forever().

    It listens only on this laptop's own address from hosts.txt.

    Raises:
        OSError: The port is in use, or the address is not this machine's (wrong --laptop).
    """
    ip = hosts[laptop - 1].rsplit(":", 1)[0]
    server = ThreadingHTTPServer((ip, port), AgentHandler, bind_and_activate=False)
    server.daemon_threads = True
    # On Windows SO_REUSEADDR would let a second agent share the port; elsewhere it only allows a
    # quick restart.
    server.allow_reuse_address = os.name != "nt"
    try:
        # HTTPServer.server_bind also does a reverse DNS lookup, which can hang on an offline LAN.
        socketserver.TCPServer.server_bind(server)
        server.server_activate()
    except OSError:
        server.server_close()
        raise
    server.state = {"laptop": laptop, "allow": allow, "hosts": hosts, "probe_hosts": probe_hosts,
                    "log_root": log_root, "peers": {}, "lock": threading.Lock(),
                    # The code in memory is from this commit, whatever is checked out later.
                    "commit": sweep.environment()["commit"]}
    return server


# --- coordinator: talking to agents --------------------------------------------------------------

def run_tool(name: str, *args: str, cwd: str | Path = ROOT) -> subprocess.CompletedProcess:
    """Run one of this repo's tools and return the finished process."""
    return subprocess.run([sys.executable, str(ROOT / "tools" / name), *args], cwd=cwd, capture_output=True,
                          text=True, encoding="utf-8", timeout=180)


def call(group: dict, laptop: int, op: str, timeout: float = 90.0, **req) -> dict:
    """Send one request to a laptop's agent and return its reply.

    Raises:
        RuntimeError: The agent refused the request or it failed there.
        ConnectionError: The agent did not answer.
    """
    address = group["agents"][laptop]
    request = urllib.request.Request(f"http://{address}/{op}", data=json.dumps(req).encode("utf-8"),
                                     method="POST")
    try:
        # urlopen has one timeout for connecting and for the reply, and some replies take a while, so
        # connect once first with a short limit.
        ip, port = address.rsplit(":", 1)
        socket.create_connection((ip, int(port)), timeout=CONNECT_TIMEOUT).close()
        # No proxies: a system proxy setting must not receive LAN requests.
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(request, timeout=timeout) as response:
            return json.loads(response.read())
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"laptop {laptop}, {op}: {json.loads(exc.read())['error']}") from exc
    except OSError as exc:
        raise ConnectionError(f"laptop {laptop} did not answer {op}: {exc}") from exc


def call_peer(group: dict, index: int, op: str, **req) -> dict:
    """Send a request about one peer to the laptop that runs it."""
    return call(group, index % 3 + 1, op, index=index, **req)


def call_peers(group: dict, indexes: list[int], op: str, **req) -> list[dict]:
    """Send the same request for several peers at once; raises the first failure after all finish."""
    if not indexes:
        return []
    with ThreadPoolExecutor(max_workers=len(indexes)) as pool:
        futures = [pool.submit(call_peer, group, i, op, **req) for i in indexes]
    return [f.result() for f in futures]


def preflight(group: dict) -> list[str]:
    """Return the reasons the laptops are not ready to run; an empty list means go."""
    infos, problems = {}, []
    for laptop in LAPTOPS:
        try:
            infos[laptop] = call(group, laptop, "info")
        except (RuntimeError, ConnectionError) as exc:
            problems.append(str(exc))
    for laptop, info in infos.items():
        env = info["environment"]
        if info["laptop"] != laptop:
            problems.append(f"the agent at laptop {laptop}'s address was started with "
                            f"--laptop {info['laptop']}")
        if not info["local_ips"]:
            problems.append(f"laptop {laptop}'s address in hosts.txt is not on that machine")
        if env["dirty"] is not False:
            problems.append(f"laptop {laptop} has modified tracked files")
        if info["started_commit"] != env["commit"]:
            problems.append(f"laptop {laptop} changed commit after its agent started; restart the agent")
        if info["busy"]:
            problems.append(f"laptop {laptop} already has something listening on {', '.join(info['busy'])}")
        for name in ("hosts", "probe_hosts"):
            if info[name] != group[name]:
                problems.append(f"laptop {laptop}'s {name} file differs from the coordinator's")
    # Only major.minor for Python: the laptops have different 3.13 patch releases (plan §8 asks for 3.13).
    for name, value in (("commit", lambda e: e["commit"]), ("grpcio version", lambda e: e["grpcio"]),
                        ("protobuf version", lambda e: e["protobuf"]),
                        ("Python version", lambda e: e["python"].rsplit(".", 1)[0])):
        seen = {laptop: value(info["environment"]) for laptop, info in infos.items()}
        if len(set(seen.values())) > 1:
            problems.append(f"{name} differs: {seen}")
    return problems


# --- coordinator: steps of a run -----------------------------------------------------------------

def start_peers(group: dict, run: dict, indexes: list[int], record: dict) -> None:
    """Start the first peer, then the others together, and record their ids and commands."""
    for batch in (indexes[:1], indexes[1:]):
        for index, reply in zip(batch, call_peers(group, batch, "start", run=run)):
            record["peers"].append({"index": index, "replica_id": reply["replica_id"],
                                    "command": " ".join(reply["command"])})


def stop_peers(group: dict, indexes: list[int]) -> None:
    """Make the peers leave gracefully; raises RuntimeError if one does not exit cleanly."""
    for index, reply in zip(indexes, call_peers(group, indexes, "send", command="quit")):
        if reply["exit_code"] != 0:
            raise RuntimeError(f"peer {index} exited with code {reply['exit_code']} after quit")


def wait_workloads(group: dict, run: dict, indexes: list[int], started: float, restart: bool = False) -> None:
    """Wait until every peer in indexes has finished its workload.

    Sends nothing until just before the workloads are due to end, so polling does not disturb the
    run. `started` is the time.monotonic() at which the peers were started.

    Raises:
        RuntimeError: A peer exited, or did not finish within a minute of its due time.
    """
    for index in indexes:
        seconds, marker = workload_time(peer_flags(run, index, restart))
        time.sleep(max(0.0, started + seconds - 1.0 - time.monotonic()))
        while True:
            state = call_peer(group, index, "lines")
            if any(line.startswith(marker) for line in state["lines"]):
                break
            if state["exit_code"] is not None:
                raise RuntimeError(f"peer {index} exited during its workload: {state['lines'][-3:]}")
            if time.monotonic() > started + seconds + 60.0:
                raise RuntimeError(f"peer {index} did not print {marker}")
            time.sleep(1.0)


def member_rows(status: str) -> list[tuple[int, int, int]]:
    """Return (alive, gone, left) for every reachable peer in status.py output."""
    return [tuple(map(int, m)) for m in re.findall(r"alive=(\d+) gone=(\d+) left=(\d+)", status)]


def wait_status(addresses: list[str], ok, timeout: float) -> str:
    """Run status.py once a second until ok(output) holds or time runs out; return the last output.

    status.py's own --wait checks only the state hashes, and empty maps agree before the peers have
    met, so membership needs its own wait.
    """
    deadline = time.monotonic() + timeout
    while True:
        output = run_tool("status.py", *addresses).stdout
        if ok(output) or time.monotonic() >= deadline:
            return output
        time.sleep(1.0)


def check_converged(addresses: list[str], reachable: int) -> tuple[bool, str]:
    """Wait up to 15 s for convergence; pass only if exactly `reachable` peers answered."""
    result = run_tool("status.py", "--wait", "15", *addresses)
    return result.returncode == 0 and len(member_rows(result.stdout)) == reachable, result.stdout


def measure_clocks(group: dict, stamp: str, folder: Path) -> None:
    """Start the probe peers, save each laptop's offsets file into folder, and stop the probes.

    Laptops measure one at a time, so one laptop's calls do not inflate another's round trips.

    Raises:
        RuntimeError: A laptop could not reach every probe peer.
    """
    run = {"kind": "probe", "stamp": stamp}
    start_peers(group, run, [0, 1, 2], {"peers": []})
    folder.mkdir(parents=True, exist_ok=True)
    for laptop in LAPTOPS:
        reply = call(group, laptop, "netcheck", run=run)
        (folder / f"offsets-laptop{laptop}.json").write_text(json.dumps(reply["offsets"], indent=2) + "\n",
                                                             encoding="utf-8")
        if not reply["reached_all"]:
            raise RuntimeError(f"laptop {laptop} could not reach every probe peer")
    stop_peers(group, [0, 1, 2])


def reset_all(group: dict) -> None:
    """Make every agent kill whatever it still runs."""
    for laptop in LAPTOPS:
        call(group, laptop, "reset")


def collect_logs(group: dict, run: dict, folder: Path, errors: list[str]) -> None:
    """Save each laptop's op logs under folder/laptop<N>; a laptop that fails is added to errors."""
    for laptop in LAPTOPS:
        target = folder / f"laptop{laptop}"
        target.mkdir(parents=True, exist_ok=True)
        try:
            data = base64.b64decode(call(group, laptop, "logs", run=run)["zip"])
            with zipfile.ZipFile(io.BytesIO(data)) as archive:
                for name in archive.namelist():
                    if re.fullmatch(r"[0-9a-f]{32}\.jsonl", name):
                        (target / name).write_bytes(archive.read(name))
        except (RuntimeError, ConnectionError) as exc:
            errors.append(str(exc))


# --- coordinator: measurement scenarios ----------------------------------------------------------

def play_scenario(group: dict, run: dict, record: dict) -> None:
    """Run one measurement scenario's peers from start to graceful stop (measurement plan §7)."""
    kind, everyone = run["kind"], list(range(6))
    starters = everyone[:5] if kind == "M5b" else everyone
    start_peers(group, run, starters, record)
    started = time.monotonic()
    running = everyone
    if kind == "M5a":
        status = wait_status(group["hosts"], lambda s: [r[0] for r in member_rows(s)] == [5] * 6,
                             MEMBERS_TIMEOUT)
        if [r[0] for r in member_rows(status)] != [5] * 6:
            record["errors"].append("the peers did not all see each other")
        time.sleep(SETTLE)
    else:
        if kind in ("M5b", "M6a"):
            time.sleep(max(0.0, started + EVENT_AT - time.monotonic()))
        if kind == "M5b":
            start_peers(group, run, [5], record)
        elif kind == "M6a":
            call_peer(group, 4, "send", command="crash")
            running = [i for i in everyone if i != 4]
        wait_workloads(group, run, [i for i in starters if i in running], started)
    record["converged"], record["status_output"] = check_converged(group["hosts"], len(running))
    if not record["converged"]:
        record["errors"].append("did not converge with every expected peer reachable")
    stop_peers(group, running)


def run_scenario(group: dict, kind: str, cell: str | None, repeat: int, out: Path, arm: str) -> bool:
    """Run one repeat of one scenario, store it like a hand-collected run, and return True if it is good.

    If arm is the name of a transport, every peer runs with it, as in sweep.py.

    A failure never discards anything: the logs that exist are collected and the errors are written to
    `run.json`.
    """
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    run = {"kind": kind, "cell": cell, "repeat": repeat, "stamp": stamp}
    if arm in sweep.TRANSPORTS:
        run["transport"] = arm
    run_dir = out / "measure" / kind / arm / f"{stamp}-{run_label(run)}"
    (run_dir / "env").mkdir(parents=True)
    record = {"run": run, "started_at": time.time(), "peers": [], "errors": [], "converged": None,
              "status_output": None}
    try:
        reset_all(group)
        for laptop in LAPTOPS:
            env = call(group, laptop, "info")["environment"]
            (run_dir / "env" / f"env-laptop{laptop}.json").write_text(json.dumps(env, indent=2) + "\n",
                                                                      encoding="utf-8")
        measure_clocks(group, stamp, run_dir / "offsets" / "before")
        play_scenario(group, run, record)
        measure_clocks(group, stamp, run_dir / "offsets" / "after")
    except (RuntimeError, OSError, subprocess.SubprocessError) as exc:
        record["errors"].append(str(exc))
        try:
            reset_all(group)
        except (RuntimeError, ConnectionError):
            pass  # already recorded; the batch's own check decides whether to go on
    collect_logs(group, run, run_dir / "logs", record["errors"])
    sweep.record_lan(kind, repeat, run_dir, cell, group["hosts"][0].rsplit(":", 1)[0])
    record["finished_at"] = time.time()
    (run_dir / "lanrun.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    # run.json gets the same outcome fields as sweep.py's local runs, so both read alike.
    path = run_dir / "run.json"
    result = json.loads(path.read_text(encoding="utf-8"))
    result["errors"] = record["errors"] + result.get("errors", [])
    result["converged"], result["status_output"] = record["converged"], record["status_output"]
    path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    good = not result["errors"] and result["analysis_ok"]
    flags = []
    if result["analysis_ok"]:
        analysis = json.loads((run_dir / "analysis.json").read_text(encoding="utf-8"))
        flags = sorted({f["flag"] for f in analysis["flags"]})
    print(f"{'OK  ' if good else 'FAIL'} {run_label(run)} -> {run_dir}"
          + (f"  flags: {', '.join(flags)}" if flags else "") + (f"  {result['errors']}" if not good else ""),
          flush=True)
    return good


# --- coordinator: sessions -----------------------------------------------------------------------

def play_session(group: dict, run: dict, record: dict, folder: Path) -> None:
    """Run one session's peers and append its pass conditions to record["checks"] (LAN runbook)."""
    kind = run["kind"]
    addresses = run_peers(run, group["hosts"], group["probe_hosts"])
    everyone = list(range(len(addresses)))

    def check(what: str, ok: bool, detail: str = "") -> None:
        record["checks"].append({"what": what, "ok": bool(ok), "detail": detail})

    def check_rows(expected: list[tuple[int, int, int]]) -> None:
        ok, status = check_converged(addresses, len(expected))
        record["status_output"] = status
        check("converged", ok)
        check("members as expected", member_rows(status) == expected,
              f"expected (alive, gone, left) {expected}")

    start_peers(group, run, everyone, record)
    started = time.monotonic()
    if kind in ("T1", "T2"):
        record["status_output"] = wait_status(addresses, lambda s: member_rows(s) == [(2, 0, 0)] * 3,
                                              MEMBERS_TIMEOUT)
        for laptop in LAPTOPS:
            reply = call(group, laptop, "netcheck", run=run)
            record["tables"].append(reply["table"])
            check(f"laptop {laptop} sees three peers, alive=2",
                  member_rows(reply["status"]) == [(2, 0, 0)] * 3)
            check(f"laptop {laptop} netcheck reaches every peer", reply["reached_all"])
            (folder / f"offsets-laptop{laptop}.json").write_text(
                json.dumps(reply["offsets"], indent=2) + "\n", encoding="utf-8")
        stop_peers(group, everyone)
        return

    if kind in ("T3", "T4", "T5"):
        wait_workloads(group, run, everyone, started)
        check_rows([(5, 0, 0)] * 6)
        if kind == "T4":
            flags = SESSIONS["T4"]["all"]
            expected = str(6 * int(flags[flags.index("--count") + 1]))
            replies = [r["reply"] for r in call_peers(group, everyone, "send", command="ctr c")]
            check(f"every peer reads {expected}", replies == [[expected]] * 6, str(replies))
        stop_peers(group, everyone)
        return

    others = [i for i in everyone if i != 4]  # T6 kills peer 4; T7 makes it leave
    time.sleep(max(0.0, started + EVENT_AT - time.monotonic()))
    if kind == "T6":
        call_peer(group, 4, "kill")
        killed = time.monotonic()
        status = wait_status(addresses, lambda s: [r[1] for r in member_rows(s)] == [1] * 5, 15.0)
        check("the other five mark it gone", [r[1] for r in member_rows(status)] == [1] * 5,
              f"seen {time.monotonic() - killed:.0f} s after the kill")
        reply = call_peer(group, 4, "start", run=run, restart=True)
        restarted = time.monotonic()
        check("new replica id after the restart", reply["replica_id"] != record["peers"][4]["replica_id"])
        record["peers"].append({"index": 4, "replica_id": reply["replica_id"],
                                "command": " ".join(reply["command"])})
        wait_workloads(group, run, others, started)
        wait_workloads(group, run, [4], restarted, restart=True)
        check_rows([(5, 1, 0)] * 6)
        stop_peers(group, everyone)
    else:
        replies = [call_peer(group, 4, "send", command=f"put {k} {v}")["reply"]
                   for k, v in T7_WRITES.items()]
        check("the leaver's writes are accepted", replies == [["OK"]] * 3, str(replies))
        left = call_peer(group, 4, "send", command="leave")
        check("the leaver exits cleanly", left["reply"] == ["BYE"] and left["exit_code"] == 0, str(left))
        wait_workloads(group, run, others, started)
        check_rows([(4, 0, 1)] * 5)
        replies = [call_peer(group, 3, "send", command=f"get {k}")["reply"] for k in T7_WRITES]
        check("the leaver's writes are readable", replies == [[v] for v in T7_WRITES.values()], str(replies))
        stop_peers(group, others)


def check_lost_pushes(folder: Path, record: dict) -> None:
    """T5: peer 5 must have dropped every push, and its writes must have reached others by sync."""
    dropper = next((p["replica_id"] for p in record["peers"] if p["index"] == 5), None)
    lines = [json.loads(line) for f in folder.rglob("*.jsonl")
             for line in f.read_text(encoding="utf-8").splitlines()]
    sends = [r for r in lines if r["ev"] == "push_send" and r["replica"] == dropper]
    sources = sorted({r["source"] for r in lines if r["ev"] == "apply" and r["writer"] == dropper})
    record["checks"].append({"what": "laptop 3 :50052 dropped every push",
                             "ok": bool(sends) and all(r.get("dropped") for r in sends),
                             "detail": f"{len(sends)} pushes"})
    # "join" also counts: a peer that starts a moment later may copy the first writes in its snapshot.
    record["checks"].append({"what": "its writes arrived by sync",
                             "ok": "sync" in sources and "push" not in sources, "detail": str(sources)})


def session_report(run: dict, record: dict, envs: dict, folder: Path) -> str:
    """Return the session's results file, following docs/results/TEMPLATE.md."""
    good = not record["errors"] and all(c["ok"] for c in record["checks"])
    when = datetime.fromtimestamp(record["started_at"]).strftime("%Y-%m-%d %H:%M:%S")
    columns = [envs.get(n, {}) for n in LAPTOPS]
    lines = [f"# {folder.name}", "", "Run by `tools/lanrun.py`. Add your own observations under Notes.", "",
             "## Setup", "", "| | Laptop 1 | Laptop 2 | Laptop 3 |", "|---|---|---|---|"]
    for title, key in (("OS", "os"), ("Python", "python"), ("Commit", "commit")):
        lines.append(f"| {title} | " + " | ".join(str(c.get(key, "?"))[:40] for c in columns) + " |")
    lines += ["", f"- Started: {when} (laptop 1's clock)", "", "## Commands run", "", "```"]
    lines += [f"laptop {p['index'] % 3 + 1}, peer {p['index']} ({p['replica_id'][:8]})  {p['command']}"
              for p in record["peers"]]
    lines += ["```", "", "## Expected result", "", PASS_CONDITIONS[run["kind"]], "", "## Observed result", "",
              f"**{'PASS' if good else 'FAIL'}**", "", "| Check | Result | Detail |", "|---|---|---|"]
    lines += [f"| {c['what']} | {'pass' if c['ok'] else 'FAIL'} | {c['detail']} |" for c in record["checks"]]
    lines += [f"| error | FAIL | {' '.join(e.split())} |" for e in record["errors"]]
    lines += ["", "Final `status.py` output:", "", "```", (record["status_output"] or "(none)").rstrip(),
              "```"]
    for table in record["tables"]:
        lines += ["", "```", table.rstrip(), "```"]
    lines += ["", "## Logs collected", "", f"`{folder.name}/` (one folder per laptop)", "",
              "## Notes and anomalies", "", "(fill in by hand)", ""]
    return "\n".join(lines)


def run_session(group: dict, kind: str, out: Path) -> bool:
    """Run one session, save its logs and results file, and return True if it passed."""
    now = datetime.now()
    run = {"kind": kind, "stamp": now.strftime("%Y%m%d-%H%M%S")}
    folder, n = out / f"{now:%Y-%m-%d}-{kind}", 1
    while folder.exists():  # never overwrite an earlier attempt: failures are findings
        n += 1
        folder = out / f"{now:%Y-%m-%d}-{kind}-run{n}"
    folder.mkdir(parents=True)
    record = {"started_at": time.time(), "peers": [], "checks": [], "errors": [], "tables": [],
              "status_output": None}
    envs = {}
    try:
        reset_all(group)
        envs = {laptop: call(group, laptop, "info")["environment"] for laptop in LAPTOPS}
        play_session(group, run, record, folder)
    except (RuntimeError, OSError, subprocess.SubprocessError) as exc:
        record["errors"].append(str(exc))
        try:
            reset_all(group)
        except (RuntimeError, ConnectionError):
            pass  # already recorded; the batch's own check decides whether to go on
    collect_logs(group, run, folder, record["errors"])
    if kind == "T5":
        check_lost_pushes(folder, record)
    report = out / f"{folder.name}.md"
    report.write_text(session_report(run, record, envs, folder), encoding="utf-8")
    good = not record["errors"] and all(c["ok"] for c in record["checks"])
    failed = [c["what"] for c in record["checks"] if not c["ok"]] + record["errors"]
    print(f"{'PASS' if good else 'FAIL'} {kind} -> {report}" + (f"  {failed}" if failed else ""), flush=True)
    return good


def run_batch(group: dict, jobs: list, out: Path, arm: str | list[str]) -> int:
    """Run (kind, cell, repeat) jobs in order and return how many failed.

    With a list of arms, every scenario job runs once per arm, taking turns.

    A failed run does not stop the batch, but an agent that no longer answers does: every later run
    would fail the same way.
    """
    failures = 0
    arms = [arm] if isinstance(arm, str) else arm
    runs = [(*job, a) for job in jobs for a in (arms[:1] if job[0] in SESSIONS else arms)]
    for done, (kind, cell, repeat, arm) in enumerate(runs, 1):
        good = (run_session(group, kind, out) if kind in SESSIONS
                else run_scenario(group, kind, cell, repeat, out, arm))
        if good:
            continue
        failures += 1
        try:
            reset_all(group)
        except (RuntimeError, ConnectionError) as exc:
            print(f"STOPPED: {exc}. {len(runs) - done} run(s) not started.", flush=True)
            return failures + len(runs) - done
    return failures


def plan_jobs(args: argparse.Namespace) -> list[tuple[str, str | None, int]]:
    """Expand the command line into (kind, cell, repeat) jobs."""
    jobs = [(kind, None, 1) for kind in args.session or []]
    for kind in args.scenario or []:
        repeats = [args.repeat] if args.repeat else range(1, (args.repeats or REPEATS[kind]) + 1)
        cells = [c for c in sweep.SCENARIOS[kind].get("cells", [None]) if not args.cell or c in args.cell]
        jobs += [(kind, cell, repeat) for cell in cells for repeat in repeats]
    return jobs


def main(argv: list[str] | None = None) -> int:
    """Run the agent or the coordinator; returns 0 if everything passed, 1 otherwise."""
    p = argparse.ArgumentParser(description="Run mini2 LAN sessions and scenarios across three laptops.")
    modes = p.add_subparsers(dest="mode", required=True)
    agent = modes.add_parser("agent", help="serve this laptop's peers to the coordinator")
    agent.add_argument("--laptop", type=int, choices=LAPTOPS, required=True)
    agent.add_argument("--allow", required=True, help="IP of the coordinator (laptop 1)")
    run = modes.add_parser("run", help="coordinate runs from laptop 1")
    what = run.add_mutually_exclusive_group(required=True)
    what.add_argument("--check", action="store_true", help="only check that the laptops are ready")
    what.add_argument("--session", nargs="+", choices=list(SESSIONS))
    what.add_argument("--scenario", nargs="+", choices=list(REPEATS))
    run.add_argument("--cell", action="append", help="M3: run only these cells (repeatable)")
    run.add_argument("--repeats", type=int, help="repeats per cell (default: the measurement plan's)")
    run.add_argument("--repeat", type=int, help="run only this repeat number, to redo a failed run")
    run.add_argument("--arm", help="name of the arm, if not a transport (default: baseline)")
    run.add_argument("--transport", nargs="+", choices=sweep.TRANSPORTS, metavar="NAME",
                     help="scenarios only: grpc, shm or both; run these arms in turn")
    run.add_argument("--out", default=str(ROOT / "docs" / "results"))
    for mode in (agent, run):
        mode.add_argument("--hosts", default=str(ROOT / "hosts.txt"))
        mode.add_argument("--probe-hosts", default=str(ROOT / "hosts-probe.txt"))
    args = p.parse_args(argv)
    if args.mode == "run" and args.transport and (args.arm or not args.scenario):
        p.error("--transport goes with --scenario, and names the arms itself, so not with --arm")

    hosts, probe_hosts = netcheck.read_hosts(args.hosts), netcheck.read_hosts(args.probe_hosts)
    ips = [a.rsplit(":", 1)[0] for a in hosts]
    if len(hosts) != 6 or ips[:3] != ips[3:] or len(set(ips)) != 3:
        p.error(f"{args.hosts} must list laptops 1, 2, 3, then 1, 2, 3 again (docs/lan-runbook.md)")
    if [a.rsplit(":", 1)[0] for a in probe_hosts] != ips[:3]:
        p.error(f"{args.probe_hosts} must list one address for laptops 1, 2 and 3, in that order")

    if args.mode == "agent":
        try:
            server = make_agent(args.laptop, args.allow, hosts, probe_hosts, ROOT / "logs" / "lanrun")
        except OSError as exc:
            p.error(f"cannot listen on {ips[args.laptop - 1]}:{AGENT_PORT} ({exc.strerror}). Check that "
                    f"this is laptop {args.laptop}, that its Ethernet is connected, and that no other "
                    "agent is running here.")
        print(f"agent for laptop {args.laptop} on {ips[args.laptop - 1]}:{AGENT_PORT}, "
              f"accepting {args.allow}; Ctrl-C to stop", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            time.sleep(1.0)  # the peers share this terminal, got the Ctrl-C too, and are leaving
        finally:
            op_reset(server.state, {})
            server.server_close()
        return 0

    group = {"agents": {n: f"{ips[n - 1]}:{AGENT_PORT}" for n in LAPTOPS}, "hosts": hosts,
             "probe_hosts": probe_hosts}
    jobs = plan_jobs(args)
    if not args.check and not jobs:
        p.error("nothing to run: no cell matches")
    if args.check:
        problems = preflight(group)
    else:
        try:
            reset_all(group)  # clear leftovers from an interrupted batch before checking the ports
        except (RuntimeError, ConnectionError):
            pass  # preflight reports it
        problems = preflight(group)
    for problem in problems:
        print(f"NOT READY: {problem}", flush=True)
    if problems:
        return 1
    print("all three laptops are ready", flush=True)
    if args.check:
        return 0
    arms = args.transport or [args.arm or "baseline"]
    failures = run_batch(group, jobs, Path(args.out), arms)
    total = len(jobs) * (len(arms) if args.scenario else 1)
    print(f"{total - failures} of {total} runs good", flush=True)
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
