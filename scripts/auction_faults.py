#!/usr/bin/env python3
"""A faulty week through the auction service: bidder timeouts under load and budget
pacing over 7 simulated days, on one runner (Linux: the CPU figures need /proc).

  auction_faults.py --build BUILD --out OUT.json --mode week --rate R --day D
  auction_faults.py --build BUILD --out OUT.json --mode ceiling --rates 2000,5000,...

One `auction_server` (gRPC callback API) with 4 in-process bidders and 4 remote
`bidder_sim` bidders, driven by `auction_loadgen` (gRPC, blocking threads, open loop):

  B0  healthy, the control
  B1  flaky: hangs past tmax on --flaky-drop of its calls, all week
  B2  faulted: healthy except on its fault days (below)
  B3  always slow: answers after --slow-ms > tmax, so the breaker keeps it skipped

Mode `week`: first a calibration server (every budget unlimited, --calib auctions at
--rate) whose log gives each advertiser's unthrottled spend per auction; budgets are
--fractions of that (pacing_sim sets them the same way). Then the week's server, one
process for all 7 days of --day auctions each; the server rolls the day over every
--day auctions, so the phases below are consecutive loadgen runs whose counts add up to
exactly one day each:

  day 1  B2 SIGSTOP at --fault-at of the day (inside a running phase, by time:
         offset = fault_at x day / rate), SIGCONT at --fault-end (the next phase's start)
  day 3  B2 SIGKILL at --fault-at (inside a running phase), restarted at --fault-end
  other  no new fault (B1 flaky and B3 slow all week)

Per phase: the loadgen's JSON (ok, errors, RTT and response percentiles), the server's
Stats as the loadgen prints them (per bidder requests, bids, timeouts, errors, skipped,
breaker open), their change over the phase, every process's CPU (/proc) and the
machine's busy cores, bidder_sim thread counts, the server's RSS. At the end: the
server's log replayed (`auction_loadgen --verify-log`), and parsed here for each
advertiser's spend per day against its budget, and for B2's first bid after each
recovery phase starts.

Mode `ceiling`: the same bidders, all four healthy, at each --rates for --seconds.

Every round is appended to --out as it finishes and printed as one ROUND_JSON line.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import auction_ceiling as ac  # noqa: E402  (the /proc helpers)
import auction_faults_score as fs  # noqa: E402  (the log reader the scorer uses)

LOCAL = 4  # in-process bidders: advertisers 0..3; remote B0..B3 are 4..7
REMOTE = ("B0", "B1", "B2", "B3")
UNLIMITED = 10**15

STATS_RE = re.compile(
    r"^\s+bidder (\d+) (\S+)\s+req (\d+) bids (\d+) timeouts (\d+) errors (\d+) "
    r"skipped (\d+) wins (\d+) spent (-?\d+)/(-?\d+) pacing (\d+) bp( OPEN)?\s*$"
)
EXCHANGE_RE = re.compile(
    r"^\s+exchange: (\d+) auctions, (\d+) sold, revenue (-?\d+) micros, day (\d+)"
)
COUNTERS = ("req", "bids", "timeouts", "errors", "skipped", "wins")
# The server flushes its log and writes its summary after SIGTERM; gRPC's shutdown has a
# 2 s deadline, so it gets longer than the bidders before SIGKILL.
SERVER_GRACE_S = 10.0
STARTED: list[subprocess.Popen] = []  # every child, reaped at exit whatever happened


def spawn(cmd: list[str], **kw) -> subprocess.Popen:
    p = subprocess.Popen(cmd, **kw)
    STARTED.append(p)
    return p


def reap(p: subprocess.Popen, grace: float) -> str:
    """SIGCONT (a stopped child cannot act on SIGTERM), SIGTERM, `grace` s, SIGKILL."""
    if p.poll() is not None:
        return "exited"
    try:
        p.send_signal(signal.SIGCONT)
        p.terminate()
        p.wait(timeout=grace)
        return "SIGTERM"
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()
        return "SIGKILL"
    except ProcessLookupError:
        p.wait()
        return "exited"


def reap_all() -> None:
    for p in STARTED:
        reap(p, 2.0)


class AtomicOut(ac.Out):
    """ac.Out, but every write goes to a temporary file renamed over the result, so a
    runner killed mid-write leaves the previous whole result, never a truncated one."""

    def write(self) -> None:
        tmp = self.path.with_name(self.path.name + ".tmp")
        tmp.write_text(json.dumps(self.doc, indent=1))
        os.replace(tmp, self.path)

    def add(self, row: dict) -> None:
        self.doc["rounds"].append(row)
        self.write()
        print("ROUND_JSON " + json.dumps(row, separators=(",", ":")), flush=True)

    def set(self, key: str, value) -> None:
        self.doc[key] = value
        self.write()

    def done(self) -> None:
        self.doc["partial"] = False
        self.write()


def run_text(cmd: list[str]) -> str:
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=10).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ""


def disks() -> list[str]:
    """Every block device as NAME MODEL SIZE ROTA: which runner family this was (the
    exchange's log goes to the runner's disk, written under its mutex every ~1 MiB)."""
    return [ln.strip() for ln in run_text(["lsblk", "-dno", "NAME,MODEL,SIZE,ROTA"]).splitlines()]


def work_device(work: Path) -> str:
    Path(work).mkdir(parents=True, exist_ok=True)
    return run_text(["findmnt", "-no", "SOURCE", "--target", str(work)])


def parse_stats(stdout: str) -> dict:
    """The server's Stats as auction_loadgen prints them after its run."""
    out: dict = {"bidders": {}}
    for ln in stdout.splitlines():
        m = STATS_RE.match(ln)
        if m:
            g = m.groups()
            out["bidders"][int(g[0])] = {
                "address": g[1],
                **{k: int(v) for k, v in zip(COUNTERS, g[2:8], strict=True)},
                "spent": int(g[8]),
                "budget": int(g[9]),
                "pacing_bp": int(g[10]),
                "open": g[11] is not None,
            }
            continue
        m = EXCHANGE_RE.match(ln)
        if m:
            out["auctions"], out["sold"] = int(m.group(1)), int(m.group(2))
            out["day"] = int(m.group(4))
    return out


def stats_delta(before: dict | None, after: dict) -> dict:
    d = {}
    for k, b in after.get("bidders", {}).items():
        p = (before or {}).get("bidders", {}).get(k, {})
        d[k] = {c: b[c] - p.get(c, 0) for c in COUNTERS}
        d[k]["open_at_end"] = b["open"]
    return d


def threads_of(pid: int) -> int | None:
    try:
        for ln in Path(f"/proc/{pid}/status").read_text().splitlines():
            if ln.startswith("Threads:"):
                return int(ln.split()[1])
    except (OSError, ValueError, IndexError):
        pass
    return None


def rss_kb(pid: int) -> int | None:
    try:
        for ln in Path(f"/proc/{pid}/status").read_text().splitlines():
            if ln.startswith("VmRSS:"):
                return int(ln.split()[1])
    except (OSError, ValueError, IndexError):
        pass
    return None


class Bidders:
    """The four bidder_sim processes; B2 can be stopped, continued, killed, restarted."""

    def __init__(self, a, work: Path, healthy: bool):
        self.a, self.work = a, work
        self.ports = {b: ac.free_port() for b in REMOTE}
        self.args = {
            "B0": ["--mean-micros", "1000000", "--seed", "11"],
            "B1": ["--mean-micros", "900000", "--seed", "12"]
            + ([] if healthy else ["--drop-prob", str(a.flaky_drop)]),
            "B2": ["--mean-micros", "1100000", "--seed", "13"],
            "B3": ["--mean-micros", "1000000", "--seed", "14"]
            + ([] if healthy else ["--delay-ms", str(a.slow_ms)]),
        }
        self.procs: dict[str, subprocess.Popen] = {}
        self.exits: list[dict] = []
        for b in REMOTE:
            self.start(b)
        for b in REMOTE:
            ac.wait_listening(self.ports[b])

    def start(self, b: str) -> None:
        err = open(self.work / f"bidder-{b}.err", "a")  # noqa: SIM115 (the child keeps it)
        self.procs[b] = spawn(
            [str(self.a.build / "src/server/bidder_sim"), "--port", str(self.ports[b])]
            + self.args[b],
            stderr=err,
        )
        err.close()

    def spec(self, budgets: dict[str, int]) -> str:
        return ",".join(f"127.0.0.1:{self.ports[b]}@{budgets[b]}" for b in REMOTE)

    def signal(self, b: str, sig: int) -> None:
        self.procs[b].send_signal(sig)

    def kill(self, b: str) -> None:
        p = self.procs[b]
        p.kill()
        p.wait()
        self.exits.append({"bidder": b, "rc": p.returncode, "how": "SIGKILL"})

    def restart(self, b: str) -> None:
        self.start(b)
        ac.wait_listening(self.ports[b])

    def stop(self) -> None:
        for b, p in self.procs.items():
            how = reap(p, 2.0)
            self.exits.append({"bidder": b, "rc": p.returncode, "how": how})


class Server:
    def __init__(self, a, work: Path, name: str, bidder_spec: str, local_budget: int):
        self.dir = work / name
        self.dir.mkdir(parents=True, exist_ok=True)
        self.port = ac.free_port()
        self.err_path = self.dir / "server.err"
        err = open(self.err_path, "w")  # noqa: SIM115
        self.proc = spawn(
            [
                str(a.build / "src/server/auction_server"),
                "--port",
                str(self.port),
                "--local-bidders",
                str(LOCAL),
                "--budget",
                str(local_budget),
                "--bidders",
                bidder_spec,
                "--tmax-ms",
                str(a.tmax_ms),
                "--auctions-per-day",
                str(a.day),
                "--pacing-interval",
                str(a.pacing_interval),
                "--breaker-failures",
                str(a.breaker_failures),
                "--breaker-ms",
                str(a.breaker_ms),
                "--log-dir",
                str(self.dir),
                "--seed",
                "1",
            ],
            stderr=err,
        )
        err.close()
        ac.wait_listening(self.port)

    def stop(self) -> dict:
        how = reap(self.proc, SERVER_GRACE_S)
        tail = self.err_path.read_text(errors="replace").splitlines()[-8:]
        timer = None
        for ln in tail:
            m = re.search(r"(\d+) settled by the deadline timer", ln)
            if m:
                timer = int(m.group(1))
        return {
            "rc": self.proc.returncode,
            "how": how,
            "settled_by_timer": timer,
            "stderr_tail": tail,
        }


def run_load(
    a,
    srv: Server,
    bidders: Bidders,
    name: str,
    count: int,
    rate: int,
    injects: list,
    schedule: str | None = None,
    threads: int | None = None,
) -> dict:
    """One auction_loadgen run against `srv`; `injects` = [(seconds after start, action)]."""
    j = srv.dir / f"lg-{name}.json"
    cmd = [
        str(a.build / "src/server/auction_loadgen"),
        "--target",
        f"127.0.0.1:{srv.port}",
        "--rate",
        str(rate),
        "--count",
        str(count),
        "--threads",
        str(threads or a.threads),
        "--schedule",
        schedule or a.schedule,
        "--tmax-ms",
        str(a.tmax_ms),
        "--json",
        str(j),
    ]
    pids = {"server": srv.proc.pid, **{b: p.pid for b, p in bidders.procs.items()}}
    c0 = {k: ac.proc_cpu_s(p) for k, p in pids.items()}
    m0 = ac.machine_cpu()
    done_injects: list[dict] = []
    with ac.MemSampler() as mem:
        t0 = time.monotonic()
        lg = spawn(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        timers = []
        for at, action in injects:

            def fire(action=action, at=at) -> None:
                action()
                done_injects.append({"planned_s": at, "at_s": round(time.monotonic() - t0, 4)})

            t = threading.Timer(at, fire)
            t.start()
            timers.append(t)
        out_text: list[str] = []
        reader = threading.Thread(target=lambda: out_text.append(lg.stdout.read()), daemon=True)
        reader.start()
        rc, lg_cpu = ac.wait_rusage(lg, a.timeout)
        wall = time.monotonic() - t0
        reader.join(timeout=10)
        for t in timers:
            t.join()
    pids_now = {"server": srv.proc.pid, **{b: p.pid for b, p in bidders.procs.items()}}
    c1 = {k: ac.proc_cpu_s(p) for k, p in pids_now.items()}
    m1 = ac.machine_cpu()
    r = json.loads(j.read_text()) if j.exists() else {}
    ok = r.get("ok", 0)
    stdout = "".join(out_text)
    cpu = {}
    for k in pids:
        same = pids[k] == pids_now[k]
        if same and c0[k] is not None and c1[k] is not None:
            cpu[k] = round(c1[k] - c0[k], 3)
        else:
            cpu[k] = None  # restarted during the phase or gone
    cpu["loadgen"] = round(lg_cpu, 3)

    def per(c):
        return round(1e6 * c / ok, 2) if c is not None and ok else None

    return {
        "rc": rc,
        "stderr_tail": (lg.stderr.read() or "")[-400:] if rc else "",
        "count": count,
        "offered_per_s": rate,
        "schedule": schedule or a.schedule,
        "threads": threads or a.threads,
        "wall_s": round(wall, 3),
        "injects": done_injects,
        "loadgen": r,
        "stats": parse_stats(stdout),
        "cpu_s": cpu,
        "cpu_us_per_auction": {k: per(v) for k, v in cpu.items()},
        "busy_cores": ac.busy_cores(m0, m1),
        "bidder_threads": {b: threads_of(p.pid) for b, p in bidders.procs.items()},
        "server_rss_kb": rss_kb(srv.proc.pid),
        "server_hwm_kb": ac.vm_hwm_kb(srv.proc.pid),
        "mem_available_min_kb": mem.min_kb,
    }


def schedule(a) -> list[dict]:
    """The week's phases: name, day, count, faults inside the phase (seconds after its
    start) and actions before it. Counts add up to exactly --day per day."""
    d = a.day
    cut_a, cut_b = round(a.fault_at * d), round(a.fault_end * d)
    phases = []
    for day in range(a.days):
        if day in (1, 3) and a.faults:
            fault = "stop" if day == 1 else "kill"
            phases.append(
                {
                    "name": f"d{day}-before",
                    "day": day,
                    "count": cut_b,
                    "inject_at": cut_a / a.rate,
                    "inject": fault,
                    "before": None,
                }
            )
            phases.append(
                {
                    "name": f"d{day}-after",
                    "day": day,
                    "count": d - cut_b,
                    "inject_at": None,
                    "inject": None,
                    "before": "cont" if fault == "stop" else "restart",
                }
            )
        else:
            phases.append(
                {
                    "name": f"d{day}",
                    "day": day,
                    "count": d,
                    "inject_at": None,
                    "inject": None,
                    "before": None,
                }
            )
    for ph in phases:
        bursty = ph["day"] == a.burst_day
        ph["schedule"] = "burst" if bursty else a.schedule
        ph["threads"] = a.burst_threads if bursty else a.threads
    return phases


def calibrate(a, work: Path, out: ac.Out) -> dict[str, int]:
    """Unthrottled spend per auction of every advertiser, then budgets = fraction x that x day."""
    (work / "calib").mkdir(parents=True, exist_ok=True)
    bidders = Bidders(a, work / "calib", healthy=False)
    srv = Server(a, work, "calib", bidders.spec({b: UNLIMITED for b in REMOTE}), UNLIMITED)
    try:
        row = run_load(a, srv, bidders, "calib", a.calib, a.rate, [])
    finally:
        s = srv.stop()
        bidders.stop()
    _, auctions, _ = fs.read_log(srv.dir / "auctions.bin")
    spent: dict[int, int] = {}
    for _seq, _advs, sold, winner, clearing in auctions:
        if sold:
            spent[winner] = spent.get(winner, 0) + clearing
    n = max(1, len(auctions))
    per_auction = {adv: spent.get(adv, 0) / n for adv in range(LOCAL + len(REMOTE))}
    fr = [float(x) for x in a.fractions.split(",")]
    budgets = {b: max(1, int(fr[i] * per_auction[LOCAL + i] * a.day)) for i, b in enumerate(REMOTE)}
    if budgets["B3"] <= 1:  # B3 never answers in time: any budget, it cannot spend it
        budgets["B3"] = int(fr[0] * per_auction[LOCAL] * a.day)
    local_min = min(per_auction[k] for k in range(LOCAL))
    budgets["local"] = max(1, int(a.local_fraction * local_min * a.day))
    out.add({"phase": "calib", **row, "server_exit": s, "auctions_logged": len(auctions)})
    out.set(
        "calibration",
        {
            "auctions": len(auctions),
            "spend_per_auction": per_auction,
            "fractions": fr,
            "local_fraction": a.local_fraction,
        },
    )
    out.set("budgets", budgets)
    (srv.dir / "auctions.bin").unlink(missing_ok=True)
    return budgets


def week(a, work: Path, out: ac.Out) -> None:
    budgets = calibrate(a, work, out)
    (work / "week").mkdir(parents=True, exist_ok=True)
    bidders = Bidders(a, work / "week", healthy=False)
    srv = Server(a, work, "week", bidders.spec(budgets), budgets["local"])
    prev_stats = None
    seq0 = 0
    recov = []
    try:
        for ph in schedule(a):
            if ph["before"] == "cont":
                bidders.signal("B2", signal.SIGCONT)
            elif ph["before"] == "restart":
                bidders.restart("B2")
            injects = []
            if ph["inject"] == "stop":
                injects = [(ph["inject_at"], lambda: bidders.signal("B2", signal.SIGSTOP))]
            elif ph["inject"] == "kill":
                injects = [(ph["inject_at"], lambda: bidders.kill("B2"))]
            row = run_load(
                a,
                srv,
                bidders,
                ph["name"],
                ph["count"],
                a.rate,
                injects,
                schedule=ph["schedule"],
                threads=ph["threads"],
            )
            row["delta"] = stats_delta(prev_stats, row["stats"])
            prev_stats = row["stats"]
            out.add(
                {
                    "phase": ph["name"],
                    "day": ph["day"],
                    "seq_start": seq0,
                    "before": ph["before"],
                    "inject": ph["inject"],
                    **row,
                }
            )
            if ph["before"]:
                recov.append({"phase": ph["name"], "seq_start": seq0, "after": ph["before"]})
            # The next phase starts after the server's own auction count (its Stats).
            seq0 = row["stats"].get("auctions", seq0 + row["loadgen"].get("ok", 0))
            if srv.proc.poll() is not None:
                raise SystemExit(f"auction_server exited {srv.proc.returncode}")
    finally:
        s = srv.stop()
        bidders.stop()
        out.set("server_exit", s)
        out.set("bidder_exits", bidders.exits)
    log = srv.dir / "auctions.bin"
    v = subprocess.run(
        [
            str(a.build / "src/server/auction_loadgen"),
            "--verify-log",
            str(log),
            "--seed",
            "1",
            "--auctions-per-day",
            str(a.day),
            "--pacing-interval",
            str(a.pacing_interval),
        ],
        capture_output=True,
        text=True,
        timeout=a.timeout,
    )
    out.set(
        "log_replay",
        {
            "rc": v.returncode,
            "identical": v.returncode == 0
            and "identical" in v.stdout
            and "DIFFERENT" not in v.stdout,
            "last_line": (v.stdout.strip().splitlines() or [""])[-1][-300:],
            "log_bytes": log.stat().st_size if log.exists() else None,
        },
    )
    out.set("recovery", recov)
    out.set("log_table", fs.log_table(log, a.day, [r["seq_start"] for r in recov]))
    if not a.keep_log:
        log.unlink(missing_ok=True)


def ceiling(a, work: Path, out: ac.Out) -> None:
    (work / "ceiling").mkdir(parents=True, exist_ok=True)
    bidders = Bidders(a, work / "ceiling", healthy=True)
    srv = Server(a, work, "ceiling", bidders.spec({b: UNLIMITED for b in REMOTE}), UNLIMITED)
    try:
        for rep in range(a.repeat):
            for rate in a.rates:
                row = run_load(a, srv, bidders, f"c{rate}-{rep}", int(rate * a.seconds), rate, [])
                out.add({"phase": f"ceiling@{rate}", "rep": rep, **row})
                if srv.proc.poll() is not None:
                    raise SystemExit(f"auction_server exited {srv.proc.returncode}")
    finally:
        out.set("server_exit", srv.stop())
        bidders.stop()
        out.set("bidder_exits", bidders.exits)
        (srv.dir / "auctions.bin").unlink(missing_ok=True)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--work", type=Path, help="scratch for logs (default: beside --out)")
    ap.add_argument("--mode", choices=("week", "ceiling"), default="week")
    ap.add_argument("--rate", type=int, default=2000, help="week: auctions/s offered")
    ap.add_argument("--day", type=int, default=400_000, help="auctions per simulated day")
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--calib", type=int, default=100_000, help="calibration auctions")
    ap.add_argument("--fractions", default="0.5,0.4,0.4,0.5", help="B0..B3 budget / unthrottled")
    ap.add_argument("--local-fraction", type=float, default=0.5, help="of the lowest local's")
    ap.add_argument("--no-faults", dest="faults", action="store_false")
    ap.add_argument("--fault-at", type=float, default=0.4, help="fraction of the day")
    ap.add_argument("--fault-end", type=float, default=0.6, help="fraction of the day")
    ap.add_argument("--flaky-drop", type=float, default=0.05)
    ap.add_argument("--slow-ms", type=int, default=80)
    ap.add_argument("--tmax-ms", type=int, default=50)
    ap.add_argument("--pacing-interval", type=int, default=1000)
    ap.add_argument("--breaker-failures", type=int, default=5)
    ap.add_argument("--breaker-ms", type=int, default=1000)
    ap.add_argument("--threads", type=int, default=512, help="loadgen blocking threads")
    ap.add_argument("--schedule", choices=("even", "burst"), default="even")
    ap.add_argument("--burst-day", type=int, default=5, help="this day runs --schedule burst")
    ap.add_argument("--burst-threads", type=int, default=64, help="threads on the burst day")
    ap.add_argument("--rates", default="2000,5000,10000,20000", help="ceiling: offered rates")
    ap.add_argument("--seconds", type=float, default=5.0, help="ceiling: per rate")
    ap.add_argument("--repeat", type=int, default=1, help="ceiling: passes over --rates")
    ap.add_argument("--keep-log", action="store_true")
    ap.add_argument("--timeout", type=float, default=1800.0, help="per process")
    a = ap.parse_args(argv)
    a.rates = [int(x) for x in a.rates.split(",") if x]
    a.build = a.build.resolve()
    work = (a.work or a.out.parent / "auction-faults-work").resolve()
    work.mkdir(parents=True, exist_ok=True)
    commit = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        cwd=Path(__file__).parent,
    ).stdout.strip()
    out = AtomicOut(
        a.out,
        {
            "_doc": "scripts/auction_faults.py",
            "commit": commit,
            "cpu_model": ac.cpu_model(),
            "cpus": os.cpu_count(),
            "kernel": platform.release(),
            "disks": disks(),
            "work_device": work_device(a.work),
            "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "args": {
                k: (str(v) if isinstance(v, Path) else v)
                for k, v in vars(a).items()
                if k not in ("out", "work")
            },
            "schedule": schedule(a) if a.mode == "week" else None,
        },
    )
    try:
        if a.mode == "week":
            week(a, work, out)
        else:
            ceiling(a, work, out)
    finally:
        reap_all()
    out.done()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
