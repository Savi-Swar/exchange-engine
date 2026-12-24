#!/usr/bin/env python3
"""Time the ITCH handler on a full day: sorted-vector vs std::map levels, plus references.

    cd tools && uv run python ../scripts/itch_bench.py --handler ../build/src/itch/itch_handler \
        --input ../data/20191230.BX_ITCH_50.gz --rounds 6 --repeat 5 --out /tmp/itch-bench.json

Arms (each a fresh process that loads and gunzips the file into memory, then runs
`--warmup 1` untimed and `--repeat K` timed passes over the whole day):
  vector  every stock's book, sorted-vector levels (the default)
  map     every stock's book, std::map levels (reference b)
  topN    books for the N stocks with the most adds only (`--tracked`, default 10 and 24):
          top10 has the shape of reference c (poenitens-42/cpp-hft-project's "full replay
          into 10 books"), top24 covers the converter's stocks; not part of the A/B
Rounds alternate the A/B order: vector,map,map,vector then map,vector,vector,map, so
each arm runs first in half the rounds; a gain counts only if it holds in both orders.
Then reference a: the Python converter (tools/exchange_tools/itch.py, its own
_Converter.consume) over the same day decompressed into memory, `--python-runs` times
for the 24 stocks with the most adds (how it is used) and once for every stock.

Before each process: the quiet gate (scripts/m4_3shard.py cool_down: at most `--gate`
busy cores, then a 1-minute load under `--max-load`, both within `--gate-cap-s`; defaults
1.5 cores, load 1.5, 120 s), and the machine's state before and after it (load, processes
over half a core, 1 GB+ resident processes, memory, swap, power, `pmset -g` sleep
settings, the bench lock line, uptime). A process is flagged `contended` if a gate was not
met or, before or after it, a foreign process held half a core or more or 1 GB+ resident
(`contended()`). The raw JSON (`--out`, kept under the gitignored data/) is rewritten
after every process and holds process names; the committed form (`--public-out`,
`public_doc`) records process CATEGORIES only (`CATEGORIES`), never names.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from m4_3shard import cool_down, machine, run_text  # noqa: E402

ARMS = ("vector", "map")


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while b := f.read(1 << 20):
            h.update(b)
    return h.hexdigest()


def state() -> dict:
    m = machine({os.getpid()})
    m["uptime"] = run_text(["uptime"])
    pm = run_text(["pmset", "-g"])
    m["pmset"] = [
        ln.strip()
        for ln in pm.splitlines()
        if any(k in ln for k in ("sleep", "lowpowermode", "powermode"))
    ]
    m["bench_lock"] = lock_line()
    sw = re.search(r"used = ([0-9.]+)M", m.get("swap") or "")
    m["swap_used_mb"] = float(sw.group(1)) if sw else None
    m["clamshell"] = (
        run_text(["ioreg", "-r", "-k", "AppleClamshellState", "-d", "1"]).count(
            '"AppleClamshellState" = Yes'
        )
        > 0
    )
    return m


def quiet_gate(a) -> dict:
    """cool_down's busy-core gate, then the 1-minute load under --max-load (same cap)."""
    t0 = time.monotonic()
    g = cool_down(a.gate, a.gate_cap_s)
    load = os.getloadavg()[0]
    while load >= a.max_load and time.monotonic() - t0 < a.gate_cap_s:
        time.sleep(5)
        load = os.getloadavg()[0]
    g["waited_s"] = round(time.monotonic() - t0, 1)
    g["load_1m"] = round(load, 2)
    g["max_load"] = a.max_load
    g["load_gate_met"] = load < a.max_load
    return g


# Process categories for the committed form: names never leave the machine (Control,
# 2026-12-24). Checked in order on the basename, lower-cased: exact names, then
# substrings; then system paths; anything else is "other".
CATEGORIES: tuple[tuple[str, frozenset[str], tuple[str, ...]], ...] = (
    ("claude/session", frozenset(), ("claude",)),
    (
        "build/compile",
        frozenset(
            [
                "clang",
                "clang++",
                "cc",
                "cc1",
                "cc1plus",
                "c++",
                "gcc",
                "g++",
                "ld",
                "ld64",
                "ld64.lld",
                "lld",
                "as",
                "ninja",
                "cmake",
                "make",
                "cargo",
                "rustc",
                "swift-frontend",
                "swiftc",
                "ccache",
                "xcodebuild",
            ]
        ),
        (),
    ),
    ("browser", frozenset(["safari", "firefox", "arc"]), ("chrome", "webkit", "edge")),
    (
        "docker/vm",
        frozenset(["qemu-system-aarch64", "vfkit", "colima", "kind", "limactl"]),
        ("docker", "virtualization", "virtualmachine"),
    ),
    (
        "system",
        frozenset(
            [
                "kernel_task",
                "windowserver",
                "mds",
                "mds_stores",
                "mdworker",
                "mdworker_shared",
                "launchd",
                "top",
                "sleep",
                "caffeinate",
                "runningboardd",
                "addressbooksourcesync",
                "locationd",
                "airportd",
                "distnoted",
                "clocksyncd",
                "loginwindow",
                "searchpartyd",
                "trustd",
                "securityd",
                "controlcenter",
                "perfpowerservices",
                "dasd",
                "cfprefsd",
                "mdnsresponder",
                "symptomsd",
                "dataaccessd",
                "sysmond",
                "frauddefensed",
                "finder",
                "powerd",
                "coreaudiod",
                "logd",
                "fseventsd",
                "syspolicyd",
                "mediaanalysisd",
                "photoanalysisd",
                "bluetoothd",
                "sharingd",
                "useractivityd",
            ]
        ),
        ("com.apple.",),
    ),
)
CATEGORY_SET = frozenset([c for c, _, _ in CATEGORIES] + ["other"])
SYSTEM_PATHS = ("/system/", "/usr/libexec/", "/usr/sbin/", "/sbin/")


def category(comm: str) -> str:
    """The category of a process name or path (CATEGORIES); never the name itself."""
    base = os.path.basename(comm.strip()).lower()
    for cat, exact, subs in CATEGORIES:
        if base in exact or any(x in base for x in subs):
            return cat
    if comm.strip().lower().startswith(SYSTEM_PATHS):
        return "system"
    return "other"


_PREVENTED = re.compile(r"\(sleep prevented by (.*)\)\s*$")


def public_pmset(line: str) -> str:
    """`pmset -g` lines unchanged, except the list of processes preventing sleep, which
    becomes their count and categories (in order)."""
    m = _PREVENTED.search(line)
    if not m:
        return line
    cats = [category(n) for n in m.group(1).split(", ")]
    return line[: m.start()] + f"(sleep prevented by {len(cats)} processes: {', '.join(cats)})"


def lock_line() -> str | None:
    try:
        return Path.home().joinpath("Projects", ".bench-lock").read_text().strip() or None
    except OSError:
        return None


def contended(gate: dict, *states: dict) -> bool:
    """Gate missed, or, in any state sampled around the run (before and after), a foreign
    process at half a core or more, or a foreign 1 GB+ resident process (BENCH-PROTOCOL).
    machine() leaves out the harness's own pid; the measured process is a child that has
    not started (before) or has exited (after)."""
    if not gate["quiet_gate_met"] or not gate.get("load_gate_met", True):
        return True
    return any(m["over_half_core"] or m["resident_1gb"] for m in states)


def public_state(m: dict) -> dict:
    """The committed form of a machine sample: counts, and the top three processes as
    their category with their CPU share (same order); no names, pids, command lines or
    paths."""
    out = {k: v for k, v in m.items() if k not in ("over_half_core", "resident_1gb", "top10")}
    out["over_half_core_count"] = len(m["over_half_core"])
    out["resident_1gb_count"] = len(m["resident_1gb"])
    top = []
    for line in m["top10"][:3]:
        f = line.split(None, 2)
        if len(f) == 3:
            top.append({"category": category(f[2]), "pcpu": float(f[0])})
    out["top3"] = top
    if "pmset" in m:
        out["pmset"] = [public_pmset(ln) for ln in m["pmset"]]
    return out


def process_values(pub: dict) -> list[str]:
    """Every value in a committed doc's process fields (top3 categories and the
    categories in pmset's sleep-prevented list); each must be in CATEGORY_SET."""
    vals = []
    for rec in pub["processes"] + list(pub["python"].values()):
        for k in ("machine_before", "machine_after"):
            m = rec.get(k)
            if not m:
                continue
            assert not {"top10", "over_half_core", "resident_1gb"} & m.keys(), k
            for t in m["top3"]:
                assert set(t) == {"category", "pcpu"}, t
                vals.append(t["category"])
            for ln in m.get("pmset", []):
                if "prevented" in ln:
                    mm = re.search(r"\(sleep prevented by \d+ processes: (.*)\)$", ln)
                    assert mm, ln
                    vals += mm.group(1).split(", ")
    return vals


def bg_work(recs: list[dict]) -> bool:
    """BENCH-PROTOCOL: false only if every timed process started under a HARD lock."""
    return not all(" HARD " in (p["machine_before"].get("bench_lock") or "") for p in recs)


def public_doc(doc: dict) -> dict:
    pub = json.loads(json.dumps(doc))
    for rec in pub["processes"] + list(pub["python"].values()):
        for k in ("machine_before", "machine_after"):
            if k in rec:
                rec[k] = public_state(rec[k])
    # No home directory in committed results: the input becomes data/<name>.
    home = str(Path.home())
    inp = pub.get("args", {}).get("input")

    def scrub(v):
        if isinstance(v, str):
            if inp and v == inp:
                return f"data/{pub['input']['name']}"
            return "~" + v[len(home) :] if v.startswith(home) else v
        return v

    if "argv" in pub:
        pub["argv"] = [scrub(v) for v in pub["argv"]]
    if "args" in pub:
        pub["args"] = {k: scrub(v) for k, v in pub["args"].items()}
    pub["public_form"] = "process samples reduced by scripts/itch_bench.py public_state"
    return pub


def run_handler(a, arm: str) -> dict:
    with tempfile.TemporaryDirectory() as d:
        out = Path(d) / "r.json"
        cmd = [
            str(a.handler),
            str(a.input),
            "--repeat",
            str(a.repeat),
            "--warmup",
            "1",
            "--json",
            str(out),
        ]
        if arm.startswith("top"):
            cmd += ["--levels", "vector", "--top", arm[3:]]
        else:
            cmd += ["--levels", arm]
        t0 = time.monotonic()
        r = subprocess.run(cmd, capture_output=True, text=True)
        wall = time.monotonic() - t0
        if r.returncode != 0:
            raise SystemExit(f"itch_handler {arm} exited {r.returncode}: {r.stderr}")
        res = json.loads(out.read_text())
    res["input"]["path"] = f"data/{a.input.name}"  # no home directory in committed results
    res["wall_s"] = round(wall, 2)
    res["cmd"] = " ".join(cmd[:1] + ["FILE"] + cmd[2:]).replace(str(out), "OUT")
    return res


PY_REF = r"""
import gzip, json, os, sys, time
from exchange_tools import itch
path, runs, tickers_json = sys.argv[1], int(sys.argv[2]), sys.argv[3]
tickers = json.loads(open(tickers_json).read())
raw = open(path, "rb").read()
data = gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
del raw
chunk = itch.RAW_CHUNK
out = []
for _ in range(runs):
    with open(os.devnull, "wb") as sink:
        conv = itch._Converter(tickers, 100, sink)
        n = len(data)
        t0 = time.perf_counter()
        pos, tail = 0, b""
        while pos < n:
            buf = tail + data[pos:pos + chunk]
            pos += chunk
            used = conv.consume(buf, 0)
            tail = buf[used:]
        sec = time.perf_counter() - t0
        assert not tail
    st = conv.stats()
    out.append({"seconds": sec, "messages": st["messages"], "records": st["records"],
                "msgs_per_sec": st["messages"] / sec, "ns_per_msg": sec * 1e9 / st["messages"]})
print(json.dumps(out))
"""


def run_python(a, tickers: list[str], runs: int) -> list[dict]:
    with tempfile.TemporaryDirectory() as d:
        tj = Path(d) / "tickers.json"
        tj.write_text(json.dumps(tickers))
        r = subprocess.run(
            [sys.executable, "-c", PY_REF, str(a.input), str(runs), str(tj)],
            capture_output=True,
            text=True,
        )
        if r.returncode != 0:
            raise SystemExit(f"python reference exited {r.returncode}: {r.stderr}")
        return json.loads(r.stdout)


def med(xs: list[float]) -> float:
    return statistics.median(xs)


def summarize(doc: dict) -> dict:
    by_arm: dict[str, list[float]] = {}
    for p in doc["processes"]:
        if p["arm"] in ARMS or p["arm"].startswith("top"):
            by_arm.setdefault(p["arm"], []).append(
                med([r["ns_per_msg"] for r in p["result"]["runs"]])
            )
    arms = {}
    for arm, xs in by_arm.items():
        msgs = doc["messages"]
        arms[arm] = {
            "processes": len(xs),
            "ns_per_msg_median": round(med(xs), 3),
            "ns_per_msg_min": round(min(xs), 3),
            "ns_per_msg_max": round(max(xs), 3),
            "noise_floor_ns": round(max(xs) - min(xs), 3),  # spread of the process medians
            "msgs_per_sec_median": round(msgs / (med(xs) * 1e-9 * msgs)),
        }
    # Paired ratio per round: map / vector, each side the median of all the round's timed
    # passes of that arm (its two processes x --repeat, 10 at the defaults), not the
    # median of the two process medians.
    ratios = {"vector_first": [], "map_first": []}
    for rnd in sorted({p["round"] for p in doc["processes"] if p["arm"] in ARMS}):
        ps = [p for p in doc["processes"] if p["round"] == rnd and p["arm"] in ARMS]
        if len(ps) < 4:  # a round still running (the JSON is written after every process)
            continue
        v = med([r["ns_per_msg"] for p in ps if p["arm"] == "vector" for r in p["result"]["runs"]])
        m = med([r["ns_per_msg"] for p in ps if p["arm"] == "map" for r in p["result"]["runs"]])
        ratios[ps[0]["arm"] + "_first"].append(round(m / v, 4))
    out = {"arms": arms, "map_over_vector_by_order": ratios}
    allr = ratios["vector_first"] + ratios["map_first"]
    if allr:
        out["map_over_vector_median"] = round(med(allr), 4)
        out["vector_faster_in_every_round"] = all(r > 1 for r in allr)
        out["vector_faster_in_each_order"] = all(ratios[k] and min(ratios[k]) > 1 for k in ratios)
    py = doc.get("python") or {}
    for key, runs in py.items():
        xs = [r["ns_per_msg"] for r in runs["runs"]]
        out[f"python_{key}"] = {
            "runs": len(xs),
            "ns_per_msg_median": round(med(xs), 1),
            "ns_per_msg_min": round(min(xs), 1),
            "ns_per_msg_max": round(max(xs), 1),
            "msgs_per_sec_median": round(doc["messages"] / (med(xs) * 1e-9 * doc["messages"])),
        }
        if "vector" in arms:
            out[f"python_{key}_over_vector"] = round(
                med(xs) / arms["vector"]["ns_per_msg_median"], 1
            )
    # Like for like: the converter's 24 stocks against the handler's top24 arm, every
    # stock against the vector arm.
    if "python_top24" in out and "top24" in arms:
        out["python_top24_over_top24"] = round(
            out["python_top24"]["ns_per_msg_median"] / arms["top24"]["ns_per_msg_median"], 1
        )
    out["contended_processes"] = sum(
        1 for p in doc["processes"] + list(doc["python"].values()) if p["contended"]
    )
    return out


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--handler", type=Path)
    ap.add_argument("--input", type=Path)
    ap.add_argument("--rounds", type=int, default=6)
    ap.add_argument("--repeat", type=int, default=5)
    ap.add_argument("--python-runs", type=int, default=3)
    ap.add_argument(
        "--tracked",
        type=lambda v: [int(x) for x in v.split(",") if x],
        default=[10, 24],
        help="tracked-stock arms after each round (top N), comma separated; empty: none",
    )
    ap.add_argument("--gate", type=float, default=1.5, help="most busy cores to start a process")
    ap.add_argument("--gate-cap-s", type=float, default=120)
    ap.add_argument("--max-load", type=float, default=1.5, help="1-minute load to start under")
    ap.add_argument(
        "--counts",
        type=Path,
        help="the converter's count file, for the python top-24 tickers",
    )
    ap.add_argument("--out", type=Path, required=True, help="raw JSON (keep under data/)")
    ap.add_argument("--public-out", type=Path, help="the committed form (public_doc)")
    ap.add_argument("--resummarize", action="store_true", help="recompute --out's summary only")
    a = ap.parse_args(argv)
    if a.resummarize:
        doc = json.loads(a.out.read_text())
        doc["summary"] = summarize(doc)
        a.out.write_text(json.dumps(doc, indent=1) + "\n")
        print(json.dumps(doc["summary"], indent=1))
        return 0
    if a.handler is None or a.input is None:
        ap.error("--handler and --input are required (except with --resummarize)")
    commit = run_text(["git", "-C", str(Path(__file__).parent), "rev-parse", "HEAD"])
    dirty = bool(
        run_text(
            [
                "git",
                "-C",
                str(Path(__file__).parent),
                "status",
                "--porcelain",
                "--",
                "src",
                "scripts",
            ]
        )
    )
    doc = {
        "tool": "scripts/itch_bench.py",
        "cpu_model": run_text(["sysctl", "-n", "machdep.cpu.brand_string"]) or platform.processor(),
        "platform": platform.platform(),
        "commit": commit,
        "source_dirty": dirty,
        "input": {
            "name": a.input.name,
            "bytes": a.input.stat().st_size,
            "sha256": sha256(a.input),
        },
        "rounds": a.rounds,
        "bench_lock_at_start": lock_line(),
        "argv": [os.path.basename(sys.argv[0]), *argv],
        "args": {k: (str(v) if isinstance(v, Path) else v) for k, v in vars(a).items()},
        "harness_nice": os.nice(0),
        "bg_work": None,
        "repeat": a.repeat,
        "processes": [],
        "python": {},
    }

    def save() -> None:
        recs = doc["processes"] + list(doc["python"].values())
        doc["bg_work"] = bg_work(recs)
        if doc["processes"]:
            doc["messages"] = doc["processes"][0]["result"]["counters"]["messages"]
            doc["summary"] = summarize(doc)
        tmp = a.out.with_suffix(".tmp")
        tmp.write_text(json.dumps(doc, indent=1) + "\n")
        os.replace(tmp, a.out)
        if a.public_out:
            tmp = a.public_out.with_suffix(".tmp")
            tmp.write_text(json.dumps(public_doc(doc), indent=1) + "\n")
            os.replace(tmp, a.public_out)

    for rnd in range(a.rounds):
        order = (
            ["vector", "map", "map", "vector"]
            if rnd % 2 == 0
            else ["map", "vector", "vector", "map"]
        )
        order += [f"top{n}" for n in a.tracked]
        for i, arm in enumerate(order):
            gate = quiet_gate(a)
            before = state()
            res = run_handler(a, arm)
            after = state()
            doc["processes"].append(
                {
                    "round": rnd,
                    "slot": i,
                    "arm": arm,
                    "gate": gate,
                    "machine_before": before,
                    "machine_after": after,
                    "contended": contended(gate, before, after),
                    "result": res,
                }
            )
            med_ns = med([r["ns_per_msg"] for r in res["runs"]])
            print(
                f"round {rnd} {arm}: median {med_ns:.2f} ns/msg, busy {gate['cpubusy']}, "
                f"load {before['load_1m']}",
                flush=True,
            )
            save()
    if a.python_runs:
        if a.counts and a.counts.exists():
            counts = json.loads(a.counts.read_text())
        else:
            sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
            from exchange_tools import itch

            counts = itch.count_adds(a.input)
        ranked = sorted(counts["add_orders"], key=lambda t: (-counts["add_orders"][t], t))
        for key, tickers, runs in (
            ("top24", ranked[:24], a.python_runs),
            ("all", ranked, 1),
        ):
            gate = quiet_gate(a)
            before = state()
            t0 = time.monotonic()
            res = run_python(a, tickers, runs)
            after = state()
            doc["python"][key] = {
                "stocks": len(tickers),
                "gate": gate,
                "machine_before": before,
                "machine_after": after,
                "contended": contended(gate, before, after),
                "wall_s": round(time.monotonic() - t0, 1),
                "runs": res,
            }
            print(
                f"python {key}: {[round(r['ns_per_msg'], 1) for r in res]} ns/msg",
                flush=True,
            )
            save()
    save()
    print(json.dumps(doc["summary"], indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
