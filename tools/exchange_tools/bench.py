"""Benchmark runner: repeated replays, noise floor, determinism check, JSON + README table.

    uv run bench --replay ../build/src/replay/replay --input ../bench/flow_1m.bin \
        --repeat 10 --book both --update-readme ../README.md

Writes bench/results/<utc-timestamp>.json. The README table is generated from
that JSON between <!-- bench:start --> and <!-- bench:end --> markers.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import hashlib
import json
import os
import platform
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path

from exchange_sdk.machine import machine_state

from exchange_tools.histogram_edges import median_edge
from exchange_tools.rounding import fmt


def sh(cmd: list[str]) -> str:
    return subprocess.run(cmd, check=True, capture_output=True, text=True).stdout.strip()


def machine_info() -> dict:
    info = {"platform": platform.platform(), "python": platform.python_version()}
    with contextlib.suppress(OSError):
        info["load_avg_1m"] = round(os.getloadavg()[0], 1)
    info["state"] = machine_state()  # swap and heavy foreign processes too
    if sys.platform == "darwin":
        try:
            info["cpu"] = sh(["sysctl", "-n", "machdep.cpu.brand_string"])
            info["cores"] = int(sh(["sysctl", "-n", "hw.ncpu"]))
            info["memory_gb"] = round(int(sh(["sysctl", "-n", "hw.memsize"])) / 2**30)
        except Exception:  # noqa: BLE001
            pass
    elif sys.platform.startswith("linux"):
        try:
            for line in Path("/proc/cpuinfo").read_text().splitlines():
                if line.startswith("model name"):
                    info["cpu"] = line.split(":", 1)[1].strip()
                    break
            info["cores"] = os.cpu_count()
        except Exception:  # noqa: BLE001
            pass
    return info


def git_commit(repo: Path) -> str:
    try:
        return sh(["git", "-C", str(repo), "rev-parse", "--short", "HEAD"])
    except Exception:  # noqa: BLE001
        return "unknown"


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run_replay(replay: Path, inp: Path, book: str, repeat: int, latency: bool, tmp: Path) -> dict:
    js = tmp / f"{book}.json"
    cmd = [str(replay), str(inp), "--book", book, "--repeat", str(repeat), "--json", str(js)]
    if latency:
        cmd.append("--latency")
    subprocess.run(cmd, check=True, capture_output=True)
    return json.loads(js.read_text())


def determinism(replay: Path, inp: Path, book: str, tmp: Path) -> dict:
    hashes = []
    for i in range(2):
        out = tmp / f"events_{book}_{i}.bin"
        subprocess.run(
            [str(replay), str(inp), "--book", book, "--out", str(out)],
            check=True,
            capture_output=True,
        )
        hashes.append(sha256(out))
    return {"sha256": hashes[0], "identical": hashes[0] == hashes[1]}


def summarize(raw: dict) -> dict:
    runs = raw["runs"]
    mps = [r["msgs_per_sec"] for r in runs]
    med = statistics.median(mps)
    s = {
        "runs": len(runs),
        "msgs_per_sec_median": med,
        "msgs_per_sec_min": min(mps),
        "msgs_per_sec_max": max(mps),
        "msgs_per_sec_spread_pct": (max(mps) - min(mps)) / med * 100,
        "msgs_per_sec_cv_pct": (statistics.pstdev(mps) / statistics.mean(mps) * 100)
        if len(mps) > 1
        else 0.0,
        "events": runs[0]["events"],
        "trades": runs[0]["trades"],
        "timer_overhead_ns": raw["timer_overhead_ns"],
        "clock_resolution_ns": raw.get("clock_resolution_ns", 0),
        "warmup_runs": raw.get("warmup_runs", 0),
        "latency_sampled": raw["latency_sampled"],
        "mean_ns_from_throughput": 1e9 / med,
        "qos": raw.get("qos", "unknown"),
    }
    # Share of each run's user CPU time on performance cores (Apple Silicon;
    # -1 where the OS does not report it). A run on an efficiency core is slow
    # for a reason that has nothing to do with the code.
    pc = [r["pcore_frac"] for r in runs if r.get("pcore_frac", -1) >= 0]
    if pc:
        s["pcore_frac_min"] = min(pc)
        s["pcore_frac_median"] = statistics.median(pc)
    if raw["latency_sampled"]:
        for k in ("p50_ns", "p90_ns", "p99_ns", "p999_ns", "max_ns", "mean_ns"):
            vals = [r[k] for r in runs]
            s[k + "_median"] = statistics.median(vals)
            s[k + "_min"] = min(vals)
            s[k + "_max"] = max(vals)
    return s


def combine(invs: list[dict]) -> dict:
    """One book's summary over several replay processes: the headline is the median of
    their medians and the noise floor the spread of those medians. One process: as is."""
    if len(invs) == 1:
        return invs[0]
    meds = [s["msgs_per_sec_median"] for s in invs]
    med = statistics.median(meds)
    s = dict(invs[0])
    s.update(
        msgs_per_sec_median=med,
        msgs_per_sec_min=min(meds),
        msgs_per_sec_max=max(meds),
        msgs_per_sec_spread_pct=(max(meds) - min(meds)) / med * 100,
        msgs_per_sec_cv_pct=statistics.pstdev(meds) / statistics.mean(meds) * 100,
        mean_ns_from_throughput=1e9 / med,
        invocation_medians=meds,
    )
    pc = [x["pcore_frac_min"] for x in invs if "pcore_frac_min" in x]
    if pc:
        s["pcore_frac_min"] = min(pc)
        s["pcore_frac_median"] = statistics.median(x["pcore_frac_median"] for x in invs)
        s["invocation_pcore_frac_min"] = pc
    return s


BASELINE_BOOKS = {"map"}  # MapLevels, the std::map baseline the array book is measured against


def book_tags(book: str) -> tuple[str, str]:
    """(rate, latency) rounding tags for a book's row: against the engine for the fast
    book; the opposite for the std::map baseline, so the gap between them is never widened.
    The noise floor rounds up for both: it is a spread, not a speed."""
    return ("low", "high") if book in BASELINE_BOOKS else ("high", "low")


def fmt_ns(ns: float, favourable: str = "low") -> str:
    """A latency, rounded up (low) unless it is a baseline's (exchange_tools.rounding)."""
    if ns >= 1000:
        return f"{fmt(ns / 1000, 2, favourable)} µs"
    return f"{fmt(ns, 0, favourable)} ns"


def edge(s: dict, key: str, favourable: str) -> float:
    """A book's median percentile at the edge its tag asks for: our book's at the bucket's
    upper edge, the baseline's at the lower edge (histogram_edges.median_edge)."""
    return median_edge(s[key + "_median"], s[key + "_max"], favourable)


def markdown(result: dict) -> str:
    m = result["machine"]
    inp = result["input"]
    cpu = m.get("cpu", "unknown CPU")
    hw = f"{cpu} ({m.get('cores', '?')} cores, {m.get('memory_gb', '?')} GB)"
    hw += f", {m.get('platform', '')}"
    load = m.get("load_avg_1m")
    cores = m.get("cores") or 1
    cond = ""
    if load is not None:
        cond = f" 1-minute load average at start: {load}"
        if load > cores:
            cond += (
                f" (**above the {cores} cores: other work was running; "
                "treat these as a lower bound and rerun on an idle machine**)"
            )
        cond += "."
    k = result.get("invocations", 1)
    if k > 1:
        how = (
            f"Each throughput is the median over {k} separate replay processes, run one after "
            f"another with the books alternating, of each process's median of {result['repeat']} "
            "back-to-back runs; the noise floor is half the spread (max minus min) of those "
            f"{k} medians as ± a percentage of the median, with the slowest and fastest process "
            "in brackets."
        )
    else:
        how = (
            f"Each number is the median of {result['repeat']} back-to-back runs; "
            "the noise floor is half the spread (max minus min) of those runs as ± a "
            "percentage of the median, with the slowest and fastest run in brackets."
        )
    pcs = [s["pcore_frac_min"] for s in result["books"].values() if "pcore_frac_min" in s]
    if pcs:
        how += (
            " Every timed run reported the share of its CPU time spent on performance "
            f"cores; the lowest was {fmt(100 * min(pcs), 0, 'none')}%."
        )
    lines = [
        f"Measured {result['timestamp_utc'][:10]} at commit `{result['commit']}` on {hw}. "
        f"Release build (`-O3`), single thread, one shard.{cond}",
        "",
        f"Input: `{inp['name']}`, {inp['messages']:,} messages over {inp['symbols']} symbol(s), "
        f"**{inp['kind']}**. {how}",
        "",
        "| Book | Throughput (msgs/s) | Noise floor | mean | p50 | p99 | p99.9 | max "
        "| Trades/run | Replay identical |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for book, s in result["books"].items():
        det = result["determinism"][book]
        rate, lt = book_tags(book)
        # derived from the throughput column at render time, so the two always agree (the
        # stored mean_ns_from_throughput of the 2026-12-04 slot run does not equal it)
        mean = fmt_ns(1e9 / s["msgs_per_sec_median"], lt)
        if s["latency_sampled"]:
            lat = [fmt_ns(edge(s, k, lt), lt) for k in ("p50_ns", "p99_ns", "p999_ns")]
            lat.append(fmt_ns(s["max_ns_median"], lt))  # the exact largest sample, no bucket
            res = s.get("clock_resolution_ns", 0)
            if res and s["p50_ns_median"] <= res:
                lat[0] = f"< {res} ns*"
        else:
            lat = ["-"] * 4
        floor = (
            f"±{fmt(s['msgs_per_sec_spread_pct'] / 2, 1, 'low')}% "
            f"({fmt(s['msgs_per_sec_min'], 0, rate, grouping=True)} to "
            f"{fmt(s['msgs_per_sec_max'], 0, rate, grouping=True)})"
        )
        ident = f"{'yes' if det['identical'] else 'NO'} (`{det['sha256'][:12]}`)"
        cells = [
            book,
            fmt(s["msgs_per_sec_median"], 0, rate, grouping=True),
            floor,
            mean,
            *lat,
            f"{s['trades']:,}",
            ident,
        ]
        lines.append("| " + " | ".join(cells) + " |")
    sampled = [s for s in result["books"].values() if s["latency_sampled"]]
    if sampled:
        res = sampled[0].get("clock_resolution_ns", 0)
        lines += [
            "",
            "Mean is total run time divided by messages (no per-message timer). The percentiles "
            "are `steady_clock` around each `apply()` call in the same process, from separate runs "
            f"so the timer does not slow the throughput loop. \\* The clock ticks every {res} ns "
            "on this machine, so a p50 at or below one tick means the median message is faster "
            "than the clock can resolve; p99 and above are well over one tick and are real. "
            "Histogram resolution is 6.25% (16 sub-buckets per power of two): the fast book's "
            "p50, p99 and p99.9 are bucket upper edges (the median plus the bucket width at "
            "the largest run's value), so the true value is below them; the map baseline's "
            "are bucket lower edges, so the true value is at or above them. The max is "
            "scheduler preemption: macOS, no core isolation.",
        ]
    return "\n".join(lines)


def update_readme(readme: Path, table: str) -> None:
    start, end = "<!-- bench:start -->", "<!-- bench:end -->"
    text = readme.read_text()
    if start not in text or end not in text:
        raise SystemExit(f"{readme} lacks {start}/{end} markers")
    pre, rest = text.split(start, 1)
    _, post = rest.split(end, 1)
    readme.write_text(f"{pre}{start}\n{table}\n{end}{post}")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--replay", required=True, type=Path)
    ap.add_argument("--input", required=True, type=Path)
    ap.add_argument("--kind", default="synthetic Poisson flow (tools/exchange_tools/gen_flow.py)")
    ap.add_argument("--repeat", type=int, default=10)
    ap.add_argument(
        "--invocations",
        type=int,
        default=1,
        help="separate replay processes per book for throughput (median of their medians)",
    )
    ap.add_argument("--book", choices=["fast", "map", "both"], default="both")
    ap.add_argument("--no-latency", action="store_true")
    ap.add_argument(
        "--results-dir",
        type=Path,
        default=Path(__file__).resolve().parents[2] / "bench" / "results",
    )
    ap.add_argument("--update-readme", type=Path)
    a = ap.parse_args(argv)

    repo = Path(__file__).resolve().parents[2]
    books = ["fast", "map"] if a.book == "both" else [a.book]
    result = {
        "timestamp_utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "commit": git_commit(repo),
        "machine": machine_info(),
        "repeat": a.repeat,
        "invocations": a.invocations,
        "input": {
            "name": a.input.name,
            "bytes": a.input.stat().st_size,
            "messages": a.input.stat().st_size // 48,
            "sha256": sha256(a.input),
            "kind": a.kind,
        },
        "books": {},
        "determinism": {},
    }
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        per_book: dict[str, list[dict]] = {b: [] for b in books}
        for i in range(a.invocations):
            for book in books:
                print(f"[{book}] throughput x{a.repeat} ({i + 1}/{a.invocations})", file=sys.stderr)
                thr = run_replay(a.replay, a.input, book, a.repeat, False, tmp)
                per_book[book].append(summarize(thr))
                result["input"]["symbols"] = thr["symbols"]
        for book in books:
            s = combine(per_book[book])
            if not a.no_latency:
                print(f"[{book}] latency x{a.repeat}", file=sys.stderr)
                lat = summarize(run_replay(a.replay, a.input, book, a.repeat, True, tmp))
                for k, v in lat.items():
                    if k.startswith(
                        ("p50", "p90", "p99", "max_ns", "mean_ns", "timer", "clock", "latency")
                    ):
                        s[k] = v
            result["books"][book] = s
            print(f"[{book}] determinism", file=sys.stderr)
            result["determinism"][book] = determinism(a.replay, a.input, book, tmp)

    a.results_dir.mkdir(parents=True, exist_ok=True)
    out = a.results_dir / (result["timestamp_utc"].replace(":", "") + ".json")
    out.write_text(json.dumps(result, indent=2) + "\n")
    table = markdown(result)
    print(table)
    print(f"\nwrote {out}", file=sys.stderr)
    if a.update_readme:
        update_readme(a.update_readme, table)
        print(f"updated {a.update_readme}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
