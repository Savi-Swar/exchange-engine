#!/usr/bin/env python3
"""The EPYC 9V45 tail study's outcome, from its four committed rounds.

  tail_study_report.py build   writes bench/results/tail-9v45-summary-20261216.json
  tail_study_report.py check   recomputes it and fails if the committed file differs

Every number is computed here from the rounds' rows (scripts/e2e_profile.py
cpu_timeline and friends); nothing is typed in. Rounds (DESIGN.md 17.8):
  1  cputimeline-gha-49798002827: A/A, steal and per-CPU busy per 100 ms
  2  cputimeline-r2-gha-49801909372: clock-gap probe ('probe') and images off ('snap')
  3  cputimeline-r3-gha-49806167192: images off, with the order trace
  4  cputimeline-r4-gha-49807640469: replicas' logs on tmpfs against ext4
"""

from __future__ import annotations

import importlib.util
import json
import statistics
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
RESULTS = REPO / "bench" / "results"
ROUNDS = {
    1: "cputimeline-gha-49798002827-20261216.json",
    2: "cputimeline-r2-gha-49801909372-20261216.json",
    3: "cputimeline-r3-gha-49806167192-20261216.json",
    4: "cputimeline-r4-gha-49807640469-20261216.json",
}
OUT = RESULTS / "tail-9v45-summary-20261216.json"
V45 = "AMD EPYC 9V45"

sys.path.insert(0, str(REPO / "scripts"))
_spec = importlib.util.spec_from_file_location("e2e_profile", REPO / "scripts" / "e2e_profile.py")
ep = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ep)


def rng(xs: list[float], nd: int = 1) -> list[float] | None:
    return [round(min(xs), nd), round(max(xs), nd)] if xs else None


def rows(r: dict, kind: str | None = None):
    """(runner, row) for every row of a round, optionally of one runner kind."""
    for ru in r["runners"]:
        if kind is None or ru.get("kind") == kind:
            for row in ru["result"]["rows"]:
                yield ru, row


def images_on(row: dict) -> bool:
    return "--snapshot-every" not in row["server_args"]


def probed(row: dict) -> bool:
    return (row.get("cpu_timeline") or {}).get("clock_gap") is not None


def stalls(iv: list[dict]) -> int:
    return sum(1 for x in iv if (x["max_us"] or 0) >= ep.STALL_US)


def median_interval_p99(iv: list[dict]) -> float:
    return statistics.median(x["p99_us"] for x in iv if x["orders"] >= 100)


def build() -> dict:
    r = {k: json.loads((RESULTS / f).read_text()) for k, f in ROUNDS.items()}
    out: dict = {
        "_doc": "Outcome numbers of the EPYC 9V45 tail study, computed by "
        "scripts/tail_study_report.py from the four rounds named in 'rounds' (DESIGN.md "
        "17.8). A stall interval is a 100 ms interval whose slowest order took 1 ms or more. "
        "'default path' rows: images on, no clock-gap probe in the run.",
        "rounds": ROUNDS,
    }

    # Steal: the largest /proc/stat steal counter (jiffies since boot) per CPU model.
    steal: dict[str, int] = {}
    for k in (1, 2, 3, 4):
        for ru in r[k]["runners"]:
            m = ru["cpu_model"]
            steal[m] = max(steal.get(m, 0), ru["steal_since_boot"])
    out["steal_since_boot_max_by_model"] = dict(sorted(steal.items()))

    # The 9V45 on the default path (rounds 1 to 3): how busy, how slow, where the tail is.
    v = [
        row
        for k in (1, 2, 3)
        for ru, row in rows(r[k])
        if ru["cpu_model"].startswith(V45)
        and images_on(row)
        and not probed(row)
        and row.get("cpu_timeline")
    ]
    out["v45_default"] = {
        "rows": len(v),
        "busy_cores": rng([x["cpu_breakdown"]["cores"]["busy"] for x in v], 2),
        "steal_cores_max": max(x["cpu_breakdown"]["cores"]["steal"] for x in v),
        "window_p99_us": rng([x["cpu_timeline"]["rtt_p99_us"] for x in v]),
        "median_interval_p99_us": rng(
            [median_interval_p99(x["cpu_timeline"]["intervals"]) for x in v]
        ),
        "stall_intervals_per_window": rng([stalls(x["cpu_timeline"]["intervals"]) for x in v], 0),
        "slowest_order_us_max": max(
            (iv["max_us"] or 0) for x in v for iv in x["cpu_timeline"]["intervals"]
        ),
        "share_of_tail_in_stall_intervals": rng(
            [ep.image_summary(_with_images(x))["share_of_tail_in_stall_intervals"] for x in v],
            2,
        ),
    }

    # Images (rounds 2 and 3, 9V45, default path, image poller on): images that stalled,
    # and stalls that had an image beside them, each against its base rate.
    polled = [x for x in v if "images" in x["cpu_timeline"]["intervals"][0]]
    sums = [ep.image_summary(x["cpu_timeline"]["intervals"]) for x in polled]
    n_img = sum(s["image_intervals"] for s in sums)
    n_st = sum(s["stall_intervals"] for s in sums)
    out["v45_images"] = {
        "rows": len(polled),
        "share_of_image_intervals_with_stall": round(
            sum(s["image_intervals_with_stall"] for s in sums) / n_img, 2
        ),
        "base_rate_stall_or_stall_before": round(
            statistics.mean(s["share_of_intervals_with_stall_or_stall_before"] for s in sums),
            2,
        ),
        "share_of_stalls_near_image_or_rewrite": round(
            sum(s["stall_intervals_near_image_or_rewrite"] for s in sums) / n_st, 2
        ),
        "base_rate_near_image_or_rewrite": round(
            statistics.mean(s["share_of_intervals_near_image_or_rewrite"] for s in sums),
            2,
        ),
    }

    # Images off against on, same runners (rounds 2 'snap' and 3), 9V45.
    ab = {"on": [], "off": []}
    for k, kind in ((2, "snap"), (3, None)):
        for ru, row in rows(r[k], kind):
            if ru["cpu_model"].startswith(V45):
                ab["on" if images_on(row) else "off"].append(row)
    # Same-pair ratio of the images-off arm's window p99 to the images-on arm's.
    pr_ratio = []
    for k, kind in ((2, "snap"), (3, None)):
        for ru in r[k]["runners"]:
            if (kind is not None and ru.get("kind") != kind) or not ru["cpu_model"].startswith(V45):
                continue
            by = {}
            for row in ru["result"]["rows"]:
                by.setdefault(row["pair"], {})[images_on(row)] = row["cpu_timeline"]["rtt_p99_us"]
            pr_ratio += [v[False] / v[True] for v in by.values() if len(v) == 2]
    out["v45_images_off_pair_ratio"] = {
        "pairs": len(pr_ratio),
        "range": rng(pr_ratio, 2),
        "median": round(statistics.median(pr_ratio), 2),
        "pairs_off_lower": sum(1 for x in pr_ratio if x < 1),
    }
    out["v45_images_off"] = {
        arm: {
            "rows": len(xs),
            "stall_intervals_per_window": rng(
                [stalls(x["cpu_timeline"]["intervals"]) for x in xs], 0
            ),
            "window_p99_us": rng([x["cpu_timeline"]["rtt_p99_us"] for x in xs]),
            "window_p99_us_median": round(
                statistics.median(x["cpu_timeline"]["rtt_p99_us"] for x in xs), 1
            ),
        }
        for arm, xs in ab.items()
    }

    # The clock-gap probe on the 9V45 (round 2 'probe', arm change).
    pr = [
        row["cpu_timeline"]["clock_gap"]
        for ru, row in rows(r[2], "probe")
        if ru["cpu_model"].startswith(V45) and probed(row)
    ]
    gm: dict[str, list] = {}
    for ru, row in rows(r[2], "probe"):
        if probed(row):
            g = row["cpu_timeline"]["clock_gap"]["unswitched"]
            gm.setdefault(ru["cpu_model"], []).append(
                (g["max_us"] or 0, g["share_of_tail_overlapping_100us"])
            )
    out["clock_gap_unswitched_by_model"] = {
        m: {
            "rows": len(v),
            "max_us": max(x[0] for x in v),
            "tail_overlapping_100us_max": max(x[1] for x in v),
        }
        for m, v in sorted(gm.items())
    }
    out["v45_clock_gap"] = {
        "rows": len(pr),
        "unswitched_gap_max_us": max(g["unswitched"]["max_us"] or 0 for g in pr),
        "unswitched_time_share_max": max(g["unswitched"]["time_share"] for g in pr),
        "tail_orders_overlapping_unswitched_100us_max": max(
            g["unswitched"]["share_of_tail_overlapping_100us"] for g in pr
        ),
    }

    # The fixed stall of the images-off arm (round 3): the 16,384th order of a symbol.
    def has_16383(row):
        return any(
            o["seq"] == 16383
            for x in row["cpu_timeline"]["intervals"]
            for o in x.get("slowest", [])
        )

    off = [row for _, row in rows(r[3]) if not images_on(row)]
    on = [row for _, row in rows(r[3]) if images_on(row)]
    rtts = [
        o["rtt_us"]
        for row in off
        for x in row["cpu_timeline"]["intervals"]
        for o in x.get("slowest", [])
        if o["seq"] == 16383
    ]
    out["seq_16383_stall"] = {
        "images_off_rows": len(off),
        "images_off_rows_with_it": sum(1 for x in off if has_16383(x)),
        "images_on_rows": len(on),
        "images_on_rows_with_it": sum(1 for x in on if has_16383(x)),
        "rtt_us": rng(rtts),
    }

    # Where the tail's time goes (round 3, 9V45): each hop's share of the slowest 1%'s
    # time, per arm, and which hop is the largest in each row.
    hops: dict[str, dict] = {}
    for ru, row in rows(r[3]):
        if not ru["cpu_model"].startswith(V45):
            continue
        h = row["order_trace"]["tail"]["hops"]
        d = hops.setdefault("images_on" if images_on(row) else "images_off", {"rows": []})
        d["rows"].append({k: v["share_of_rtt"] for k, v in h.items()})
    out["v45_tail_hops"] = {
        arm: {
            "rows": len(d["rows"]),
            "queue_share": rng([x["queue"] for x in d["rows"]], 2),
            "follower_wake_share": rng([x["follower_wake"] for x in d["rows"]], 2),
            "largest_hop": dict(
                sorted(
                    {
                        k: sum(1 for x in d["rows"] if max(x, key=x.get) == k)
                        for k in {max(x, key=x.get) for x in d["rows"]}
                    }.items()
                )
            ),
            "rows_with_queue_share_under_quarter": sum(1 for x in d["rows"] if x["queue"] < 0.25),
        }
        for arm, d in sorted(hops.items())
    }

    # The loop's Step stage (inbound messages and proposals through the node, where the
    # log vector grows): passes of 1 ms or more and of 4 ms or more per replica per run.
    def step_passes(row, i, lo):
        h = row["raft_after"][i]["raft_stages"]["step"]["hist"]
        before = row.get("raft_before")
        hb = before[i]["raft_stages"]["step"]["hist"] if before and before[i] else [0] * len(h)
        return sum(x - y for x, y in zip(h[lo:], hb[lo:], strict=True))

    loop: dict[str, dict] = {}
    for k, label in ((3, "round3"), (4, "round4")):
        for _, row in rows(r[k]):
            key = f"{label}_images_{'on' if images_on(row) else 'off'}_{row.get('work_fs', 'ext4')}"
            d = loop.setdefault(key, {"ge_1ms": [], "ge_4ms": []})
            for i in range(len(row["raft_after"])):
                d["ge_1ms"].append(step_passes(row, i, 11))
                d["ge_4ms"].append(step_passes(row, i, 13))
    ladder: dict[int, list[int]] = {}
    for _, row in rows(r[3]):
        if images_on(row):
            continue
        for i, ra in enumerate(row["raft_after"]):
            h = ra["raft_stages"]["step"]["hist"]
            before = row.get("raft_before")
            hb = before[i]["raft_stages"]["step"]["hist"] if before else [0] * len(h)
            for b in range(9, 15):
                ladder.setdefault(b, []).append(h[b] - hb[b])
    # bucket b holds [2^(b-1), 2^b) us
    out["images_off_step_ladder"] = {
        f"{2 ** (b - 1)}_to_{2**b}_us": {
            "min": min(v),
            "max": max(v),
            "replica_runs": len(v),
            "share_with_one_or_more": round(sum(1 for x in v if x) / len(v), 2),
        }
        for b, v in sorted(ladder.items())
    }
    out["step_passes_per_replica_run"] = {
        key: {
            "replica_runs": len(d["ge_1ms"]),
            "ge_1ms_mean": round(statistics.mean(d["ge_1ms"]), 2),
            "ge_4ms_range": rng(d["ge_4ms"], 0),
        }
        for key, d in sorted(loop.items())
    }

    # tmpfs against ext4 (round 4), per CPU model: medians over rows.
    fs: dict[str, dict] = {}
    for ru, row in rows(r[4]):
        m = ru["cpu_model"]
        d = fs.setdefault(m, {}).setdefault(row["work_fs"], {"stalls": [], "p99": [], "wb": []})
        d["stalls"].append(stalls(row["cpu_timeline"]["intervals"]))
        d["p99"].append(row["cpu_timeline"]["rtt_p99_us"])
        w = row["cpu_timeline"].get("writeback") or {}
        if w.get("stall_intervals"):
            d["wb"].append(w["share_of_stall_intervals_with_writeback"])
    out["tmpfs"] = {
        m: {
            f: {
                "rows": len(d["p99"]),
                "stall_intervals_median": statistics.median(d["stalls"]),
                "window_p99_us_median": round(statistics.median(d["p99"]), 1),
                "share_of_stall_intervals_with_writeback_max": max(d["wb"]) if d["wb"] else None,
            }
            for f, d in sorted(by.items())
        }
        for m, by in sorted(fs.items())
    }
    return out


def _with_images(row: dict) -> list[dict]:
    """image_summary needs an 'images' list per interval; round 1 had no poller."""
    return [{**x, "images": x.get("images", [])} for x in row["cpu_timeline"]["intervals"]]


def main(argv: list[str]) -> int:
    if len(argv) != 2 or argv[1] not in ("build", "check"):
        print(__doc__)
        return 2
    s = build()
    if argv[1] == "build":
        OUT.write_text(json.dumps(s, indent=1) + "\n")
        print(f"wrote {OUT}")
        return 0
    if json.loads(OUT.read_text()) != json.loads(json.dumps(s)):
        print(f"{OUT.name} differs from what the rounds give; run build")
        return 1
    print(f"{OUT.name} matches the rounds")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
