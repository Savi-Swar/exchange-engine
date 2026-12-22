"""The scored rerun of the failover row with the Raft TCP sender fixed (run 50984031518,
bench/predictions/2026-12-21-failover-stale-tcp.md): both checks recompute, the row is
not met with claim 2 the only row miss, the mechanism claims hold except M3, and the
figures the outcome and README quote are the files'."""

from __future__ import annotations

import importlib.util
import json
import statistics
import sys
from datetime import datetime
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
RUN = "50984031518"
SCORE = REPO / f"bench/results/failover-row-score-{RUN}.json"
PREVOTE = REPO / f"bench/results/failover-prevote-{RUN}.json"
PREDICTION = REPO / "bench/predictions/2026-12-21-failover-stale-tcp.md"
FILES = [REPO / f"bench/results/soaks-kills1000-{RUN}-{i}.json" for i in range(3)]


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


fs = load("failover_row_score")
pv = load("failover_prevote_report")
D = json.loads(SCORE.read_text())
SET = json.loads(PREVOTE.read_text())["sets"]["scored-fsync-on-3d87352"]
RUNS = [json.loads(f.read_text()) for f in FILES]


def kills(d: dict) -> list[dict]:
    return [k for k in d["kill_detail"] if k.get("failover_ms") is not None]


def stalled(k: dict) -> bool:
    return any(s["dropped_ticks"] > 0 for s in k["survivors"].values())


def test_both_files_recompute_against_this_prediction():
    assert fs.main(["check", str(SCORE)]) == 0
    assert pv.main(["check", str(PREVOTE)]) == 0
    assert D["prediction"] == "bench/predictions/2026-12-21-failover-stale-tcp.md"
    assert D["commit"] == "3d87352b40a3788c6455d8c0552b9ccc8bda1ce6"
    assert D["files"] == [f.name for f in FILES]
    assert SET["files"] == [f.name for f in FILES]


def test_row_missed_on_claim_2_only():
    held = {k: v["held"] for k, v in D["claims"].items()}
    assert held.pop("2_every_failover_under_100ms") is False
    assert all(held.values())
    assert D["row_met"] is False
    assert D["under_100ms_total"] == 2986 and D["failovers_total"] == 3000
    assert [r["under_bound"] for r in D["runs"]] == [998, 991, 997]
    assert D["acknowledged_total"] == 3503372


def test_mechanism_claims():
    shares = [r["second_round"] / r["kills_traced"] for r in SET["runs"]]
    assert all(s <= 0.12 for s in shares)  # M1
    assert SET["second_round_total"] == 213 and SET["kills_traced_total"] == 3000
    assert SET["second_round_share"] == 0.071  # M2: at most 9%
    slow = [k for d in RUNS for k in kills(d) if k["failover_ms"] >= 100]
    assert len(slow) == SET["over_100ms_total"] == 14
    assert sum(stalled(k) for k in slow) == 12  # M3 missed: 12 of 14
    assert sum(r["over_100ms_dropped_ticks"] for r in SET["runs"]) == 12
    median = statistics.median(k["failover_ms"] for d in RUNS for k in kills(d))
    assert round(median, 1) == 67.3 < 72  # M4


def test_the_two_slow_kills_without_a_stall():
    d = RUNS[0]
    plain = [k for k in kills(d) if k["failover_ms"] >= 100 and not stalled(k)]
    assert [k["kill"] for k in plain] == [252, 980]
    assert [k["failover_ms"] for k in plain] == [104.5, 105.2]
    assert [k["election_ms"] for k in plain] == [94.7, 84.1]
    for k in plain:
        assert max(s["pre_vote_rounds"] for s in k["survivors"].values()) == 1
        assert not any(s["refused_leader_alive"] for s in k["survivors"].values())
    fired = [sorted(s["fired_timeout_ticks"] for s in k["survivors"].values()) for k in plain]
    assert fired == [[16, 17], [0, 17]]


def test_quoted_figures():
    text = PREDICTION.read_text()
    worst = RUNS[1]["kill_detail"][12]
    assert worst["kill"] == 12 and worst["failover_ms"] == D["failover_max_ms"] == 1065.6
    drops = [s["dropped_ticks"] for s in worst["survivors"].values()]
    rounds = [s["pre_vote_rounds"] for s in worst["survivors"].values()]
    assert drops == [51, 108] and rounds == [10, 5]
    assert "(51 and 108 dropped ticks)" in text and "10 and 5\npre-vote rounds" in text
    assert [sum(stalled(k) for k in kills(d)) for d in RUNS] == [12, 31, 11]
    assert "Survivor stall kills 12, 31 and 11 of each 1,000" in text
    for i, r in enumerate(D["runs"]):
        row = f"| {i} | "
        line = next(x for x in text.splitlines() if x.startswith(row))
        assert (
            f"| {r['under_bound']} | {r['failover_median_ms']} ms | {r['failover_p99_ms']} ms |"
            in line
        )


def test_readme_keeps_the_row_not_met():
    readme = (REPO / "README.md").read_text()
    row = next(
        x
        for x in readme.splitlines()
        if x.startswith("| Failover, kill to the next accepted order")
    )
    assert "**not met**" in row and "**2,986 of 3,000**" in row
    assert "2,994 of 3,000" in row  # the fsync-off figure stays beside it


def test_the_runner_draw_is_named_beside_the_figure():
    assert not any("9V74" in m for m in D["cpu_models"])
    assert "**No job drew an AMD EPYC 9V74.**" in PREDICTION.read_text()
    readme = (REPO / "README.md").read_text()
    row = next(x for x in readme.splitlines() if x.startswith("| Failover, kill to the next"))
    assert "No runner was an AMD EPYC 9V74" in row


def _flat(s: str) -> str:
    return " ".join(s.split())


def _n(x: int) -> str:
    return f"{x:,}"


def test_headline_figures_are_rebuilt_from_the_result_files():
    """Every headline number of the outcome and the README, formatted from the JSON."""
    text = PREDICTION.read_text()
    out = _flat(text[text.index("## Outcome (2026-12-22, run 50984031518") :])
    readme = _flat((REPO / "README.md").read_text())
    before = json.loads((REPO / "bench/results/failover-prevote-50874261080.json").read_text())
    old_share = before["sets"]["scored-fsync-on-bfb5d50"]["second_round_share"]
    under, total = _n(D["under_100ms_total"]), _n(D["failovers_total"])
    meds = [r["failover_median_ms"] for r in D["runs"]]
    p99s = [r["failover_p99_ms"] for r in D["runs"]]
    slow = SET["over_100ms_total"]
    share = round(100 * SET["second_round_total"] / SET["kills_traced_total"], 1)
    # outcome prose and tables
    assert f"Claim 2 missed: {under} of the {total} failovers were under 100 ms" in out
    for i, r in enumerate(D["runs"]):
        cells = (
            f"| {i} | ",
            f"| {r['under_bound']} | {r['failover_median_ms']} ms | {r['failover_p99_ms']} ms "
            f"| {r['failover_max_ms']:,} ms | {SET['runs'][i]['second_round']} |",
        )
        assert any(ln.startswith(cells[0]) and cells[1] in ln for ln in text.splitlines()), i
    pct = [f"{100 * r['second_round'] / r['kills_traced']:.1f}%" for r in SET["runs"]]
    assert f"yes: {', '.join(pct)} |" in out
    assert (
        f"yes: {SET['second_round_total']} of {_n(SET['kills_traced_total'])}, {share}% "
        f"({round(100 * old_share)}% in run 50874261080)" in out
    )
    assert f"**no**: 12 of {slow} |" in out and f"The {slow} kills over 100 ms." in out
    assert f"run 1's kill 12 ({D['failover_max_ms']:,} ms, election" in out
    assert f"**no**: {under} of {total} |" in out
    assert f"({_n(D['acknowledged_total'])} acknowledged)" in out
    assert f"No acknowledged order of {_n(D['acknowledged_total'])} was lost" in readme
    # README: the headline row and the Failover tail paragraph
    assert (
        f"median {min(meds)} to {max(meds)} ms, p99 {min(p99s)} to {max(p99s)} ms; "
        f"**{under} of {total}** under 100 ms, 12 of the {slow} slower ones" in readme
    )
    per_run = ", ".join(str(r["under_bound"]) for r in D["runs"][:2])
    assert (
        f"put {under} of {total} failovers under 100 ms: {per_run} and "
        f"{D['runs'][2]['under_bound']}, medians {min(meds)} to {max(meds)} ms" in readme
    )
    assert f"The worst was {D['failover_max_ms']:,} ms" in readme
    assert (
        f"{SET['second_round_total']} of the {_n(SET['kills_traced_total'])} kills took a "
        "second pre-vote round" in readme
    )
    assert (
        f"against {_n(before['sets']['scored-fsync-on-bfb5d50']['second_round_total'])} "
        "in the run before the fix" in readme
    )
    assert share == 7.1 and round(100 * old_share) == 46


def test_slow_kill_details_job_times_and_acknowledged_are_the_files():
    """The outcome's per-kill and per-run figures beyond the headline, from the run files."""
    text = PREDICTION.read_text()
    out = _flat(text[text.index("## Outcome (2026-12-22, run 50984031518") :])
    by_kill = [{k["kill"]: k for k in kills(r)} for r in RUNS]

    def stalled(k):
        return any(s["dropped_ticks"] > 0 for s in k["survivors"].values())

    # the table's stalled column and the stall counts per 1,000
    for i, r in enumerate(RUNS):
        slow = [k for k in kills(r) if k["failover_ms"] > 100]
        row = next(ln for ln in text.splitlines() if ln.startswith(f"| {i} | "))
        assert row.endswith(f"| {sum(map(stalled, slow))} of {len(slow)} |"), row
    st = [sum(map(stalled, kills(r))) for r in RUNS]
    pct = ", ".join(f"{100 * s / len(kills(r)):.1f}%" for s, r in zip(st, RUNS, strict=True))
    assert f"Survivor stall kills {st[0]}, {st[1]} and {st[2]} of each 1,000 ({pct})" in out
    # the worst kill
    w = by_kill[1][12]
    sv = list(w["survivors"].values())
    assert w["failover_ms"] == D["failover_max_ms"]
    assert f"kill 12 ({w['failover_ms']:,} ms, election {w['election_ms']} ms)" in out
    assert f"({sv[0]['dropped_ticks']} and {sv[1]['dropped_ticks']} dropped ticks)" in out
    assert (
        f"starting {sv[0]['pre_vote_rounds']} and {sv[1]['pre_vote_rounds']} pre-vote rounds" in out
    )
    # the two plain slow kills: elections, drawn timeouts, the client's gap after the leader
    a, b = by_kill[0][252], by_kill[0][980]
    assert f"kills 252 ({a['failover_ms']} ms) and 980 ({b['failover_ms']} ms)" in out
    assert f"Their elections took {a['election_ms']} and {b['election_ms']} ms" in out
    ta = sorted(s["timeout_ticks_at_kill"] for s in a["survivors"].values())
    tb = [s["timeout_ticks_at_kill"] for s in b["survivors"].values() if s["fired_timeout_ticks"]]
    assert f"were {ta[0]} and {ta[1]} ticks in kill 252 and {tb[0]} in kill 980" in out
    assert [s["fired_timeout_ticks"] for s in b["survivors"].values()].count(0) == 1
    ga = round(a["failover_ms"] - a["election_ms"], 1)
    gb = round(b["failover_ms"] - b["election_ms"], 1)
    assert f"came {ga} and {gb} ms after the new leader" in out
    # acknowledged per run, job times and the harness wall times
    ack = [f"{r['acknowledged'] / 1e6:.2f}" for r in D["runs"]]
    assert f"Acknowledged {ack[0]}, {ack[1]} and {ack[2]} million" in out
    jobs = json.loads((REPO / f"bench/results/failover-rerun-jobs-{RUN}.json").read_text())["jobs"]

    def minutes(j):
        t = [
            datetime.fromisoformat(j[k].replace("Z", "+00:00"))
            for k in ("started_at", "completed_at")
        ]
        return f"{(t[1] - t[0]).total_seconds() / 60:.1f}"

    jt = [minutes(next(j for j in jobs if j["name"] == f"kills ({i})")) for i in range(3)]
    assert f"Job times {jt[0]}, {jt[1]} and {jt[2]} minutes, inside 30 to 45" in out
    wall = [f"{r['wall_s'] / 60:.1f}" for r in RUNS]
    assert f"`wall_s` is {wall[0]}, {wall[1]} and {wall[2]} minutes" in out


def _short_cpu(model: str) -> str:
    """'Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz' -> 'Intel Xeon Platinum 8370C',
    'AMD EPYC 9V45 96-Core Processor' -> 'AMD EPYC 9V45'."""
    s = model.replace("(R)", "").split(" CPU @")[0]
    return " ".join(w for w in s.split() if not w.endswith("-Core") and w != "Processor")


def test_table_cpus_and_the_earlier_medians_are_the_files():
    text = PREDICTION.read_text()
    out = _flat(text[text.index("## Outcome (2026-12-22, run 50984031518") :])
    for i, r in enumerate(D["runs"]):
        assert any(
            ln.startswith(f"| {i} | {_short_cpu(r['cpu_model'])} | ") for ln in text.splitlines()
        ), i
    before = json.loads((REPO / "bench/results/failover-row-score-50874261080.json").read_text())
    meds = [r["failover_median_ms"] for r in before["runs"]]
    pooled = statistics.median(k["failover_ms"] for r in RUNS for k in kills(r))
    assert f"yes: {round(pooled, 1)} ms ({min(meds)} to {max(meds)} per run before)" in out
