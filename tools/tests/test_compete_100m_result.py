"""The committed 100M-New-order week. The frozen scorer's `check` passes on the score; the
score is run 51413915693's first attempt at the scored commit, and is consistent with
itself and with the run's jobs record. Every figure and verdict word that the Outcome
section of bench/predictions/2026-12-23-compete-100m-orders.md and the README quote is
rebuilt here from those two JSON files and must appear in the text as written.

The artifacts themselves (1.2 GB) are not committed, so the score cannot be rebuilt from
them here. `check` recomputes every summary and verdict from the inputs the score keeps,
which are the 14 part results, the barrier mtimes, the timings, the merged week and the
run record."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "compete_week_score", REPO / "scripts" / "compete_week_score.py"
)
sc = importlib.util.module_from_spec(spec)
sys.modules["compete_week_score"] = sc
spec.loader.exec_module(sc)

COMMIT = "5fc7751fed99e271a8b9f4b33c7dfd8cbe0f3082"
RUN = "51413915693"
SCORE = REPO / f"bench/results/week100m-score-gha-{RUN}.json"
JOBS = REPO / f"bench/results/week100m-jobs-gha-{RUN}.json"
D = json.loads(SCORE.read_text())
J = json.loads(JOBS.read_text())["jobs"]
P = D["summary"]["parts"]
RAW = D["raw"]
KEYS = [f"{d}-{k}" for d in range(7) for k in range(2)]
PART0, PART1 = [f"{d}-0" for d in range(7)], [f"{d}-1" for d in range(7)]


def flat(text: str) -> str:
    return " ".join(text.split())


PRED = (REPO / "bench/predictions/2026-12-23-compete-100m-orders.md").read_text()
OUTCOME = PRED[PRED.index("## Outcome (2026-12-24)") :]
OUT = flat(OUTCOME)
README = (REPO / "README.md").read_text()
ROW = next(x for x in README.splitlines() if x.startswith("| Simulated competition week"))
PARA = flat(README[README.index("The 100M-new-order week") :].split("\n\n")[0])
# How the text names each CPU model the results record.
SHORT = {
    "AMD EPYC 7763 64-Core Processor": "AMD EPYC 7763",
    "AMD EPYC 9V74 80-Core Processor": "AMD EPYC 9V74",
    "AMD EPYC 9V45 96-Core Processor": "AMD EPYC 9V45",
    "Intel(R) Xeon(R) 6975P-C": "Intel Xeon 6975P-C",
    "INTEL(R) XEON(R) PLATINUM 8573C": "Intel Xeon Platinum 8573C",
    "Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz": "Intel Xeon Platinum 8370C",
}
WORDS = {1: "one", 2: "two", 3: "three", 4: "four", 5: "five", 6: "six", 7: "seven"}


def cpu(k: str) -> str:
    return SHORT[RAW["parts"][k]["machine_before"]["cpu_model"]]


def job(d: int, k: int) -> dict:
    name = f"day{'2' if k else ''} ({d}, 200, day-{d}{'-part1' if k else ''}, 0)"
    return next(j for j in J if j["name"] == name)


def at(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def n(x) -> str:
    return f"{x:,}"


def held() -> int:
    return sum(D["claims"].values())


def no_incident() -> str:
    """The verdict words the text uses, derived from the score."""
    w = RAW["week"]
    clean = (
        w["incident_free"] and w["incidents"] == [] and all(P[k]["incidents"] == [] for k in KEYS)
    )
    return "no incident" if clean else "incidents"


def identically() -> str:
    ok = RAW["week"]["check"]["logs_replay_identically"] and all(P[k]["replay"] for k in KEYS)
    return "identically" if ok else "differently"


# Exploration's full-size parts ran only on these (the prediction's Limits): typed, not
# measured. The CPU clause counts the scored week's models outside this set.
EXPLORED_FULL_SIZE = {"AMD EPYC 7763", "Intel Xeon Platinum 8573C"}


def cpu_clause() -> str:
    counts = Counter(cpu(k) for k in KEYS)
    new = len(set(counts) - EXPLORED_FULL_SIZE)
    return (
        f"{WORDS[len(counts)]} CPU models, {WORDS[new]} of them "
        "not used by any full-size exploration part"
    )


def gaps(k: str) -> tuple[float, float]:
    mt = {
        f[0]: float(f[1]) for f in (x.split() for x in RAW["sync"][k].splitlines()) if len(f) == 2
    }
    ready = max(t for m, t in mt.items() if m.startswith("ready."))
    stopped = max(t for m, t in mt.items() if m.startswith("stopped."))
    return (mt["go"] - ready) * 1000, (mt["drain"] - stopped) * 1000


# -- the score itself ------------------------------------------------------------


def test_check_passes_and_every_claim_holds():
    assert sc.main(["check", str(SCORE)]) == 0
    assert D["summary"]["gate"] == []
    assert D["claims"] == dict.fromkeys(sc.CLAIMS, True)


def test_the_run_record_and_jobs_record_are_the_scored_runs():
    assert (D["commit"], D["run"], D["prediction"]) == (COMMIT, RUN, sc.PREDICTION)
    m = RAW["run_meta"]
    assert (m["id"], m["run_attempt"], m["head_sha"]) == (int(RUN), 1, COMMIT)
    assert m["path"] == ".github/workflows/compete-week.yml"
    assert m["head_branch"] == "profile/try-compete-100m-week"
    assert (m["event"], m["status"], m["conclusion"]) == (
        "workflow_dispatch",
        "completed",
        "success",
    )
    assert len(J) == 16
    assert {(j["run_id"], j["run_attempt"], j["head_sha"]) for j in J} == {(int(RUN), 1, COMMIT)}
    assert {(j["status"], j["conclusion"]) for j in J} == {("completed", "success")}


def test_the_score_agrees_with_itself():
    w, parts = RAW["week"], [RAW["parts"][k] for k in KEYS]
    assert w["commits"] == [COMMIT[:7]]
    assert [j["runner"]["GITHUB_RUN_ID"] for j in w["jobs"]] == [RUN] * 14
    assert all(p["runner"]["GITHUB_RUN_ID"] == RUN and p["commit"] == COMMIT[:7] for p in parts)
    tops = [p["new_orders"] for p in parts]
    assert w["new_orders"] == sum(tops) == D["summary"]["week"]["new_orders_sum_of_parts"]
    assert w["messages"] == sum(p["messages"] for p in parts) == D["summary"]["week"]["messages"]
    assert w["check"]["reconciled_account_days"] == sum(P[k]["reconciled"] for k in KEYS)
    for a, b in zip(PART0, PART1, strict=True):  # part 1 replays exactly part 0's logs
        assert P[b]["resumed_messages"] == P[a]["messages"]
        assert P[b]["adopted_orders"] == P[a]["carry_open_orders"]
    for k in KEYS:
        assert P[k]["new_per_s"] == round(P[k]["new_orders_day_line"] / P[k]["wall_s"], 3)
        assert P[k]["job_total_s"] == RAW["timings"][k]["total_s"]


# -- the Outcome section ------------------------------------------------------------


def test_the_headline_and_the_verdict_word():
    assert held() == 12
    met = all(
        D["claims"][c]
        for c in (
            "1_target_met",
            "3_incident_free",
            "4_logs_replay_identically",
            "5_every_account_reconciled",
        )
    )
    assert met
    new = D["summary"]["week"]["new_orders"]
    assert f"**{held()} of {len(sc.CLAIMS)} claims held. The row" in OUT
    assert f"is met as defined above (claims 1, 3, 4 and 5): {n(new)} New orders in 7 days" in OUT
    yes = re.findall(r"^\| \d+ [^|]+ \| (yes|no) \|", OUTCOME, re.M)
    assert yes == ["yes" if D["claims"][c] else "no" for c in sc.CLAIMS]


def test_the_claims_table_figures():
    w = RAW["week"]
    nps, cm = [P[k]["new_per_s"] for k in KEYS], [P[k]["cpu_median"] for k in KEYS]
    job_s, res = [P[k]["job_total_s"] for k in KEYS], [P[k]["resume_s"] for k in PART1]
    ad = [P[k]["adopted_orders"] for k in PART1]
    assert f"| 1 target_met | yes | {n(w['new_orders'])} New orders, the sum of the 14 parts" in OUT
    assert f"{n(w['check']['reconciled_account_days'])} account-days, 0 mismatches" in OUT
    assert (
        f"resume {min(res)} to {max(res)} s; adopted = carried, {n(min(ad))} to {n(max(ad))} orders"
        in OUT
    )
    assert f"| 9 New/s per part | yes | {min(nps):.1f} to {max(nps):.1f} |" in OUT
    assert f"| 10 busy-CPU median | yes | {min(cm)} to {max(cm)} of 4, never over_limit |" in OUT
    assert f"timings `total_s` {n(min(job_s))} to {n(max(job_s))} s" in OUT
    assert (
        f"{P['0-0']['reconciled']} in every part 0, {P['0-1']['reconciled']} in every part 1" in OUT
    )
    assert {P[k]["reconciled"] for k in PART0} == {184} and {P[k]["reconciled"] for k in PART1} == {
        176
    }
    assert not any(P[k]["cpu_over_limit"] for k in KEYS)


def test_every_row_of_the_part_table():
    for d in range(7):
        for k in range(2):
            key, p = f"{d}-{k}", P[f"{d}-{k}"]
            p90 = RAW["parts"][key]["days"][0]["cpu_busy"]["p90"]
            resume = f"{p['resume_s']} s" if k else ""
            row = (
                f"| {d} | {k} | {job(d, k)['id']} | {cpu(key)} | {p['wall_s']:,.1f} s | "
                f"{n(p['new_orders'])} | {p['new_per_s']:.1f} "
                f"| {p['cpu_median']:.2f} ({p90:.2f}) | "
                f"{resume} | {n(p['job_total_s'])} |"
            )
            assert flat(row) in OUT, row


def test_the_week_days_and_probes():
    w, s = RAW["week"], D["summary"]["week"]
    assert f"{n(w['messages'])} messages and {n(w['trades'])} trades" in OUT
    assert (
        f"{n(w['check']['drop_copy_fills'])} drop-copy fills; "
        f"{w['check']['fix_gateway_rpc_errors']} FIX gateway RPC errors" in OUT
    )
    days = [P[f"{d}-0"]["new_orders"] + P[f"{d}-1"]["new_orders"] for d in range(7)]
    over = [x - sc.DAY_ORDERS for x in days]
    assert (
        f"closed {min(over)} to {max(over)} New orders over its "
        f"{n(sc.DAY_ORDERS)}, between {n(min(days))} and {n(max(days))}" in OUT
    )
    probes = [P[k]["new_orders"] - P[k]["new_orders_day_line"] for k in PART0]
    listed = ", ".join(str(x) for x in probes[:-1]) + f" and {probes[-1]}"
    assert (
        f"added {n(s['probe_orders'])} New orders, not about {n(7 * 288)}: {listed} for days 0 to 6"
        in OUT
    )
    assert sum(probes) == s["probe_orders"]
    assert f"inside the {n(s['new_orders'] - sc.TARGET)} by which the week closed over 100M" in OUT
    line_sum = sum(P[k]["new_orders_day_line"] for k in KEYS)
    assert line_sum > sc.TARGET
    assert f"the 14 day lines sum to {n(line_sum)}, also over the target" in OUT


def test_the_dispatch_log_and_times():
    m = RAW["run_meta"]
    created, merged = (
        at(m["created_at"]),
        at(next(j for j in J if j["name"] == "merge")["completed_at"]),
    )
    assert f"created at {created:%H:%M:%S}Z on {created:%Y-%m-%d}" in OUT
    assert f"the merge job ended at {merged:%H:%M:%S}Z on {merged:%Y-%m-%d}" in OUT
    h, mins = divmod(int((merged - created).total_seconds()) // 60, 60)
    assert f"{h} h {mins} min after the run was created" in OUT
    assert (
        f"| {RUN} | {created:%Y-%m-%d %H:%M:%S} | {m['run_attempt']} "
        f"| {len(J)} of {len(J)} succeeded | scored |" in OUT
    )
    pauses = [at(job(d, 1)["started_at"]) - at(job(d, 0)["completed_at"]) for d in range(7)]

    def hms(t):
        s = int(t.total_seconds())
        return f"{s // 3600} h {s % 3600 // 60} min {s % 60} s"

    assert f"took {hms(min(pauses))} to {hms(max(pauses))}, because part 1 waits" in OUT


def test_the_closest_bound_and_the_runner_draw():
    cm = {k: P[k]["cpu_median"] for k in KEYS}
    low = min(cm, key=cm.get)
    d, k = low.split("-")
    assert (
        f"Day {d}'s part {k} had a busy-CPU median of {cm[low]} against "
        f"claim 10's floor of {sc.CPU_MEDIAN[0]}, on an {cpu(low)}" in OUT
    )
    nxt = sorted(cm.values())[1:3]
    assert f"were next, at {nxt[0]} and {nxt[1]}" in OUT
    counts = Counter(cpu(k) for k in KEYS)
    first = {m: KEYS.index(next(k for k in KEYS if cpu(k) == m)) for m in counts}
    order = sorted(counts, key=lambda m: (-counts[m], first[m]))
    listed = [f"{m} ({counts[m]}{' parts' if i == 0 else ''})" for i, m in enumerate(order)]
    draw = ", ".join(listed[:-1]) + f" and {listed[-1]}."
    assert f"{WORDS[len(counts)].capitalize()} CPU models ran the 14 parts: {draw}" in OUT
    named = {"AMD EPYC 7763", "Intel Xeon 6975P-C", "Intel Xeon Platinum 8573C"}  # What runs
    assert len(set(counts) - named) == 3
    assert (
        f"{WORDS[len(set(counts) - named)].capitalize()} of "
        "them are not among the three that What runs names" in OUT
    )


def test_the_barrier_sentence():
    g = {k: gaps(k) for k in KEYS}
    go = min(g, key=lambda k: g[k][0])
    dr = min(g, key=lambda k: g[k][1])
    assert all(v[0] > 0 and v[1] > 0 for v in g.values())  # in order: claim 7
    dg, kg = go.split("-")
    dd, kd = dr.split("-")
    assert f"{round(g[go][0])} ms from the last ready file to go (day {dg}, part {kg})" in OUT
    assert f"{round(g[dr][1])} ms from the last stopped file to drain (day {dd}, part {kd})" in OUT


# -- the README ------------------------------------------------------------


def test_the_readme_row_and_paragraph():
    new, w = D["summary"]["week"]["new_orders"], RAW["week"]
    acct = n(w["check"]["reconciled_account_days"])
    cpus = cpu_clause()
    assert cpus.startswith("six CPU models, four of them")
    assert "target: 100M new orders, **met** |" in ROW and "partly" not in ROW
    assert (
        f"**{n(new)} new orders in 7 days** (run `{RUN}`, "
        f"pre-registered, {held()} of 12 claims held), {no_incident()}; every shard log "
        f"replayed {identically()}, {acct} account-days reconciled. The 14 parts ran on {cpus} ("
    ) in ROW
    nps, cm = [P[k]["new_per_s"] for k in KEYS], [P[k]["cpu_median"] for k in KEYS]
    res = [P[k]["resume_s"] for k in PART1]
    for s in (
        f"The 100M-new-order week (run `{RUN}` at `{COMMIT[:7]}`, prediction",
        f"It carried {n(new)} new orders in {n(w['messages'])} order messages "
        f"with {no_incident()}, and {held()} of 12 pre-registered claims held",
        f"new-order target at {min(nps):.1f} to {max(nps):.1f} new orders/s",
        f"busy-CPU median of {min(cm)} to {max(cm)} of 4",
        f"logs in {min(res)} to {max(res)} s and adopted every carried order",
        f"Every shard log replayed {identically()}, and {acct} account-days reconciled. "
        f"The 14 parts ran on {cpus}, so the rate and CPU ranges span runners.",
    ):
        assert s in PARA, s
    assert f"`{RUN}`" in README and "week100m-score-gha-51413915693.json" in README


def test_the_design_sentence():
    design = flat((REPO / "DESIGN.md").read_text())
    new = D["summary"]["week"]["new_orders"]
    assert (
        f"The scored full-size week (run {RUN}, 2026-12-24) ran 7 days of 2 parts each and "
        f"reached {n(new)} New orders, with {held()} of 12 pre-registered claims held"
    ) in design


def test_claims_6_7_8_and_11_figures():
    p0, p1 = [P[k] for k in PART0], [P[k] for k in PART1]
    assert all(p["part_end_mismatches"] == [] for p in p0 + p1)
    acc = {p["adopt_checked_accounts"] for p in p1}
    assert acc == {sc.ADOPT_ACCOUNTS} and all(p["adopt_mismatches"] == [] for p in p1)
    assert {p["adopted_orders"] for p in p0} == {0}
    assert (
        f"part_end [] in all 14; adopt [] over {acc.pop()} accounts in every part 1; "
        "0 adopted in every part 0"
    ) in OUT
    b0 = {(p["barrier"]["processes"], p["barrier"]["signalled"]) for p in p0}
    b1 = {(p["barrier"]["processes"], p["barrier"]["signalled"]) for p in p1}
    assert len(b0) == len(b1) == 1
    (r0, s0), (r1, s1) = b0.pop(), b1.pop()
    assert f"part 0: {r0} ready, {s0} stopped = signalled; part 1: {r1} and {s1}" in OUT
    assert {tuple(p["resumed_shards"]) for p in p1} == {(0, 1, 2)}
    assert "shards 0, 1, 2 replayed exactly part 0's messages every day" in OUT
    assert {p["badfix_unanswered"] for p in p0 + p1} == {0}
    assert "| 11 badfix answered | yes | 0 unanswered in every part |" in OUT
    assert f"carried {sum(P[k]['messages'] for k in KEYS) / 1e6:.1f}M order messages" in OUT


def test_the_remaining_outcome_figures_and_verdict_words():
    m, w = RAW["run_meta"], RAW["week"]
    ended = sum(P[k]["ended_by"] == "new-order target" for k in KEYS)
    assert f"| 2 every part ends by its New-order target | yes | {ended} of {len(KEYS)} " in OUT
    replayed = sum(bool(P[k]["replay"]) for k in KEYS)
    assert f"| 4 logs replay {identically()} | yes | the week and all {replayed} parts |" in OUT
    hf = len(w["check"]["harness_failures"]) + sum(len(P[k]["harness_failures"]) for k in KEYS)
    mm = len(w["check"]["mismatches"])
    assert f"account-days, {mm} mismatches, {hf} harness failures |" in OUT
    # The headline's verdict words.
    assert f"days, {no_incident()}, every log replays {identically()}, and every account" in OUT
    # The run, its jobs, the run record and the plan job.
    ok = sum(j["conclusion"] == "success" for j in J)
    assert ok == len(J)
    assert f"**The scored run** is {m['id']}, the only dispatch." in OUT
    assert f"All {ok} jobs succeeded" in OUT
    assert f"gives `run_attempt` {m['run_attempt']}, `head_sha` {m['head_sha'][:7]}" in OUT
    plan = next(j for j in J if j["name"] == "plan")
    assert f"**The plan job's log** (job {plan['id']}) shows" in OUT
    # The boundary bullet repeats the resume range; One run repeats the verdict.
    res = [P[k]["resume_s"] for k in PART1]
    assert f"before serving, in {min(res)} to {max(res)} s, and adopted every carried" in OUT
    assert f"4-vCPU runners with {no_incident()}. It is not a measure" in OUT
    # The margin sentence.
    assert (
        f"each day ends a little over its {n(sc.DAY_ORDERS)}, and 7 of those make "
        f"{n(7 * sc.DAY_ORDERS)}."
    ) in OUT


def test_the_cpu_scope_sentence():
    counts = Counter(cpu(k) for k in KEYS)
    new = sorted(set(counts) - EXPLORED_FULL_SIZE)
    assert len(new) == 4 and "Intel Xeon 6975P-C" in new
    assert (
        f"So {WORDS[len(new)]} of the {WORDS[len(counts)]} were not used "
        "by any full-size exploration part" in OUT
    )


def test_the_probe_share_and_what_the_score_keeps():
    s = D["summary"]["week"]
    assert f"That is {100 * s['probe_orders'] / s['new_orders']:.3f}% of the week" in OUT
    parts, timings = len(RAW["parts"]), len(RAW["timings"])
    assert parts == len(RAW["sync"]) == len(KEYS)
    assert f"It keeps the {parts} part results, the barrier mtimes, the {timings} timings" in OUT
    assert RAW["week"] and RAW["run_meta"]
