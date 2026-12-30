"""The committed shared-disk floor run (bench/predictions/2026-12-25-failover-shared-disk-floor.md):
the pinned scorer's `check` recomputes the pooled score from the committed run files, the pooled
verdict after each scored dispatch is the one the outcome's table gives, and every verdict and
figure that the outcome and the README quote is derived here from the result and asserted as
exact text. The prediction as pushed stays a byte prefix of the file."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import math
import re
import shutil
import sys
from pathlib import Path

from exchange_tools.rounding import fmt

REPO = Path(__file__).resolve().parents[2]
FILE = REPO / "bench/results/failover-floor-score-8ca9afd.json"
JOBS = REPO / "bench/results/failover-floor-jobs-8ca9afd.json"
RUNS_DIR = REPO / "bench/results/failover-floor-8ca9afd"
PRED = REPO / "bench/predictions/2026-12-25-failover-shared-disk-floor.md"
README = REPO / "README.md"
spec = importlib.util.spec_from_file_location(
    "failover_floor_score_result", REPO / "scripts" / "failover_floor_score.py"
)
fs = importlib.util.module_from_spec(spec)
sys.modules["failover_floor_score_result"] = fs
spec.loader.exec_module(fs)

D = json.loads(FILE.read_text())
J = json.loads(JOBS.read_text())
A, C, DESC = D["arms"], D["claims"], D["description"]
PIN = "8ca9afd9c255206e8354652cccdaa789faddb22e"
TAG_OBJECT = "af7db8a5f2fe9dedc28b5df021fd68f9df1eb2ca"
DRY = 51801856119
SLOTS = ["51805907211", "51814131329", "51834561433"]
# the pushed text through the 12:02 addendum (PR 198), and its earlier pushed prefixes
PUSHED = {
    35919: "7944b831010607639fc9b553b797d5a12f30be2a9f0b335b4d73701ae8a3dfc1",
    30448: "aa61def0",
    29665: "458e134a",
    27738: "601239e9",
}
HEADING = "## Outcome (2026-12-25, three scored dispatches at `8ca9afd`)"
ARMS = ("sync", "async", "short")
CPU = {
    "Intel(R) Xeon(R) 6973P-C": "Intel Xeon 6973P-C",
    "Intel(R) Xeon(R) 6975P-C": "Intel Xeon 6975P-C",
    "AMD EPYC 7763 64-Core Processor": "AMD EPYC 7763",
    "INTEL(R) XEON(R) PLATINUM 8573C": "Intel Xeon Platinum 8573C",
}


def flat(s: str) -> str:
    return " ".join(s.split())


def tail() -> str:
    return PRED.read_bytes()[35919:].decode()


def c(n: int) -> str:
    return f"{n:,}"


def f2(x: float) -> str:
    return f"{x:.2f}"


def lower_edge(mu: float) -> int:
    """The 5% Poisson quantile: the smallest k with P(X <= k) >= 0.05."""
    return next(k for k in range(1000) if fs.poisson_cdf(k, mu) >= fs.ALPHA)


def pooled(tmp: Path, k: int) -> dict:
    d = tmp / f"upto{k}"
    for r in SLOTS[:k]:
        shutil.copytree(RUNS_DIR / r, d / r)
    return fs.score(fs.load_dir(d), fs.files_of(d), PIN)


def test_check_recomputes_the_committed_file():
    assert fs.main(["check", str(FILE)]) == 0
    assert D["dir"] == "bench/results/failover-floor-8ca9afd"
    assert D["commit"] == PIN
    assert D["dispatches"] == SLOTS
    assert sorted(p.name for p in RUNS_DIR.iterdir()) == SLOTS
    on_disk = sorted(str(p.relative_to(RUNS_DIR)) for p in RUNS_DIR.rglob("*") if p.is_file())
    assert len(on_disk) == len(D["files"]) == 72
    assert D["problems"] == []


def test_every_run_file_names_the_pin_and_its_run():
    stamped, results = 0, 0
    for p in RUNS_DIR.rglob("kills-floor-*.json"):
        d = json.loads(p.read_text())
        if p.name.endswith("-gate-result.json"):  # recomputed by the scorer, carries no stamp
            results += 1
            continue
        run = p.relative_to(RUNS_DIR).parts[0]
        assert d["commit"] == PIN, p
        stamp = d.get("floor") or d
        assert str(stamp["gh_run_id"]) == run, p
        assert d["stop_sigkill"] == [], p
        stamped += 1
    # 9 gate blocks, 27 kill-free blocks and 18 scored blocks; 9 gate results; 9 probes
    assert (stamped, results, len(list(RUNS_DIR.rglob("*.jsonl")))) == (54, 9, 9)


def test_dispatches_slots_and_the_tag():
    assert J["scored_commit"] == PIN and J["dispatch_limit"] == 4
    assert J["tag"] == {
        "name": "failover-floor-pin",
        "object": TAG_OBJECT,
        "peels_to": PIN,
        "pr_comment": "https://github.com/Savi-Swar/exchange-engine/pull/198#issuecomment-8071030453",
        "pr_comment_created_at": "2026-12-25T16:24:25Z",
    }
    runs = J["runs"]
    assert [(r["run"], r["slot"], r["ref"], r["suites"]) for r in runs] == [
        (DRY, None, "main", "kills_floor_dry"),
        (int(SLOTS[0]), 1, "main", "kills_floor"),
        (int(SLOTS[1]), 2, "failover-floor-pin", "kills_floor"),
        (int(SLOTS[2]), 3, "failover-floor-pin", "kills_floor"),
    ]
    assert J["tag"]["pr_comment_created_at"] < runs[2]["created_at"]  # recorded before dispatch 2
    for r in runs:
        assert r["head_sha"] == PIN and r["conclusion"] == "success" and r["kills_runs"] == 3
        assert r["event"] == "workflow_dispatch" and len(r["jobs"]) == 3
        assert all(j["conclusion"] == "success" for j in r["jobs"])
    # blocks ran exactly on the jobs that passed the gate
    for r in runs[1:]:
        for j in r["jobs"]:
            key = f"{r['run']}-{j['name'][-2]}"
            assert j["blocks_run"] == (6 if D["jobs"][key]["gate"]["pass"] else 0)


def test_pooled_verdict_after_each_slot(tmp_path):
    got = []
    for k in (1, 2):
        s = pooled(tmp_path, k)
        assert s["problems"] == []
        got.append((s["verdict"], len(s["informative_jobs"]), len(s["jobs"])))
    got.append((D["verdict"], len(D["informative_jobs"]), len(D["jobs"])))
    assert got == [("not informative", 0, 3), ("not informative", 1, 6), ("informative", 3, 9)]
    rows = [ln for ln in tail().splitlines() if re.match(r"\| [1-4] \| ", ln)]
    want = [
        f"| {i + 1} | {r} | `{ref}` | `{PIN[:7]}` | {v} | {ni} of {nj} |"
        for i, (r, ref, (v, ni, nj)) in enumerate(
            zip(SLOTS, ["main", "failover-floor-pin", "failover-floor-pin"], got, strict=True)
        )
    ] + ["| 4 | not sent | | | | |"]
    assert rows == want


def test_scored_claims():
    assert D["verdict"] == "informative"
    assert D["informative_jobs"] == ["51814131329-0", "51834561433-0", "51834561433-2"]
    f = C["F"]
    assert (f["verdict"], f["observed"], f["above_mu_hi"]) == ("held", 8, False)
    assert f["observed"] == A["async"]["slow_kills"] and f["mu_lo"] == A["async"]["mu_lo"]
    assert math.isclose(f["mu_lo_over_model_error"], f["mu_lo"] / 1.5, rel_tol=1e-4)
    assert fs.f_is_testable(f["mu_lo"])
    assert lower_edge(f["mu_lo_over_model_error"]) == 2
    assert {k: C[k]["verdict"] for k in ("P_sync_over_async", "P_async_over_short")} == {
        "P_sync_over_async": "no difference shown",
        "P_async_over_short": "no difference shown",
    }
    assert (C["P_sync_over_async"]["hi"], C["P_sync_over_async"]["lo"]) == (1, 8)
    assert (C["P_async_over_short"]["hi"], C["P_async_over_short"]["lo"]) == (8, 6)
    e = C["short_elections"]
    assert (e["verdict"], e["hi"], e["lo"], e["fires"]) == ("not shown unusable", 4, 0, False)
    assert {a: C["rows"][a]["met"] for a in ARMS} == {a: False for a in ARMS}
    assert {a: A[a]["slow_kills"] for a in ARMS} == {"sync": 1, "async": 8, "short": 6}
    assert all(A[a]["scored_kills"] >= 3 * 1000 for a in ARMS)
    assert all(A[a]["killfree_jobs"] == 3 and A[a]["killfree_minutes"] == 15.0 for a in ARMS)


def test_outcome_addendum_quotes_the_result():
    data = PRED.read_bytes()
    for n, h in PUSHED.items():
        assert hashlib.sha256(data[:n]).hexdigest().startswith(h), n
    t = tail()
    assert t.startswith("\n" + HEADING + "\n")
    x = flat(t)
    f, rows = C["F"], C["rows"]
    mu = f2(f["mu_lo_over_model_error"])
    edge = lower_edge(f["mu_lo_over_model_error"])
    s, a, sh = A["sync"], A["async"], A["short"]
    p1, p2, pe = C["P_sync_over_async"], C["P_async_over_short"], C["short_elections"]
    want = [
        f"**F held.** {f['observed']} slow async kills against a pooled μ_lo / 1.5 of {mu}: not "
        f"below the lower edge (P(Poisson({mu}) ≤ {f['observed']}) = {f['p_at_or_below']:.3f}; "
        f"the lower edge is {edge}, so only {edge - 1} or fewer would have refuted it), and not "
        f"above μ_hi ({f2(f['mu_hi'])}).",
        f"**The README row is still NOT MET in all three arms: sync {s['slow_kills']}, async "
        f"{a['slow_kills']} and short {sh['slow_kills']} slow kills of 100 ms or more** among "
        f"{c(s['scored_kills'])}, {c(a['scored_kills'])} and {c(sh['scored_kills'])} scored kills. "
        "The row needs 0.",
        "each arm's spurious elections in kill-free time, sync "
        f"{rows['sync']['spurious_elections_per_h']:.1f}, async "
        f"{rows['async']['spurious_elections_per_h']:.1f} and short "
        f"{rows['short']['spurious_elections_per_h']:.1f} an hour, and async's, "
        f"{rows['sync']['async_spurious_elections_per_h']:.1f}.",
        f'Each arm\'s line reads "{rows["sync"]["line"]}"',
        f"- **P, sync against async: {p1['verdict']}.** Sync {p1['hi']}, async {p1['lo']}; "
        f"split p = {p1['split_p']:.3f}.",
        f"- **P, async against short: {p2['verdict']}.** Async {p2['hi']}, short {p2['lo']}; "
        f"split p = {p2['split_p']:.3f}.",
        f"- **Short arm's spurious elections: {pe['verdict']}.** Short {pe['hi']}, async "
        f"{pe['lo']}, over {sh['killfree_minutes']:.0f} pooled kill-free minutes per arm from "
        f"{sh['killfree_jobs']} jobs; split p = {pe['split_p']:.4f}.",
        f"The scored commit is `{PIN}`, PR 198's squash commit.",
        f"annotated tag `{J['tag']['name']}` (object `{J['tag']['object']}`), which peels to "
        f"`{PIN[:7]}`",
        f"quoted in PR 198's comment of {J['tag']['pr_comment_created_at']}, before dispatch 2 "
        f"({J['tag']['pr_comment']}). No band, cap, threshold, job count, input or scorer changed.",
        'Dispatches 3 and 4 run only after the pooled score of the dispatches so far reads "not '
        'informative"; the series stops at the first informative pooled score, whatever its '
        f"claims; a dispatch whose head commit is not `{PIN[:7]}` uses its slot and is not read.",
        f"The dry run {DRY} (`kills_floor_dry`, on main at `{PIN[:7]}`) is not a slot;",
        f"`check` on it passes. Run problems: {len(D['problems'])}. Files read: {len(D['files'])}.",
        "--commit " + PIN + " bench/results/failover-floor-8ca9afd",
        f"- Sync's slow kills against its own floor: {s['slow_kills']}, against μ_lo "
        f"{f2(s['mu_lo'])} and μ_hi {f2(s['mu_hi'])}.",
        f"- Async had {a['slow_kills']} slow kills against sync's {s['slow_kills']}. No cause is "
        "claimed.",
        'Accelerator-like job in "Run-level condition" above. The gap is unexplained by any '
        "recorded field.",
        'As "Limits, known before" says, the verdict holds for runners whose probe saw at least '
        "100 stalls of 20 ms or more per hour, not for the pool.",
    ]
    for w in want:
        assert flat(w) in x, w
    # runners table, every job
    for k, j in D["jobs"].items():
        rate = j.get("informative_rate_per_h")
        disk = j["disk_model"] or "none recorded (device-mapper root)"
        cell = f"{rate:,.1f}" if rate else "–"
        gate, status = j["gate"]["stalls20"], j["status"]
        row = f"| {k} | {CPU[j['cpu_model']]} | {disk} | {gate} | {status} | {cell} |"
        assert row in t.splitlines(), row
    # pooled arms table
    for arm in ARMS:
        z = A[arm]
        row = (
            f"| {arm} | {c(z['scored_kills'])} | {z['slow_kills']} | {f2(z['mu_lo'])} | "
            f"{f2(z['mu_hi'])} | {z['killfree_elections']} | "
            f"{DESC['unexcluded_slow_per_arm'][arm]} |"
        )
        assert row in t.splitlines(), row
    # slow kill times, the untouched one, per-job F and E1 to E4
    inf = D["informative_jobs"]
    slow = {
        arm: [v for k in inf for v in D["jobs"][k]["arms"][arm]["slow_failover_ms"]] for arm in ARMS
    }
    assert [len(slow[arm]) for arm in ARMS] == [A[arm]["slow_kills"] for arm in ARMS]
    line = "- Slow kills, in ms: " + "; ".join(
        f"{arm} {', '.join(f'{v:.1f}' for v in slow[arm])}" for arm in ARMS
    )
    assert line + "." in x
    untouched = [k for k in inf if D["jobs"][k]["arms"]["async"]["slow_untouched"]]
    assert untouched == ["51834561433-2"]
    assert sum(D["jobs"][k]["arms"][arm]["slow_untouched"] for k in inf for arm in ARMS) == 1
    assert f"One async slow kill ({untouched[0]}) was touched by no probe stall" in x
    fj = DESC["F_per_job"]
    vals = sorted(v["async_mu_lo"] for v in fj.values())
    assert (
        f"Each informative job's async μ_lo was {f2(vals[0])} to {f2(vals[-1])}, against the "
        "working figure of about 55"
    ) in x
    for k, v in fj.items():
        assert (
            f"{k} ({CPU[v['cpu_model']]}, {v['disk_model']}): μ_lo {f2(v['async_mu_lo'])}, "
            f"μ_hi {f2(v['async_mu_hi'])}, {v['async_slow_kills']} slow"
        ) in x
    e, ref = DESC["short_E1_to_E4"], DESC["short_E1_to_E4"]["reference_12_24_per_kill"]
    assert e["short"]["within_per_kill"] > ref["bound_within"]
    assert (
        f"E1 to E4 over {c(e['short']['kills'])} kills per arm: short "
        f"{e['short']['between_kills']} extra elections between kills and "
        f"{e['short']['within_failovers']} inside a failover "
        f"({e['short']['within_per_kill']:.5f} per kill), {e['short']['terms_per_kill']:.4f} "
        f"terms per kill; async {e['async']['between_kills']} and {e['async']['within_failovers']} "
        f"({e['async']['within_per_kill']:.5f} per kill), {e['async']['terms_per_kill']:.4f}. "
        "Short's within-failover rate is above the 12-24 bound's "
        f"{ref['bound_within']} per kill; addendum 3 made this description only, so it is not "
        "scored."
    ) in x
    gated = [j for j in D["jobs"].values() if j["status"] == "gated out"]
    hit = sum(1 for j in gated for v in j["killfree"].values() if v["elections"])
    assert f"Kill-free blocks of the {len(gated)} gated-out jobs (quiet disks): {hit} of " in x
    assert f"{3 * len(gated)} had an election." in x
    assert all(v == {} for v in DESC["stop_sigkill"].values())


FORBIDDEN = [
    r"\bthe row is met\b",
    r"\bfixed\b",
    r"near[- ]significan",
    r"\bmarginal",
    r"\bno NVMe\b",
    r"\balmost\b",
    r"\b\d+ of \d+ claims\b",
]


def wording_problems(text: str) -> list[str]:
    return [p for p in FORBIDDEN if re.search(p, text, re.I)]


def test_wording_guard():
    for bad in ("the row is met", "near-significant", "p was marginal", "4 of 5 claims held"):
        assert wording_problems(bad), bad
    assert not wording_problems(flat(tail()))
    assert not wording_problems(readme_paragraph())


def readme_paragraph() -> str:
    x = flat(README.read_text())
    i = x.index("**Shared-disk floor, pre-registered (2026-12-25")
    return x[i : x.index("recorded field.", i) + len("recorded field.")]


def test_readme_quotes_the_result():
    x = flat(README.read_text())
    s, a, sh, rows = A["sync"], A["async"], A["short"], C["rows"]
    link = "bench/predictions/2026-12-25-failover-shared-disk-floor.md#" + re.sub(
        r"[^a-z0-9 -]", "", HEADING[3:].lower()
    ).replace(" ", "-")
    assert link.endswith("#outcome-2026-12-25-three-scored-dispatches-at-8ca9afd")
    row = (
        "Shared-disk floor run (`8ca9afd`, 2026-12-25, pre-registered; three runners whose disk "
        "probe saw at least 100 stalls of 20 ms or more an hour, out of nine drawn; "
        f"[outcome]({link})): this run did not meet the row, fsync on the loop "
        f"{s['slow_kills']} of {c(s['scored_kills'])} scored kills at 100 ms or more and "
        f"`--raft-fsync-async` {a['slow_kills']} of {c(a['scored_kills'])}, with "
        f"{rows['sync']['spurious_elections_per_h']:.1f} and "
        f"{rows['async']['spurious_elections_per_h']:.1f} spurious elections an hour in "
        "kill-free time. On a separate, dated line (2026-12-25), the non-default "
        f"`--raft-tick-ms 2`: this run did not meet the row, {sh['slow_kills']} of "
        f"{c(sh['scored_kills'])}, with {rows['short']['spurious_elections_per_h']:.1f} spurious "
        f"elections an hour against async's {rows['short']['async_spurious_elections_per_h']:.1f}."
    )
    assert row in x
    assert len(D["informative_jobs"]) == 3 and len(D["jobs"]) == 9
    # the headline row's target cell is unchanged: not met
    assert "target: every one under 100 ms, **not met** |" in x
    jobs = D["jobs"]
    inf = [jobs[k] for k in D["informative_jobs"]]
    gated = [j for k, j in jobs.items() if k not in D["informative_jobs"]]
    assert {CPU[j["cpu_model"]] for j in jobs.values()} == set(CPU.values())  # four CPU models
    assert [j["disk_model"] for j in inf] == [
        "MSFT NVMe Accelerator v1.0",
        "MSFT NVMe Accelerator v1.0",
        "Virtual Disk",
    ]
    assert {j["gate"]["stalls20"] for j in gated} == {0}
    fv = sorted(v["async_mu_lo"] for v in DESC["F_per_job"].values())
    para = readme_paragraph()
    for w in [
        "**Shared-disk floor, pre-registered (2026-12-25, `8ca9afd`): F held; the row is still not "
        "met in all three arms.**",
        "Three scored dispatches drew nine runners of four CPU models. Three were informative: "
        "two Xeon 6973P-C with the MSFT NVMe Accelerator disk and one Xeon Platinum 8573C "
        f"(Virtual Disk), with {inf[0]['gate']['stalls20']}, {inf[1]['gate']['stalls20']} and "
        f"{inf[2]['gate']['stalls20']} syncs of 20 ms or more in the gate's 135 s, where the "
        f"other six saw {gated[0]['gate']['stalls20']}.",
        f"F, the floor (async arm, pooled): {C['F']['verdict']}, {C['F']['observed']} slow kills "
        # the README rounds the bound up (a higher bound is harder for F); the frozen outcome
        # above keeps nearest
        f"against μ_lo / 1.5 of {fmt(C['F']['mu_lo_over_model_error'], 2, 'low')}.",
        f"README row is still NOT MET in all three arms: sync {s['slow_kills']}, async "
        f"{a['slow_kills']} and short {sh['slow_kills']} slow kills of 100 ms or more among "
        f"{c(s['scored_kills'])}, {c(a['scored_kills'])} and {c(sh['scored_kills'])} scored "
        f"kills, with {rows['sync']['spurious_elections_per_h']:.1f}, "
        f"{rows['async']['spurious_elections_per_h']:.1f} and "
        f"{rows['short']['spurious_elections_per_h']:.1f} spurious elections an hour in "
        f"{s['killfree_minutes']:.0f} kill-free minutes per arm.",
        f"Sync against async: {C['P_sync_over_async']['verdict']}.",
        f"Async against the short tick (`--raft-tick-ms 2`): {C['P_async_over_short']['verdict']}.",
        f"The short tick's spurious elections: {C['short_elections']['verdict']}.",
        f"Not scored: async had {a['slow_kills']} slow kills against sync's {s['slow_kills']}, "
        "and no cause is claimed.",
        f"Each informative runner's async μ_lo was {f2(fv[0])} to {f2(fv[-1])}, against the "
        "prediction's working figure of about 55 for an Accelerator-like runner, a gap "
        "unexplained by any recorded field.",
    ]:
        assert flat(w) in para, w
    assert (
        "A pre-registered run on three stalling runners (2026-12-25) did not meet the row in "
        "any arm, fsync off the loop included (see Failover tail)."
    ) in x
    assert not any(C["rows"][arm]["met"] for arm in ARMS)


def test_addendum_route_and_headers():
    """The addendum's fixed facts that no result field holds: the pushed prefix it follows, the
    route off main, when Control set the rules, and the table headers' units."""
    t = tail()
    x = flat(t)
    assert "The text above, up to and including the 12:02 addendum, was pushed" in x
    assert "## Addendum (2026-12-25 12:02 UTC" in PRED.read_bytes()[:35919].decode()
    slot1 = next(r for r in J["runs"] if r["slot"] == 1)
    assert slot1["ref"] == "main"
    assert (
        "Scored dispatch 1 ran on main at that commit. Main then moved past it (to `b4b884e`, "
        "PR 204, then `d2f3e1d`, PR 201), so later dispatches used the annotated tag"
    ) in x
    assert "**Series rules (set by Control before dispatch 2).**" in x
    gate_ms = fs.kills_floor_gate.STALL_NS // 1_000_000
    minutes = int(A["sync"]["killfree_minutes"])
    lines = t.splitlines()
    assert (
        f"| job | CPU | disk | gate: stalls of {gate_ms} ms or more | status | "
        "probe stalls an hour, scored blocks |"
    ) in lines
    assert (
        f"| arm | scored kills | slow kills | μ_lo | μ_hi | kill-free elections ({minutes} min) | "
        "unexcluded slow kills (secondary) |"
    ) in lines
    assert "**Description (addendum 3; never on the verdict).**" in x
