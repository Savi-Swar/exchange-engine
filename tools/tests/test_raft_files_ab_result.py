"""The committed Raft files A/B outcome (bench/predictions/2026-12-23-raft-files-ab.md,
Outcome): the score rebuilds byte for byte from the six committed dispatch directories
with the frozen scorer, the six dispatches are distinct runs at the scored commit, the
prediction as merged is a byte prefix of the file, and every figure and verdict word
that the Outcome section, the README and DESIGN.md quote is the score file's.

Expected text is built from the score JSON (and the scorer's own constants), not typed a
second time. The literals here are the scored commit, the run ids, the prefix's size and
hash, and what the frozen prediction predicted per claim."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import math
import re
import sys
from pathlib import Path

from exchange_tools.rounding import fmt

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "raft_files_ab_score", REPO / "scripts" / "raft_files_ab_score.py"
)
sc = importlib.util.module_from_spec(spec)
sys.modules["raft_files_ab_score"] = sc
spec.loader.exec_module(sc)

COMMIT = "3e55b61bae5fe4ecb1b75509d1437cad66f81f09"
RUNS = ["51517717930", "51518020034", "51518343797", "51521586800", "51524621358", "51524956481"]
SCORED = ["51518343797", "51521586800", "51524956481"]
DIRS = [
    REPO / "bench/results/raft-files-ab-gha-3e55b61" / f"{i:02d}-{r}" for i, r in enumerate(RUNS, 1)
]
SCORE = REPO / f"bench/results/raft-files-ab-score-gha-{'-'.join(SCORED)}.json"
D = json.loads(SCORE.read_text())
F = D["figures"]
V = {k.split("_")[0]: v for k, v in D["verdicts"].items()}
PRED = REPO / "bench/predictions/2026-12-23-raft-files-ab.md"
# The prediction as merged in #170 at 3e55b61 (`git show 3e55b61:<PRED>`): its size and
# SHA-256, since CI checks out one commit and cannot read 3e55b61's blob.
PREFIX_BYTES = 35010
PREFIX_SHA256 = "c58a78e36946fdd08bfed7db5d94ed609b7d67d0f4f9e238281601eb36ffc5ef"
# What the frozen prediction predicted per claim (its table, before the outcome).
PREDICTED = {c: True for c in V} | {"R2": False, "NW": False}
XEON = "INTEL(R) XEON(R) PLATINUM 8573C"
EPYC = "AMD EPYC 9V74 80-Core Processor"
WORDS = {3: "Three", 6: "Six"}
ORDERS = ("v1_first", "v2_first")


def flat(text: str) -> str:
    """One space for every run of whitespace, so line wraps do not matter."""
    return re.sub(r"\s+", " ", text)


README = flat((REPO / "README.md").read_text())
DESIGN = flat((REPO / "DESIGN.md").read_text())
OUTCOME = flat(PRED.read_bytes()[PREFIX_BYTES:].decode())


def pair(f: dict, fmt: str = "{:.4f}", sep: str = " / ") -> str:
    return sep.join(fmt.format(f[o]) for o in ORDERS)


def against(c: dict, sep: str = ", ") -> str:
    return sep.join(f"{c[o]['v1']} against {c[o]['v2']}" for o in ORDERS)


def limit(v1: int) -> int:
    return int(v1 + max(sc.NW_COUNT_SLACK, v1 / 2))


def held(verdicts: dict) -> int:
    return sum(verdicts.values())


def test_the_score_rebuilds_byte_for_byte_from_the_committed_dirs(tmp_path):
    out = tmp_path / "score.json"
    assert sc.main(["build", str(out), "--commit", COMMIT, *map(str, DIRS)]) == 0
    assert out.read_bytes() == SCORE.read_bytes()
    assert sc.main(["check", str(SCORE)]) == 0


def test_six_distinct_runs_with_rising_ids_all_at_the_scored_commit():
    metas = [json.loads((d / "run.json").read_text()) for d in DIRS]
    ids = [m["id"] for m in metas]
    assert [str(i) for i in ids] == RUNS and ids == sorted(set(ids))
    for m, d in zip(metas, DIRS, strict=True):
        assert m["display_title"].endswith(f" Savi-Swar/exchange-engine@{COMMIT}"), d
        assert m["run_attempt"] == 1 and m["conclusion"] == "success", d
        assert json.loads((d / "offload.json").read_text())["commit"] == COMMIT, d
    for a, b in zip(metas, metas[1:], strict=False):
        assert b["created_at"] > a["updated_at"], (a["id"], b["id"])
    assert [x["dir"] for x in D["dispatches"]] == [d.name for d in DIRS]
    assert D["commit"] == COMMIT and D["gate_ok"] is True
    assert [RUNS[i] for i in D["scored"]] == SCORED


def test_the_merged_prediction_is_a_byte_prefix():
    b = PRED.read_bytes()
    assert len(b) > PREFIX_BYTES
    assert hashlib.sha256(b[:PREFIX_BYTES]).hexdigest() == PREFIX_SHA256
    assert b[PREFIX_BYTES:].startswith(
        b"\n## Outcome (2026-12-24, three scored runners at 3e55b61)"
    )


# The PR that made v2 the server's default (after this outcome).
DEFAULT_PR = "173"


def server_default() -> str:
    """The --raft-files default in the server's code."""
    src = (REPO / "src/server/server_main.cpp").read_text()
    return {"1": "v1", "2": "v2"}[re.search(r"^  int raft_files = (\d);$", src, re.M)[1]]


def test_the_readme_row_and_note():
    nw = "met" if V["NW"] else "missed"
    assert V["NW"] and server_default() == "v2"
    assert (
        f"**Net win {nw}: v2 is the default since #{DEFAULT_PR}** "
        "(`--raft-files v1` keeps the old files)"
    ) in README
    s, r = F["steady_orders"], F["rewrite_orders"]
    assert (
        f"v2 acknowledged {fmt(min(s.values()), 2, 'high')} to {fmt(max(s.values()), 2, 'high')} "
        f"times v1's orders under steady load and {fmt(min(r.values()), 2, 'high')} to "
        f"{fmt(max(r.values()), 2, 'high')} times in a "
        "log-rewrite stress phase"
    ) in README
    lo = min(F["failover_median"].values()) < sc.FAILOVER_MEDIAN[0]
    assert (
        f"{held(V)} of {len(V)} claims held: the failover-median band missed "
        + ("low, v2 faster than predicted" if lo else "high")
        in README
    )
    faster = all(
        x < 1 for k in ("steady_append_mean", "rewrite_append_mean") for x in F[k].values()
    )
    assert (
        "append syncs were slower than v1's; the scored A/B on NVMe runners found them "
        + ("faster" if faster else "slower")
    ) in README
    assert "pre-registered NVMe A/B scored v2 a " + ("net win" if V["NW"] else "net loss") in README


def test_the_design_note():
    date = json.loads((DIRS[-1] / "run.json").read_text())["updated_at"][:10]
    assert (
        "The pre-registered NVMe A/B scored v2 a "
        + ("net win" if V["NW"] else "net loss")
        + f" on {date}"
        in DESIGN
    )


def test_the_outcome_headline_and_the_wrong_predictions():
    s, r = F["steady_orders"], F["rewrite_orders"]
    assert (
        f"**The net win is {'met' if V['NW'] else 'not met'}, so v2 passes the pinned rule "
        f"for becoming main's default. v2 wins throughput in both load phases (orders "
        f"{min(s.values()):.2f}x to {max(s.values()):.2f}x steady, {min(r.values()):.2f}x to "
        f"{max(r.values()):.2f}x in the rewrite phase) and passes every slow-pass rule.** "
        f"{held(V)} of {len(V)} claims held."
    ) in OUTCOME
    f1 = F["failover_median"]["v2_first"]
    assert not V["F1"] and f1 < sc.FAILOVER_MEDIAN[0]
    assert (
        f"F1 missed low: v2's failover median came out at {f1:.2f}x of v1's in the v2-first "
        f"order, below the band's {sc.FAILOVER_MEDIAN[0]:.2f}"
    ) in OUTCOME
    wrong = [c for c in V if V[c] != PREDICTED[c]]
    assert wrong == ["F1", "NW", "R2"]
    assert f"{WORDS[len(wrong)]} of the predictions were wrong" in OUTCOME


def test_the_claim_table():
    def word(c: str) -> str:
        w = "yes" if V[c] else "no"
        w = f"**{w}**" if c in ("F1", "NW") else w
        if V[c] != PREDICTED[c]:
            w += f" (predicted {'met' if PREDICTED[c] else 'not met'})"
        return w

    def band(b: tuple) -> str:
        return f"{b[0]:.2f} to {b[1]:.2f}"

    def row(c: str, figure: str, bound: str, note: str = "") -> str:
        return f"| {c} | {figure} | {bound} | {word(c)}{note} |"

    rows = [
        row("A1", f"steady append mean {pair(F['steady_append_mean'])}",
            band(sc.STEADY_APPEND_MEAN)),
        row("A2", "steady append-dominated slow passes, v1 against v2: "
            f"{against(F['steady_append_slow'])}", "no worse"),
        row("A3", f"rewrite-phase append mean {pair(F['rewrite_append_mean'])}",
            band(sc.REWRITE_APPEND_MEAN)),
        row("T1", f"steady orders {pair(F['steady_orders'])}", band(sc.STEADY_ORDERS)),
        row("T2", f"rewrite-phase orders {pair(F['rewrite_orders'])}", band(sc.REWRITE_ORDERS)),
        row("R1", f"rewrite mean {pair(F['rewrite_mean'])}", band(sc.REWRITE_MEAN)),
        row("R2", f"rewrite-dominated slow passes {against(F['rewrite_slow'])}", "no worse"),
        row("F1", f"failover median {pair(F['failover_median'])}", band(sc.FAILOVER_MEDIAN),
            ": under the band in the v2-first order"),
        row("F2", f"failovers of 100 ms or more {against(F['failover_over_100'])}", "no worse"),
        row("NW", "the rule", "all four parts"),
    ]  # fmt: skip
    for row in rows:
        assert flat(row) in OUTCOME, row


def test_the_net_win_parts():
    am = max(x for k in ("steady_append_mean", "rewrite_append_mean") for x in F[k].values())
    orders = min(x for k in ("steady_orders", "rewrite_orders") for x in F[k].values())
    ra = F["rewrite_append_slow"]
    assert (
        f"the append mean was at most {am:.4f} of v1's against the {sc.NW_APPEND_MEAN_MAX:.2f} "
        f"limit; - orders acknowledged were at least {orders:.4f} of v1's against the "
        f"{sc.NW_ORDERS_MIN:.2f} floor"
    ) in OUTCOME
    assert (
        f"The rewrite phase's were {ra['v1_first']['v1']} against {ra['v1_first']['v2']} "
        f"(limit {limit(ra['v1_first']['v1'])}) and {ra['v2_first']['v1']} against "
        f"{ra['v2_first']['v2']}."
    ) in OUTCOME
    assert f"the median was at most {max(F['failover_median'].values()):.4f} of v1's" in OUTCOME
    assert f"append-stall kills were {against(F['append_stall_kills'], ' and ')}." in OUTCOME
    fo = F["failover_over_100"]
    assert all(fo[o]["v2"] <= fo[o]["v1"] / 2 for o in ORDERS)
    assert (
        "failovers of 100 ms or more halved ("
        + ", ".join(f"{fo[o]['v1']} to {fo[o]['v2']}" for o in ORDERS)
        + ")."
        in OUTCOME
    )
    sa = F["steady_slow_all"]
    one = [o for o in ORDERS if sa[o]["v2"] <= sa[o]["v1"] / 2]
    assert len(one) == 1
    assert (
        f"Every slow pass of the steady phase halved in one order only "
        f"({sa[one[0]]['v1']} to {sa[one[0]]['v2']})"
    ) in OUTCOME


def test_the_dispatch_record():
    classes = ", ".join(c.replace("_", " ") for c in D["classes"])
    assert f"**Classes:** {classes}." in OUTCOME
    n = [str(i + 1) for i in D["scored"]]
    assert f"**Scored runners:** dispatches {', '.join(n[:-1])} and {n[-1]}." in OUTCOME
    assert f"{WORDS[len(RUNS)]} dispatches of the {sc.MAX_DISPATCHES} allowed" in OUTCOME
    for i, r in enumerate(RUNS, 1):
        assert f"| {i} | {r} |" in OUTCOME


def per_runner_failover(i: int) -> float:
    """One scored runner's failover-median ratio over its four pairs, both orders."""
    s = D["summaries"][i]
    rs = [
        s[b]["failover"]["failover_median_ms"] / s[a]["failover"]["failover_median_ms"]
        for o in ORDERS
        for a, b in sc.PAIRS[o]
    ]
    return math.exp(sum(map(math.log, rs)) / len(rs))


def test_the_cpu_notes():
    e, x = D["by_cpu"][EPYC], D["by_cpu"][XEON]
    assert (e["runners"], x["runners"]) == (2, 1)
    assert (
        f"| The two scored EPYC 9V74s | {e['figures']['rewrite_append_slow']['v1_first']['v1']} "
        f"against {e['figures']['rewrite_append_slow']['v1_first']['v2']} | "
        f"{e['figures']['rewrite_append_slow']['v2_first']['v1']} against "
        f"{e['figures']['rewrite_append_slow']['v2_first']['v2']} |"
    ) in OUTCOME
    xf = x["figures"]
    assert all(xf["rewrite_orders"][o] < F["rewrite_orders"][o] for o in ORDERS)  # "gained less"
    xa = xf["rewrite_append_slow"]
    fails = [o for o in ORDERS if xa[o]["v2"] > limit(xa[o]["v1"])]
    assert fails == ["v2_first"]  # "the second would fail"
    assert (
        flat(
            f"- orders {pair(xf['rewrite_orders'], '{:.2f}x', ' and ')}; "
            f"- append mean {pair(xf['rewrite_append_mean'], '{:.2f}x', ' and ')}; "
            f"- failover median {pair(xf['failover_median'], '{:.2f}x', ' and ')}; "
            f"- rewrite-phase append-dominated count {against(xa, ' and ')}. Alone, the second "
            f"would fail the count rule (limit {limit(xa['v2_first']['v1'])})."
        )
        in OUTCOME
    )
    p = D["slow_per_1000_orders"]
    for name, key in (
        ("Rewrite-phase append-dominated", "rewrite_append_slow"),
        ("Steady append-dominated", "steady_append_slow"),
    ):
        cells = " | ".join(f"{p[key][o]['v1']:.3f} against {p[key][o]['v2']:.3f}" for o in ORDERS)
        assert f"| {name} | {cells} |" in OUTCOME, name
    ef = e["figures"]["failover_median"]
    runners = [per_runner_failover(i) for i in range(3)]
    assert f"{runners[2]:.2f}" == "1.00"  # the Xeon's: "even"
    assert (
        f"The two 9V74s' failover medians were {ef['v1_first']:.4f}x v1-first and "
        f"{ef['v2_first']:.4f}x v2-first (`by_cpu`, per order); per runner, over both orders, "
        f"they were {runners[0]:.3f}x and {runners[1]:.3f}x. The Xeon's was even."
    ) in OUTCOME
    fo = F["failover_over_100"]
    v1, v2 = (sum(fo[o][a] for o in ORDERS) for a in ("v1", "v2"))
    assert f"({v1} against {v2} over both orders)" in OUTCOME


PREFIX = flat(PRED.read_bytes()[:PREFIX_BYTES].decode())
CPU_NAMES = {  # the table's short names for the CPUs the gate lines log
    "AMD EPYC 7763 64-Core Processor": "AMD EPYC 7763",
    "AMD EPYC 9V74 80-Core Processor": "AMD EPYC 9V74",
    "INTEL(R) XEON(R) PLATINUM 8573C": "Intel Xeon Platinum 8573C",
}
GATE_LINE = re.compile(r"gate: cpu '([^']+)', work on '([^']+)', disk '[^']+' model '([^']+)'")
RC_LINE = re.compile(r"^--- rc=(\d+) seconds=(\d+)$", re.M)


def test_this_outcome_does_not_switch_the_default():
    assert (
        "This outcome does not switch the default. The rule says when v2 may become the "
        "default; switching it is a separate code change, and this PR does not make it."
    ) in OUTCOME


def test_every_dispatch_row_against_its_log_offload_json_and_run_json():
    for i, (d, cls) in enumerate(zip(DIRS, D["classes"], strict=True), 1):
        log = (d / "offload.log").read_text()
        cpu, work, disk = GATE_LINE.search(log).groups()
        rcs = RC_LINE.findall(log)
        off = json.loads((d / "offload.json").read_text())
        meta = json.loads((d / "run.json").read_text())
        assert rcs == [("0", str(off["seconds"]))] and off["rc"] == 0, d
        gate = D["dispatches"][i - 1]["gate"]
        if gate is not None:  # a gated-out dispatch's gate.json says the same
            assert (gate["cpu_model"], gate["work_device"], gate["disk_model"]) == (cpu, work, disk)
        state = "scored" if cls == "scored" else cls.replace("_", " ")
        tail = f", {off['seconds']:,} s" if cls == "scored" else ""
        row = (
            f"| {i} | {meta['id']} | {meta['created_at'][11:19]} to {meta['updated_at'][11:19]} "
            f"| {CPU_NAMES[cpu]} | {disk} (`{work}`) | {state}, `--- rc=0`{tail} |"
        )
        assert row in OUTCOME, row


def test_the_dispatch_record_sentences():
    metas = [json.loads((d / "run.json").read_text()) for d in DIRS]
    assert all(m["run_attempt"] == 1 for m in metas)
    assert (
        f"{WORDS[len(RUNS)]} dispatches of the {sc.MAX_DISPATCHES} allowed, every one at "
        "`run_attempt` 1."
    ) in OUTCOME
    rising = all(
        b["id"] > a["id"] and b["created_at"] > a["updated_at"]
        for a, b in zip(metas, metas[1:], strict=False)
    )
    assert rising
    assert (
        "The ids rise, and each run was created after the previous one's last update."
    ) in OUTCOME
    # Re-run: a run_attempt above 1; cancelled: a conclusion other than success;
    # replaced: a dispatch whose class is infra (the rule's only replaceable kind).
    assert all(m["conclusion"] == "success" for m in metas)
    assert "infra" not in D["classes"]
    assert "No dispatch was re-run, cancelled or replaced, and none was infra." in OUTCOME
    assert f"Every title ends `Savi-Swar/exchange-engine@{COMMIT}`." in OUTCOME


def test_the_b1_and_band_figures_come_from_the_frozen_prefix():
    b1 = re.search(r"the 9V74: (\d+) against (\d+), and (\d+) against (\d+);", PREFIX)
    v1a, v2a, v1b, v2b = map(int, b1.groups())
    assert (f"| B1 (band run, EPYC 9V74) | {v1a} against {v2a} | {v1b} against {v2b} |") in OUTCOME
    e = D["by_cpu"][EPYC]["figures"]["rewrite_append_slow"]
    b1_fails = v2a > limit(v1a) or v2b > limit(v1b)
    scored_pass = all(e[o]["v2"] <= limit(e[o]["v1"]) for o in ORDERS)
    assert b1_fails and scored_pass
    assert "So the two scored 9V74s did not repeat B1's count." in OUTCOME
    band = re.search(r"\*\*Failover: even\.\*\* Median ([\d.]+)x and ([\d.]+)x", PREFIX)
    assert (
        f"The band was built from B1 to B3, whose failover medians were {band[1]}x and {band[2]}x."
    ) in OUTCOME


def test_the_xeon_lead_in_words():
    x = D["by_cpu"][XEON]["figures"]
    less = all(x["rewrite_orders"][o] < F["rewrite_orders"][o] for o in ORDERS)
    even = all(abs(x["failover_median"][o] - 1) <= 0.02 for o in ORDERS)
    assert less and even
    assert ("it gained less in the rewrite phase, and its failover median was even:") in OUTCOME


CLAUDE_MD = flat((REPO / "CLAUDE.md").read_text())


def test_the_default_switch_prose():
    """The README, DESIGN.md and CLAUDE.md sentences on the switch, from the server's
    default, the store's conversion log lines, the tests they name and the score."""
    default = server_default()
    assert V["NW"] and default == "v2"
    host = (REPO / "src/server/replica.h").read_text()
    assert re.search(r"^  int raft_files = 2;$", host, re.M)
    store = (REPO / "src/raft/file_log_store.h").read_text()
    assert "converting raft.log from v1 to v2" in store
    assert "converting raft.meta from v1 to v2" in store
    tests = (REPO / "tools/tests/test_replication.py").read_text()
    conv = "test_a_v1_data_dir_restarted_on_the_default_converts_and_keeps_every_entry"
    assert f"def {conv}(" in tests and "def test_the_default_raft_files_are_v2(" in tests
    date = json.loads((DIRS[-1] / "run.json").read_text())["updated_at"][:10]
    # README, the v2 bullet: the default, the PR, the verdict; the restart sentence.
    assert (
        f"Raft's files have a {default} format, the default since #{DEFAULT_PR}, after the "
        "pre-registered NVMe A/B scored v2 a net win"
    ) in README
    assert (
        f"A replica started on {default} (the default, or `--raft-files v2`) converts v1 files on "
        "its first start and logs that, so an upgraded v1 data dir keeps its state; nothing "
        "converts back."
    ) in README
    # README, Limits: the scored runner count, the CPUs and the Xeon's figures.
    by = D["by_cpu"]
    assert len(D["scored"]) == sum(c["runners"] for c in by.values()) == 3
    x = by[XEON]["figures"]
    xa = x["rewrite_append_slow"]["v2_first"]
    assert xa["v2"] > limit(xa["v1"])
    assert (
        f"The default switch to v2 rests on {len(D['scored'])} scored runners, two of them "
        "AMD EPYC 9V74. The one scored runner that was not an AMD EPYC 9V74, an Intel Xeon "
        f"Platinum 8573C, gained less: "
        f"{' and '.join(fmt(x['rewrite_orders'][o], 2, 'high') for o in ORDERS)} times "
        "v1's orders in the rewrite phase, and its v2-first rewrite-phase count of "
        f"append-dominated slow passes ({xa['v2']} against v1's {xa['v1']}) would fail the "
        f"count rule alone (limit {limit(xa['v1'])})."
    ) in README
    assert by[EPYC]["runners"] == 2 and by[XEON]["runners"] == 1
    # DESIGN.md, the v2 note.
    assert (
        f"- **Raft files, v2 (2026-12-23; the default since {date}, #{DEFAULT_PR}).**"
    ) in DESIGN
    assert (
        f"runs v2 with no flag since #{DEFAULT_PR} (`ReplicaConfig::raft_files = 2`). "
        "`--raft-files v1` still runs the files as before"
    ) in DESIGN
    assert (
        "A v2 replica that finds v1 files converts them on start and logs it, so a data dir "
        f"from before the switch keeps its state: `{conv}` restarts a v1 replica on the default"
    ) in DESIGN
    assert (
        f"The switch rests on {len(D['scored'])} scored runners; the one that was not an AMD "
        "EPYC 9V74, an Intel Xeon Platinum 8573C, gained less in the rewrite phase and its "
        "v2-first rewrite-phase append-dominated slow-pass count would fail the count rule "
        "alone (README, Limits)."
    ) in DESIGN
    # CLAUDE.md, the store line.
    assert (
        f"`--raft-files v1|v2` (default {default} since {date}, `ReplicaConfig::raft_files`) "
        "picks the store"
    ) in CLAUDE_MD
    assert "and `test_the_default_raft_files_are_v2` pins the default" in CLAUDE_MD
