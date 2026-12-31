"""The ITCH head-to-head's outcome as committed: the scorer's record, the run facts and the
prediction's result addendum agree with each other, the frozen strings appear verbatim, the
two missed L2 bands lead, and the caveats beside the figures are stated."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import re
import statistics
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
RECORD = REPO / "bench" / "results" / "itch-h2h-bx-20261231.json"
FACTS = REPO / "bench" / "results" / "itch-h2h-run-20261231.json"
PREDICTION = REPO / "bench" / "predictions" / "2026-12-31-itch-h2h.md"
PIN = "d5765b5bf65e7cae4500619f297e1e87ccd81dcb"
PIN_TEXT_SHA256 = "09f2c411903c38298cce32198969bab385ca59e36893aaf3b137ba4deab8412f"
# The file as pushed with its result addendum (PR 266): frozen whole. A correction is a later
# dated addendum after these bytes.
PUSHED_BYTES = 40_164
PUSHED_SHA256 = "2a7c717f50c7708421362c28e381c451a43ea515aaaef3b934cc2494afb00d7d"
RUNS = ["53014565106", "53017641649"]
MODELS = ["EPYC 9V45", "EPYC 7763"]
L2_NOTE = "they do less work than this repo's handler does"
RECORDED = "recorded, no claim or band"

spec = importlib.util.spec_from_file_location(
    "itch_h2h_score", REPO / "scripts" / "itch_h2h_score.py"
)
sc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sc)

RECORD_DOC = json.loads(RECORD.read_text())
JOBS = [a["figures"] for a in RECORD_DOC["bx"]["attempts"]]
CLAIMS = RECORD_DOC["claims"]
RUN = json.loads(FACTS.read_text())["bx"]


def r(x: float) -> str:
    return sc.against_us(x, "ratio")


def ours(x: float) -> str:
    return sc.against_us(x, "ours_cost", 1)


def theirs(x: float) -> str:
    return sc.against_us(x, "their_cost", 1)


def addendum() -> str:
    """The result addendum, without any later one."""
    pushed = PREDICTION.read_bytes()[:PUSHED_BYTES].decode()
    return pushed.split("\n## Result addendum ", 1)[1]


def bullet(text: str, start: str) -> str:
    """One top-level list item, with what is nested under it."""
    hits = [b for b in re.split(r"\n(?=- )", text) if b.startswith(start)]
    assert len(hits) == 1, start
    return hits[0]


def table(text: str, first: str) -> list[list[str]]:
    """The rows of the one table whose header's first cell starts with `first`."""
    lines = [x.strip() for x in text.splitlines()]
    at = [i for i, x in enumerate(lines) if x.startswith(f"| {first}")]
    assert len(at) == 1, first
    rows = []
    for x in lines[at[0] + 2 :]:
        if not x.startswith("|"):
            break
        rows.append([c.strip() for c in x.strip("|").split(" | ")])
    return rows


def expected_rows() -> list[list[str]]:
    """Every block of the record as a table row: the misses first, then the L3 builds, then
    the block with no claim."""
    out = []
    for arm in [*sc.L2_ARMS, *sc.L3_ARMS]:
        if arm in sc.L2_ARMS:
            name = f"{sc.NAMES[arm]} (price levels only)"
            band = f"claim 2, {sc.C2[arm][0]} to {sc.C2[arm][1]}"
            held = [a["l2"][arm]["held"] for a in RECORD_DOC["bx"]["attempts"]]
            verdict = {
                (False, False): "**missed**: above the band on both",
                (False, True): f"**missed**: above the band on the {MODELS[0]}, "
                f"inside it on the {MODELS[1]}",
            }[tuple(held)]
        else:
            name = f"{sc.NAMES['l3']}, {sc.BUILD_NAMES[arm]}"
            band, verdict = f"claim 1, at least {sc.C1_MIN}", "held on both"
        cells = []
        for job in JOBS:
            b = job["blocks"][arm]
            g = b["groups"]
            cells.append(f"{r(b['ratio'])} ({r(g['ours_first'])} / {r(g['base_first'])})")
            cells.append(f"{theirs(b['base_ns'])} / {ours(b['ours_ns'])}")
        out.append([name, *cells, band, verdict])
    small = "Small-start: this repo's handler started small, over itself as built"
    cells = []
    for job in JOBS:
        s = job["small"]
        # Both sides are ours, so both costs round up.
        cells += [r(s["ratio"]), f"{ours(s['base_ns'])} / {ours(s['ours_ns'])}"]
    out.append([f"{small} (no CppTrader in it)", *cells, "none", RECORDED])
    return out


def ours_ns(job: int, block: str) -> list[float]:
    return RUN[job]["blocks"][block]["process_ns"]["ours"]


# ---------------------------------------------------------------- the record and the facts


def test_the_record_is_the_two_dispatches_at_the_pin():
    bx = RECORD_DOC["bx"]
    assert RECORD_DOC["commit"] == PIN
    assert [a["dir"].split("-")[1] for a in bx["attempts"]] == RUNS
    assert bx["scored"] == [a["dir"] for a in bx["attempts"]]
    assert all(a["void"] == [] and "defect" not in a for a in bx["attempts"])
    assert [" ".join(j["cpu_model"].split()[1:3]) for j in JOBS] == MODELS
    assert all(j["dropped"] == [] for j in JOBS)
    held = {k: CLAIMS[k]["held"] for k in ("c1", "c2_opt", "c2_agg", "c3")}
    assert held == {"c1": True, "c2_opt": False, "c2_agg": False, "c3": True}


def test_the_committed_claims_are_what_the_frozen_scorer_makes_of_the_blocks():
    again = [{**a, **sc_judge(a["figures"])} for a in RECORD_DOC["bx"]["attempts"]]
    for a, b in zip(RECORD_DOC["bx"]["attempts"], again, strict=True):
        assert a["l3"] == b["l3"] and a["l2"] == b["l2"] and a["reread"] == b["reread"]


def sc_judge(figures: dict) -> dict:
    return {
        "l3": sc.l3_claim(figures, sc.C1_MIN),
        "l2": {arm: sc.l2_claim(figures, arm) for arm in sc.L2_ARMS},
        "reread": sc.needs_reread(figures),
    }


def test_the_run_facts_are_the_same_dispatches():
    assert [f["offload_run"] for f in RUN] == RUNS
    for f, j in zip(RUN, JOBS, strict=True):
        assert f["commit"] == PIN and f["cpu_model"] == j["cpu_model"]
        assert (f["rc"], f["reaped"], f["alive_after_group_kill"], f["hit_passes"]) == (0, 1, 0, 0)
        assert (f["processes"], f["timed_passes"]) == (52, 260)
        assert f["block_order"] == [*sc.L3_ARMS, *sc.L2_ARMS, sc.SMALL]
        assert " ok=1 bad=0 " in f["result_line"]


@pytest.mark.parametrize("job", [0, 1])
def test_the_facts_process_medians_give_the_records_blocks(job):
    for arm, b in {**JOBS[job]["blocks"], sc.SMALL: JOBS[job]["small"]}.items():
        p = RUN[job]["blocks"][arm]["process_ns"]
        other = p["small" if arm == sc.SMALL else "base"]
        assert statistics.median(p["ours"]) == pytest.approx(b["ours_ns"], rel=1e-12), arm
        assert statistics.median(other) == pytest.approx(b["base_ns"], rel=1e-12), arm


# ---------------------------------------------------------------- the addendum


def test_the_pushed_prediction_is_a_byte_prefix():
    raw = PREDICTION.read_bytes()
    pinned = raw[: raw.index(b"\n## Result addendum ")]
    assert hashlib.sha256(pinned).hexdigest() == PIN_TEXT_SHA256


def test_the_result_addendum_is_frozen_as_pushed():
    raw = PREDICTION.read_bytes()
    assert hashlib.sha256(raw[:PUSHED_BYTES]).hexdigest() == PUSHED_SHA256
    later = raw[PUSHED_BYTES:]
    assert later == b"" or re.match(rb"\n## [^\n]*addendum[^\n]* \d{4}-\d\d-\d\d", later, re.I)


def test_the_addendum_leads_with_the_misses():
    text = addendum()
    assert "both L2 bands missed" in text.splitlines()[0]
    first = re.split(r"\n(?=- )", text)[1]
    assert first.startswith("- **Missed: claim 2, both L2 variants, each above its band.**")
    assert "A miss in this repo's favour is still a miss: the bands were wrong." in first
    assert L2_NOTE in first
    assert text.index("**Missed:") < text.index("**Held:")


def test_the_addendum_gives_each_miss_its_band_odds_and_figures():
    first = bullet(addendum(), "- **Missed: claim 2")
    for arm in sc.L2_ARMS:
        item = next(x for x in first.split("\n  - ") if x.startswith(f"**{sc.NAMES[arm]}**"))
        lo, hi = sc.C2[arm]
        assert f"band {lo} to {hi}, P stated about 0.6" in item
        for job, model in zip(JOBS, MODELS, strict=True):
            b = job["blocks"][arm]
            g = b["groups"]
            assert (
                f"{r(b['ratio'])} pooled, {r(g['ours_first'])} ours first, "
                f"{r(g['base_first'])} CppTrader first on the {model}"
            ) in item
        assert f'"{CLAIMS[f"c2_{arm}"]["wording"]}"' in item


def test_the_addendum_states_the_held_claims_as_frozen():
    text = addendum()
    c1 = bullet(text, "- **Held: claim 1, the primary,**")
    assert "P stated about 0.55" in c1 and f'"{CLAIMS["c1"]["wording"]}"' in c1
    every = [
        x
        for j in JOBS
        for arm in sc.L3_ARMS
        for x in (j["blocks"][arm]["ratio"], *j["blocks"][arm]["groups"].values())
    ]
    assert f"The smallest run-order figure of any build is {r(min(every))} ({MODELS[0]}" in c1
    c3 = bullet(text, "- **Held: claim 3,**")
    assert "P stated about 0.75" in c3
    a, b = (ours(j["ours_ns"]) for j in JOBS)
    assert f"{a} ns per message on the {MODELS[0]} and {b} on the {MODELS[1]}" in c3


def test_the_addendum_table_has_every_block_of_the_record():
    assert set(JOBS[0]["blocks"]) == set(JOBS[1]["blocks"]) == {*sc.L3_ARMS, *sc.L2_ARMS}
    assert table(addendum(), "Block, CppTrader's time over ours") == expected_rows()


def test_the_addendum_applies_the_reread_rule_to_the_small_start_block():
    b = bullet(addendum(), "- **The re-read rule, applied to the small-start block.**")
    below = [m for m, j in zip(MODELS, JOBS, strict=True) if j["small"]["ratio"] < 1]
    assert below == [MODELS[1]] and CLAIMS["reread"] == []
    s = JOBS[1]["small"]
    assert "gave an empty re-read list" in b
    assert f"The small-start block on the {MODELS[1]} is {r(s['ratio'])}" in b
    assert f"took {ours(s['base_ns'])} ns per message against {ours(s['ours_ns'])} as built" in b
    assert "the verifier re-read that arm's code path before any README line was written" in b
    assert "more work, not less" in b and "no claim reads it" in b
    for f in RUN:
        g = f["blocks"][sc.SMALL]["growths_per_pass"]
        grown = [g["small"][f"{k}_growths"] for k in ("order_pool", "level_pool", "ref_table")]
        assert set(g["ours"].values()) == {0}
        assert (
            "order pool grew {} times, its level pool {} and its reference table {}".format(*grown)
            in b
        )


def test_the_addendum_states_the_spread_and_what_it_does_to_the_aggressive_ratio():
    b = bullet(addendum(), f"- **This repo's own figure moved on the {MODELS[1]}.**")
    lo_hi = [
        f"{ours(f['ours_process_ns']['min'])} to {ours(f['ours_process_ns']['max'])}" for f in RUN
    ]
    assert f"run from {lo_hi[1]} ns per message there, against {lo_hi[0]} on the {MODELS[0]}" in b
    assert "not scorer output, and it was read after the scoring" in b
    # Every block's own range, in the order the blocks ran.
    at = [
        b.index(f"{ours(min(ours_ns(1, a)))} to {ours(max(ours_ns(1, a)))}")
        for a in RUN[1]["block_order"]
    ]
    assert at == sorted(at) and len(set(at)) == len(at)
    meds = [statistics.median(ours_ns(1, a)) for a in RUN[1]["block_order"]]
    assert "highest in the last two blocks" in b and min(meds[-2:]) > max(meds[:-2])
    assert "not at every step" in b and meds != sorted(meds)
    agg = r(JOBS[1]["blocks"]["agg"]["ratio"])
    assert f"**What it does to the {agg} against the aggressive L2 variant:**" in b
    assert "no adjusted figure is given" in b
    assert "**The cause is not known.**" in b


def test_the_addendum_names_no_cause_for_the_spread():
    b = bullet(addendum(), f"- **This repo's own figure moved on the {MODELS[1]}.**").lower()
    assert not [w for w in ("cache", "neighbour", "neighbor", "throttl", "steal", "host") if w in b]


def test_the_addendum_lists_both_dispatches_and_who_approved_the_pin():
    rows = table(addendum(), "Offload run")
    assert [x[0] for x in rows] == [f"`{x}`" for x in RUNS]
    for row, f in zip(rows, RUN, strict=True):
        assert row[1] == f["cpu_model"]
        assert f["result_line"].removeprefix("RESULT itch_h2h_job ") in row[2]
        assert f"rc {f['rc']}, {f['seconds']} s" in row[2]
        assert f"{f['timed_passes']} timed passes, {f['hit_passes']} hit" in row[3]
        assert row[4] == f"reaped {f['reaped']}, alive {f['alive_after_group_kill']}"
    b = bullet(addendum(), "- **The dispatches,**")
    assert f"`{PIN}`" in b and "2 of the cap of 4" in b
    assert "D33 is not signed by Savi; the pin was made on Control's approval" in b


def test_the_addendum_gives_the_scope_and_keeps_the_m4_figure_apart():
    b = bullet(addendum(), "- **Scope:**")
    for x in (
        "every stock",
        "one thread",
        "in process",
        "pinned commit `d9625c8`",
        "GitHub-hosted",
    ):
        assert x in b, x
    assert f"{RUN[0]['messages']:,} messages" in b
    assert "are not set against the Apple M4 figure" in b and "23.2" not in addendum()


# ---------------------------------------------------------------- the README

README = REPO / "README.md"
HEADING = "### The ITCH handler against CppTrader's order books on the BX day (2026-12-31)"
ROW = "| **The ITCH handler against CppTrader's order books**"


def readme_row() -> tuple[str, str]:
    rows = [x for x in README.read_text().splitlines() if x.startswith(ROW)]
    assert len(rows) == 1
    label, result = rows[0].strip("|").split(" | ", 1)
    return label, result


def section() -> str:
    text = README.read_text()
    assert text.count(HEADING) == 1
    return text.split(HEADING, 1)[1].split("\n### ", 1)[0]


def wordings(text: str) -> list[int]:
    """Where each frozen sentence stands, quoted whole: the two misses, then the primary."""
    return [text.index(f'"{CLAIMS[k]["wording"]}"') for k in ("c2_opt", "c2_agg", "c1")]


def test_the_row_leads_with_the_misses_and_quotes_the_frozen_sentences():
    label, result = readme_row()
    assert result.startswith("**Both L2 claims missed, each above its band.** A miss in this")
    assert "a miss: the bands were wrong" in result
    at = wordings(result)
    assert at == sorted(at)
    assert at[1] < result.index("**Primary held**") < at[2]
    for x in (
        "every stock's book",
        "one thread",
        "in process",
        "`d9625c8`",
        "each job scored alone",
    ):
        assert x in label, x
    assert "two GitHub-hosted VMs (4 vCPUs), an AMD EPYC 9V45 and an AMD EPYC 7763" in label
    assert f"{RUN[0]['messages']:,} messages" in label


def test_the_row_gives_each_l2_ratio_with_its_band_and_what_the_variants_keep():
    _, result = readme_row()
    opt, agg = ([r(j["blocks"][a]["ratio"]) for j in JOBS] for a in ("opt", "agg"))
    lo, hi = sc.C2["opt"]
    assert (
        f"optimized L2 variant (price levels only) {opt[0]} on the {MODELS[0]} and {opt[1]} "
        f"on the {MODELS[1]}, band {lo} to {hi}"
    ) in result
    lo, hi = sc.C2["agg"]
    assert (
        f"aggressive L2 variant (price levels only) {agg[0]} on the {MODELS[0]}, over its band "
        f"of {lo} to {hi}, and {agg[1]} on the {MODELS[1]}, inside it"
    ) in result
    assert L2_NOTE in result
    assert f"The {agg[1]} comes from a block in which ours ran slow, cause not known." in result
    a, b = (ours(j["ours_ns"]) for j in JOBS)
    assert f"Ours on these runners: {a} and {b} ns per message." in result


def test_the_rows_link_reaches_the_section():
    slug = re.sub(r"[^\w\- ]", "", HEADING.removeprefix("### ").lower()).replace(" ", "-")
    assert f"(#{slug})" in readme_row()[1]


def test_the_section_leads_with_the_misses():
    text = section().strip()
    first, second = text.split("\n\n")[:2]
    assert first.startswith("**Both L2 claims missed, each above its band.** A miss in this")
    assert L2_NOTE in first and first.count("(price levels only)") == 2
    for arm in sc.L2_ARMS:
        lo, hi = sc.C2[arm]
        assert f"band of {lo} to {hi}" in first
        assert all(r(j["blocks"][arm]["ratio"]) in first for j in JOBS)
    assert second.startswith("**The primary claim held**: at least 2.0 against each of four builds")
    at = wordings(text)
    assert at == sorted(at)


def test_the_section_table_has_every_block_of_the_record():
    assert table(section(), "Block, CppTrader's time over ours") == expected_rows()


def test_the_section_states_the_scope():
    b = bullet(section(), "- **Scope:**")
    for x in (
        "every stock",
        "one thread",
        "in process",
        "pinned commit `d9625c8`",
        "GitHub-hosted",
    ):
        assert x in b, x
    assert "the L2 variants on the price levels they keep" in b


def test_the_section_states_the_spread_as_not_scorer_output():
    b = bullet(section(), f"- **Our own figure moved on the {MODELS[1]}.**")
    lo_hi = [
        f"{ours(f['ours_process_ns']['min'])} to {ours(f['ours_process_ns']['max'])}" for f in RUN
    ]
    assert f"run from {lo_hi[1]} ns per message there, against {lo_hi[0]} on the {MODELS[0]}" in b
    assert "This is not scorer output; it was read after the scoring" in b

    def rng(block: str) -> str:
        return f"{ours(min(ours_ns(1, block)))} to {ours(max(ours_ns(1, block)))}"

    first, agg, small = (rng(x) for x in ("mm", "agg", sc.SMALL))
    assert (
        f"{first} in the first block and highest in the last two: {agg} beside the "
        f"aggressive L2 variant and {small} beside small-start"
    ) in b
    ratio = r(JOBS[1]["blocks"]["agg"]["ratio"])
    assert f"So the {ratio} against the aggressive variant comes from a block" in b
    assert "no adjusted figure is given. The cause is not known." in b
    assert not [w for w in ("cache", "neighbour", "neighbor", "throttl", "steal") if w in b.lower()]


def test_the_section_says_the_reread_rule_was_applied():
    b = bullet(section(), "- **The re-read rule, applied to the small-start block.**")
    assert (
        "The scorer's own re-read list, which covers the blocks against CppTrader, was empty" in b
    )
    assert f"Small-start on the {MODELS[1]} is {r(JOBS[1]['small']['ratio'])}" in b
    assert "more work, not less" in b and "no claim reads it" in b


def test_the_section_keeps_our_figure_apart_from_the_m4s():
    b = bullet(section(), "- **This repo's own figure on these runners:**")
    a, c = (ours(j["ours_ns"]) for j in JOBS)
    assert f"{a} ns per message on the {MODELS[0]} and {c} on the {MODELS[1]}" in b
    assert "is not set against the Apple M4 figure" in b
    assert "23.2" not in section() and "23.2" not in " ".join(readme_row())


def test_the_section_names_both_dispatches():
    b = bullet(section(), "- **The dispatches,**")
    assert all(f"`{x}`" in b for x in RUNS) and "none void" in b


# The row and the section, sentence by sentence: the prose is held here word for word and
# every figure in it is built from the record or the run facts, so a caveat that is deleted,
# softened or reversed fails, and so does a figure that leaves the record.


def pooled(job: int, arm: str) -> str:
    return r(JOBS[job]["blocks"][arm]["ratio"])


def band(arm: str) -> str:
    return "{} to {}".format(*sc.C2[arm])


def frozen(claim: str) -> str:
    return f'"{CLAIMS[claim]["wording"]}"'


def spread(job: int) -> str:
    x = RUN[job]["ours_process_ns"]
    return f"{ours(x['min'])} to {ours(x['max'])}"


def block_range(block: str) -> str:
    return f"{ours(min(ours_ns(1, block)))} to {ours(max(ours_ns(1, block)))}"


def expected_label() -> str:
    a, b = MODELS
    return (
        "**The ITCH handler against CppTrader's order books**: the whole Nasdaq BX day of "
        f"2019-12-30, {RUN[0]['messages']:,} messages, every stock's book, one thread, in "
        f"process; CppTrader at commit `{sc.CT_COMMIT[:7]}`, its L3 order book in four builds "
        "and its two L2 variants; one pre-registered series on two GitHub-hosted VMs "
        f"({RUN[0]['machine']['nproc']} vCPUs), an AMD {a} and an AMD {b}, each job scored "
        "alone, dated 2026-12-31"
    )


def expected_result() -> list[str]:
    a, b = MODELS
    return [
        "**Both L2 claims missed, each above its band.**",
        "A miss in this repo's favour is still a miss: the bands were wrong.",
        "CppTrader's time over ours: optimized L2 variant (price levels only) "
        f"{pooled(0, 'opt')} on the {a} and {pooled(1, 'opt')} on the {b}, band "
        f"{band('opt')}; aggressive L2 variant (price levels only) {pooled(0, 'agg')} on the "
        f"{a}, over its band of {band('agg')}, and {pooled(1, 'agg')} on the {b}, inside it.",
        f"In the frozen wording: {frozen('c2_opt')} and {frozen('c2_agg')}.",
        "Both keep no queue of orders, so they do less work than this repo's handler does.",
        f"The {pooled(1, 'agg')} comes from a block in which ours ran slow, cause not known.",
        f"**Primary held**, at least {sc.C1_MIN} against each of the four L3 builds, in the "
        f"frozen wording: {frozen('c1')}.",
        f"Ours on these runners: {ours(JOBS[0]['ours_ns'])} and {ours(JOBS[1]['ours_ns'])} ns "
        "per message.",
        "See [the head-to-head](#the-itch-handler-against-cpptraders-order-books-on-the-bx-day-"
        "2026-12-31)",
    ]


def expected_lead() -> list[list[str]]:
    a, b = MODELS
    return [
        [
            "**Both L2 claims missed, each above its band.**",
            "A miss in this repo's favour is still a miss: the bands were wrong.",
            "Each figure is CppTrader's ns per message over ours, each job scored alone.",
            "Against CppTrader's optimized L2 variant (price levels only) it is "
            f"{pooled(0, 'opt')} on the {a} and {pooled(1, 'opt')} on the {b}, over the band of "
            f"{band('opt')} on both; against its aggressive L2 variant (price levels only) "
            f"{pooled(0, 'agg')} on the {a}, over the band of {band('agg')}, and "
            f"{pooled(1, 'agg')} on the {b}, inside it.",
            "The claims ask for the band on every scored job.",
            f"In the frozen wording: {frozen('c2_opt')} and {frozen('c2_agg')}.",
            "The two variants are benchmark programs in CppTrader's repository that keep no "
            "queue of orders, so they do less work than this repo's handler does.",
        ],
        [
            f"**The primary claim held**: at least {sc.C1_MIN} against each of four builds of "
            "CppTrader's L3 order book, which keeps every order in queue order as this repo's "
            "handler does, pooled and in each run order, on both CPU models.",
            f"In the frozen wording: {frozen('c1')} "
            f"([prediction]({PREDICTION.relative_to(REPO)}), [record]({RECORD.relative_to(REPO)}), "
            f"[run facts]({FACTS.relative_to(REPO)})).",
        ],
    ]


def expected_bullets() -> list[list[str]]:
    a, b = MODELS
    agg = pooled(1, "agg")
    grown = RUN[1]["blocks"][sc.SMALL]["growths_per_pass"]["small"]
    return [
        [
            "- **Scope:** the whole Nasdaq BX day of 2019-12-30, every stock, one thread, in "
            f"process, CppTrader at the pinned commit `{sc.CT_COMMIT[:7]}`, on two "
            "GitHub-hosted VMs.",
            "Both sides are built into one program per block and run in alternation, one "
            "process at a time, in both orders; both run orders are in the table.",
            "Before anything was timed, each CppTrader build's books were checked against ours "
            "at checkpoints through the day: the L3 builds order by order, the L2 variants on "
            "the price levels they keep.",
            "Ratios round down, our ns per message up and CppTrader's down; in the small-start "
            "row both sides are ours, so both round up.",
        ],
        [
            "- **This repo's own figure on these runners:** "
            f"{ours(JOBS[0]['ours_ns'])} ns per message on the {a} and "
            f"{ours(JOBS[1]['ours_ns'])} on the {b}, each job scored alone (claim 3, "
            f"{sc.C3_NS[0]:.0f} to {sc.C3_NS[1]:.0f}, held).",
            "It belongs to these runners and is not set against the Apple M4 figure in the "
            "headline table.",
        ],
        [
            f"- **Our own figure moved on the {b}.**",
            "This is not scorer output; it was read after the scoring, from the run facts, "
            "each job scored alone.",
            f"The medians of our processes run from {spread(1)} ns per message there, against "
            f"{spread(0)} on the {a}.",
            f"On the {b} they were {block_range('mm')} in the first block and highest in the "
            f"last two: {block_range('agg')} beside the aggressive L2 variant and "
            f"{block_range(sc.SMALL)} beside small-start.",
            f"So the {agg} against the aggressive variant comes from a block in which ours was "
            "slow.",
            "That variant ran in no other block, so this run cannot say whether it was slowed "
            f"as well; the {agg} stands as printed and no adjusted figure is given.",
            "The cause is not known.",
        ],
        [
            "- **The re-read rule, applied to the small-start block.**",
            "The prediction has a verifier re-read an arm before any README line when a ratio "
            f"is above {sc.REREAD_ABOVE:.0f} or below {sc.REREAD_BELOW:.0f} in any block.",
            "The scorer's own re-read list, which covers the blocks against CppTrader, was empty.",
            f"Small-start on the {b} is {r(JOBS[1]['small']['ratio'])}, our handler against "
            "itself, and the rule was applied to it as written.",
            "The verifier found one program on the same messages, passes and clock, with only "
            "the three starting sizes changed; started small it does more work, not less (its "
            f"order pool grew {grown['order_pool_growths']} times a pass, its level pool "
            f"{grown['level_pool_growths']} and its reference table "
            f"{grown['ref_table_growths']}, against none as built), and no claim reads it.",
        ],
        [
            f"- **The dispatches,** at the tag `itch-h2h-pin`, none void: `{RUNS[0]}` ({a}) and "
            f"`{RUNS[1]}` ({b}), where the series stopped by its rule, two CPU models being "
            "scored.",
            "No timed pass was hit by the disturbance rule.",
        ],
    ]


def test_the_row_is_these_sentences():
    label, result = readme_row()
    assert label.strip() == expected_label()
    assert result.strip() == " ".join(expected_result())


def test_the_section_is_these_sentences():
    parts = section().strip().split("\n\n")
    assert len(parts) == 4  # the misses, the primary, the table, the list
    assert parts[:2] == [" ".join(x) for x in expected_lead()]
    head = ["Block, CppTrader's time over ours (each job scored alone)"]
    for m in MODELS:
        head.append(f"{m}: pooled (ours first / CppTrader first)")
        head.append(f"{m}: ns per message, CppTrader's / ours")
    head += ["Claim and band", "Verdict"]
    assert parts[2].split("\n")[0] == "| " + " | ".join(head) + " |"
    assert parts[3].split("\n") == [" ".join(x) for x in expected_bullets()]


def test_what_the_sections_words_say_is_what_the_records_say():
    """The words that carry no figure, against the record and the facts."""
    # "stopped by its rule, two CPU models being scored", "none void"
    assert (
        len({j["cpu_model"] for j in JOBS}) == sc.MODELS_WANTED == len(RECORD_DOC["bx"]["scored"])
    )
    assert all(a["void"] == [] for a in RECORD_DOC["bx"]["attempts"])
    # "No timed pass was hit by the disturbance rule"
    assert all(set(b["hit_passes"].values()) == {0} for f in RUN for b in f["blocks"].values())
    # "ours was slow" in the aggressive variant's block: slower than in every block before it
    order = RUN[1]["block_order"]
    med = {x: statistics.median(ours_ns(1, x)) for x in order}
    assert med["agg"] > max(med[x] for x in order[: order.index("agg")])
    # "ran in no other block": each arm is one block, and only that block holds its processes
    bases = [f["blocks"][x]["build"]["base"] for f in RUN for x in order if x != sc.SMALL]
    assert bases.count(sc.ARM["agg"]["base"]) == len(RUN)
    for f in RUN:
        s = f["blocks"][sc.SMALL]
        # "against none as built" (in every block), "only the three starting sizes changed"
        for b in f["blocks"].values():
            assert set(b["growths_per_pass"]["ours"].values()) == {0}
        assert s["config"] == {"ours": sc.OURS_CONFIG, "small": sc.SMALL_CONFIG}
        assert len(s["config"]["small"]) == 3
        assert (
            f["blocks"][sc.SMALL]["growths_per_pass"]
            == RUN[0]["blocks"][sc.SMALL]["growths_per_pass"]
        )
