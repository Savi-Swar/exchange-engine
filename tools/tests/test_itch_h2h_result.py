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
    return PREDICTION.read_text().split("\n## Result addendum ", 1)[1]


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
    assert raw.count(b"\n## Result addendum ") == 1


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
