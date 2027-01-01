"""The held-out fill-grade outcome (DECISIONS.md D32): the committed record is what the
frozen scorer says of it, the README section and the prediction's Results are what
exchange_tools.heldout_text prints from it, every figure is rounded against the claim, each
verdict has the prediction's own words, the pushed Results section is frozen, and
nothing per stock is committed."""

from __future__ import annotations

import copy
import hashlib
import importlib.util
import json
import math
import re
import subprocess
from pathlib import Path

import pytest

from exchange_tools import heldout_text as ht
from exchange_tools.readme_check import lookup

REPO = Path(__file__).resolve().parents[2]
DATE = "2027-01-01"
FILE = f"bench/results/fill-grade-heldout-{DATE.replace('-', '')}.json"
PREDICTION = REPO / "bench" / "predictions" / "2026-12-30-fill-grade-heldout.md"
PIN = "d164a5d25b0a0b41a5244b8de463c48cc8c3f53d"
FROZEN_BYTES = 27_058  # the prediction at the pin, its own addendum included
# The Results section went out with commit 20c3149 and is frozen too; its corrections follow.
RESULTS_BYTES = 33_514
RESULTS_SHA256 = "8946d2c9779616731a35587a752d4d11721d32d2f1dc6001a085b84ced4ad2c1"
ADDENDUM_DATE = "2027-01-01"
# of the whole file, addendum included
ADDENDUM_SHA256 = "6c01b3923ecc168151a4a87a86b68566cb086b6453c071e0d8c8f89eb8c94076"
TOP_CREDIT = (
    "the highest credit in the tier table for displayed orders other than Supplemental or"
    " Designated Retail Orders, before add-on credits, which a member must earn by volume"
)


def scorer():
    path = REPO / "scripts" / "fillgrade_heldout_score.py"
    spec = importlib.util.spec_from_file_location("fillgrade_heldout_score", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


hs = scorer()


@pytest.fixture(scope="module")
def committed() -> dict:
    return json.loads((REPO / FILE).read_text())


@pytest.fixture()
def res(committed) -> dict:
    return copy.deepcopy(committed)


def rescore(res: dict) -> dict:
    """The outcome of an edited pooled reduction, by the frozen scorer's own functions."""
    i = ht.scored_index(res)
    pool = res["attempts"][i]["artifacts"]["heldout.json"]
    claims = {v: hs.claim(pool, v) for v in hs.VARIANTS}
    res["outcome"]["claims"] = claims
    res["outcome"]["primary"] = claims[hs.PRIMARY]["verdict"]
    return pool


def pooled(res: dict) -> dict:
    return res["attempts"][ht.scored_index(res)]["artifacts"]["heldout.json"]


def flat(text: str) -> str:
    return re.sub(r"\s+", " ", text)


def test_the_frozen_scorer_agrees_with_the_record(committed, capsys):
    assert committed["commit"] == PIN
    assert hs.check(REPO / FILE) == 0
    assert f"primary {committed['outcome']['primary']}" in capsys.readouterr().out


def test_the_readme_section_is_printed_from_the_record(committed):
    text = (REPO / "README.md").read_text()
    section = ht.readme(committed, FILE, DATE).text()
    assert text.count(section) == 1
    assert text.count(section.splitlines()[0]) == 1
    assert text.split("\n## Limits\n")[1].count(ht.limits_line(committed, FILE, DATE).text()) == 1


def test_every_figure_of_the_section_is_registered_with_its_path(committed):
    manifest = json.loads((REPO / "readme-numbers.json").read_text())
    for kind, entries in ht.readme(committed, FILE, DATE).entries.items():
        assert entries and all(e in manifest[kind] for e in entries), kind
    for kind, entries in ht.limits_line(committed, FILE, DATE).entries.items():
        assert all(e in manifest[kind] for e in entries), kind


def test_the_results_follow_the_frozen_prediction_byte_for_byte(committed):
    data = PREDICTION.read_bytes()
    results = data[FROZEN_BYTES:RESULTS_BYTES].decode()
    assert results == "\n" + ht.prediction(committed, FILE, DATE).text()
    if (REPO / ".git").exists():  # a shallow clone has no pinned commit to compare with
        rel = PREDICTION.relative_to(REPO)
        p = subprocess.run(["git", "show", f"{PIN}:{rel}"], cwd=REPO, capture_output=True)
        if p.returncode == 0:
            assert p.stdout == data[:FROZEN_BYTES]


def test_the_pushed_results_and_their_addendum_are_pinned(committed):
    data = PREDICTION.read_bytes()
    assert hashlib.sha256(data[:RESULTS_BYTES]).hexdigest() == RESULTS_SHA256
    addendum = data[RESULTS_BYTES:].decode()
    assert addendum == "\n" + ht.addendum(committed, FILE, ADDENDUM_DATE).text()
    assert hashlib.sha256(data).hexdigest() == ADDENDUM_SHA256


def test_the_addendum_makes_each_of_the_four_corrections():
    text = flat(PREDICTION.read_bytes()[RESULTS_BYTES:].decode())
    for words in (
        "Everything above stays as pushed.",
        f"$0.00305 is a reported line, {TOP_CREDIT}; the claim used the base credit.",
        "The front order's and on_touch's are rounded down",
        "the printed values need not add",
        "two more from the search were not read",
    ):
        assert words in text, words


def count_word(n: int) -> str:
    return ("none", "one", "two", "three", "four", "five")[n]


def test_the_counts_in_words_are_what_the_pooled_record_gives(committed):
    """Worked out here from the pooled reduction, not read from the outcome or the renderer."""
    pool = pooled(committed)
    h60, days = pool["variants"]["listing"]["h60"], pool["day_rule"]["listing"]["qv_by_day"]
    above = sum(q > 0 for q in days)
    met = (
        h60["qv"]["ci95"][0] > 0,
        above == len(days) == 5,
        h60["estimators"]["on_touch"]["pnl_error_minus_half_qv"]["ci95"][0] > 0,
        pool["stocks_by_day"] == [50] * 5,
    )
    failed = f"{count_word(met.count(False))} of the four conditions failed"
    on_days = f"above 0 on {count_word(above)} of the five days"
    decisions = (REPO / "DECISIONS.md").read_text()
    d32 = decisions[decisions.index("\n## D32. ") : decisions.index("\n## D33. ")]
    line = flat(d32[d32.index("- **Outcome of the scored run") :])
    readme = (REPO / "README.md").read_text().split("### Fill-on-touch on five held-out")[1]
    for text in (line, flat(readme), flat(PREDICTION.read_text())):
        assert failed in text and on_days in text


def test_the_range_of_eligible_stocks_is_the_five_days_own(committed):
    art = committed["attempts"][ht.scored_index(committed)]["artifacts"]
    e = [art[f"day-{k}.meta.json"]["heldout"]["eligible_large_tick"] for k in range(1, 6)]
    words = f"Eligible large-tick stocks a day: {min(e)} to {max(e)};"
    for path in (REPO / "README.md", PREDICTION):
        assert words in flat(path.read_text()), path.name


def test_the_printed_sum_says_it_need_not_add(committed):
    """The three printed values, added here in units of the last place."""
    text = flat((REPO / "README.md").read_text())
    m = re.search(
        r"QV net is QV gross plus the credit term: (\S+) \[[^]]*\] is (\S+) \[[^]]*\] plus"
        r" (\S+) \[[^]]*\] ticks\. (.*?)The credit term is the credit",
        text,
    )
    net, gross, credit = (round(float(x.replace("−", "-")) * 1e4) for x in m.groups()[:3])
    assert gross + credit != net
    assert f"need not add (here they give {(gross + credit) / 1e4:.4f})" in m[4]
    assert "Each part is rounded down" in m[4]
    assert "the three intervals are separate bootstrap intervals" in m[4] and "not sums" in m[4]
    p = committed["outcome"]["report"]["decomposition"]
    assert p["qv_gross"]["value"] + p["credit_term"]["value"] == pytest.approx(p["qv_net"]["value"])


def test_a_printed_sum_that_adds_gives_no_second_figure(res):
    p = res["outcome"]["report"]["decomposition"]
    for k, v in (("qv_gross", -0.02), ("credit_term", 0.03), ("qv_net", 0.01)):
        p[k]["value"] = v
    text = flat(ht.readme(res, FILE, DATE).text())
    assert "need not add, and the three" in text and "here they give" not in text


def test_d32_has_its_outcome_line_after_the_signature(committed):
    text = (REPO / "DECISIONS.md").read_text()
    d32 = text[text.index("\n## D32. ") : text.index("\n## D33. ")]
    line = ht.decision(committed, FILE, DATE).text()
    assert d32.count(line) == 1 and d32.index("- Savi: signed on") < d32.index(line)


def signed(e: dict) -> float:
    return float(e["number"].rstrip(",")) * (-1 if e.get("scale") == -1.0 else 1)


def toward(v: float, decimals: int, up: bool) -> float:
    """math.floor or math.ceil, not the module's own rounding."""
    return (math.ceil if up else math.floor)(v * 10**decimals) / 10**decimals


def test_every_figure_is_rounded_against_the_claim(committed):
    """Down, toward minus infinity, except the back order's fill rate: up."""
    entries = ht.readme(committed, FILE, DATE).entries
    seen = 0
    for e in entries["measured"]:
        v = lookup(committed, e["path"])
        if not isinstance(v, float):
            continue
        up = e["path"].endswith("fill_rate.regular")
        assert signed(e) == pytest.approx(toward(v, 4, up), abs=1e-12), e
        seen += 1
    assert seen > 50
    assert len(entries["computed"]) == 2 * len(ht.DATES)
    for e in entries["computed"]:
        a, b = (lookup(committed, x["path"]) for x in e["compute"]["args"])
        up = e["compute"]["args"][0]["path"].endswith("fills_regular")
        assert signed(e) == pytest.approx(toward(a / b, 4, up), abs=1e-12), e


def test_other_estimators_errors_round_away_from_zero_and_outward(committed):
    table = ht.prediction(committed, FILE, DATE).text().split("fill rate |\n|---|---|---|\n")[1]
    rows = {r.split(" | ")[0].strip("| "): r for r in table.split("\n\n")[0].splitlines()}
    assert set(rows) == set(ht.ESTIMATORS)
    for name, row in rows.items():
        d = committed["outcome"]["report"]["estimators_net_h60"][name]["pnl_error"]
        shown = [float(x) for x in re.findall(r"-?\d+\.\d+", row.replace("−", "-"))][:3]
        v, (lo, hi) = d["value"], d["ci95"]
        own = name == "on_touch"  # the claim's own error: down throughout
        want = [toward(v, 4, v > 0 and not own), toward(lo, 4, False), toward(hi, 4, not own)]
        assert shown == pytest.approx(want, abs=1e-12), name


def first_paragraph(res: dict) -> str:
    return flat(ht.readme(res, FILE, DATE).text().split("\n\n")[1])


def make_held(res: dict) -> None:
    pool = pooled(res)
    for v in hs.VARIANTS:
        pool["variants"][v]["h60"]["qv"] = {"value": 0.03, "ci95": [0.012345, 0.05]}
        e = pool["variants"][v]["h60"]["estimators"]["on_touch"]
        e["pnl_error_minus_half_qv"]["ci95"] = [0.001, 0.03]
        pool["day_rule"][v] |= {"qv_by_day": [0.01] * 5, "days_above_zero": 5}


def test_held_has_the_predictions_sentence_and_the_gross_line(res):
    make_held(res)
    rescore(res)
    p = first_paragraph(res)
    assert p.startswith(
        "**Held.** On five held-out Nasdaq days, in each day's 50 most active large-tick stocks"
        " and net of Nasdaq's add rebate, queue position was worth 0.0300 ticks per placement"
        " (95% interval [0.0123, 0.0500], above 0 on each of the five days), and a fill-on-touch"
        " backtest overstated a resting order's P&L by"
    )
    assert "Gross, with no credit: **held**" in p and "third null" not in p
    prediction = flat(PREDICTION.read_text())
    for part in ("queue position was worth", "overstated a resting order's P&L by"):
        assert part in prediction


@pytest.mark.parametrize(
    "edit, words",
    [
        ("c1", "QV's pooled interval does not lie above 0."),
        ("c2", "QV is not above 0 on every day."),
        ("c3", "on_touch's P&L error less half of QV does not lie above 0."),
    ],
)
def test_not_held_names_the_condition_that_failed_and_only_that(res, edit, words):
    make_held(res)
    pool = pooled(res)
    v = pool["variants"]["listing"]["h60"]
    if edit == "c1":
        v["qv"]["ci95"][0] = -1e-9
    elif edit == "c2":
        pool["day_rule"]["listing"] |= {
            "qv_by_day": [0.01, 0.01, -1e-9, 0.01, 0.01],
            "days_above_zero": 4,
        }
    else:
        v["estimators"]["on_touch"]["pnl_error_minus_half_qv"]["ci95"][0] = 0.0
    rescore(res)
    p = first_paragraph(res)
    assert p.startswith("**Not held:** on five held-out Nasdaq days, net of Nasdaq's add rebate,")
    assert words in p
    assert "one of the four conditions failed" in p
    assert "it closes the question on this data" in p
    assert sum(flat(w)[1:] in p for w in ht.FAILED.values()) == 1
    assert ("above 0 on four of the five days" in p) == (edit == "c2")
    # a figure a hair below 0 never prints as 0 or above
    if edit == "c1":
        assert "[−0.0001, " in p
    if edit == "c2":
        assert "| 2019-08-30 | −0.0001 |" in ht.readme(res, FILE, DATE).text()


def test_wherever_the_top_credit_is_named_the_same_sentence_says_what_it_is(res):
    """A reported line, the same words for the credit, and the claim on the base credit."""
    readme = (REPO / "README.md").read_text().split("### Fill-on-touch on five held-out")[1]
    readme = readme.split("\n### ")[0]
    for text, credit in (
        (readme, TOP_CREDIT),
        (ht.readme(res, FILE, DATE).text(), TOP_CREDIT),
        (ht.prediction(res, FILE, DATE).text(), "must earn by volume"),  # as pushed
    ):
        text = flat(text)
        hits = [s for s in re.split(r"(?<=[.|])\s", text) if "$0.00305" in s]
        assert len(hits) == 2
        for s in hits:
            for words in ("a reported line", credit, "claim used the base credit"):
                assert words in s, s
    assert "$0.00305" not in first_paragraph(res)
    pooled(res)["variants"]["flat305"]["h60"]["qv"]["ci95"][0] = -0.01
    rescore(res)
    assert "line held" not in flat(ht.readme(res, FILE, DATE).text())


def test_the_gross_finding_is_printed_only_when_the_record_shows_it(res):
    words = "Gross QV is below 0 on all five days, and its whole interval is below 0"
    assert words in flat(ht.readme(res, FILE, DATE).text())
    gross = res["outcome"]["claims"]["gross"]
    hi, gross["qv"]["ci95"][1] = gross["qv"]["ci95"][1], 0.0
    assert words not in flat(ht.readme(res, FILE, DATE).text())
    gross["qv"]["ci95"][1] = hi
    gross["qv_by_day"][1] = 0.0
    assert words not in flat(ht.readme(res, FILE, DATE).text())


def test_a_negative_day_is_named_without_a_reason(res):
    words = "QV net is below 0 on 2019-03-27. This study does not explain it."
    assert words in flat(ht.readme(res, FILE, DATE).text())
    make_held(res)
    rescore(res)
    assert "does not explain it" not in flat(ht.readme(res, FILE, DATE).text())


def test_a_day_short_of_stocks_is_undefined(res):
    make_held(res)
    pooled(res)["stocks_by_day"][3] = 49
    rescore(res)
    p = first_paragraph(res)
    assert p.startswith("**Undefined, which is not held:**")
    assert "Not every day gave fifty large-tick stocks." in p


def test_a_held_line_whose_lower_end_would_print_as_zero_is_refused(res):
    make_held(res)
    pooled(res)["variants"]["listing"]["h60"]["qv"]["ci95"][0] = 0.00001
    rescore(res)
    with pytest.raises(SystemExit, match="prints as 0"):
        ht.readme(res, FILE, DATE)


def test_an_outcome_that_is_not_scored_is_refused(res):
    res["outcome"] = {"status": "undefined"}
    with pytest.raises(SystemExit, match="not scored"):
        ht.readme(res, FILE, DATE)


def test_the_section_says_what_it_must(committed):
    text = flat(ht.readme(committed, FILE, DATE).text())
    for words in (
        "The stock group and the net measure were chosen after two seen days.",
        "net of Nasdaq's add rebate",
        "not a random sample of days",
        "not the NBBO",
        "no volume tier and no other fee",
        "no size and no market impact",
        "the front order's and on_touch's fill rates are rounded down too, and the back order's"
        " is rounded up",
        "not found changed in ten more. Two more from the search were not read: one exhibit is"
        " not served, and one filing is about on-close cutoff times.",
        "They can be scored once.",
    ):
        assert words in text, words
    assert "seven years" not in text
    for v, label in ht.LINES:  # each credit has its own verdict
        verdict = committed["outcome"]["claims"][v]["verdict"]
        assert flat(f"| {label} | **{verdict}** |") in text


def test_nothing_per_stock_is_in_the_record(committed):
    def walk(x, path=""):
        if isinstance(x, dict):
            assert len(x) <= 60, path
            for k, v in x.items():
                walk(v, f"{path}.{k}")
        elif isinstance(x, list):
            assert len(x) <= 20, path
            for i, v in enumerate(x):
                walk(v, f"{path}.{i}")

    walk(committed)
