"""The README's book head-to-head row and section carry the scored record's frozen strings
verbatim, the plain fact beside them, and table verdicts that agree with the record."""

from __future__ import annotations

import importlib.util
import json
import re
from decimal import ROUND_FLOOR, Decimal
from pathlib import Path

from exchange_tools.rounding import fmt

REPO = Path(__file__).resolve().parents[2]
RECORD = REPO / "bench" / "results" / "book-h2h-bx-20261230.json"
HEADING = "### The matching core against Liquibook on the BX day (2026-12-30)"
ROW = "| **The matching core against Liquibook**"
TABLE = {  # README table label -> claim in the record
    "BX day, blended (primary)": "1_bx_blended",
    "BX day, add": "4a_bx_add",
    "BX day, match": "4c_bx_match",
    "BX day, cancel": "4b_bx_cancel",
    "Deep-book stress case (synthetic flow, about 20,000 orders a side), blended": "2_flow_blended",
    "Phases, cancel": "3a_phase_cancel",
    "Phases, add": "3b_phase_add",
    "Phases, match": "3c_phase_match",
}
MISSED = "the add and match claims missed"
RECORDED = "recorded, no claim or band"
CLASS_ROWS = {"add": "4a_bx_add", "match": "4c_bx_match", "cancel": "4b_bx_cancel"}


def flat(text: str) -> str:
    return re.sub(r"\s+", " ", text)


def scored() -> dict:
    d = json.loads(RECORD.read_text())
    assert d["scored"] == d["attempts"][0] and not d["scored"]["void"]
    return d["scored"]


def readme() -> list[str]:
    return (REPO / "README.md").read_text().splitlines()


def headline_row() -> str:
    rows = [line for line in readme() if line.startswith(ROW)]
    assert len(rows) == 1
    return flat(rows[0])


def section() -> tuple[str, list[str]]:
    lines = readme()
    i = lines.index(HEADING)
    j = next(k for k in range(i + 1, len(lines)) if lines[k].startswith("#"))
    body = lines[i + 1 : j]
    paras = [flat(" ".join(b.split("\n"))) for b in "\n".join(body).split("\n\n") if b.strip()]
    table = [line for line in body if line.startswith("| ") and not line.startswith("| Claim")]
    return paras[0], table


def must_say(text: str) -> list[str]:
    s = scored()
    blended = s["figures"]["bx"]["blended"]
    return [
        s["primary_wording"],
        *s["class_wording"].values(),
        "Liquibook was the faster book",
        fmt(blended["liquibook"] / 1e6, 2, "low"),
        fmt(blended["ours"] / 1e6, 2, "high"),
    ]


def test_the_record_has_the_wording_this_test_expects():
    s = scored()
    assert s["primary_held"] and s["primary_wording"].startswith("about as fast as Liquibook")
    assert sorted(s["class_wording"]) == ["add", "match"]


def test_the_row_carries_the_frozen_strings_and_the_plain_fact():
    row = headline_row()
    for want in must_say(row):
        assert want in row, want
    assert MISSED in row.lower()


def test_the_section_paragraph_carries_the_frozen_strings_and_the_plain_fact():
    para, _ = section()
    for want in must_say(para):
        assert want in para, want
    assert MISSED in para.lower()


def test_each_table_verdict_agrees_with_the_record():
    claims = scored()["claims"]
    _, table = section()
    seen = set()
    for line in table:
        if set(line) <= set("|-"):
            continue
        cells = [c.strip() for c in line.strip("|").split("|")]
        label, verdict = cells[0], cells[-1]
        if verdict == RECORDED:  # a class with no claim, checked below
            continue
        key = TABLE[label]
        seen.add(key)
        held = verdict.startswith("held")
        assert held == claims[key]["held"], (label, verdict)
        assert held or verdict.startswith("**missed**"), (label, verdict)
    assert seen == set(claims)


def floor2(v: float) -> str:
    return f"{Decimal(repr(v)).quantize(Decimal('0.01'), rounding=ROUND_FLOOR):.2f}"


def test_every_class_in_the_record_has_a_row_in_the_table():
    """A class the record carries cannot drop out of the table: the claimed classes have their
    claim rows, the others are marked recorded, with the record's figures rounded down."""
    spec = importlib.util.spec_from_file_location(
        "book_h2h_score", REPO / "scripts" / "book_h2h_score.py"
    )
    sc = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sc)
    rates = scored()["figures"]["bx"]["class_rate"]
    assert set(rates) == set(sc.CLASSES)
    _, table = section()
    rows = {
        cells[0]: cells
        for cells in ([c.strip() for c in line.strip("|").split("|")] for line in table)
        if not set("".join(cells)) <= set("-")
    }
    for c in sc.CLASSES:
        r = rows[f"BX day, {c}"]
        if c in CLASS_ROWS:
            assert TABLE[r[0]] == CLASS_ROWS[c]
            continue
        g = rates[c]["groups"]
        assert r[1:] == [
            floor2(rates[c]["ratio"]),
            f"{floor2(g['ours_first'])} / {floor2(g['liquibook_first'])}",
            "none",
            RECORDED,
        ], c
    assert {k for k, r in rows.items() if r[-1] == RECORDED} == {
        f"BX day, {c}" for c in set(sc.CLASSES) - set(CLASS_ROWS)
    }
    para = " ".join(flat(line) for line in readme()[readme().index(HEADING) :])
    want = (
        "- **Replace and reject, recorded with no claim or band:** Liquibook was faster on both, "
        f"ours/Liquibook {floor2(rates['replace']['ratio'])} on replace and "
        f"{floor2(rates['reject']['ratio'])} on reject."
    )
    assert want in para
