"""The rematch's outcome as committed: the scorer's record, the run facts, the prediction's
result addendum and the README row, section and intro sentence agree with each other, the
frozen strings appear verbatim, and the one miss leads wherever the result is stated."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from decimal import ROUND_FLOOR, Decimal
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
RECORD = REPO / "bench" / "results" / "book-h2h-rematch-20261231.json"
FACTS = REPO / "bench" / "results" / "book-h2h-rematch-run-20261231.json"
PREDICTION = REPO / "bench" / "predictions" / "2026-12-31-book-h2h-rematch.md"
HEADING = (
    "### The matching core against Liquibook, the rematch after the id-map change (2026-12-31)"
)
ROW = "| **The matching core against Liquibook, the rematch after the id-map change**"
ID_MAP = "(#the-id-maps-starting-size-a-default-for-shallow-books-2026-12-30)"
SCOPE = "for the BX day on these two CPU models, in process, one thread"
RUNS = {"bx": ["52993862475", "52997260247"], "nq": ["52999449319", "53001622668"]}
CLAIM_ROWS = {
    "BX day, all operations": "1_bx_blended",
    "BX day, add": "2a_bx_add",
    "BX day, match": "2b_bx_match",
    "BX day, cancel": "2c_bx_cancel",
    "Kept: Deep-book stress case (synthetic flow), blended": "2_flow_blended",
    "Kept: Phases, cancel": "3a_phase_cancel",
    "Kept: Phases, add": "3b_phase_add",
    "Kept: Phases, match": "3c_phase_match",
}
NQ_ROWS = {"All operations": "blended", "Add": "add", "Match": "match", "Cancel": "cancel"}
RECORDED = "recorded, no claim or band"
POOLED = (
    "All operations is the whole stream's pooled throughput over wall-clock time, not every "
    "operation type: Liquibook is faster on rejects"
)
RULING = (
    "the coordinator ruled after the pin and before any reading that both Nasdaq jobs are "
    "dispatched and scored once"
)
TIMING = (
    "Nasdaq job 1 was dispatched at 16:27:02Z on 2026-12-31 and the ruling was recorded at "
    "16:27:25Z, before that job had finished, in the coordinator's notes and the dispatch ledger, "
    "which are not in the repo: the ruling came before any reading, not before job 1."
)


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


rs = _load("book_h2h_rematch_score", REPO / "scripts" / "book_h2h_rematch_score.py")


def flat(text: str) -> str:
    return re.sub(r"\s+", " ", text)


def record() -> dict:
    return json.loads(RECORD.read_text())


def readme() -> str:
    return (REPO / "README.md").read_text()


def row() -> str:
    rows = [line for line in readme().splitlines() if line.startswith(ROW)]
    assert len(rows) == 1
    return rows[0]


def section() -> list[str]:
    lines = readme().splitlines()
    i = lines.index(HEADING)
    j = next(k for k in range(i + 1, len(lines)) if lines[k].startswith("#"))
    return lines[i + 1 : j]


def tables() -> list[list[list[str]]]:
    """The section's tables, each a list of body rows (header and rule left out) as cells."""
    out: list[list[list[str]]] = []
    prev = False
    for line in section():
        is_row = line.startswith("|")
        if is_row and not prev:
            out.append([])
        if is_row and not set(line) <= set("|- "):
            out[-1].append([c.strip() for c in line.strip("|").split("|")])
        prev = is_row
    return [t[1:] for t in out]  # drop each header


def floor2(v: float) -> str:
    return f"{Decimal(repr(v)).quantize(Decimal('0.01'), rounding=ROUND_FLOOR):.2f}"


def cell(rate: dict) -> str:
    """A pooled cell as the tables print it: ratio (ours first / Liquibook first), rounded down."""
    g = rate["groups"]
    return f"{floor2(rate['ratio'])} ({floor2(g['ours_first'])} / {floor2(g['liquibook_first'])})"


def addendum() -> str:
    text = PREDICTION.read_text()
    assert "## Results\n\nNot run yet.\n" in text  # the frozen text stays a byte prefix
    parts = text.split("\n## Result addendum ")
    assert len(parts) == 2
    return flat(parts[1])


def frozen_strings() -> tuple[str, str]:
    d = record()
    head = d["bx"]["combined"]["headline"]
    match = d["nq"]["attempts"][0]["readings"]["classes"]["match"]["text"]
    return head, match


def test_the_record_is_the_one_this_test_reads():
    d = record()
    assert d["frozen"] == json.loads(json.dumps(rs.frozen()))
    att = d["bx"]["attempts"] + d["nq"]["attempts"]
    assert [a["status"] for a in att] == ["scored"] * 4 and not any(a["void"] for a in att)
    comb = d["bx"]["combined"]
    assert comb["met"] and all(comb["claims"].values()) and all(comb["targets"].values())
    missed = [
        (a["cpu_model"], c) for a in d["nq"]["attempts"] for c, y in a["targets"].items() if not y
    ]
    assert missed == [("AMD EPYC 9V45 96-Core Processor", "match")]


def test_every_dispatch_is_listed_with_its_run_id():
    d, f = record(), json.loads(FACTS.read_text())
    for k, ids in RUNS.items():
        assert [x["offload_run"] for x in f[k]] == ids
        assert [re.search(r"offload-(\d+)-", a["dir"]).group(1) for a in d[k]["attempts"]] == ids
        for x in f[k]:
            assert x["rc"] == 0 and x["window_ns_zero_or_missing"] == 0
            assert all(
                v == {"liquibook": 0, "ours": 0}
                for v in (s["nivcsw_hit_passes"] for s in x["streams"].values())
            )
    text, sec = addendum(), flat(" ".join(section()))
    for ids in RUNS.values():
        for i in ids:
            assert f"`{i}`" in text and i in sec


def test_the_addendum_leads_with_the_miss_and_states_the_rules():
    head, match = frozen_strings()
    text = addendum()
    first = text.split(" - ")[1]
    assert first.startswith("**The one miss: the Nasdaq match reading on the AMD EPYC 9V45.**")
    assert f'"{match}"' in first and "reads **no**" in first
    assert f'"{head}"' in text
    assert "set by the coordinator after the pin and before any reading" in text
    assert "**The add expectation was wrong:**" in text
    assert "not a scored comparison" in text
    assert "**the Xeon 6975P-C and the EPYC 9V45 are new to this head-to-head**" in text


def test_the_row_leads_with_the_miss_and_scopes_the_headline():
    head, match = frozen_strings()
    r = row()
    result = r.split(" | ", 1)[1]
    assert result.startswith("**The Nasdaq match reading missed** on the AMD EPYC 9V45")
    assert f'"{match}"' in result
    assert f'{SCOPE}: "{head}"' in result  # the headline never stands alone
    assert ID_MAP in result  # the change's costs stay in its own row


def test_the_section_tables_agree_with_the_record():
    d = record()
    jobs = d["bx"]["attempts"]
    nq = d["nq"]["attempts"]
    seen_bx, seen_nq = set(), set()
    for line in section():
        if not line.startswith("| ") or set(line) <= set("|- "):
            continue
        cells = [c.strip() for c in line.strip("|").split("|")]
        label, verdict = cells[0], cells[-1]
        if label in CLAIM_ROWS:
            k = CLAIM_ROWS[label]
            held = [
                j["claims"][k]["held"] if k in j["claims"] else j["kept"][k]["held"] for j in jobs
            ]
            assert (verdict == "held on both") == all(held), label
            seen_bx.add(k)
        elif label in NQ_ROWS:
            c = NQ_ROWS[label]
            yes = [a["targets"][c] for a in nq]
            assert (verdict == "yes on both") == all(yes), label
            if not all(yes):
                assert verdict.startswith("**missed** on the EPYC 9V45"), label
            seen_nq.add(c)
    assert seen_bx == set(CLAIM_ROWS.values()) and seen_nq == set(NQ_ROWS.values())


def test_every_class_in_the_record_has_a_row_in_both_tables():
    """A class the record carries cannot drop out of the README again: each has a row in the
    BX table and the Nasdaq table, the classes with no claim or reading marked recorded, and
    every row's figures are the record's, rounded down."""
    d = record()
    bx, nq = d["bx"]["attempts"], d["nq"]["attempts"]
    classes = set(rs.sc.CLASSES)
    assert all(set(a["figures"]["bx"]["class_rate"]) == classes for a in bx)
    assert all(set(a["figures"]["nq"]["class_rate"]) == classes for a in nq)
    t_bx, t_nq = tables()
    rows_bx = {r[0]: r for r in t_bx}
    rows_nq = {r[0]: r for r in t_nq}
    claimed_bx = {"add", "match", "cancel"}
    for c in sorted(classes):
        r = rows_bx[f"BX day, {c}"]
        assert r[1:3] == [cell(a["figures"]["bx"]["class_rate"][c]) for a in bx], c
        if c not in claimed_bx:
            assert r[3:] == ["none", RECORDED], c
        r = rows_nq[c.capitalize()]
        assert r[1:3] == [cell(a["figures"]["nq"]["class_rate"][c]) for a in nq], c
        if c not in d["frozen"]["targets"]:
            assert r[3:] == ["none", RECORDED], c
    assert {r[0] for r in t_bx if r[-1] == RECORDED} == {
        f"BX day, {c}" for c in classes - claimed_bx
    }
    assert {r[0] for r in t_nq if r[-1] == RECORDED} == {
        c.capitalize() for c in classes - set(d["frozen"]["targets"])
    }


def test_the_reject_class_is_stated_wherever_the_tables_are():
    d = record()
    jobs = [
        d[k]["attempts"][i]["figures"][k]["class_rate"]["reject"]
        for k in ("bx", "nq")
        for i in (0, 1)
    ]
    assert all(j["ratio"] < 1 for j in jobs)
    r = [floor2(j["ratio"]) for j in jobs]
    sec = flat(" ".join(section()))
    assert "**Liquibook is faster on reject on every scored job**" in sec
    assert f"ours/Liquibook {r[0]} and {r[1]} on the BX day" in sec
    assert f"{r[2]} and {r[3]} on the Nasdaq stocks" in sec
    lo, hi = sorted(r[:2])
    assert f"Liquibook is faster on rejects ({lo} to {hi} on the BX day; no claim)." in row()
    # the reject counts: from the run facts, the same in every dispatch of a stage, the
    # classes summing to the stream's operations; the BX count also follows from the
    # original prediction's table
    facts = json.loads(FACTS.read_text())
    n = {}
    for k in ("bx", "nq"):
        cc = [f["streams"][k]["class_counts"] for f in facts[k]]
        ops = [f["streams"][k]["ops_per_pass"] for f in facts[k]]
        assert cc[0] == cc[1] and ops[0] == ops[1] == [sum(cc[0].values())], k
        assert set(cc[0]) == set(rs.sc.CLASSES), k
        n[k] = (f"{cc[0]['reject']:,}", f"{ops[0][0]:,}")
    orig = (REPO / "bench" / "predictions" / "2026-12-30-book-h2h.md").read_text()
    total = int(re.search(r"\| ops per pass \| ([\d,]+) \|", orig).group(1).replace(",", ""))
    four = re.search(
        r"\| add / match / cancel / replace \| ([\d,]+) / ([\d,]+) / ([\d,]+) / ([\d,]+) \|", orig
    )
    assert (f"{total - sum(int(x.replace(',', '')) for x in four.groups()):,}", f"{total:,}") == n[
        "bx"
    ]
    assert (
        f"on the BX day (Xeon 6975P-C, EPYC 9V74), where {n['bx'][0]} of the {n['bx'][1]} timed "
        f"operations are rejects, and {r[2]} and {r[3]} on the Nasdaq stocks (EPYC 9V45, Xeon "
        f"6975P-C), where {n['nq'][0]} of the {n['nq'][1]} are."
    ) in sec
    last = PREDICTION.read_text().split("\n## Addendum ")[-1]
    assert re.match(
        r"\d{4}-\d\d-\d\d \d\d:\d\d UTC: replace and reject, recorded with no claim; "
        r"the timing of the Nasdaq ruling\n",
        last,
    )
    text = flat(last)
    assert f"**Liquibook is faster on reject on every scored job:** ours/Liquibook {r[0]} " in text
    assert (
        f"Rejects are {n['bx'][0]} of the {n['bx'][1]} timed operations per pass on the BX day "
        f"and {n['nq'][0]} of the {n['nq'][1]} on the Nasdaq stocks"
    ) in text


def test_the_section_leads_with_the_miss():
    head, match = frozen_strings()
    para = flat(next(line for line in section() if line.strip()))
    assert para.startswith("**One reading missed: Nasdaq match on the AMD EPYC 9V45.**")
    assert f'"{match}"' in para and f'{SCOPE}: "{head}"' in para


def test_the_intro_keeps_the_dated_sentence_and_adds_the_rematch_after_it():
    text = flat(readme())
    old = (
        "Liquibook was the faster book on the real day (its row below); there and in the rematch, "
        "the BX day is the 24 stocks with the most add orders, not the whole day."
    )
    i = text.index(old)
    after = text[i + len(old) :]
    assert after.startswith(" In the pre-registered rematch after that change (2026-12-31),")
    sentence = after[: after.index("its row below).") + len("its row below).")]
    assert "the pre-registered reading missed" in sentence and "AMD EPYC 9V45" in sentence
    assert "was faster than Liquibook in pooled throughput on the BX day" in sentence


def bullet(start: str) -> str:
    hits = [flat(line) for line in section() if line.startswith(f"- **{start}")]
    assert len(hits) == 1, start
    return hits[0]


def test_the_frozen_headline_never_stands_without_the_pooled_sentence():
    """ "faster than Liquibook on all operations" is pooled throughput, not every operation
    type: wherever the README prints the frozen headline, the plain sentence follows it."""
    head, _ = frozen_strings()
    d = record()
    lo, hi = sorted(
        floor2(a["figures"]["bx"]["class_rate"]["reject"]["ratio"]) for a in d["bx"]["attempts"]
    )
    text = flat(readme())
    at = [m.end() for m in re.finditer(re.escape(f'"{head}"'), text)]
    assert len(at) == 2  # the row and the section's lead paragraph
    for i in at:
        assert text[i:].startswith(f" {POOLED} ({lo} to {hi} on the BX day; no claim)."), i
    last = flat(PREDICTION.read_text().split("\n## Addendum ")[-1])
    assert (
        f'"faster than Liquibook on all operations", stays as frozen. {POOLED} ({lo} to {hi}'
        in last
    )


def test_the_section_says_which_classes_carry_a_claim_and_names_replace():
    d = record()
    a = d["bx"]["attempts"][0]["figures"]["bx"]
    q = d["nq"]["attempts"][1]["figures"]["nq"]
    assert bullet("Which classes carry a claim:") == (
        "- **Which classes carry a claim:** on the BX day (the 24 stocks with the most add orders) "
        "all operations, add, match and cancel "
        "carry a claim with a band, and on the Nasdaq stocks the same four carry a reading; "
        "replace and reject carry neither and are only recorded."
    )
    gap = bullet("The all-operations ratio is not a mean of the class ratios:")
    assert (
        f"({floor2(a['blended']['ratio'])} on BX, the highest class replace at "
        f"{floor2(a['class_rate']['replace']['ratio'])}; {floor2(q['blended']['ratio'])} on "
        f"Nasdaq, the highest cancel at {floor2(q['class_rate']['cancel']['ratio'])})."
    ) in gap
    rej = sorted(
        (x["figures"][k]["class_rate"]["reject"]["ratio"], x["figures"][k]["blended"]["ratio"])
        for k in ("bx", "nq")
        for x in d[k]["attempts"]
    )
    assert all(r < min(b, 1) for r, b in rej)
    assert (
        "Reject is below the all-operations ratio and below 1 on every scored job, each CPU "
        f"model scored alone ({floor2(rej[0][0])} to {floor2(rej[-1][0])})."
    ) in gap
    assert (
        "The definitions differ: all operations is operations over wall-clock time in wall "
        "passes with no per-operation stamps; a class is its count over summed per-operation "
        "time in separate passes, two stamps around each operation, less the stamps' measured "
        "cost."
    ) in gap
    assert "Why the gap runs this way is not tested." in gap


def test_the_section_keeps_its_caveats():
    disp = bullet("The four dispatches,")
    assert RULING in disp and TIMING in disp
    assert "not a scored comparison" in bullet("The EPYC 9V74 ran in both runs:")
    last = flat(PREDICTION.read_text().split("\n## Addendum ")[-1])
    assert (
        "Nasdaq job 1 (`52999449319`) was dispatched at 2026-12-31 16:27:02Z (the run's creation "
        "time on GitHub), and the ruling was recorded at 16:27:25Z, before that job had finished."
    ) in last
    assert 'So "before any reading" is exact; "before job 1" would not be.' in last
