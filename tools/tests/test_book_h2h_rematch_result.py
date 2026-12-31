"""The rematch's outcome as committed: the scorer's record, the run facts, the prediction's
result addendum and the README row, section and intro sentence agree with each other, the
frozen strings appear verbatim, and the one miss leads wherever the result is stated."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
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


def test_the_section_leads_with_the_miss():
    head, match = frozen_strings()
    para = flat(next(line for line in section() if line.strip()))
    assert para.startswith("**One reading missed: Nasdaq match on the AMD EPYC 9V45.**")
    assert f'"{match}"' in para and f'{SCOPE}: "{head}"' in para


def test_the_intro_keeps_the_dated_sentence_and_adds_the_rematch_after_it():
    text = flat(readme())
    old = "Liquibook was the faster book on the real day (its row below)."
    i = text.index(old)
    after = text[i + len(old) :]
    assert after.startswith(" In the pre-registered rematch after that change (2026-12-31),")
    sentence = after[: after.index("its row below).") + len("its row below).")]
    assert "the pre-registered reading missed" in sentence and "AMD EPYC 9V45" in sentence
