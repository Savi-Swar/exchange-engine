"""README numbers: generated from committed JSON or declared; the check must fail otherwise."""

from __future__ import annotations

import json
import re
import shutil
from pathlib import Path

from exchange_tools import readme_check
from exchange_tools.readme_check import matches, run

REPO = Path(__file__).resolve().parents[2]
SITE = REPO / "tools" / "exchange_tools" / "site.py"


def copy_repo_docs(tmp: Path) -> tuple[Path, Path, Path]:
    """README, manifest and results in a scratch tree so tests can break them."""
    shutil.copy(REPO / "README.md", tmp / "README.md")
    shutil.copy(REPO / "readme-numbers.json", tmp / "readme-numbers.json")
    shutil.copytree(REPO / "bench" / "results", tmp / "bench" / "results")
    return tmp / "README.md", tmp / "readme-numbers.json", tmp / "bench" / "results"


def test_repo_readme_passes():
    errs = run(REPO / "README.md", REPO / "bench" / "results", REPO / "readme-numbers.json", SITE)
    assert errs == [], "\n".join(errs)


def test_hand_typed_number_fails(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    readme.write_text(
        readme.read_text().replace("## Limits", "Quick runs reached 18M msgs/s.\n\n## Limits")
    )
    errs = run(readme, results, manifest, SITE)
    assert any("undeclared number '18'" in e for e in errs), errs


def test_stale_generated_block_fails(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    text = readme.read_text()
    assert "| orders accepted twice | 0 |" in text
    readme.write_text(
        text.replace("| orders accepted twice | 0 |", "| orders accepted twice | 1 |", 1)
    )
    errs = run(readme, results, manifest, SITE)
    assert any("block chaos" in e for e in errs), errs


def test_measured_entry_must_match_its_json(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    readme.write_text(readme.read_text().replace("ticks every 41 ns", "ticks every 42 ns"))
    m = json.loads(manifest.read_text())
    m["measured"][0]["context"] = "ticks every 42 ns (24 MHz)"
    m["measured"][0]["number"] = "42"
    for e in m["literal"]:
        e["context"] = e["context"].replace("ticks every 41 ns", "ticks every 42 ns")
    manifest.write_text(json.dumps(m))
    errs = run(readme, results, manifest, SITE)
    assert any("measured '42'" in e and "= 41" in e for e in errs), errs


def test_count_below_entry_counts_the_list_and_must_match(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    old = "maximum 152.8 ms, 26 of 50 under 100 ms"
    new = "maximum 152.8 ms, 27 of 50 under 100 ms"
    assert old in readme.read_text().replace("\n", " ")
    readme.write_text(readme.read_text().replace("152.8 ms, 26\nof 50", "152.8 ms, 27\nof 50"))
    m = json.loads(manifest.read_text())
    for kind in ("measured", "literal"):
        for e in m[kind]:
            if e["context"] == old:
                e["context"] = new
                if e["number"] == "26":
                    e["number"] = "27"
    manifest.write_text(json.dumps(m))
    errs = run(readme, results, manifest, SITE)
    assert any("measured '27'" in e and "= 26" in e for e in errs), errs


def test_stale_manifest_entry_fails(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    m = json.loads(manifest.read_text())
    m["literal"].append({"context": "a sentence that is gone", "number": "7", "reason": "x"})
    manifest.write_text(json.dumps(m))
    errs = run(readme, results, manifest, SITE)
    assert any("stale" in e for e in errs), errs


def test_literal_needs_a_reason(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    m = json.loads(manifest.read_text())
    m["literal"][0]["reason"] = ""
    manifest.write_text(json.dumps(m))
    assert any("needs a reason" in e for e in run(readme, results, manifest, SITE))


def test_site_page_text_numbers_are_declared(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    site = tmp_path / "site.py"
    site.write_text(SITE.read_text() + '\nX = "<p>p99 under 400 µs</p>"\n')
    errs = run(readme, results, manifest, site)
    assert any("'400' in a site.py" in e for e in errs), errs


def test_matches_uses_the_printed_precision():
    assert matches("89.05", 89.05)
    assert matches("90,070", 90070)
    assert matches("0.46", 0.004563, scale=100)
    assert not matches("84.3", 89.05)


def quiet_chaos_run(between: int) -> dict:
    fos = []
    for k in range(4):
        t = 1 + k * (1 + between)
        fos.append(
            {
                "kill": k,
                "term_before": t,
                "term_after": t + 1,
                "failover_ms": [40.0, 80.0, 150.0, None][k],
                "rejoin_ms": [300.0, 320.0, 900.0, 1000.0][k],
            }
        )
    return {
        "_file": "chaos-x.json",
        "replicas": 3,
        "kills": 4,
        "tick_ms": 5,
        "fsync": False,
        "election_timeout_ms": [50, 100],
        "load_avg_1m_before": 1.0,
        "load_avg_1m_after": 1.5,
        "failover_definition": "kill to first success of a call started after the kill",
        "next_kill_waits_for_rejoin": True,
        "rejoin_ms": {
            "n": 4,
            "median": 610.0,
            "p90": 900.0,
            "max": 1000.0,
            "first": 300.0,
            "last": 1000.0,
        },
        "extra_elections": {"between_kills": between * 3, "within_failovers": 0},
        "failovers": fos,
        "check": {
            "inputs_identical_across_replicas": True,
            "events_identical_across_replicas": True,
            "acknowledged": 1234,
            "lost_acknowledged": 0,
            "duplicate_accepts": 0,
            "retried_duplicate_rejects": 0,
            "logs_replay_identically": True,
        },
    }


def test_quiet_chaos_block_reports_the_target_and_rejoin():
    block = readme_check.chaos_block(quiet_chaos_run(0))
    assert "| failovers under 100 ms | 2 of 3 |" in block
    assert "| kills with no failover within 10 s | 1 |" in block
    assert "| 610.0 / 900.0 / 1000.0 ms (300.0, 1000.0) |" in block
    assert "exactly one election per kill, none between kills" in block
    assert "Provisional" not in block


def test_quiet_chaos_block_counts_extra_elections_plainly():
    block = readme_check.chaos_block(quiet_chaos_run(1))
    assert "3 elections between kills and 0 extra elections inside 0 failovers" in block
    assert "pre-vote prevents" not in block


def test_quiet_chaos_block_counts_kills_with_extra_elections_and_the_tail():
    d = quiet_chaos_run(0)
    # Kill 1 needed two extra elections (term +3), kill 2 one (term +2).
    d["failovers"][1]["term_after"] += 2
    d["failovers"][2]["term_after"] += 1
    d["failovers"][3]["term_before"] += 3
    d["failovers"][3]["term_after"] += 3
    d["failovers"][1]["failover_ms"] = 210.0
    d["extra_elections"] = {"between_kills": 0, "within_failovers": 3}
    block = readme_check.chaos_block(d)
    assert "| extra elections inside a failover (kills affected) | 3 (2) |" in block
    assert "| failovers over 150 ms / over 200 ms | 1 / 1 |" in block
    assert "0 elections between kills and 3 extra elections inside 2 failovers" in block
    assert "split votes" not in block


def test_update_fills_auction_and_scale_from_the_newest_run(tmp_path):
    import json

    from test_auction_bench import result as auction_result
    from test_scale import result as scale_result

    old, new = auction_result(), auction_result()
    new["core"][0]["aggregate_per_s"] = old["core"][0]["aggregate_per_s"] + 1
    (tmp_path / "auction-20261201T000000Z.json").write_text(json.dumps(old))
    (tmp_path / "auction-20261202T000000Z.json").write_text(json.dumps(new))
    (tmp_path / "scale-20261202T000000Z.json").write_text(json.dumps(scale_result()))
    text = (
        "a\n<!-- auction:start -->\n<!-- auction:end -->\n"
        "<!-- scale:start -->\nx\n<!-- scale:end -->\n"
    )
    out = readme_check.update(text, tmp_path)
    exp = readme_check.expected_blocks(tmp_path)
    assert exp["auction"][-1] in out and exp["auction"][0] not in out
    assert exp["scale"][0] in out
    assert readme_check.check_blocks(out, tmp_path) == []


def test_paragraph_mixing_cpu_models_needs_a_label(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    label = "measured on the Mac, not on this runner"
    readme.write_text(readme.read_text().replace(f" ({label})", ""))
    errs = run(readme, results, manifest, SITE)
    assert any("different CPU models without a label" in e for e in errs), errs
    assert any("cross_machine label not needed" in e for e in errs), errs


def test_cross_machine_label_needs_a_reason(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    m = json.loads(manifest.read_text())
    m["cross_machine"][0]["reason"] = ""
    manifest.write_text(json.dumps(m))
    assert any("needs a reason" in e for e in run(readme, results, manifest, SITE))


def test_number_from_a_sender_saturated_cell_needs_the_label(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    text = readme.read_text()
    label = "The base's seconds-long figures come from sender-saturated cells:"
    readme.write_text(text.replace(label, "The base's seconds-long figures:"))
    errs = run(readme, results, manifest, SITE)
    assert any("sender-saturated cell without the word" in e for e in errs), errs


def test_cpu_model_and_saturation_helpers():
    from exchange_tools.readme_check import cpu_model, saturated_cell

    assert cpu_model({"machine": {"cpu": "AMD EPYC 7763", "cores": 4}}) == "AMD EPYC 7763"
    assert cpu_model({"state": {"cpu_model": " Intel X "}}) == "Intel X"
    assert cpu_model({"chaos": {"kills": 3}}) is None
    d = {
        "runs": [
            {"variant": "b", "subscribers": 1, "offered_rate": 100, "orders": 2000, "drive_s": 20},
            {"variant": "b", "subscribers": 1, "offered_rate": 100, "orders": 2000, "drive_s": 30},
        ],
        "summary": [{"variant": "b", "subscribers": 1, "offered_rate": 100}],
    }
    assert not saturated_cell(d, "runs.0.latency_us.p99")
    assert saturated_cell(d, "runs.1.latency_us.p99")
    assert saturated_cell(d, "summary.0.p99_us.0")  # any repeat behind marks the row
    assert not saturated_cell(d, "offered_rates.0")


def test_a_cross_machine_label_covers_only_its_models(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    m = json.loads(manifest.read_text())
    e = next(x for x in m["cross_machine"] if x["label"].startswith("measured on the Mac"))
    e["models"] = ["Apple M4", "AMD EPYC 7763 64-Core Processor"]  # not the runner it compares
    manifest.write_text(json.dumps(m))
    errs = run(readme, results, manifest, SITE)
    assert any("do not cover them" in e for e in errs), errs


def test_a_cross_machine_label_needs_its_models(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    m = json.loads(manifest.read_text())
    del m["cross_machine"][0]["models"]
    manifest.write_text(json.dumps(m))
    assert any("needs 'models'" in e for e in run(readme, results, manifest, SITE))


def test_per_runner_cpus_count_unlabelled_id_history_comparison(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    label = r"so\s+the\s+4%\s+here\s+is\s+this\s+machine's\s+figure,\s+not\s+a\s+general\s+one"
    text, n = re.subn(label, "so the 4% is the Mac's", readme.read_text())
    assert n == 1
    readme.write_text(text)
    errs = run(readme, results, manifest, SITE)
    assert any("'AMD EPYC 9V45 96-Core Processor', 'Apple M4'" in e for e in errs), errs


def test_a_negated_saturation_label_does_not_count(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    text = readme.read_text()
    label = "The base's seconds-long figures come from sender-saturated cells:"
    readme.write_text(
        text.replace(label, "The base's seconds-long figures are not sender-saturated:")
    )
    errs = run(readme, results, manifest, SITE)
    assert any("sender-saturated cell without the word" in e for e in errs), errs


def test_affirms_ignores_negated_mentions():
    from exchange_tools.readme_check import affirms

    w = "sender-saturated"
    assert affirms("these cells are sender-saturated.", w)
    for neg in (
        "not sender-saturated",
        "non-sender-saturated",
        "never sender-saturated",
        "isn't sender-saturated",
        "no sender-saturated cell",
    ):
        assert not affirms(f"the cell is {neg}.", w), neg
    assert affirms("one is not sender-saturated, the other is sender-saturated", w)
    for marked in (
        "not `sender-saturated`",
        "not **sender-saturated**",
        "not *sender-saturated*",
        "not “sender-saturated”",
        "not (sender-saturated)",
        "nor sender-saturated",
    ):
        assert not affirms(f"the cell is {marked}.", w), marked
    assert affirms("a piano sender-saturated cell", w)  # "no" inside a word is not a negation


def test_cpu_models_at_takes_the_nearest_cpu_on_the_path():
    from exchange_tools.readme_check import cpu_models_at

    d = {
        "machine": {"cpu": "Top"},
        "runs": [{"machine": {"cpu": "Run0"}, "p99": 1}, {"p99": 2}],
    }
    assert cpu_models_at(d, "runs.0.p99") == {"Run0"}
    assert cpu_models_at(d, "runs.1.p99") == {"Top"}
    per_runner = {
        "runs": {
            "7": {"runners": {"1": {"cpu": "A"}, "2": {"cpu": "A"}}},
            "8": {"runners": {"1": {"cpu": "B"}, "2": {"cpu": "C"}}},
        },
        "final": {"run": "7", "runners": {"1": {"fast": 18.3}}},
        "spread": [{"cpu": "B"}, {"cpu": "C"}],
    }
    assert cpu_models_at(per_runner, "final.runners.1.fast") == {"A"}  # the run it names
    assert cpu_models_at(per_runner, "runs.8.runners.2") == {"C"}
    assert cpu_models_at(per_runner, "spread.0.x") == {"B"}
    assert cpu_models_at({"nothing": 1}, "nothing") == set()
    two_runners = {  # sub-objects on different CPUs: neither is the summary's machine
        "machine": {"cpu": "File"},
        "summary": {"base": {"cpu": "X"}, "head": {"cpu": "Y"}, "d": 1},
    }
    assert cpu_models_at(two_runners, "summary.d") == {"File"}
    same = {"summary": {"base": {"cpu": "X"}, "head": {"cpu": "X"}, "d": 1}}
    assert cpu_models_at(same, "summary.d") == {"X"}


def test_lookup_reaches_keys_that_hold_dots():
    d = {"artifacts": {"fillgrade.json": {"groups": [{"x": 1.5}]}}, "a": {"b": 2}}
    assert readme_check.lookup(d, "artifacts.fillgrade.json.groups.0.x") == 1.5
    assert readme_check.lookup(d, "a.b") == 2
    try:
        readme_check.lookup(d, "artifacts.missing.json")
    except KeyError:
        pass
    else:
        raise AssertionError("a missing key must raise")
