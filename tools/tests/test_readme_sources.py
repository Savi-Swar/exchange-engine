"""Sources for README figures: computed and quoted entries, round steps, literal kinds and
the unsourced-literal ratchet. Each test builds a small repo (README, manifest, results)
so the check's own rules are exercised, not the repo's current figures."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

from exchange_tools import readme_check
from exchange_tools.readme_check import evaluate, literal_table, run, unsourced

REPO = Path(__file__).resolve().parents[2]

RESULT = {
    "cpu_model": "AMD EPYC 7763",
    "rows": [
        {"arm": "engine", "p99": 1.5, "errors": 0, "held": True},
        {"arm": "echo", "p99": 0.9, "errors": 0, "held": True},
        {"arm": "engine", "p99": 2.25, "errors": 3, "held": False},
        {"arm": "engine", "errors": 0, "held": True},
    ],
    "claims": {"1_sound": {"held": True}, "2_fast": {"held": False}, "3_x": {"held": True}},
    "passes": [1, 2, 3, 4],
    "cpu_per_auction_us": 38.9,
}


FIXTURE_INSTRUMENT = {
    "files": ["bench/results/r.json"],
    "instrument": "exact",
    "chain": "a test fixture's numbers",
    "producer": [{"file": "site.py", "text": "X = 1"}],
}


def make_repo(tmp: Path, readme: str, manifest: dict, files: dict | None = None) -> list[str]:
    (tmp / "bench" / "results").mkdir(parents=True, exist_ok=True)
    (tmp / "README.md").write_text(readme)
    for name, content in (files or {"bench/results/r.json": RESULT}).items():
        p = tmp / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(content if isinstance(content, str) else json.dumps(content))
    manifest.setdefault("unsourced_literal_ceiling", unsourced(manifest))
    manifest.setdefault("instruments", [FIXTURE_INSTRUMENT])  # r.json's p99s: a fixture
    (tmp / "readme-numbers.json").write_text(json.dumps(manifest))
    (tmp / "site.py").write_text("X = 1\n")
    if "quoted" in manifest:  # quoted files must be tracked by git
        subprocess.run(["git", "init", "-q", str(tmp)], check=True)
        subprocess.run(["git", "-C", str(tmp), "add", "-A"], check=True)
    return run(
        tmp / "README.md", tmp / "bench" / "results", tmp / "readme-numbers.json", tmp / "site.py"
    )


def ev(node, tmp: Path, data=RESULT):
    (tmp / "r.json").write_text(json.dumps(data))
    return evaluate(node, tmp)[0]


R = {"file": "r.json", "path": "rows"}


# -- the evaluator -----------------------------------------------------------
def test_count_keeps_the_items_whose_where_holds(tmp_path):
    assert ev({"op": "count", "args": [R], "where": [["arm", "==", "engine"]]}, tmp_path) == 3
    two = [["arm", "==", "engine"], ["errors", "==", 0]]
    assert ev({"op": "count", "args": [R], "where": two}, tmp_path) == 2


def test_a_missing_field_drops_the_item_from_a_where(tmp_path):
    node = {"op": "count", "args": [R], "where": [["p99", ">", 1]]}
    assert ev(node, tmp_path) == 2  # the row with no p99 is not counted


def test_aggregates_take_the_field_of_each_kept_item(tmp_path):
    eng = [["arm", "==", "engine"], ["p99", ">=", 0]]
    for op, want in (("sum", 3.75), ("min", 1.5), ("max", 2.25), ("median", 1.875)):
        assert ev({"op": op, "args": [R], "where": eng, "field": "p99"}, tmp_path) == want


def test_a_star_path_maps_over_list_items_and_object_values(tmp_path):
    rows = {"file": "r.json", "path": "rows.*.errors"}
    assert ev({"op": "sum", "args": [rows]}, tmp_path) == 3
    claims = {"file": "r.json", "path": "claims.*.held"}
    assert ev({"op": "count", "args": [claims], "where": [["", "==", True]]}, tmp_path) == 2
    assert ev({"op": "count", "args": [claims]}, tmp_path) == 3


def test_a_list_at_a_plain_path_is_its_items(tmp_path):
    assert ev({"op": "count", "args": [{"file": "r.json", "path": "passes"}]}, tmp_path) == 4
    assert ev({"op": "max", "args": [{"file": "r.json", "path": "passes"}]}, tmp_path) == 4


def test_negative_indexes_and_jsonl_files(tmp_path):
    (tmp_path / "p.jsonl").write_text('{"t": 10}\n{"t": 15}\n\n{"t": 70}\n')
    span = {
        "op": "sub",
        "args": [{"file": "p.jsonl", "path": "-1.t"}, {"file": "p.jsonl", "path": "0.t"}],
    }
    assert evaluate(span, tmp_path)[0] == 60


def test_arithmetic_runs_left_to_right_on_scalars(tmp_path):
    cost = {"file": "r.json", "path": "cpu_per_auction_us"}
    node = {"op": "div", "args": [{"const": 4}, cost]}
    assert ev(node, tmp_path) == pytest.approx(4 / 38.9)
    assert ev({"op": "add", "args": [{"const": 1}, {"const": 2}, {"const": 3}]}, tmp_path) == 6
    with pytest.raises(ValueError):
        ev({"op": "add", "args": [{"file": "r.json", "path": "rows.*.errors"}]}, tmp_path)
    with pytest.raises(ValueError):
        ev({"op": "pow", "args": [{"const": 2}]}, tmp_path)
    assert ev({"op": "sub", "args": [{"const": 5}, {"const": 0}]}, tmp_path) == 5  # no stray div
    with pytest.raises(ZeroDivisionError):
        ev({"op": "div", "args": [{"const": 5}, {"const": 0}]}, tmp_path)
    with pytest.raises(ValueError):
        ev({"op": "max", "args": [R], "where": [["arm", "==", "none"]], "field": "p99"}, tmp_path)


def test_reads_name_only_the_kept_items(tmp_path):
    (tmp_path / "r.json").write_text(json.dumps(RESULT))
    node = {"op": "max", "args": [R], "where": [["arm", "==", "echo"]], "field": "p99"}
    assert evaluate(node, tmp_path)[1] == [("r.json", "rows.1.p99")]


def test_a_filtered_star_keeps_the_items_whose_field_prints_as_the_value(tmp_path):
    blocks = {
        "blocks": [
            {"arm": "v1", "kills": [{"ms": 120}, {"ms": 40}]},
            {"arm": "v2", "kills": [{"ms": 101}, {"ms": 99}, {"ms": 300}]},
            {"arm": "v2", "kills": [{"ms": 50}], "held": True},
            {"kills": [{"ms": 500}]},
        ]
    }
    v2 = {"file": "r.json", "path": "blocks.*[arm=v2].kills.*"}
    assert ev({"op": "count", "args": [v2]}, tmp_path, blocks) == 4
    slow = {"op": "count", "args": [v2], "where": [["ms", ">=", 100]]}
    assert ev(slow, tmp_path, blocks) == 2
    (tmp_path / "r.json").write_text(json.dumps(blocks))
    assert [p for _, p in evaluate(slow, tmp_path)[1]] == ["blocks.1.kills.0", "blocks.1.kills.2"]
    held = {"file": "r.json", "path": "blocks.*[held=true].kills.*.ms"}
    assert ev({"op": "max", "args": [held]}, tmp_path, blocks) == 50
    none = {"file": "r.json", "path": "blocks.*[arm=v3].kills.*"}
    assert ev({"op": "count", "args": [none]}, tmp_path, blocks) == 0


def test_a_field_list_adds_the_fields_of_each_item(tmp_path):
    rounds = {
        "rounds": [
            {"server": 24.4, "loadgen": 14.5},
            {"server": 20.0, "loadgen": 30.0},
            {"server": 1.0},
        ]
    }
    both = {"op": "min", "args": [{"file": "r.json", "path": "rounds"}]}
    both["field"] = ["server", "loadgen"]
    assert ev(both, tmp_path, rounds) == pytest.approx(38.9)  # the round missing one is dropped
    (tmp_path / "r.json").write_text(json.dumps(rounds))
    assert len(evaluate(both, tmp_path)[1]) == 4  # both fields of the two kept rounds


def test_each_works_an_expression_out_per_kept_item(tmp_path):
    runs = {
        "runs": [
            {"arm": "base", "orders": 6000, "drive_s": 10.0},
            {"arm": "base", "orders": 6090, "drive_s": 10.0},
            {"arm": "change", "orders": 9220, "drive_s": 10.0},
        ]
    }
    rate = {"op": "div", "args": [{"field": "orders"}, {"field": "drive_s"}]}
    base = {"op": "max", "args": [{"file": "r.json", "path": "runs"}]}
    base |= {"where": [["arm", "==", "base"]], "each": rate}
    assert ev(base, tmp_path, runs) == 609
    assert ev({**base, "op": "min"}, tmp_path, runs) == 600
    (tmp_path / "r.json").write_text(json.dumps(runs))
    assert evaluate(base, tmp_path)[1] == [
        ("r.json", "runs.0.orders"),
        ("r.json", "runs.0.drive_s"),
        ("r.json", "runs.1.orders"),
        ("r.json", "runs.1.drive_s"),
    ]
    with pytest.raises(ValueError, match="only valid inside"):
        ev({"field": "orders"}, tmp_path, runs)
    with pytest.raises(KeyError):
        ev({**base, "each": {"field": "seconds"}}, tmp_path, runs)


PAIRED = {
    "runners": [
        {
            "rows": [
                {"pair": 0, "arm": "base", "p99": 1245184},
                {"pair": 0, "arm": "change", "p99": 278528},
                {"pair": 1, "arm": "change", "p99": 262144},
                {"pair": 1, "arm": "base", "p99": 1310720},
            ]
        },
        {
            "rows": [
                {"pair": 0, "arm": "base", "p99": 1507328},
                {"pair": 0, "arm": "change", "p99": 327680},
            ]
        },
    ]
}
PAIR = {"by": ["pair"], "side": "arm", "sides": ["base", "change"]}


def side(s):
    return {"field": "p99", "side": s}


def test_pairs_are_grouped_per_list_and_key_and_read_by_side(tmp_path):
    gain = {"op": "div", "args": [side("base"), side("change")]}
    node = {
        "op": "min",
        "args": [{"file": "r.json", "path": "runners.*.rows.*"}],
        "pair": PAIR,
        "each": gain,
    }
    assert (
        ev(node, tmp_path, PAIRED) == 1245184 / 278528
    )  # runner 0 pair 0; runner 1 pair 0 is its own pair
    assert ev({**node, "op": "count"}, tmp_path, PAIRED) == 3
    (tmp_path / "r.json").write_text(json.dumps(PAIRED))
    reads = evaluate(node, tmp_path)[1]
    assert ("r.json", "runners.1.rows.1.p99") in reads and len(reads) == 6
    with pytest.raises(ValueError, match="exactly when"):
        ev({**node, "each": {"field": "p99"}}, tmp_path, PAIRED)
    with pytest.raises(ValueError, match="needs 'each'"):
        ev({"op": "count", "args": node["args"], "pair": PAIR}, tmp_path, PAIRED)


def test_a_pair_missing_a_side_or_with_two_of_one_is_an_error(tmp_path):
    node = {"op": "min", "args": [{"file": "r.json", "path": "runners.0.rows.*"}], "pair": PAIR}
    node["each"] = side("base")
    lone = {"runners": [{"rows": PAIRED["runners"][0]["rows"][:3]}]}
    with pytest.raises(ValueError, match="lacks"):
        ev(node, tmp_path, lone)
    twice = {
        "runners": [{"rows": [*lone["runners"][0]["rows"], {"pair": 1, "arm": "change", "p99": 1}]}]
    }
    with pytest.raises(ValueError, match="two 'change'"):
        ev(node, tmp_path, twice)
    odd = {"runners": [{"rows": [{"pair": 0, "arm": "echo", "p99": 1}]}]}
    with pytest.raises(ValueError, match="not one of"):
        ev(node, tmp_path, odd)


def test_edge_operators_give_the_bucket_edges_of_a_reported_percentile(tmp_path):
    up = {"op": "upper_edge", "args": [{"file": "r.json", "path": "v"}]}
    assert ev(up, tmp_path, {"v": 327680}) == 344064
    assert ev(up, tmp_path, {"v": 327680.0}) == 344064
    assert ev({**up, "op": "lower_edge"}, tmp_path, {"v": 327680}) == 327680
    with pytest.raises(ValueError, match="not a bucket lower edge"):
        ev(up, tmp_path, {"v": 327681})
    with pytest.raises(ValueError, match="one scalar arg"):
        ev({"op": "upper_edge", "args": [{"file": "r.json", "path": "w"}]}, tmp_path, {"w": [1, 2]})
    worst = {"op": "div", "args": [{"op": "lower_edge", "args": [side("base")]}]}
    worst["args"].append({"op": "upper_edge", "args": [side("change")]})
    node = {
        "op": "min",
        "args": [{"file": "r.json", "path": "runners.*.rows.*"}],
        "pair": PAIR,
        "each": worst,
    }
    assert (
        ev(node, tmp_path, PAIRED) == 1245184 / 294912
    )  # 4.22x, not the 4.47x the lower edges give


def test_tick_edge_operators_place_a_converted_tick_percentile(tmp_path):
    """tick_lower_edge / tick_upper_edge take the ns value t2t_main.cpp wrote and the
    record's ticks_per_ns, find the one tick bucket whose lower edge converts to it
    and give that bucket's edges in ns (lower at the fastest rate the 6 written
    decimals allow, upper at the slowest)."""
    r, half = 2.445388, 5e-7
    up = {
        "op": "tick_upper_edge",
        "args": [{"file": "r.json", "path": "v"}, {"file": "r.json", "path": "tpn"}],
    }
    assert ev(up, tmp_path, {"v": 150, "tpn": r}) == 384 / (r - half)
    assert ev({**up, "op": "tick_lower_edge"}, tmp_path, {"v": 150, "tpn": r}) == 368 / (r + half)
    assert ev(up, tmp_path, {"v": 419, "tpn": r}) == 1088 / (r - half)
    assert ev(up, tmp_path, {"v": 419, "tpn": 2 * r}) == 2176 / (2 * r - half)
    with pytest.raises(ValueError, match="fits 0 tick buckets"):
        ev(up, tmp_path, {"v": 152, "tpn": r})
    with pytest.raises(ValueError, match="two scalar args"):
        ev(
            {"op": "tick_upper_edge", "args": [{"file": "r.json", "path": "v"}]},
            tmp_path,
            {"v": 150},
        )


# -- computed entries ----------------------------------------------------------
ENGINE_RUNS = {
    "op": "count",
    "args": [{"file": "bench/results/r.json", "path": "rows"}],
    "where": [["arm", "==", "engine"]],
}


def computed(number, context, compute=ENGINE_RUNS, **kw):
    return {"computed": [{"context": context, "number": number, "compute": compute, **kw}]}


def test_a_computed_figure_that_matches_passes(tmp_path):
    assert make_repo(tmp_path, "The engine ran 3 times.\n", computed("3", "ran 3 times")) == []


def test_one_digit_changed_in_the_readme_fails(tmp_path):
    errs = make_repo(tmp_path, "The engine ran 4 times.\n", computed("3", "ran 3 times"))
    assert any("stale" in e for e in errs) and any("undeclared number '4'" in e for e in errs)


def test_a_wrong_figure_fails_against_its_compute(tmp_path):
    errs = make_repo(tmp_path, "The engine ran 4 times.\n", computed("4", "ran 4 times"))
    assert any("computed '4'" in e and "its compute = 3" in e for e in errs), errs


def test_measured_and_computed_entries_read_only_bench_results(tmp_path):
    """A figure from a frozen prediction or any other committed file is a quote, so
    readme-check refuses a measured or computed entry that reads outside bench/results/,
    including a path that climbs out of it."""
    pred = {"rows": [{"arm": "engine"}] * 3}
    files = {"bench/predictions/p.json": pred, "bench/results/r.json": pred}
    for f in ("bench/predictions/p.json", "bench/results/../predictions/p.json"):
        node = {**ENGINE_RUNS, "args": [{"file": f, "path": "rows"}]}
        errs = make_repo(
            tmp_path, "The engine ran 3 times.\n", computed("3", "ran 3 times", node), files
        )
        assert any("read only bench/results/" in e and repr(f) in e for e in errs), errs
    m = {
        "measured": [
            {
                "context": "ran 3 times",
                "number": "3",
                "file": "bench/predictions/p.json",
                "path": "n",
            }
        ]
    }
    errs = make_repo(
        tmp_path, "The engine ran 3 times.\n", m, {"bench/predictions/p.json": {"n": 3}}
    )
    assert any("measured '3'" in e and "read only bench/results/" in e for e in errs), errs
    assert (
        make_repo(tmp_path, "The engine ran 3 times.\n", computed("3", "ran 3 times"), files) == []
    )


def test_a_wrong_path_fails(tmp_path):
    bad = {**ENGINE_RUNS, "args": [{"file": "bench/results/r.json", "path": "rowz"}]}
    errs = make_repo(tmp_path, "The engine ran 3 times.\n", computed("3", "ran 3 times", bad))
    assert any("cannot compute" in e for e in errs), errs


def test_a_division_by_zero_is_reported_not_raised(tmp_path):
    zero = {"op": "div", "args": [{"const": 3}, {"const": 0}]}
    errs = make_repo(tmp_path, "The engine ran 3 times.\n", computed("3", "ran 3 times", zero))
    assert any("cannot compute" in e and "ZeroDivisionError" in e for e in errs), errs


def test_a_value_that_is_text_or_a_bool_is_not_a_number(tmp_path):
    for value, printed in (("abc", "3"), (True, "1"), (False, "0")):
        m = computed(printed, f"ran {printed} times", {"const": value})
        errs = make_repo(tmp_path, f"The engine ran {printed} times.\n", m)
        assert any("is not a number" in e for e in errs), (value, errs)
    m = computed("3", "ran 3 times", {"const": "3"})  # a number written as text still reads
    assert make_repo(tmp_path, "The engine ran 3 times.\n", m) == []


def test_favourable_none_needs_a_reason(tmp_path):
    p99 = {"op": "max", "args": [{"file": "bench/results/r.json", "path": "rows"}], "field": "p99"}
    m = computed("2.2", "p99 2.2 ms", p99, favourable="none")
    errs = make_repo(tmp_path, "The p99 2.2 ms.\n", m)
    assert any("favourable 'none' needs a reason" in e for e in errs), errs
    m["computed"][0]["reason"] = "the network's own ping, not the engine's"
    assert make_repo(tmp_path, "The p99 2.2 ms.\n", m) == []  # 2.25 to nearest


def test_a_star_over_a_number_is_reported_not_raised(tmp_path):
    bad = {
        "op": "count",
        "args": [{"file": "bench/results/r.json", "path": "cpu_per_auction_us.*"}],
    }
    errs = make_repo(tmp_path, "The engine ran 3 times.\n", computed("3", "ran 3 times", bad))
    assert any("cannot compute" in e and "needs a list or an object" in e for e in errs), errs


def test_an_unknown_where_comparison_is_an_error(tmp_path):
    with pytest.raises(ValueError, match="not one of"):
        ev({"op": "count", "args": [R], "where": [["errors", "=>", 0]]}, tmp_path)
    bad = {**ENGINE_RUNS, "where": [["arm", "=", "engine"]]}
    errs = make_repo(tmp_path, "The engine ran 3 times.\n", computed("3", "ran 3 times", bad))
    assert any("cannot compute" in e and "comparison is not one of" in e for e in errs), errs


def test_an_aggregate_reads_its_scalar_operands_for_the_machine_rule(tmp_path):
    other = {**RESULT, "cpu_model": "Intel Xeon 6975P-C"}
    files = {"bench/results/r.json": RESULT, "bench/results/s.json": other}
    least = {
        "op": "min",
        "args": [
            {"file": "bench/results/r.json", "path": "passes.2"},
            {"file": "bench/results/s.json", "path": "passes.3"},
        ],
    }
    (tmp_path / "bench").mkdir()
    errs = make_repo(
        tmp_path, "At least 3 passes.\n", computed("3", "least 3 passes", least), files
    )
    assert any("different CPU models without a label" in e for e in errs), errs
    assert {f for f, _ in evaluate(least, tmp_path)[1]} == set(files)


def test_a_wrong_op_fails(tmp_path):
    p99 = {"file": "bench/results/r.json", "path": "rows"}
    eng = [["arm", "==", "engine"], ["p99", ">=", 0]]
    node = {"op": "max", "args": [p99], "where": eng, "field": "p99"}
    ok = make_repo(tmp_path, "worst p99 2.25 ms\n", computed("2.25", "p99 2.25 ms", node))
    assert ok == []
    errs = make_repo(
        tmp_path, "worst p99 2.25 ms\n", computed("2.25", "p99 2.25 ms", {**node, "op": "min"})
    )
    assert any("computed '2.25'" in e and "= 1.5" in e for e in errs), errs


def test_a_rounded_computed_figure_needs_its_tag(tmp_path):
    p99 = {"file": "bench/results/r.json", "path": "rows"}
    node = {"op": "median", "args": [p99], "where": [["p99", ">=", 0]], "field": "p99"}
    # the three p99s 1.5, 0.9, 2.25: median 1.5 exactly; mean of engine 1.875 below
    mean = {
        "op": "div",
        "args": [
            {
                "op": "sum",
                "args": [p99],
                "where": [["arm", "==", "engine"], ["p99", ">=", 0]],
                "field": "p99",
            },
            {"const": 2},
        ],
    }
    assert make_repo(tmp_path, "median 1.5 ms\n", computed("1.5", "median 1.5 ms", node)) == []
    errs = make_repo(tmp_path, "mean 1.88 ms\n", computed("1.88", "mean 1.88 ms", mean))
    assert any("tag it favourable" in e for e in errs), errs
    low = computed("1.88", "mean 1.88 ms", mean, favourable="low")
    assert make_repo(tmp_path, "mean 1.88 ms\n", low) == []
    high = computed("1.88", "mean 1.88 ms", mean, favourable="high")
    assert any("prints 1.87" in e for e in make_repo(tmp_path, "mean 1.88 ms\n", high))


# -- round steps -----------------------------------------------------------------
PER_SECOND = {
    "op": "div",
    "args": [{"const": 4}, {"file": "bench/results/r.json", "path": "cpu_per_auction_us"}],
}


def stepped(number, **kw):
    ctx = f"at most about {number}/s"
    return f"It reaches {ctx}.\n", computed(number, ctx, PER_SECOND, scale=1e6, **kw)


def test_a_step_floors_a_high_figure_to_whole_steps(tmp_path):
    # 4 / 38.9 us = 102,827/s
    assert make_repo(tmp_path, *stepped("100,000", step=10000, favourable="high")) == []
    assert make_repo(tmp_path, *stepped("102,000", step=1000, favourable="high")) == []
    errs = make_repo(tmp_path, *stepped("110,000", step=10000, favourable="high"))
    assert any("prints 100000" in e for e in errs), errs  # the ceiling, the engine's way
    errs = make_repo(tmp_path, *stepped("120,000", step=10000, favourable="high"))
    assert any("computed '120,000'" in e and "!=" in e for e in errs), errs
    errs = make_repo(tmp_path, *stepped("103,000", step=1000, favourable="high"))
    assert any("prints 102000" in e for e in errs), errs


def test_a_step_needs_a_tag_and_whole_steps(tmp_path):
    errs = make_repo(tmp_path, *stepped("100,000", step=10000))
    assert any("tag it favourable" in e for e in errs), errs
    errs = make_repo(tmp_path, *stepped("105,000", step=10000, favourable="high"))
    assert any("not a whole number of steps" in e for e in errs), errs


# -- quoted entries --------------------------------------------------------------
PRED = "bench/predictions/p.md"


def quoted(number, context, quote, **kw):
    entry = {"context": context, "number": number, "file": PRED, "quote": quote, **kw}
    entry.setdefault("reason", "the prediction's bound, frozen before the run")
    return {"quoted": [entry]}


def test_a_quote_in_its_file_that_holds_the_number_passes(tmp_path):
    files = {PRED: "Claim 4: every echo p99 <= 950272 ns.\n", "bench/results/r.json": RESULT}
    m = quoted("950,272", "under 950,272 ns", "p99 <= 950272 ns")
    assert make_repo(tmp_path, "all under 950,272 ns.\n", m, files) == []
    rate = quoted("1.05", "at 1.05M/s", "bin-s2@1050000", scale=1e-6)
    files[PRED] += "Rows: bin-s2@1050000.\n"
    assert make_repo(tmp_path, "answered at 1.05M/s offered\n", rate, files) == []


def test_a_quote_missing_from_its_file_or_without_the_number_fails(tmp_path):
    files = {PRED: "Claim 4: every echo p99 <= 950272 ns.\n", "bench/results/r.json": RESULT}
    gone = quoted("950,272", "under 950,272 ns", "p99 <= 983040 ns")
    errs = make_repo(tmp_path, "all under 950,272 ns.\n", gone, files)
    assert any("is not in bench/predictions/p.md" in e for e in errs), errs
    other = quoted("950,272", "under 950,272 ns", "Claim 4")
    errs = make_repo(tmp_path, "all under 950,272 ns.\n", other, files)
    assert any("does not hold 950,272" in e for e in errs), errs
    unreasoned = quoted("950,272", "under 950,272 ns", "p99 <= 950272 ns", reason="")
    errs = make_repo(tmp_path, "all under 950,272 ns.\n", unreasoned, files)
    assert any("needs a reason" in e for e in errs), errs
    nofile = {"quoted": [{**gone["quoted"][0], "file": "bench/predictions/none.md"}]}
    errs = make_repo(tmp_path, "all under 950,272 ns.\n", nofile, files)
    assert any("not a committed file" in e for e in errs), errs


def test_a_quoted_file_must_be_inside_the_repo_and_tracked(tmp_path):
    files = {PRED: "Claim 4: every echo p99 <= 950272 ns.\n", "bench/results/r.json": RESULT}
    ok = quoted("950,272", "under 950,272 ns", "p99 <= 950272 ns")
    assert make_repo(tmp_path / "repo", "all under 950,272 ns.\n", ok, files) == []
    (tmp_path / "outside.md").write_text("Claim 4: every echo p99 <= 950272 ns.\n")
    for bad in ("../outside.md", "bench/../../outside.md", str(tmp_path / "outside.md")):
        m = {"quoted": [{**ok["quoted"][0], "file": bad}]}
        errs = make_repo(tmp_path / "repo", "all under 950,272 ns.\n", m, files)
        assert any("must be a path inside the repo" in e for e in errs), (bad, errs)
    (tmp_path / "repo" / "bench" / "link.md").symlink_to(tmp_path / "outside.md")
    link = {"quoted": [{**ok["quoted"][0], "file": "bench/link.md"}]}
    errs = make_repo(tmp_path / "repo", "all under 950,272 ns.\n", link, files)
    assert any("resolves outside the repo" in e for e in errs), errs
    m = quoted("950,272", "under 950,272 ns", "p99 <= 950272 ns")
    m["quoted"][0]["file"] = "bench/predictions/late.md"
    errs = make_repo(tmp_path / "repo", "all under 950,272 ns.\n", m, files)
    assert any("not a committed file" in e for e in errs), errs  # not on disk yet
    (tmp_path / "repo" / "bench/predictions/late.md").write_text(files[PRED])
    errs = readme_check.run(
        *(
            tmp_path / "repo" / n
            for n in ("README.md", "bench/results", "readme-numbers.json", "site.py")
        )
    )
    assert any("git ls-files does not list it" in e for e in errs), errs  # on disk, untracked


def test_quoted_entries_outside_a_git_checkout_check_content_and_say_so(tmp_path, capsys):
    """The pre-push gate runs readme-check on a `git archive` export: every file in it
    is the commit's own, so quotes are checked for presence and content, tracking is
    left to a clone (CI), and the run says so."""
    files = {PRED: "Claim 4: every echo p99 <= 950272 ns.\n", "bench/results/r.json": RESULT}
    m = quoted("950,272", "under 950,272 ns", "p99 <= 950272 ns")
    make_repo(tmp_path, "all under 950,272 ns.\n", m, files)
    subprocess.run(["rm", "-rf", str(tmp_path / ".git")], check=True)  # an export, not a clone
    paths = [tmp_path / n for n in ("README.md", "bench/results", "readme-numbers.json", "site.py")]
    assert readme_check.run(*paths) == []
    assert "not a git checkout" in capsys.readouterr().err
    (tmp_path / PRED).write_text("Claim 4: every echo p99 <= 950273 ns.\n")  # content still checked
    assert any("is not in" in e for e in readme_check.run(*paths))
    (tmp_path / PRED).unlink()
    assert any("not a committed file" in e for e in readme_check.run(*paths))


def test_a_checkout_whose_index_git_cannot_read_fails_closed(tmp_path):
    files = {PRED: "Claim 4: every echo p99 <= 950272 ns.\n", "bench/results/r.json": RESULT}
    m = quoted("950,272", "under 950,272 ns", "p99 <= 950272 ns")
    make_repo(tmp_path, "all under 950,272 ns.\n", m, files)
    (tmp_path / ".git/index").write_text("garbage")  # rev-parse still works, ls-files fails
    readme_check._TRACKED.clear()
    assert readme_check.tracked_files(tmp_path) == set()
    paths = [tmp_path / n for n in ("README.md", "bench/results", "readme-numbers.json", "site.py")]
    assert any("not a committed file" in e for e in readme_check.run(*paths))


def test_a_directory_inside_another_repo_is_not_a_checkout(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    inner = tmp_path / "export"
    inner.mkdir()
    readme_check._TRACKED.clear()
    assert readme_check.tracked_files(inner) is None
    assert readme_check.tracked_files(tmp_path) == set()
    readme_check._TRACKED.clear()


# -- literal kinds and the ratchet -----------------------------------------------
def literals(*kinds):
    out = []
    for i, k in enumerate(kinds):
        e = {"context": f"item {i + 1} of the list", "number": str(i + 1), "reason": "a label"}
        if k is not None:
            e["kind"] = k
        out.append(e)
    return out


def readme_for(n):
    return "".join(f"item {i + 1} of the list.\n\n" for i in range(n))


def test_the_ceiling_equal_to_the_unsourced_count_passes(tmp_path):
    m = {"literal": literals("label", "unsourced", None), "unsourced_literal_ceiling": 2}
    assert make_repo(tmp_path, readme_for(3), m) == []


def test_a_literal_with_no_kind_counts_as_unsourced(tmp_path):
    m = {"literal": literals("label", None), "unsourced_literal_ceiling": 0}
    errs = make_repo(tmp_path, readme_for(2), m)
    assert any("rose to 1, above unsourced_literal_ceiling 0" in e for e in errs), errs


def test_the_unsourced_count_above_the_ceiling_fails(tmp_path):
    m = {"literal": literals("unsourced", "unsourced"), "unsourced_literal_ceiling": 1}
    errs = make_repo(tmp_path, readme_for(2), m)
    assert any("rose to 2" in e for e in errs), errs


def test_the_unsourced_count_below_the_ceiling_asks_to_lower_it(tmp_path):
    m = {"literal": literals("label", "unsourced"), "unsourced_literal_ceiling": 2}
    errs = make_repo(tmp_path, readme_for(2), m)
    assert any("lower unsourced_literal_ceiling from 2 to 1" in e for e in errs), errs


def test_a_missing_ceiling_or_an_unknown_kind_fails(tmp_path):
    m = {"literal": literals("label")}
    (tmp_path / "x").mkdir()
    errs = make_repo(tmp_path / "x", readme_for(1), m)
    assert errs == []  # make_repo sets the ceiling; now drop it
    raw = json.loads((tmp_path / "x" / "readme-numbers.json").read_text())
    del raw["unsourced_literal_ceiling"]
    assert any("unsourced_literal_ceiling is missing" in e for e in readme_check.check_ratchet(raw))
    bad = {"literal": literals("measurement"), "unsourced_literal_ceiling": 0}
    errs = make_repo(tmp_path, readme_for(1), bad)
    assert any("kind 'measurement' is not one of" in e for e in errs), errs


def test_the_repo_ceiling_is_the_repo_unsourced_count():
    m = json.loads((REPO / "readme-numbers.json").read_text())
    assert m["unsourced_literal_ceiling"] == unsourced(m)
    assert all(e.get("kind") in readme_check.LITERAL_KINDS for e in m["literal"])


# -- machines and the review table -------------------------------------------------
def test_a_computed_figure_over_two_cpu_models_needs_a_label(tmp_path):
    other = {**RESULT, "cpu_model": "Intel Xeon 6975P-C"}
    files = {"bench/results/r.json": RESULT, "bench/results/s.json": other}
    both = {
        "op": "add",
        "args": [
            {"file": "bench/results/r.json", "path": "passes.0"},
            {"file": "bench/results/s.json", "path": "passes.1"},
        ],
    }
    m = computed("3", "together 3 passes", both)
    errs = make_repo(tmp_path, "Seen together 3 passes.\n", m, files)
    assert any("different CPU models without a label" in e for e in errs), errs
    m["cross_machine"] = [
        {
            "label": "on two runners",
            "models": ["AMD EPYC 7763", "Intel Xeon 6975P-C"],
            "reason": "a sum over two runners",
        }
    ]
    assert make_repo(tmp_path, "Seen together 3 passes on two runners.\n", m, files) == []


def test_a_jsonl_read_takes_its_records_cpu_model(tmp_path):
    probe = '{"t_ns": 0, "cpu_model": "Intel Xeon 6975P-C"}\n{"t_ns": 120000000000}\n'
    files = {"bench/results/r.json": RESULT, "bench/results/p.jsonl": probe}
    mins = {
        "op": "div",
        "args": [
            {
                "op": "sub",
                "args": [
                    {"file": "bench/results/p.jsonl", "path": "-1.t_ns"},
                    {"file": "bench/results/p.jsonl", "path": "0.t_ns"},
                ],
            },
            {"const": 60000000000},
        ],
    }
    m = computed("2", "for 2 minutes", mins)
    assert make_repo(tmp_path, "Probed for 2 minutes.\n", m, files) == []
    m["computed"].append({"context": "and 4 passes", "number": "4", "compute": ENGINE_RUNS})
    m["computed"][-1]["compute"] = {
        "op": "count",
        "args": [{"file": "bench/results/r.json", "path": "passes"}],
    }
    errs = make_repo(tmp_path, "Probed for 2 minutes and 4 passes.\n", m, files)
    assert any("different CPU models without a label" in e for e in errs), errs


def test_the_literal_table_flags_a_number_found_in_a_result_the_paragraph_reads(tmp_path):
    m = computed("3", "ran 3 times", ENGINE_RUNS)
    m["literal"] = [
        {"context": "with 4 passes", "number": "4", "reason": "a config", "kind": "config"},
        {"context": "in 7 days", "number": "7", "reason": "a plan", "kind": "config"},
    ]
    text = "The engine ran 3 times with 4 passes in 7 days.\n"
    assert make_repo(tmp_path, text, m) == []
    table = literal_table(
        text, json.loads((tmp_path / "readme-numbers.json").read_text()), tmp_path
    )
    rows = table.splitlines()[2:]
    assert "| config | 4 | yes (r.json) |" in rows[0]
    assert "| config | 7 |  |" in rows[1]


# -- percentile instruments --------------------------------------------------------

LG = "src/loadgen.cpp"
LG_SRC = "out << h.percentile(99);\nexact = nearest_rank(v, 9900);\n"
HIST = {
    "rows": [
        {"arm": "change", "rtt": {"p99_ns": 327680}},
        {"arm": "base", "rtt": {"p99_ns": 1245184}},
    ]
}
RES = "are histogram bucket lower edges: the true value can be up to 6.25% above the printed one"


def decl(kind="histogram", text="h.percentile(99)", **kw):
    d = {"files": ["bench/results/h.json"], "instrument": kind, "chain": "loadgen histogram"}
    d["producer"] = [{"file": LG, "text": text}]
    return {**d, **kw}


def p99_repo(tmp, readme, decls, entry=None, data=HIST):
    entry = entry or {
        "context": "p99 0.328 ms",
        "number": "0.328",
        "file": "bench/results/h.json",
        "path": "rows.0.rtt.p99_ns",
        "scale": 1e-6,
        "favourable": "low",
    }
    sec = "measured" if "file" in entry else "computed"
    width = {
        "context": "up to 6.25% above",
        "number": "6.25",
        "reason": "bucket width",
        "kind": "config",
    }
    m = {sec: [entry], "instruments": decls, "literal": [width] if "6.25" in readme else []}
    files = {"bench/results/h.json": data, LG: LG_SRC}
    return make_repo(tmp, readme, m, files)


def test_a_percentile_figure_needs_an_instrument_declaration(tmp_path):
    errs = p99_repo(tmp_path, f"## A\n\nRTT p99s here {RES}.\n\np99 0.328 ms\n", [])
    assert any("has no instruments declaration" in e for e in errs), errs
    assert p99_repo(tmp_path, f"## A\n\nRTT p99s here {RES}.\n\np99 0.328 ms\n", [decl()]) == []


def test_a_histogram_figure_needs_the_resolution_in_its_section_or_an_edge(tmp_path):
    errs = p99_repo(tmp_path, f"## A\n\nRTT p99s here {RES}.\n\n## B\n\np99 0.328 ms\n", [decl()])
    assert any("print it from the bucket edge" in e for e in errs), errs
    up = {
        "op": "upper_edge",
        "args": [{"file": "bench/results/h.json", "path": "rows.0.rtt.p99_ns"}],
    }
    edge = {
        "context": "p99 0.345 ms",
        "number": "0.345",
        "compute": up,
        "scale": 1e-6,
        "favourable": "low",
    }
    labelled = "## B\n\np99 0.345 ms (a bucket upper edge)\n"
    assert p99_repo(tmp_path, labelled, [decl()], edge) == []
    exact = decl("exact", text="nearest_rank(v, 9900)")
    assert p99_repo(tmp_path, "## B\n\np99 0.328 ms\n", [exact]) == []


def test_each_histogram_kind_takes_its_own_family_of_edge_op(tmp_path):
    """A histogram kept in ns is printed with lower_edge / upper_edge, one kept in TSC
    ticks and converted to ns (histogram-ticks) with tick_lower_edge / tick_upper_edge;
    the other family is refused, as it reads the wrong bucket grid."""
    data = {"tsc": 2.445388, "rows": [{"rtt": {"p99_ns": 419}}]}
    ns_edge = {"tsc": 2.445388, "rows": [{"rtt": {"p99_ns": 1024}}]}
    read = {"file": "bench/results/h.json", "path": "rows.0.rtt.p99_ns"}
    tpn = {"file": "bench/results/h.json", "path": "tsc"}

    def entry(op, number):
        args = [read, tpn] if op.startswith("tick_") else [read]
        node = {"op": op, "args": args}
        return {
            "context": f"p99 {number} ns",
            "number": number,
            "compute": node,
            "favourable": "low",
        }

    ticks = decl("histogram-ticks")
    readme = "## B\n\np99 445 ns (a tick bucket upper edge)\n"
    ok = p99_repo(tmp_path, readme, [ticks], entry("tick_upper_edge", "445"), data)
    assert ok == [], ok
    errs = p99_repo(
        tmp_path, "## B\n\np99 1,088 ns\n", [ticks], entry("upper_edge", "1,088"), ns_edge
    )
    assert any("its edge op is tick_lower_edge/tick_upper_edge" in e for e in errs), errs
    errs = p99_repo(
        tmp_path, "## B\n\np99 445 ns\n", [decl()], entry("tick_upper_edge", "445"), data
    )
    assert any("its edge op is lower_edge/upper_edge" in e for e in errs), errs


# -- edge labels -------------------------------------------------------------------

READ = {"file": "bench/results/h.json", "path": "rows.0.rtt.p99_ns"}


def edged(number, context, op="upper_edge"):
    return {"context": context, "number": number, "compute": {"op": op, "args": [READ]}}


def labels(text, *entries, decls=()):
    m = {
        "computed": [e for e in entries if "compute" in e],
        "measured": [e for e in entries if "compute" not in e],
        "instruments": list(decls),
    }
    return readme_check.check_edge_labels(text, m, REPO)


def test_an_upper_edge_figure_says_so_in_its_own_paragraph():
    e = edged("0.345", "p99 0.345 ms")
    assert labels("## B\n\np99 0.345 ms (a bucket upper edge).\n", e) == []
    errs = labels("## B\n\np99 0.345 ms.\n", e)
    assert any("is a bucket upper edge: say so" in x for x in errs), errs
    elsewhere = "## B\n\nThese are bucket upper edges.\n\np99 0.345 ms.\n"
    assert labels(elsewhere, e) != [], "a label in another paragraph does not count"
    item = "- p99 0.345 ms.\n- the other item's bucket upper edge\n"
    assert labels(item, e) != [], "each list item is its own paragraph"
    assert labels("p99 0.345 ms (a bucket lower edge).\n", edged("0.345", "p99 0.345 ms")) != []


def test_a_table_sentence_carries_the_label_only_when_every_edge_in_the_table_is_upper():
    up1, up2 = edged("0.345", "| a | 0.345 ms |"), edged("1.31", "| b | 1.31 ms |")
    pre = f"{readme_check.TABLE_UPPER}.\n\n| | |\n|---|---|\n"
    assert labels(pre + "| a | 0.345 ms |\n| b | 1.31 ms |\n", up1, up2) == []
    bare = "Some table.\n\n| | |\n|---|---|\n| a | 0.345 ms |\n| b | 1.31 ms |\n"
    assert len(labels(bare, up1, up2)) == 2, "no table sentence: each row needs its label"
    lo = edged("1.24", "| c | 1.24 ms", "lower_edge")
    mixed = pre + "| a | 0.345 ms |\n| b | 1.31 ms |\n| c | 1.24 ms (a bucket lower edge) |\n"
    errs = labels(mixed, up1, up2, lo)
    assert sum("is a bucket upper edge" in x for x in errs) == 2, errs
    unlabelled = pre + "| a | 0.345 ms (bucket upper edge) |\n| c | 1.24 ms |\n"
    errs = labels(unlabelled, up1, lo)
    assert any("reads a bucket lower edge in a table" in x for x in errs), errs
    assert not any("is a bucket upper edge" in x for x in errs), errs


def test_an_entry_with_both_edges_in_an_upper_table_says_lower_edge_in_its_row():
    """A ratio of ours (upper edge) over a baseline (lower edge) holds both ops: it is
    "mixed", never "upper", so the table's upper-edge sentence does not cover it."""
    both = {
        "context": "| r | 1.16 |",
        "number": "1.16",
        "compute": {
            "op": "div",
            "args": [{"op": "upper_edge", "args": [READ]}, {"op": "lower_edge", "args": [READ]}],
        },
    }
    assert readme_check.edge_side(both) == "mixed"
    pre = f"{readme_check.TABLE_UPPER}.\n\n| | |\n|---|---|\n"
    errs = labels(pre + "| r | 1.16 |\n", both)
    assert any("reads a bucket lower edge in a table" in x for x in errs), errs
    ok = pre + "| r | 1.16 (ours at its upper edge over the base's lower edge) |\n"
    assert labels(ok, {**both, "context": "| r | 1.16 (ours"}) == []


def test_a_headline_row_with_a_bare_histogram_read_states_the_resolution_in_its_row():
    m = {
        "context": "| x | p99 0.328 ms |",
        "number": "0.328",
        "file": READ["file"],
        "path": READ["path"],
    }
    hist = decl()
    table = "| | |\n|---|---|\n| x | p99 0.328 ms |\n"
    head = f"## Headline results\n\nThese {RES}.\n\n{table}\n## Next\n"
    errs = labels(head, m, decls=[hist])
    assert any("reads a histogram percentile in a headline row" in x for x in errs), errs
    row = head.replace("| x | p99 0.328 ms |", f"| x | p99 0.328 ms; these {RES} |")
    m2 = {**m, "context": "| x | p99 0.328 ms;"}
    assert labels(row, m2, decls=[hist]) == []
    body = f"## Headline results\n\nNone.\n\n## Body\n\nThese {RES}.\n\n{table}"
    assert labels(body, m, decls=[hist]) == [], "the per-row rule is the headline table's"
    exact = decl("exact", text="nearest_rank(v, 9900)")
    assert labels(head, m, decls=[exact]) == [], "an exact field needs no resolution"


def test_a_lower_edge_sentence_with_no_lower_edge_figure_left_is_stale(tmp_path):
    """Once every percentile in a section is printed from an edge, its sentence saying they
    are lower edges is stale; one bare histogram read keeps it true."""
    up = {
        "context": "p99 0.345 ms",
        "number": "0.345",
        "compute": {"op": "upper_edge", "args": [READ]},
        "scale": 1e-6,
        "favourable": "low",
    }
    stale = f"## B\n\nThese {RES}.\n\np99 0.345 ms (a bucket upper edge)\n"
    errs = p99_repo(tmp_path, stale, [decl()], up)
    assert any("prints none with no edge op" in e for e in errs), errs
    kept = f"## B\n\nThese {RES}.\n\np99 0.328 ms\n"
    assert p99_repo(tmp_path, kept, [decl()]) == []
    other = f"## A\n\nThese {RES}.\n\n## B\n\np99 0.328 ms\n"
    errs = p99_repo(tmp_path, other, [decl()])
    assert any("section '## A" in e and "prints none" in e for e in errs), errs


def test_readme_check_runs_the_edge_checks(tmp_path):
    """Through run(), as the CLI calls it: an unlabelled upper-edge figure is a problem,
    and so is a section that says its percentiles may be lower edges with none left."""
    up = {
        "context": "p99 0.345 ms",
        "number": "0.345",
        "compute": {"op": "upper_edge", "args": [READ]},
        "scale": 1e-6,
        "favourable": "low",
    }
    assert p99_repo(tmp_path, "## B\n\np99 0.345 ms (a bucket upper edge)\n", [decl()], up) == []
    errs = p99_repo(tmp_path, "## B\n\np99 0.345 ms\n", [decl()], up)
    assert any("is a bucket upper edge: say so" in e for e in errs), errs
    maybe = (
        f"## B\n\nThese may be {RES.removeprefix('are ')}.\n\np99 0.345 ms (a bucket upper edge)\n"
    )
    errs = p99_repo(tmp_path, maybe, [decl()], up)
    assert any("prints none with no edge op" in e for e in errs), errs


def test_an_unknown_instrument_needs_may_be(tmp_path):
    unk = {
        "files": ["bench/results/h.json"],
        "instrument": "unknown",
        "chain": "no committed writer",
    }
    errs = p99_repo(tmp_path, f"## A\n\nRTT p99s {RES}.\n\np99 0.328 ms\n", [unk])
    assert any("may be" in e for e in errs), errs
    assert (
        p99_repo(
            tmp_path,
            f"## A\n\nRTT p99s may be {RES.removeprefix('are ')}.\n\np99 0.328 ms\n",
            [unk],
        )
        == []
    )


def test_declarations_cite_real_code(tmp_path):
    ok = f"## A\n\nRTT p99s {RES}.\n\np99 0.328 ms\n"
    errs = p99_repo(tmp_path, ok, [decl(text="h.percentile(50)")])
    assert any("is not in src/loadgen.cpp" in e for e in errs), errs
    errs = p99_repo(tmp_path, ok, [decl(producer=[{"file": "src/nope.cpp", "text": "x"}])])
    assert any("does not exist" in e for e in errs), errs
    errs = p99_repo(tmp_path, ok, [decl(text="nearest_rank(v, 9900)")])
    assert any("must cite a LatencyHistogram percentile() call" in e for e in errs), errs
    errs = p99_repo(tmp_path, ok, [decl(chain="")])
    assert any("needs a 'chain'" in e for e in errs), errs
    errs = p99_repo(tmp_path, ok, [decl("guess")])
    assert any("is not one of" in e for e in errs), errs


def test_a_file_declared_histogram_holds_only_bucket_lower_edges(tmp_path):
    ok = f"## A\n\nRTT p99s {RES}.\n\np99 0.328 ms\n"
    bad = {"rows": [*HIST["rows"], {"arm": "x", "rtt": {"p99_ns": 327681}}]}
    errs = p99_repo(tmp_path, ok, [decl()], data=bad)
    assert any("rows.2.rtt.p99_ns = 327681 is declared histogram" in e for e in errs), errs
    split = [decl(fields=["rows.2.*"], derived=True), decl()]  # an earlier declaration claims it
    assert p99_repo(tmp_path, ok, split, data=bad) == []
    nested = {"rows": [*HIST["rows"], {"arm": "x", "rtt_ns": {"p99": 327681}}]}  # x_ns.pN form
    errs = p99_repo(tmp_path, ok, [decl()], data=nested)
    assert any("rows.2.rtt_ns.p99 = 327681 is declared histogram" in e for e in errs), errs
    nested["rows"][2]["rtt_ns"]["p99"] = 327680
    assert p99_repo(tmp_path, ok, [decl()], data=nested) == []
    nested["rows"][2]["rtt_ms"] = {"p99": 0.328}  # not ns-keyed: no grid to check against
    assert p99_repo(tmp_path, ok, [decl()], data=nested) == []
    ratios = {"rows": HIST["rows"], "ratio": {"rtt_p99_ns": [0.65, 0.66]}}  # per-repeat list
    errs = p99_repo(tmp_path, ok, [decl()], data=ratios)
    assert any("ratio.rtt_p99_ns.0 = 0.65 is declared histogram" in e for e in errs), errs
    exact = [decl("exact", text="nearest_rank(v, 9900)")]  # no lower-edge sentence then
    assert p99_repo(tmp_path, "## A\n\np99 0.328 ms\n", exact, data=bad) == []


def test_a_file_declared_exact_whose_values_are_all_bucket_edges_is_flagged(tmp_path):
    ok = "## A\n\np99 0.328 ms\n"
    edges = {"rows": [{"rtt": {"p99_ns": 327680}} for _ in range(20)]}
    exact = decl("exact", text="nearest_rank(v, 9900)")
    errs = p99_repo(tmp_path, ok, [exact], data=edges)
    assert any("declared exact, but all 20" in e for e in errs), errs
    edges["rows"][3]["rtt"]["p99_ns"] = 327681  # one value off the bucket grid
    assert p99_repo(tmp_path, ok, [exact], data=edges) == []


def test_a_list_of_cpu_models_counts_every_model_it_names(tmp_path):
    """A record keeping its CPUs only as a list (`cpu_models`: one per job) gives every
    listed model to the figures under it, so a paragraph citing it needs a label."""
    from exchange_tools.readme_check import all_cpus, cpu_models_at

    jobs = {"cpu_models": ["Xeon 8370C", "EPYC 7763"], "attribution": {"share": 0.4}}
    assert cpu_models_at(jobs, "attribution.share") == {"Xeon 8370C", "EPYC 7763"}
    assert all_cpus({"runs": [jobs]}) == {"Xeon 8370C", "EPYC 7763"}
    assert cpu_models_at({"cpu_model": ["A", "A"], "x": 1}, "x") == {"A"}
    assert cpu_models_at({"models": ["A", 3], "x": 1}, "x") == set()  # not a list of names
    files = {"bench/results/a.json": jobs}
    m = {
        "measured": [
            {
                "context": "a share of 0.4",
                "number": "0.4",
                "file": "bench/results/a.json",
                "path": "attribution.share",
            }
        ]
    }
    errs = make_repo(tmp_path, "## A\n\nThe split was a share of 0.4.\n", m, files)
    assert any("different CPU models without a label" in e for e in errs), errs
