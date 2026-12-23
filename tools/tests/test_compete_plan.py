"""scripts/compete_plan.py: the compete-week workflow's plan step and its input checks."""

import importlib.util
import json
from pathlib import Path

import pytest

_SRC = Path(__file__).resolve().parents[2] / "scripts" / "compete_plan.py"
_spec = importlib.util.spec_from_file_location("compete_plan", _SRC)
cp = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cp)

# The workflow's defaults for a dispatched week.
ENV = {
    "DAYS": "7",
    "BOTS": "200",
    "TARGET": "100000000",
    "DAY_SECONDS": "18000",
    "TICK_MS": "50",
    "SEED": "1",
    "HOST_IMPL": "cpp",
    "THINK_MS": "mm=150,noise=150,vanish=150,fix=225,flood=300",
    "FLOOD_BURST": "5",
    "BADFIX_DELAY_S": "300",
    "INCIDENTS_FAIL": "true",
    "HEAD": "0123456789abcdef",
    "DIAG": "0",
    "AB": "0",
    "PARTS": "1",
    "UNIT": "messages",
}


def outputs(**kw) -> dict[str, str]:
    return dict(line.split("=", 1) for line in cp.plan(ENV | kw))


def test_env_is_the_workflows_defaults():
    # A dispatched week takes each input's `default:`; a label run has empty inputs and
    # takes the plan step's `X: ${{ inputs.x || 'default' }}` fallback. Both must be ENV.
    import re

    wf = (_SRC.parents[1] / ".github" / "workflows" / "compete-week.yml").read_text()
    fallbacks = {
        name: (key, value)
        for key, name, value in re.findall(
            r"^\s+([A-Z_]+): \$\{\{ inputs\.(\w+) \|\| '([^']*)' \}\}$", wf, re.M
        )
    }
    inputs = dict(
        re.findall(r'^\s+(\w+):\s*\{ description: "[^"]*", default: "([^"]*)" \}$', wf, re.M)
    )
    assert fallbacks and inputs, "no defaults found in compete-week.yml"
    for name, (key, value) in fallbacks.items():
        assert ENV[key] == value, (key, value)
        assert inputs.get(name) == value, (name, inputs.get(name), value)
    # the badfix cases start 5 minutes in, after the bots' launch (run 48212054141 day 5)
    assert fallbacks["badfix_delay_s"] == ("BADFIX_DELAY_S", "300")


def test_the_default_week_plans_one_job_per_day():
    o = outputs()
    assert o["days"] == "[0, 1, 2, 3, 4, 5, 6]" and o["n"] == "7"
    assert o["per_day"] == str(-(-100_000_000 // 7)) and o["commit"] == "0123456"
    assert o["badfix_delay_s"] == "300.0" and o["incidents_ok"] == "" and o["diag"] == "0"
    assert '"name": "day-6"' in o["jobs"]


def test_a_diagnostic_run_is_the_ladder_with_incidents_ok():
    o = outputs(DAYS="1", DIAG="1", DAY_SECONDS="600", INCIDENTS_FAIL="false")
    assert o["diag"] == "1" and o["incidents_ok"] == "--incidents-ok"
    assert all(j in o["jobs"] for j in ("day-0-50bots", "day-0-100bots", "day-0-200bots"))
    assert outputs(BADFIX_DELAY_S="120.5")["badfix_delay_s"] == "120.5"


def test_an_ab_run_is_one_200_bot_job_marked_ab_and_skips_the_merge():
    o = outputs(DAYS="1", AB="1")
    assert json.loads(o["jobs"]) == [{"day": 0, "bots": 200, "name": "ab-200bots", "ab": 1}]
    # the merge job runs only when diag is 0: neither the ladder nor an A/B run merges
    assert o["diag"] == "1"
    # no other kind of run marks its jobs as the A/B one
    for other in (outputs(), outputs(DAYS="1", DIAG="1")):
        assert [j["ab"] for j in json.loads(other["jobs"])] == [0] * len(json.loads(other["jobs"]))
    # the ladder wins when both are asked for
    assert "day-0-50bots" in outputs(DAYS="1", DIAG="1", AB="1")["jobs"]


def test_the_week_runs_the_number_of_bots_it_was_given():
    o = outputs(DAYS="2", BOTS="120")
    assert [(j["day"], j["bots"], j["name"]) for j in json.loads(o["jobs"])] == [
        (0, 120, "day-0"),
        (1, 120, "day-1"),
    ]
    assert o["bots"] == "120"


@pytest.mark.parametrize("bad", ["-1", "nan", "inf", "-inf"])
def test_a_badfix_delay_must_be_a_finite_time_of_zero_or_more(bad):
    with pytest.raises(SystemExit, match="badfix_delay_s"):
        cp.plan(ENV | {"BADFIX_DELAY_S": bad})


@pytest.mark.parametrize(
    ("key", "value", "match"),
    [
        ("HOST_IMPL", "java", "host_impl"),
        ("THINK_MS", "mm=fast", "think_ms"),
        ("INCIDENTS_FAIL", "maybe", "incidents_fail"),
        ("DAY_SECONDS", "20000", "job timeout"),
    ],
)
def test_every_other_checked_input_is_refused_by_name(key, value, match):
    with pytest.raises(SystemExit, match=match):
        cp.plan(ENV | {key: value})


def test_a_week_in_parts_chains_a_second_job_per_day_closing_on_new_orders():
    o = outputs(DAYS="2", PARTS="2", UNIT="new_orders")
    assert o["parts"] == "2" and o["unit"] == "new_orders"
    assert [j["name"] for j in json.loads(o["jobs"])] == ["day-0", "day-1"]
    assert [(j["day"], j["name"]) for j in json.loads(o["jobs2"])] == [
        (0, "day-0-part1"),
        (1, "day-1-part1"),
    ]
    assert o["day_orders"] == f"--day-orders {-(-100_000_000 // 2)}"
    # one part per day by default: no second matrix, the day closes on messages
    o = outputs()
    assert (o["parts"], o["jobs2"], o["unit"], o["day_orders"]) == ("1", "[]", "messages", "")


def test_seven_days_close_on_a_share_that_reaches_the_target():
    # 100M / 7 is not whole: each day closes at the share rounded up, so the week's
    # targets reach 100M (rounding down would leave the week 2 orders short)
    o = outputs(PARTS="2", UNIT="new_orders")
    n = int(o["day_orders"].split()[1])
    assert n == 14_285_715 and 7 * n >= 100_000_000 > 7 * (n - 1)
    assert len(json.loads(o["jobs"])) == len(json.loads(o["jobs2"])) == 7
    # one day of a week (the exploratory day): the whole target
    assert outputs(DAYS="1", TARGET="14285715", UNIT="new_orders")["day_orders"] == (
        "--day-orders 14285715"
    )


@pytest.mark.parametrize(
    ("kw", "match"),
    [
        ({"PARTS": "3"}, "parts"),
        ({"PARTS": "2", "DIAG": "1", "DAYS": "1"}, "full week only"),
        ({"PARTS": "2", "AB": "1", "DAYS": "1"}, "full week only"),
        ({"PARTS": "2", "HOST_IMPL": "python"}, "host_impl cpp"),
        ({"UNIT": "orders"}, "unit"),
    ],
)
def test_parts_and_unit_are_checked(kw, match):
    with pytest.raises(SystemExit, match=match):
        cp.plan(ENV | kw)
