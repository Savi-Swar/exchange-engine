"""scripts/compete_plan.py: the compete-week workflow's plan step and its input checks."""

import importlib.util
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
    "THINK_MS": "mm=100,noise=100,vanish=100,fix=150,flood=200",
    "FLOOD_BURST": "5",
    "BADFIX_DELAY_S": "0",
    "INCIDENTS_FAIL": "true",
    "HEAD": "0123456789abcdef",
    "DIAG": "0",
    "AB": "0",
}


def outputs(**kw) -> dict[str, str]:
    return dict(line.split("=", 1) for line in cp.plan(ENV | kw))


def test_the_default_week_plans_one_job_per_day():
    o = outputs()
    assert o["days"] == "[0, 1, 2, 3, 4, 5, 6]" and o["n"] == "7"
    assert o["per_day"] == str(-(-100_000_000 // 7)) and o["commit"] == "0123456"
    assert o["badfix_delay_s"] == "0.0" and o["incidents_ok"] == "" and o["diag"] == "0"
    assert '"name": "day-6"' in o["jobs"]


def test_a_diagnostic_run_is_the_ladder_with_incidents_ok():
    o = outputs(DAYS="1", DIAG="1", DAY_SECONDS="600", INCIDENTS_FAIL="false")
    assert o["diag"] == "1" and o["incidents_ok"] == "--incidents-ok"
    assert all(j in o["jobs"] for j in ("day-0-50bots", "day-0-100bots", "day-0-200bots"))
    assert outputs(BADFIX_DELAY_S="120.5")["badfix_delay_s"] == "120.5"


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
