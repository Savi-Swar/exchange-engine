"""scripts/binwake_score.py: the claims of bench/predictions/2026-12-16-binary-wake-per-pass.md."""

from __future__ import annotations

import copy
import importlib.util
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("bws", REPO / "scripts" / "binwake_score.py")
bws = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bws)

WAKE = {"base": "each", "change": "pass"}


def row(arm, first, pair, cpu=2.0, p50=300.0, p99=600.0, sendto=None, write=None, ok=True):
    """One e2e_profile row at 25,000 orders/s; sendto/write are calls per order."""
    r = {
        "arm": arm,
        "first": first,
        "pair": pair,
        "server_args": ["--binary-port", "1", "--binary-wake", WAKE[arm]],
        "elections_during_run": 0,
        "log_reproduced": ok,
        "machine_busy_cores": 2.5,
        "replicas_total": {"cpu": cpu},
        "loadgen": {
            "achieved_rate": 25000.0,
            "errors": 0,
            "status_frames": 0,
            "rtt": {"p50_ns": p50 * 1e3, "p99_ns": p99 * 1e3},
        },
    }
    if sendto is not None:
        n = 25000.0 * 6.0
        r["syscalls"] = {
            "window_s": 6.0,
            "counts": {
                "leader": {
                    "bin-work": {"sendto": round(sendto * n)},
                    "raft-loop": {"write": round(write * n)},
                }
            },
        }
    return r


def runner(model="AMD EPYC 7763 64-Core Processor", ch=None, rc=0):
    """A runner whose change arm takes the values in ch (default: everything holds)."""
    ch = {"cpu": 1.9, "p50": 300.0, "p99": 550.0, "sendto": 0.4, "write": 0.7} | (ch or {})
    base = {"cpu": 2.0, "p50": 300.0, "p99": 600.0}
    un, sc = [], []
    for first in ("base", "change"):
        for pair in (0, 1):
            un.append(row("base", first, pair, **base))
            un.append(row("change", first, pair, ch["cpu"], ch["p50"], ch["p99"]))
        sc.append(row("base", first, 0, **base, sendto=1.0, write=1.2))
        sc.append(row("change", first, 0, ch["cpu"], ch["p50"], ch["p99"],
                      sendto=ch["sendto"], write=ch["write"] * 1.2))  # fmt: skip
    return {"run": 1, "rc": rc, "cpu_model": model, "commit": "x",
            "untraced": {"rows": un}, "syscalls": {"rows": sc}}  # fmt: skip


def held(r):
    return bws.score_runner(r)["held"]


def test_everything_holds_and_pass_becomes_the_default():
    h = held(runner())
    assert h == dict.fromkeys("123456", True)
    s = bws.build({"commit": "x", "runners": [runner(), runner("Intel Xeon 6975P-C")]})
    assert s["claims"]["4"]["runners"] == 1  # claim 4 is the EPYC 7763's alone
    assert s["pass_becomes_default"] is True


def test_claim_bounds():
    assert held(runner(ch={"sendto": 0.61}))["1"] is False
    assert held(runner(ch={"sendto": 0.60}))["1"] is True
    assert held(runner(ch={"write": 0.81}))["2"] is False
    assert held(runner(ch={"cpu": 1.95}))["3"] is False  # 0.975
    assert held(runner(ch={"p99": 576.0}))["4"] is False  # 0.96
    assert held(runner(ch={"p50": 316.0}))["5"] is False  # 1.053
    assert held(runner(ch={"p99": 666.0}))["5"] is False  # 1.11
    assert held(runner("Intel Xeon 6975P-C"))["4"] is None


def test_claim_1_needs_each_at_0_94_or_more():
    r = runner()
    for x in r["syscalls"]["rows"]:
        if x["arm"] == "base":
            x["syscalls"]["counts"]["leader"]["bin-work"]["sendto"] = round(0.93 * 25000 * 6)
    assert held(r)["1"] is False


def test_a_ratio_must_hold_in_each_run_order():
    r = runner()
    for x in r["untraced"]["rows"]:
        if x["arm"] == "change" and x["first"] == "change":
            x["replicas_total"]["cpu"] = 2.0
    assert held(r)["3"] is False


def test_one_unsound_run_fails_claim_6():
    for edit in (
        lambda x: x["loadgen"].update(errors=1),
        lambda x: x["loadgen"].update(status_frames=2),
        lambda x: x.update(elections_during_run=1),
        lambda x: x.update(log_reproduced=False),
        lambda x: x.update(server_args=["--binary-wake", "each"]),
    ):
        r = runner()
        edit(r["syscalls"]["rows"][3])
        assert held(r)["6"] is False
    assert held(runner(rc=1))["6"] is False
    r = runner()
    del r["untraced"]["rows"][0]
    assert held(r)["6"] is False


def test_the_default_needs_claims_1_3_5_6_on_every_runner():
    good = runner()
    for ch in ({"sendto": 0.7}, {"cpu": 2.0}, {"p50": 330.0}):
        s = bws.build({"commit": "x", "runners": [good, runner(ch=ch)]})
        assert s["pass_becomes_default"] is False
    s = bws.build({"commit": "x", "runners": [good, runner(ch={"write": 0.9, "p99": 590.0})]})
    assert s["pass_becomes_default"] is True  # claims 2 and 4 do not decide it
    bad = copy.deepcopy(good)
    bad["rc"] = 1
    assert bws.build({"commit": "x", "runners": [good, bad]})["pass_becomes_default"] is False


def test_the_committed_summary_is_what_the_committed_result_gives():
    """The committed pair: an edit to either file, or to a verdict rule, fails here."""
    src = REPO / "bench" / "results" / "binwake-ab-gha-49837980341-20261216.json"
    assert bws.main(["binwake_score.py", "check", str(src)]) == 0
