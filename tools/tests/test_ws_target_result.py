"""The committed websocket fan-out target run: `ws_target_score.py check` recomputes it from
the runners' raw files, the verdicts and figures that the outcome in
bench/predictions/2026-12-25-ws-target.md and the README quote are the ones it holds, and
the prediction as pushed is still a byte prefix of the file."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import re
import sys
from pathlib import Path

from exchange_tools.rounding import fmt

REPO = Path(__file__).resolve().parents[2]
FILE = REPO / "bench/results/ws-target-score-20261225.json"
PRED = REPO / "bench/predictions/2026-12-25-ws-target.md"
spec = importlib.util.spec_from_file_location(
    "ws_target_score", REPO / "scripts" / "ws_target_score.py"
)
ws = importlib.util.module_from_spec(spec)
sys.modules["ws_target_score"] = ws
spec.loader.exec_module(ws)

D = json.loads(FILE.read_text())
PIN = "d0d34625d859c9d4b8bd6c62612e7e83137ca2e2"
# dispatch order, with GitHub's created and updated (completed) times, 2026-12-25 UTC
RUNS = [
    ("51827127530", "18:11:01", "18:14:17"),
    ("51827775394", "18:16:14", "18:19:51"),
    ("51828414654", "18:21:27", "18:24:34"),
    ("51829067914", "18:26:42", "18:30:01"),
    ("51829709317", "18:31:54", "18:34:59"),
    ("51830350172", "18:37:07", "18:40:10"),
    ("51830973045", "18:42:19", "18:45:33"),
    ("51831603179", "18:47:32", "18:50:32"),
]
# per runner, in dispatch order: CPU, new_w4c3 p99 and old_w4c3 p99 (worst of 3, ms)
# The frozen outcome's table rounds to nearest; the README's rounds against the engine.
TABLE_OUTCOME = [
    ("Xeon Platinum 8573C", "4.320", "4.360"),
    ("Xeon 6975P-C", "3.297", "3.444"),
    ("Xeon 6973P-C", "2.603", "2.889"),
    ("EPYC 7763", "6.101", "5.752"),
    ("EPYC 9V45", "4.697", "4.793"),
    ("EPYC 9V45", "4.249", "4.194"),
    ("Xeon Platinum 8573C", "3.613", "3.741"),
    ("EPYC 9V45", "4.546", "4.128"),
]
TABLE = [
    # the new path's p99 rounds up, the original's (the baseline) down
    ("Xeon Platinum 8573C", "4.321", "4.359"),
    ("Xeon 6975P-C", "3.297", "3.444"),
    ("Xeon 6973P-C", "2.604", "2.889"),
    ("EPYC 7763", "6.101", "5.751"),
    ("EPYC 9V45", "4.697", "4.793"),
    ("EPYC 9V45", "4.249", "4.193"),
    ("Xeon Platinum 8573C", "3.614", "3.741"),
    ("EPYC 9V45", "4.546", "4.127"),
]
PUSHED_BYTES = 14300
K4 = "4_new_cpu_per_delivery_at_least_0_90x_in_each_order"
PUSHED_SHA256 = "807866dcac4856aec61d62b13b351e5db0f0f5e8cd52624069afcd10a923dcd7"


def gaps() -> tuple[str, str]:
    """Shortest and longest wait from a run's completion to the next run's creation."""

    def sec(t):
        h, m, x = map(int, t.split(":"))
        return 3600 * h + 60 * m + x

    g = [sec(RUNS[i + 1][1]) - sec(RUNS[i][2]) for i in range(len(RUNS) - 1)]
    assert all(x > 0 for x in g)  # each created after the previous completed
    return tuple(f"{x // 60} min {x % 60} s" for x in (min(g), max(g)))


def where(p99_us, lo_ms, hi_ms) -> str:
    return "inside" if lo_ms * 1000 <= p99_us <= hi_ms * 1000 else "outside"


def low_cpu_pairs():
    return [
        (i, p["repeat"], p["cpu_ratio"])
        for i, r in enumerate(D["runners"])
        for p in r["pairs"]
        if p["cpu_ratio"] < ws.CPU_RATIO_MIN
    ]


def higher_runners():
    return [r for r in D["runners"] if r["p99_us"] > r["old_p99_us"]]


LIMITS = [
    "loopback, one runner (the shard, the gateway, the order sender and the 1,000 subscribers "
    "share one runner's 4 vCPUs, with no network hop)",
    "one process of subscribers with 3 reader threads",
    "not the 12-12 image (those runs were on `ubuntu-24.04`, these on `ubuntu-latest`, "
    "Ubuntu 26.04, with a newer kernel)",
    "the 8 runners are a sample of the runners drawn on one day, not a guarantee for any host.",
]


COUNT = r"([1-8]|one|two|three|four|five|six|seven|eight)"
NEAR_MISS = [
    re.compile(rf"\b{COUNT} of (the )?8 runners (was |were )?under 2 ms", re.I),
    re.compile(rf"under 2 ms on {COUNT} of (the )?8 runners", re.I),
]


def near_miss(text: str) -> list[str]:
    """Claim 1 is all 8 or missed: any count of runners under 2 ms other than 0 reads as a
    near miss."""
    return [m.group(0) for r in NEAR_MISS for m in r.finditer(text)]


def test_near_miss_guard():
    for bad in (
        "One of 8 runners was under 2 ms.",
        "Under 2 ms on 1 of 8 runners.",
        "7 of the 8 runners were under 2 ms",
        "under 2 ms on three of 8 runners",
    ):
        assert near_miss(bad), bad
    for ok in ("under 2 ms on 0 of 8 runners", "0 of 8 runners were under 2 ms"):
        assert not near_miss(ok), ok


def test_check_recomputes_the_committed_file():
    assert ws.main(["check", str(FILE)]) == 0
    assert ws.score(D["raw"], D["commit"]) == {k: v for k, v in D.items() if k != "raw"}


def test_eight_runs_at_the_pin_claim_1_missed_claims_2_to_5_held():
    assert D["commit"] == PIN
    assert D["run_ids"] == [r for r, _, _ in RUNS] == sorted(D["raw"])
    for run, e in D["raw"].items():
        assert e["folder"].startswith(f"offload-{run}-")
        assert e["offload"]["rc"] == 0 and e["offload"]["commit"] == PIN
        assert e["wstarget"]["commit"] == PIN
        assert str(e["wstarget"]["ci"]["github_run_id"]) == run
    assert (D["dispatched"], D["complete"], D["under_target"], D["old_under_target"]) == (
        8,
        True,
        0,
        0,
    )
    assert {k: c["held"] for k, c in D["claims"].items()} == {
        "1_all_8_under_2ms_row_met": False,
        "2_no_runner_under_2ms": True,
        "3_new_p99_no_worse_in_each_order": True,
        "4_new_cpu_per_delivery_at_least_0_90x_in_each_order": True,
        "5_every_run_complete": True,
    }
    assert D["worst_runner"] == {
        "run": "51829067914",
        "cpu_model": "AMD EPYC 7763 64-Core Processor",
        "p99_us": 6100.99,
    }


def test_quoted_runner_figures_and_medians():
    assert [r["run"] for r in D["runners"]] == [r for r, _, _ in RUNS]
    for r, (cpu, new, old), (_, new_o, old_o) in zip(
        D["runners"], TABLE, TABLE_OUTCOME, strict=True
    ):
        assert r["valid"] and not r["under_target"] and not r["old_under_target"]
        assert cpu.split()[-1].lower() in r["cpu_model"].lower()
        assert fmt(r["p99_us"] / 1000, 3, "low") == new
        assert fmt(r["old_p99_us"] / 1000, 3, "high") == old
        assert f"{r['p99_us'] / 1000:.3f}" == new_o and f"{r['old_p99_us'] / 1000:.3f}" == old_o
        assert r["p99_us"] == max(r["exact_p99_us"][ws.NEW])
        assert r["old_p99_us"] == max(r["exact_p99_us"][ws.OLD])
    best = min(D["runners"], key=lambda r: r["p99_us"])
    assert (best["run"], best["cpu_model"]) == ("51828414654", "Intel(R) Xeon(R) 6973P-C")
    assert len(D["cpu_models"]) == 5
    p99 = D["claims"]["3_new_p99_no_worse_in_each_order"]["median_ratio"]
    cpu = D["claims"]["4_new_cpu_per_delivery_at_least_0_90x_in_each_order"]["median_ratio"]
    assert {o: round(v, 3) for o, v in p99.items()} == {"old_first": 0.975, "new_first": 0.966}
    assert {o: round(v, 3) for o, v in cpu.items()} == {"old_first": 0.959, "new_first": 0.963}


def test_unscored_observations():
    """New path's p99 above the original's on 3 runners; 2 of 24 paired CPU ratios under
    0.90 (claim 4 is scored on the order medians, not on single pairs)."""
    higher = [r["run"] for r in D["runners"] if r["p99_us"] > r["old_p99_us"]]
    assert higher == ["51829067914", "51830350172", "51831603179"]
    pairs = [(r["run"], p) for r in D["runners"] for p in r["pairs"]]
    assert len(pairs) == 24
    low = [(run, p["repeat"], round(p["cpu_ratio"], 3)) for run, p in pairs if p["cpu_ratio"] < 0.9]
    assert low == [("51828414654", 0, 0.889), ("51830973045", 1, 0.896)]


def test_every_run_complete_and_at_the_offered_rate():
    runs = [x for e in D["raw"].values() for x in e["wstarget"]["runs"]]
    assert len(runs) == 48
    for x in runs:
        assert (x["subscribers"], x["deliveries"], x["offered_rate"]) == (1000, 3_000_000, 100)
        assert x["complete"] and x["dropped_subscribers"] == 0 and not x["sender_saturated"]
        assert x["exit_code"] == 0 and x["errors"] == 0


def test_prediction_is_a_byte_prefix_and_the_outcome_follows_it():
    data = PRED.read_bytes()
    assert hashlib.sha256(data[:PUSHED_BYTES]).hexdigest() == PUSHED_SHA256
    tail = data[PUSHED_BYTES:].decode()
    assert tail.startswith("\n## Outcome (2026-12-25, written after the run)\n")
    flat = " ".join(tail.split())
    assert "**Claim 1 MISSED.**" in flat and "0 of 8 runners were under 2 ms" in flat
    assert "(forecast 0.02)" in flat
    assert f"`{PIN}`" in flat
    assert "issuecomment-8072643981" in flat and "issuecomment-8072666955" in flat
    assert "no later than 20:00Z" in flat and "Only offload's exit 75" in flat
    rows = [ln for ln in tail.splitlines() if re.match(r"\| [1-8] +\| \d{11} ", ln)]
    assert len(rows) == 8
    for i, (ln, (run, created, done), (cpu, new, old)) in enumerate(
        zip(rows, RUNS, TABLE_OUTCOME, strict=True)
    ):
        cells = [c.strip() for c in ln.strip("|").split("|")]
        assert cells == [str(i + 1), run, created, done, cpu, new, old]
    assert not near_miss(flat)
    assert "first run was created at 18:11:01Z" in flat
    assert "last completed at 18:50:32Z" in flat
    assert "0 to 2 other exchange offload runs were in flight" in flat
    assert "**Expected figures (not scored).**" in flat
    # the pushed addendum's quoted figures, each derived from the result or the run times
    lo, hi = gaps()
    assert f"{lo} to {hi} later." in flat
    r6975, r7763 = D["runners"][1], D["runners"][3]
    assert (
        f"The Xeon 6975P-C runner ({r6975['p99_us'] / 1000:.3f} ms) was "
        f"{where(r6975['p99_us'], 2.8, 3.6)} its 2.8 to 3.6 ms band and the EPYC 7763 runner "
        f"({r7763['p99_us'] / 1000:.3f} ms) {where(r7763['p99_us'], 5.5, 6.9)} its 5.5 to 6.9 "
        "ms band; the worst runner was the EPYC 7763."
    ) in flat
    assert D["worst_runner"]["run"] == r7763["run"]
    p99m = D["claims"]["3_new_p99_no_worse_in_each_order"]["median_ratio"].values()
    cpum = D["claims"][K4]["median_ratio"].values()
    assert all(0.95 <= x <= 1.05 for x in p99m) and all(0.95 <= x <= 1.02 for x in cpum)
    assert "The median paired ratios were inside their bands" in flat
    hr = higher_runners()
    n9v45 = sum("9V45" in r["cpu_model"] for r in D["runners"])
    h9v45 = sum("9V45" in r["cpu_model"] for r in hr)
    assert [r["cpu_model"] for r in hr if "9V45" not in r["cpu_model"]] == [
        "AMD EPYC 7763 64-Core Processor"
    ]
    words = {2: "two", 3: "three"}
    assert (
        f"`new_w4c3`'s p99 was higher than `old_w4c3`'s on {len(hr)} of the 8 runners (the EPYC "
        f"7763 and {words[h9v45]} of the {words[n9v45]} EPYC 9V45)."
    ) in flat
    (i0, rep0, c0), (i1, rep1, c1) = low_cpu_pairs()
    assert (
        f"Two of the 24 paired CPU ratios were below 0.90 ({c0:.3f}, {TABLE[i0][0]}, repeat "
        f"{rep0}; {c1:.3f}, dispatch {i1 + 1}'s {TABLE[i1][0]}, repeat {rep1})"
    ) in flat
    # the claims table: forecast beside each verdict, claim 1 MISSED, the rest held
    claims = [
        [c.strip() for c in ln.strip("|").split("|")]
        for ln in tail.splitlines()
        if re.match(r"\| [1-5] +\| [A-Z`]", ln)
    ]
    assert [(c[0], c[2]) for c in claims] == [
        ("1", "0.02"),
        ("2", "0.70"),
        ("3", "0.35"),
        ("4", "0.80"),
        ("5", "0.85"),
    ]
    assert claims[0][3] == "**MISSED**: 0 of 8 under"
    assert all(c[3].startswith("held") for c in claims[1:])
    for k in ("3_new_p99_no_worse_in_each_order", K4):
        m = D["claims"][k]["median_ratio"]
        assert f"{m['old_first']:.3f} (`old_first`), {m['new_first']:.3f} (`new_first`)" in flat


def test_readme_leads_with_missed_and_gives_no_pass_count():
    text = (REPO / "README.md").read_text()
    row = next(ln for ln in text.splitlines() if "over the **websocket gateway**" in ln)
    verdict = row.split(" | ")[1]
    assert verdict.startswith("**MISSED**: the claim that every runner is under 2 ms was not held")
    assert f"(forecast 0.02); under 2 ms on {D['under_target']} of 8 runners." in verdict
    assert "2.604 ms on a Xeon 6973P-C to 6.101 ms on an EPYC 7763" in verdict
    flat = " ".join(text.split())
    assert "**Websocket fan-out on 8 runners, pre-registered (2026-12-25): MISSED.**" in text
    for cpu, new, old in TABLE:
        assert re.search(rf"\| {re.escape(cpu)} +\| {new} ms +\| {old} ms +\|", text)
    # the order medians, old_first then new_first, as the scorer holds them
    med = [D["claims"][k]["median_ratio"] for k in ("3_new_p99_no_worse_in_each_order", K4)]
    p99, cpu = (f"{fmt(m['old_first'], 3, 'low')} and {fmt(m['new_first'], 3, 'low')}" for m in med)
    assert f"median paired ratio of {p99} in the two run orders (forecast 0.35)" in flat
    assert f"median paired ratio of {cpu} (forecast 0.80)" in flat
    assert "Expected figures (not scored):" in flat
    assert "2 of the 24 paired CPU ratios were below 0.90 (0.889 and 0.897)" in flat
    assert "claim 4 is scored on the median of each run order" in flat
    assert "No cause is claimed for any difference between runners." in flat
    # the README's own derived figures and the prediction's four limits
    assert (
        f"the new path's p99 was higher than the original's on {len(higher_runners())} of them"
        in flat
    )
    low = low_cpu_pairs()
    assert (
        f"{len(low)} of the 24 paired CPU ratios were below 0.90 ("
        + " and ".join(fmt(c, 3, "low") for _, _, c in low)
        + ")"
        in flat
    )
    assert "Limits, as the prediction lists them: " + "; ".join(LIMITS) in flat
    # claim 1 is all 8 or missed: no near-miss count, no moving the clients elsewhere
    assert not near_miss(flat)
    assert "under 2 ms on 0 of 8 runners (forecast 0.02)" in flat
    assert not re.search(r"clients? (must|should) (move|run) (to|on) other machines", flat)
