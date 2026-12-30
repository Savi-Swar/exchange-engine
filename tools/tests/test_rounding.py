"""Measured figures round against the engine; readme-check enforces it per measured entry."""

from __future__ import annotations

import json
import re
from decimal import Decimal

import pytest

from exchange_tools.readme_check import NUM, lookup, prose, rounding_error, run
from exchange_tools.rounding import DIRECTIONS, fmt, is_exact, rounded, scaled
from tests.test_readme_check import REPO, SITE, copy_repo_docs


def test_each_direction_rounds_against_the_engine():
    assert rounded(2.88826, 2, "high") == Decimal("2.88")  # a rate: down
    assert rounded(0.2541, 3, "low") == Decimal("0.255")  # a latency: up
    assert rounded(-0.0853, 3, "small") == Decimal("-0.086")  # a signed error: away from zero
    assert rounded(0.0853, 3, "small") == Decimal("0.086")
    assert rounded(36.837, 2, "none") == Decimal("36.84")  # not the engine's: nearest
    assert rounded(148794.988587, 0, "high") == Decimal("148794")


def test_short_decimals_are_not_pushed_off_by_binary_error():
    # 0.29 * 100 is 28.999999999999996 in binary; the figure 0.29 is exact and stays 0.29
    assert is_exact(0.29, 2)
    assert rounded(0.29, 2, "high") == Decimal("0.29")
    assert rounded(0.29, 2, "low") == Decimal("0.29")
    assert rounded(1.1, 1, "low") == Decimal("1.1")
    assert not is_exact(0.291, 2)


def test_scaling_is_done_in_decimal():
    """Verifier 3 on PR 243: float 100000 * 1e-6 is 0.09999999999999999, which floored to
    0.099 on 24 handoff entries that are exactly 100,000 orders/s."""
    assert 100000 * 1e-6 != 0.1  # the float trap itself
    assert scaled(100000, 1e-6) == Decimal("0.1")
    assert fmt(scaled(100000, 1e-6), 3, "high") == "0.100"
    assert scaled(150000, 1 / 3) == 50000  # a scale with no exact decimal still lands on 50,000
    assert scaled(172.0, 1e-3) == Decimal("0.172") and scaled(42410, 1e-3) == Decimal("42.41")
    # a median stored with one ulp of float error is the decimal it was computed from
    assert fmt(scaled(3.9459999999999997), 3, "high") == "3.946"
    assert fmt(scaled(1.9540000000000002), 3, "low") == "1.954"
    e = {"number": "0.100", "scale": 1e-06, "favourable": "high"}
    assert rounding_error(e, 100000) is None
    assert rounding_error(dict(e, number="0.099"), 100000) == "!="


def test_fmt_prints_the_rounded_figure():
    assert fmt(1965.4, 0, "low", grouping=True) == "1,966"
    assert fmt(0.2541, 3, "low") == "0.255"
    assert fmt(99.96, 1, "low") == "100.0"
    with pytest.raises(ValueError):
        fmt(1.0, 1, "up")
    assert DIRECTIONS == ("high", "low", "small", "none")


def entry(number, tag=None, **kw):
    e = {"context": "x", "number": number, "file": "f", "path": "p", **kw}
    if tag:
        e["favourable"] = tag
    return e


def test_rounding_error_cases():
    assert rounding_error(entry("0.255", "low"), 0.2541) is None
    assert "rounds the engine's way" in rounding_error(entry("0.254", "low"), 0.2541)
    assert rounding_error(entry("2.88", "high"), 2.88826) is None
    assert "rounds the engine's way" in rounding_error(entry("2.89", "high"), 2.88826)
    assert "tag it favourable" in rounding_error(entry("2.89"), 2.88826)
    assert rounding_error(entry("3"), 3.0) is None  # exact: no tag needed
    assert rounding_error(entry("2.70"), 2.7) is None
    assert rounding_error(entry("7.5"), 7.0) == "!="  # stale, whatever the tag
    assert rounding_error(entry("7.5", "low"), 7.0) == "!="
    assert "needs a reason" in rounding_error(entry("36.84", "none"), 36.837)
    assert rounding_error(entry("36.84", "none", reason="the tunnel's own ping"), 36.837) is None
    assert "not one of" in rounding_error(entry("1.0", "up"), 1.04)
    # '0.18 ms under' the probe: printed negated, more 'under' favours the engine, so it rounds down
    assert rounding_error(entry("0.18", "high", scale=-1), -0.185645) is None
    assert "rounds the engine's way" in rounding_error(entry("0.19", "high", scale=-1), -0.185645)


def test_a_planted_favourable_rounding_fails(tmp_path):
    """Mutant: one latency printed rounded down, to nearest, in the engine's favour (what the
    README did before the rule) must fail the check."""
    readme, manifest, results = copy_repo_docs(tmp_path)
    m = json.loads(manifest.read_text())
    body = prose(readme.read_text())
    for e in m["measured"]:
        if e.get("favourable") != "low" or "," in e["number"] or "." not in e["number"]:
            continue
        ctx = re.sub(r"\s+", " ", e["context"])
        if body.count(ctx) != 1 or [t.group(0) for t in NUM.finditer(ctx)].count(e["number"]) != 1:
            continue
        d = len(e["number"].split(".")[1])
        value = lookup(json.loads((REPO / e["file"]).read_text()), e["path"]) * e.get("scale", 1.0)
        planted = fmt(value, d, "high")
        if planted == fmt(value, d, "none"):  # nearest would have printed the favourable figure
            break
    else:
        pytest.fail("no single-use 'low' entry whose nearest rounding is the favourable one")
    new_ctx = e["context"].replace(e["number"], planted)
    readme.write_text(readme.read_text().replace(e["context"], new_ctx))
    for x in m["measured"] + m["literal"]:
        if x["context"] == e["context"]:
            x["context"] = new_ctx
    e["number"] = planted
    manifest.write_text(json.dumps(m))
    errs = run(readme, results, manifest, SITE)
    assert any(f"measured '{planted}'" in x and "rounds the engine's way" in x for x in errs), errs


def test_an_untagged_rounded_entry_fails(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    m = json.loads(manifest.read_text())
    e = next(x for x in m["measured"] if x.get("favourable") in ("high", "low"))
    del e["favourable"]
    manifest.write_text(json.dumps(m))
    errs = run(readme, results, manifest, SITE)
    assert any("tag it favourable" in x for x in errs), errs


def test_every_none_says_why():
    m = json.loads((REPO / "readme-numbers.json").read_text())
    nones = [e for e in m["measured"] if e.get("favourable") == "none"]
    assert nones and all(len(e.get("reason", "")) >= 20 for e in nones)


def test_the_review_table_lists_every_tagged_entry():
    from exchange_tools.readme_check import favourable_table

    m = json.loads((REPO / "readme-numbers.json").read_text())
    tagged = [e for e in m["measured"] if "favourable" in e]
    lines = favourable_table(m, REPO).splitlines()
    assert len(lines) == 2 + len(tagged)
    assert sum(ln.startswith("| none |") for ln in lines) == sum(
        e["favourable"] == "none" for e in tagged
    )


def _tag_rule(e: dict) -> str | None:
    """The tag a claim-backing figure must carry (Verifier 3 on PR 243, items 2 and 3)."""
    f, p = e["file"], e["path"]
    if "cost-per-million" in f and "_share." in p:
        # 'depends mostly on how busy it is, not on the engine': the engine's compute share
        # rounds up, the fixed and data shares down
        return "low" if "compute_share" in p else "high"
    effect = (
        "on_through.fill_rate_minus_truth",
        "c2_on_through_pessimistic.fill_rate_minus_truth.value",
    )
    if "fill-grade" in f and p.endswith(effect):
        # held claim 2's effect is negative, printed as a magnitude (scale -1): toward zero;
        # its 95% interval stays widened
        return "high"
    queue_none = ("queue_none.pnl_error_h60.value", "pnl_error_ticks.queue_none")
    if "fill-grade" in f and p.endswith(queue_none):
        # "queue_none is ... the most pessimistic queue model in P&L" and claim 3's "the largest
        # absolute P&L error ... is queue_none's": its P&L error rounds toward zero, against both
        # (claim 3's miss rests on queue_all's interval including 0, not on this point)
        return "high"
    if p.endswith(("fill_share_of_truth", "mu_lo_over_model_error", "inproc_p99_share_of_rtt_p99")):
        return "low"
    return None


def test_claim_backing_figures_round_against_the_claim():
    """A figure a held claim or a stated conclusion rests on rounds against it; a signed
    effect that supports a held claim rounds toward zero, never away from it."""
    m = json.loads((REPO / "readme-numbers.json").read_text())
    ruled = [(e, _tag_rule(e)) for e in m["measured"] if _tag_rule(e)]
    assert len(ruled) == 32
    wrong = [
        (e["number"], e["path"], e.get("favourable")) for e, t in ruled if e.get("favourable") != t
    ]
    assert not wrong, wrong
    flat = " ".join((REPO / "README.md").read_text().split())
    assert "on_through's fill rate minus truth's is −0.085" in flat  # -0.0853, toward zero
    assert "on_through's fill rate minus truth's is −0.182" in flat  # -0.18219
    assert "it fills at 0.0010 of truth's rate" in flat  # 0.00094, against the claim
    assert "its P&L error is −0.025 ticks" in flat  # BX queue_none -0.02594, toward zero
    assert "the four queue models is queue_none's (−0.025), not queue_all's (0.006)" in flat
    assert (
        "the four queue models is queue_none's (0.014), not queue_all's (0.003)" in flat
    )  # 0.01409


# Echo-only figures the README reads as the control (matching = engine - echo, "the tail is
# gRPC"): (file name prefix, JSON path). Ranges that mix engine and echo runs are not here.
ECHO_CONTROL = {
    ("e2e-2026-12-04T025234", "echo_summary.rtt_p99_ns"),
    ("e2e-2026-12-04T025610", "echo_summary.rtt_p99_ns"),
    ("e2eladder-gha-48606489503", "rows.1.echo_summary.rtt_p99_ns"),
    ("m4-3shard-grpc-clients-20261217", "scored.ranges.cb1conn.echo.rtt_p99_us.0"),
    ("m4-3shard-grpc-clients-20261217", "scored.ranges.cb1conn.echo.rtt_p99_us.1"),
    ("m4-3shard-grpc-quiet-20261224", "scored.ranges.cb1conn.echo.rtt_p99_ns.0"),
    ("m4-3shard-grpc-quiet-20261224", "scored.ranges.cb1conn.echo.rtt_p99_ns.1"),
    ("m4-3shard-grpc-sleep-20261227", "scored.runs.2.response_p99_ns"),
    ("m4-3shard-grpc-sleep-20261227", "scored.runs.10.response_p99_ns"),
    ("m4-3shard-grpc-submsec-20261229", "scored.runs.2.response_p99_ns"),
    ("m4-3shard-grpc-submsec-20261229", "scored.runs.10.response_p99_ns"),
    ("multihost-trace-gha-51688010696", "scored.rows.5.added_ms.b3_steady"),
    ("multihost-trace-gha-51688010696", "rows.5.trace.per_second.2.p99_ns"),
    ("multihost-trace-gha-51688010696", "rows.5.trace.per_second.3.p99_ns"),
    ("multihost-trace-gha-51688010696", "rows.5.trace.per_second.7.p99_ns"),
    ("multihost-connect-gha-51816551771", "scored.rows.1.max_behind_ms"),
    ("multihost-connect-gha-51816551771", "scored.rows.5.max_behind_ms"),
}
# echo figures that appear both alone and as ends of a mixed range: tagged by context
ECHO_CONTROL_CONTEXTS = (
    "block 0 echo 4.6",
    "block 1 echo 6.7",
    "block 2 echo 6.1",
    "ms in the 3 echo runs",
)
ECHO_ROWS_MH25 = {"scored.rows.1.", "scored.rows.2.", "scored.rows.5."}  # the echo arm's rows


def test_echo_control_figures_round_against_the_matching_cost():
    """Verifier 3 on PR 244: an echo-only figure that serves as the control rounds down
    (latency) so engine minus echo is never narrowed; a mixed range keeps its tags."""
    m = json.loads((REPO / "readme-numbers.json").read_text())["measured"]
    ruled, wrong = 0, []
    for e in m:
        name = e["file"].split("/")[-1]
        hit = any(name.startswith(f) and e["path"] == p for f, p in ECHO_CONTROL)
        if "b1_idle100" in e["path"] and "multihost-connect" in name:
            echo_row = any(e["path"].startswith(r) for r in ECHO_ROWS_MH25)
            hit = echo_row and any(c in e["context"] for c in ECHO_CONTROL_CONTEXTS)
        if hit:
            ruled += 1
            if e.get("favourable") != "high":
                wrong.append((e["number"], e["path"], e["context"][:40]))
    assert not wrong, wrong
    assert ruled == 24
    flat = " ".join((REPO / "README.md").read_text().split())
    for s in (
        "and 442 µs for echo, so matching, risk and the log append add tens of microseconds",
        "the echo row's 104.8 ms at the same rate",
        "had a p99 of 9.43 ms at the same rate",
        "every one over 1 ms; with the echo server, 0.78 to 0.85 ms",
        "with the echo server, response p99 655.3, 655.3 and 720.8 µs",
        "with the echo server, 688.1, 688.1 and 950.2 µs, all under",
        "and 4.61 to 6.70 ms in the 3 echo runs",
    ):
        assert s in flat, s
    # a mixed range keeps the engine's tags: an echo run gives its low end
    assert "It was 4.62 to 7.67 ms over" in flat
