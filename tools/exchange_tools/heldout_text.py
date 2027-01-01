"""The held-out fill-grade outcome in words (DECISIONS.md D32), written from the scorer's
JSON so that no figure is typed.

    uv run python -m exchange_tools.heldout_text MODE RESULT.json DATE

MODE is one of
  prediction   the dated Results section appended to the frozen prediction, as pushed
  addendum     the dated corrections to its wording, appended after it
  readme       the README section
  limits       its line under the README's Limits
  decision     the dated outcome line under D32
  manifest     the readme-numbers.json entries of every figure in `readme` and `limits`

Rounding is against the claim and never in our favour. QV, on_touch's error, the credit
term and both ends of their intervals round down, so a loss is never shown smaller than it
is and a rounded figure never shows a condition as met that the unrounded one does not
meet. The fill rates of the front order and on_touch round down and the back order's rounds
up: the other way would widen the gap the credit term rests on. Another estimator's error
rounds away from zero and its interval outward.

The rounding of QV, the tables and a sentence per verdict were written on synthetic data
before the scored job's figures were read. The rest of the wording, and the exceptions to
rounding down, came after.

The Results section was pushed on the day of the scored run and is frozen with the
prediction. AS_PUSHED keeps the wordings corrected since, so that `prediction` still prints
that section byte for byte from the record; every other mode prints the corrected ones.
"""

from __future__ import annotations

import json
import re
import sys
from decimal import Decimal
from pathlib import Path

from exchange_tools.readme_check import NUM, lookup, prose
from exchange_tools.rounding import fmt

# What $0.00305 a share is, in DECISIONS.md D32's terms.
TOP_CREDIT = (
    "the highest credit in the tier table for displayed orders other than Supplemental or"
    " Designated Retail Orders, before add-on credits, which a member must earn by volume"
)

LINES = (
    ("listing", "**primary: base credit by listing market** ($0.0015 or $0.0020 a share)"),
    ("gross", "gross, no credit"),
    ("flat15", "$0.0015 on every fill"),
    (
        "flat305",
        f"$0.00305 on every fill: a reported line, {TOP_CREDIT}; the claim used the base credit",
    ),
)
FAILED = {
    "c1_pooled_qv_interval_above_zero": "QV's pooled interval does not lie above 0",
    "c2_qv_above_zero_on_every_day": "QV is not above 0 on every day",
    "c3_error_minus_half_qv_interval_above_zero": "the pooled interval of on_touch's P&L error"
    " less half of QV does not lie above 0",
    "c4_five_days_of_fifty_stocks": "not every day gave fifty large-tick stocks",
}
DATES = ("2020-01-30", "2019-10-30", "2019-08-30", "2019-07-30", "2019-03-27")
ESTIMATORS = (
    "on_touch",
    "on_through",
    "queue_none",
    "queue_power2",
    "queue_prorata",
    "queue_all",
    "l3_fifo",
)
WORDS = ("none", "one", "two", "three", "four", "five")
DATE_WHY = "a date: the file's day, from its name (DECISIONS.md D32)"
SUM_WHY = "the sum of two figures printed in this paragraph, worked out from them as printed"
FEE_WHY = "a credit per share in Nasdaq's fee schedule (DECISIONS.md D32), not a measurement"
# Numbers in the fixed wording that are not measurements.
FIXED = {
    "0": ("target", "zero, the bound a figure is compared with (frozen prediction)"),
    "0.5": ("target", "condition 3's share of QV (frozen prediction)"),
    "1": ("target", "the 1 s markout horizon (frozen prediction)"),
    "10": ("target", "the 10 s markout horizon (frozen prediction)"),
    "60": ("target", "the 60 s markout, the primary horizon (D28)"),
    "95": ("config", "the intervals' confidence level, percent (frozen prediction)"),
}
ROUNDING = (
    "QV, on_touch's error, the credit term and their interval ends are rounded down, so a loss"
    " is never shown smaller than it is; the front order's and on_touch's fill rates are"
    " rounded down too, and the back order's is rounded up."
)
# The wordings of the pushed Results section that its addendum corrects: now, then.
AS_PUSHED = {
    TOP_CREDIT: "the highest tier credit in the exhibits, which a member must earn by volume",
    ROUNDING: "QV, on_touch's error, the credit term and their interval ends are rounded down, so"
    " a loss is never shown smaller than it is; the back order's fill rate is rounded up.",
}
PRIMARY, REPORT = "outcome.claims.listing", "outcome.report"


class Doc:
    """Paragraphs, and for each printed figure where it came from."""

    def __init__(self, res: dict, file: str, pushed: bool = False):
        self.res, self.file, self.pushed = res, file, pushed
        self.run_index = scored_index(res)
        self.attempt = f"attempts.{self.run_index}"
        self.pool = f"{self.attempt}.artifacts.heldout.json"
        self.out: list[str] = []
        self.entries: dict[str, list[dict]] = {"measured": [], "computed": [], "literal": []}
        self._open: list[tuple[str, dict]] = []

    def n(self, path: str, way: str = "down") -> str:
        """The value at `path` to 4 places with a true minus sign, rounded `way`: down or up
        (toward minus or plus infinity), or out (away from zero)."""
        v = lookup(self.res, path)
        if way == "out":
            way = "up" if v > 0 else "down"
        text = fmt(v, 4, {"down": "high", "up": "low"}[way])
        neg = text.startswith("-")
        # readme-check reads a negative figure's magnitude, whose direction is the other one
        e = {"number": text.lstrip("-"), "path": path}
        e["favourable"] = "low" if (way == "down") == neg else "high"
        if neg:
            e["scale"] = -1.0
        self._open.append(("measured", e))
        return ("−" if neg else "") + e["number"]

    def size_of_loss(self, path: str) -> str:
        """The magnitude of a negative figure, never smaller than it is."""
        text = self.n(path)
        assert text.startswith("−"), path
        return text[1:]

    def count(self, path: str) -> str:
        v = lookup(self.res, path)
        self._open.append(("measured", {"number": f"{v:,}", "path": path}))
        return f"{v:,}"

    def run(self) -> str:
        v = self.res["attempts"][self.run_index]["run"]
        self._open.append(("measured", {"number": v, "path": f"{self.attempt}.run"}))
        return v

    def ci(self, path: str, low: str = "down", high: str = "down") -> str:
        return f"[{self.n(f'{path}.0', low)}, {self.n(f'{path}.1', high)}]"

    def vi(self, path: str) -> str:
        """value [interval], all rounded down"""
        return f"{self.n(f'{path}.value')} {self.ci(f'{path}.ci95')}"

    def rate(self, k: int, key: str) -> str:
        """Fills over placements of day k (a computed entry: a ratio of two counts)."""
        row = self.res["outcome"]["report"]["per_day"][k]
        side = "low" if key == "fills_regular" else "high"
        text = fmt(row[key] / row["orders"], 4, side)
        args = [{"file": self.file, "path": f"{REPORT}.per_day.{k}.{x}"} for x in (key, "orders")]
        e = {"number": text, "favourable": side, "compute": {"op": "div", "args": args}}
        self._open.append(("computed", e))
        return text

    def lit(self, number: str, kind: str, reason: str) -> None:
        self._open.append(("literal", {"number": number, "kind": kind, "reason": reason}))

    def add(self, *lines: str, gap: bool = True) -> None:
        """One paragraph, list item or table row; figures printed since the last call are
        its own."""
        text = " ".join(lines)
        if self.pushed:
            for now, then in AS_PUSHED.items():
                text = text.replace(now, then)
        ctx = prose(text).strip()
        found = NUM.findall(ctx)
        for _, e in self._open:  # readme-check reads "21, 20" as the numbers "21," and "20"
            if e["number"] not in found:
                e["number"] += ","
        have = {e["number"] for _, e in self._open}
        for x in dict.fromkeys(found):
            if x not in have and x in FIXED:
                self.lit(x, *FIXED[x])
        for kind, e in self._open:
            own = {"file": self.file} if kind == "measured" else {}
            e = {"context": ctx, **own, **e}
            if e not in self.entries[kind]:
                self.entries[kind].append(e)
        self._open = []
        self.out.append(text + ("\n" if gap else ""))

    def text(self) -> str:
        return "\n".join(wrap(p) for p in self.out).rstrip("\n") + "\n"


def wrap(block: str, width: int = 92) -> str:
    """Wrap a paragraph or list item at `width`; headings and table rows stay whole."""
    tail = "\n" if block.endswith("\n") else ""
    body = block.rstrip("\n")
    if body.startswith(("|", "#")):
        return body + tail
    pad = "  " if body.startswith("- ") else "   " if re.match(r"\d\. ", body) else ""
    lines, cur = [], ""
    for w in body.split(" "):
        if cur and len(cur) + 1 + len(w) > width:
            lines.append(cur)
            cur = pad + w
        else:
            cur = f"{cur} {w}" if cur else w
    return "\n".join([*lines, cur]) + tail


def scored_index(res: dict) -> int:
    o = res["outcome"]
    if o["status"] != "scored":
        raise SystemExit(f"heldout_text: the outcome is {o['status']!r}, not scored")
    return [a["run"] for a in res["attempts"]].index(o["run"])


def claims(d: Doc) -> dict:
    return d.res["outcome"]["claims"]


def verdict_paragraph(d: Doc) -> None:
    """The prediction's sentence for the primary's verdict, the failed conditions named."""
    c = claims(d)["listing"]
    qv, ci = d.n(f"{PRIMARY}.qv.value"), d.ci(f"{PRIMARY}.qv.ci95")
    fifty = d.count(f"{REPORT}.per_day.0.stocks")
    sample = (
        f"The interval resamples stocks: {d.count(f'{REPORT}.distinct_symbols')} distinct ones"
        f" over {d.count(f'{REPORT}.stock_days')} stock-days,"
        f" {d.count(f'{REPORT}.symbols_by_days_present.1')} of them on one day only."
    )
    if c["verdict"] == "held":
        if float(ci[1:].split(",")[0].replace("−", "-")) <= 0:
            raise SystemExit("heldout_text: held, but the lower end prints as 0: add a decimal")
        gross = f"{claims(d)['gross']['verdict']}**, QV {d.vi('outcome.claims.gross.qv')}"
        d.add(
            f"**Held.** On five held-out Nasdaq days, in each day's {fifty} most active large-tick"
            " stocks and net of Nasdaq's add rebate, queue position was worth"
            f" {qv} ticks per placement (95% interval {ci}, above 0 on each of the five days),"
            " and a fill-on-touch backtest overstated a resting order's P&L by"
            f" {d.n(f'{PRIMARY}.on_touch_error.value')} ticks. {sample} Gross, with no credit:"
            f" **{gross}."
        )
        return
    lost = [w for x, w in FAILED.items() if not c["conditions"][x]]
    reasons = "; ".join(lost)
    head = "**Not held:**" if c["verdict"] == "not held" else "**Undefined, which is not held:**"
    d.add(
        f"{head} on five held-out Nasdaq days, net of Nasdaq's add rebate, {WORDS[len(lost)]} of"
        f" the four conditions failed. QV, the value of queue position, was {qv} ticks per"
        f" placement in each day's {fifty} most active large-tick stocks (95% interval {ci},"
        f" above 0 on {WORDS[c['days_above_zero']]} of the five days). {sample}"
        f" {reasons[0].upper()}{reasons[1:]}. This is Project B's third null, after one BX day"
        " and one Nasdaq day, and by D32 it closes the question on this data."
    )


def lines_table(d: Doc) -> None:
    d.add(
        "| credit on every fill | verdict | QV, ticks [95% interval] | days with QV above 0 |"
        " on_touch's P&L error [95% interval] | error less 0.5 × QV [95% interval] |",
        gap=False,
    )
    d.add("|---|---|---|---|---|---|", gap=False)
    for v, label in LINES:
        p = f"outcome.claims.{v}"
        for amount in ("0.0015", "0.0020", "0.00305"):
            if f"${amount}" in label:
                d.lit(amount, "config", FEE_WHY)
        d.add(
            f"| {label} | **{claims(d)[v]['verdict']}** | {d.vi(f'{p}.qv')} |"
            f" {d.count(f'{p}.days_above_zero')} of {d.count(f'{d.pool}.days')} |"
            f" {d.vi(f'{p}.on_touch_error')} | {d.vi(f'{p}.on_touch_error_minus_half_qv')} |",
            gap=v == LINES[-1][0],
        )


def gross_finding(d: Doc) -> None:
    """Gross QV below 0 on every day and over its whole interval, printed only when the
    record says so, with the sum that makes the net estimate positive."""
    g, p = claims(d)["gross"], f"{REPORT}.decomposition"
    if g["qv"]["ci95"][1] >= 0 or any(q >= 0 for q in g["qv_by_day"]):
        return
    text = (
        "**Before any credit, QV is negative.** Gross QV is below 0 on all five days, and its"
        f" whole interval is below 0: {d.vi(f'{p}.qv_gross')} ticks."
    )
    if lookup(d.res, f"{p}.qv_net.value") > 0:
        text += (
            f" The credit term, {d.n(f'{p}.credit_term.value')} ticks, is larger than that loss"
            f" of {d.size_of_loss(f'{p}.qv_gross.value')}, which is why the net estimate is"
            " positive. That is arithmetic from the record, not a cause."
        )
    d.add(text)


def printed_sum(d: Doc) -> str:
    """Why the three printed parts need not add, with what they give when they do not."""
    p = f"{REPORT}.decomposition"
    net, gross, credit = (
        Decimal(fmt(lookup(d.res, f"{p}.{k}.value"), 4, "high"))
        for k in ("qv_net", "qv_gross", "credit_term")
    )
    here = ""
    if gross + credit != net:
        total = f"{gross + credit}"
        d.lit(total.lstrip("-"), "label", SUM_WHY)
        here = f" (here they give {total.replace('-', '−')})"
    return (
        f"Each part is rounded down, so the printed values need not add{here}, and the three"
        " intervals are separate bootstrap intervals, each with its own percentiles over the same"
        " resamples, not sums."
    )


def decomposition(d: Doc) -> None:
    p, f = f"{REPORT}.decomposition", f"{REPORT}.fill_rate"
    net, gross, credit = (d.vi(f"{p}.{k}") for k in ("qv_net", "qv_gross", "credit_term"))
    if d.pushed:
        parts = f"{net} = {gross} + {credit} ticks."
    else:
        parts = f"{net} is {gross} plus {credit} ticks. {printed_sum(d)}"
    d.add(
        f"QV net is QV gross plus the credit term: {parts} The credit term is the"
        " credit times the difference in fill rates: the front order filled on"
        f" {d.n(f'{f}.front')} of placements, the back order on {d.n(f'{f}.regular', 'up')} and"
        f" on_touch on {d.n(f'{f}.on_touch')}. on_touch's rule is close to the front order's by"
        " construction, so once QV is above 0 the third condition adds almost nothing."
    )


def held_line(d: Doc) -> None:
    """After a null, one sentence on the 0.305 line if it held."""
    if claims(d)["listing"]["verdict"] == "held" or claims(d)["flat305"]["verdict"] != "held":
        return
    d.lit("0.00305", "config", FEE_WHY)
    d.add(
        f"The $0.00305 line held, but it is a reported line and not the claim: it is {TOP_CREDIT},"
        " and the claim used the base credit, on which it is not held."
    )


CHOSEN = (
    "**The stock group and the net measure were chosen after two seen days.** The project's"
    " first two studies (one BX day, one Nasdaq day) tested a gross claim on the most active"
    " stocks, and neither held. Large-tick stocks (spread one cent in at least half of the"
    " samples of the first half-hour) and the add credit were picked with those figures in"
    " view, so these five days, which no project had read, were the test. They can be scored"
    " once."
)


def setup_paragraph(d: Doc) -> None:
    host = f"{d.attempt}.artifacts.heldout-host.json"
    cpu = lookup(d.res, host)["cpu_model"]
    for part in NUM.findall(cpu):
        d.lit(part, "name", "part of the CPU model's name")
    d.add(
        f"One pre-registered job (offload run {d.run()}, dispatch {WORDS[d.run_index + 1]} of at"
        f" most three, at the commit tagged `fill-grade-heldout-pin`) on a GitHub-hosted VM"
        f" ({cpu}, {d.count(f'{host}.nproc')} vCPUs). It placed {d.count(f'{REPORT}.orders')}"
        " hypothetical orders, with the placement protocol, fill rules and 60 s markout of the"
        " two studies above. Every fill of every arm is credited what Nasdaq pays a member on"
        " no volume tier for adding displayed liquidity (D32). The interval is a bootstrap over"
        f" stocks across days, {d.count(f'{d.pool}.bootstrap.resamples')} resamples. {ROUNDING}"
    )


def days_table(d: Doc) -> None:
    d.add(
        "| day | QV net, ticks | QV gross | fill rate, back / front of the queue | messages |",
        gap=False,
    )
    d.add("|---|---|---|---|---|", gap=False)
    for k, date in enumerate(DATES):
        d.lit(date[:4], "date", DATE_WHY)
        d.add(
            f"| {date} | {d.n(f'{PRIMARY}.qv_by_day.{k}')} |"
            f" {d.n(f'outcome.claims.gross.qv_by_day.{k}')} |"
            f" {d.rate(k, 'fills_regular')} / {d.rate(k, 'fills_front')} |"
            f" {d.count(f'{REPORT}.per_day.{k}.messages')} |",
            gap=k == len(DATES) - 1,
        )
    by_day = claims(d)["listing"]["qv_by_day"]
    below = [date for date, q in zip(DATES, by_day, strict=True) if q < 0]
    if below:
        for date in below:
            d.lit(date[:4], "date", DATE_WHY)
        d.add(f"QV net is below 0 on {' and '.join(below)}. This study does not explain it.")


def reported(d: Doc) -> None:
    r = REPORT
    d.add("Reported, not scored:")
    d.add(
        "- A Student's t interval over the five daily values of QV net:"
        f" {d.ci(f'{PRIMARY}.t_interval_over_days.ci95')}.",
        gap=False,
    )
    d.add(
        f"- QV net at 1 s: {d.vi(f'{r}.qv_net_other_horizons.h1')}; at 10 s:"
        f" {d.vi(f'{r}.qv_net_other_horizons.h10')}.",
        gap=False,
    )
    ls = f"{r}.listing_stock_days"
    d.add(
        f"- Stock-days by listing market: {d.count(f'{ls}.nasdaq')} Nasdaq,"
        f" {d.count(f'{ls}.nyse')} NYSE, {d.count(f'{ls}.other')} other exchanges,"
        f" {d.count(f'{ls}.fallback')} on the fallback credit.",
        gap=False,
    )
    present = lookup(d.res, f"{r}.symbols_by_days_present")
    d.add(
        "- Stocks present on one, two, three, four and five days: "
        + ", ".join(
            d.count(f"{r}.symbols_by_days_present.{k}") if str(k) in present else WORDS[0]
            for k in range(1, 6)
        )
        + ".",
        gap=False,
    )
    e = lookup(d.res, f"{r}.eligible_large_tick_by_day")
    lo, hi = e.index(min(e)), e.index(max(e))
    d.add(
        f"- Eligible large-tick stocks a day: {d.count(f'{r}.eligible_large_tick_by_day.{lo}')}"
        f" to {d.count(f'{r}.eligible_large_tick_by_day.{hi}')}; the most active fifty were"
        f" taken. Handler anomalies: {d.count(f'{r}.per_day.0.anomalies')} on every day."
    )


def limits(d: Doc) -> None:
    d.add("Limits:")
    d.lit("2019", "date", "the month of the earliest file (DECISIONS.md D32)")
    d.lit("2020", "date", "the month of the latest file (DECISIONS.md D32)")
    for t in (
        "Five days Nasdaq chose to publish as samples, at or near month ends, from March 2019 to"
        " January 2020: not a random sample of days. One is a Federal Reserve statement day, one"
        " the day before a statement, one the day after.",
        "Nasdaq's own book and mid, not the NBBO: a fill here says nothing about a better price"
        " elsewhere, and large-tick is by this venue's spread alone.",
        "One flat base credit per listing market: no volume tier and no other fee. The credit"
        " lines were read in three filings and not found changed in ten more. Two more from"
        " the search were not read: one exhibit is not served, and one filing is about on-close"
        " cutoff times. The list of filings is from a full-text search, not an index.",
        "A hypothetical order has no size and no market impact; hidden liquidity is seen only as"
        " trades; the markout is 60 s. Nasdaq publishes no checksum for these files, so"
        " they were checked as undamaged, not authenticated.",
    ):
        d.add(f"- {t}", gap=False)


def body(d: Doc) -> None:
    """The order the README and the prediction share."""
    verdict_paragraph(d)
    lines_table(d)
    gross_finding(d)
    held_line(d)
    d.add(CHOSEN)
    setup_paragraph(d)
    days_table(d)
    decomposition(d)
    reported(d)


def readme(res: dict, file: str, date: str) -> Doc:
    d = Doc(res, file)
    d.lit(date[:4], "date", "the date of the scored run")
    d.add(f"### Fill-on-touch on five held-out Nasdaq days, net of the add rebate ({date})")
    body(d)
    limits(d)
    d.add(
        "- Prediction (claim, credits, void and finding rules, the addendum before the pin, the"
        " results and the corrections to their wording):"
        f" `bench/predictions/2026-12-30-fill-grade-heldout.md`; record: `{file}`,"
        " scored by `scripts/fillgrade_heldout_score.py`; this section is printed by"
        " `tools/exchange_tools/heldout_text.py`."
    )
    return d


def limits_line(res: dict, file: str, date: str) -> Doc:
    """The bullet under the README's own Limits section."""
    d = Doc(res, file)
    for y in ("2019", "2020"):
        d.lit(y, "date", "the first and last of the five files' months (DECISIONS.md D32)")
    d.add(
        "- Fill estimators, held out: five days Nasdaq chose to publish (March 2019 to January"
        f" 2020), one scored job, {claims(d)['listing']['verdict']} net of Nasdaq's base add"
        " credit. The stock group and the net measure were chosen after two seen days, and"
        " these five are now seen too. One base credit per listing market, no volume tier;"
        " Nasdaq's own mid, not the NBBO."
    )
    return d


def decision(res: dict, file: str, date: str) -> Doc:
    """The dated outcome line under D32, after the signature."""
    d = Doc(res, file)
    c = claims(d)["listing"]
    lost = sum(not x for x in c["conditions"].values())
    d.add(
        f"- **Outcome of the scored run ({date}, run {d.run()} at `fill-grade-heldout-pin`,"
        f" `{res['commit'][:7]}`):** {c['verdict'].upper()}, {WORDS[lost]} of the four conditions"
        f" failed. QV net {d.vi(f'{PRIMARY}.qv')} ticks, above 0 on {WORDS[c['days_above_zero']]}"
        f" of the five days; gross {d.vi('outcome.claims.gross.qv')}, above 0 on"
        f" {WORDS[claims(d)['gross']['days_above_zero']]}. Dispatch {WORDS[d.run_index + 1]} of"
        " three, no void and no finding. The five days are now seen. A null here closes the"
        f" question on this data. Result: `{file}`."
    )
    return d


def prediction(res: dict, file: str, date: str) -> Doc:
    """The Results section as pushed: see AS_PUSHED."""
    d = Doc(res, file, pushed=True)
    d.add(f"## Results, {date} (after the scored job; written by script from the scorer's output)")
    body(d)
    d.add(
        "All seven estimators' net P&L errors at 60 s, ticks per placement. on_touch's is rounded"
        " down, as above; every other estimator's is rounded away from zero and its interval"
        " outward:"
    )
    d.add("| estimator | net P&L error [95% interval] | fill rate |", gap=False)
    d.add("|---|---|---|", gap=False)
    for e in ESTIMATORS:
        p = f"{REPORT}.estimators_net_h60.{e}.pnl_error"
        err = (
            d.vi(p)
            if e == "on_touch"
            else f"{d.n(f'{p}.value', 'out')} {d.ci(f'{p}.ci95', 'down', 'up')}"
        )
        d.add(f"| {e} | {err} | {d.n(f'{REPORT}.fill_rate.{e}')} |", gap=e == ESTIMATORS[-1])
    d.add(
        f"Record: `{file}`, built and checked by `scripts/fillgrade_heldout_score.py` at the"
        f" pinned commit `{res['commit']}` (tag `fill-grade-heldout-pin`)."
    )
    for k, a in enumerate(res["attempts"]):
        d.add(
            f"- Dispatch {k + 1}, offload run {a['run']}: {a['status']}, rc {a['rc']}.",
            gap=k == len(res["attempts"]) - 1,
        )
    c = claims(d)["listing"]["conditions"]
    d.add(
        "The primary's four conditions, in the order of the claim: "
        + ", ".join("met" if c[x] else "**not met**" for x in FAILED)
        + "."
    )
    d.add("The files, as read (size and gzip CRC checked on each):")
    d.add("| day | file | sha256 |", gap=False)
    d.add("|---|---|---|", gap=False)
    for k, sha in enumerate(res["outcome"]["input_sha256_by_day"]):
        name = res["attempts"][d.run_index]["log"]["days"][str(k + 1)]["inputs"][-1][0]
        d.add(f"| {k + 1} | `{name}` | `{sha}` |", gap=k == len(DATES) - 1)
    d.add(
        "These five days are now seen: no second claim on them can be called held out. Nothing"
        " above this section changes."
    )
    return d


def addendum(res: dict, file: str, date: str) -> Doc:
    """Corrections to the pushed Results section and to the prediction's own Limits."""
    d = Doc(res, file)
    p = f"{REPORT}.decomposition"
    d.add(f"## Addendum, {date} (after the results were pushed; wording only)")
    d.add(
        "Everything above stays as pushed. No figure, interval or verdict changes. Four wordings"
        " are corrected here, and the README carries the corrected ones."
    )
    for k, t in enumerate(
        (
            "**The top credit.** Results calls it the highest tier credit in the exhibits, which"
            f" is wrong. $0.00305 is a reported line, {TOP_CREDIT}; the claim used the base"
            " credit.",
            "**Rounding.** Results gives the direction of one fill rate, the back order's (up)."
            " The front order's and on_touch's are rounded down, and so is every fill rate in the"
            " table of the seven estimators.",
            f"**The sum.** Results prints {d.n(f'{p}.qv_net.value')} ="
            f" {d.n(f'{p}.qv_gross.value')} + {d.n(f'{p}.credit_term.value')}, each with its"
            f" interval, as if exact. {printed_sum(d)}",
            "**Limits.** The frozen Limits say the days are seven years old; the README gives only"
            " their dates. They also say the credit lines were not found changed in ten more"
            " filings: two more from the search were not read. One exhibit is not served, and one"
            " filing is about on-close cutoff times, as the section on the credit says.",
        ),
        1,
    ):
        d.add(f"{k}. {t}", gap=False)
    return d


DOCS = {
    "prediction": prediction,
    "addendum": addendum,
    "readme": readme,
    "limits": limits_line,
    "decision": decision,
}


def main(argv: list[str]) -> int:
    if len(argv) != 3 or argv[0] not in (*DOCS, "manifest"):
        print(__doc__, file=sys.stderr)
        return 2
    path, date = Path(argv[1]), argv[2]
    res = json.loads(path.read_text())
    file = f"bench/results/{path.name}"
    if argv[0] == "manifest":
        a, b = (f(res, file, date).entries for f in (readme, limits_line))
        print(json.dumps({k: a[k] + b[k] for k in a}, indent=1))
    else:
        sys.stdout.write(DOCS[argv[0]](res, file, date).text())
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
