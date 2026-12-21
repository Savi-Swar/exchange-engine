"""Build the static results site (GitHub Pages) from committed results.

    uv run site-build [--results ../bench/results] [--out ../site] [--commit SHA]

Every number on the page comes from a JSON file in bench/results/; each section
names its run's commit where the JSON records one, the machine and the load
average; nothing is typed in.
Sections: in-process matching benchmark, end to end over gRPC, replicated
shard chaos run, budget pacing, bot competition leaderboard (when a
compete-*.json exists). Missing inputs produce an honest "not recorded yet".
"""

from __future__ import annotations

import argparse
import html
import json
import statistics
from pathlib import Path

try:
    from exchange_sdk.leaderboard import render_html as render_leaderboard
except ImportError:  # the SDK is an editable dependency; keep the site buildable without it
    render_leaderboard = None

STYLE = """
body{font:15px/1.5 -apple-system,BlinkMacSystemFont,Segoe UI,Helvetica,Arial,sans-serif;max-width:960px;margin:2rem auto;padding:0 1rem;color:#1b1f23}
h1{font-size:1.7rem}h2{font-size:1.25rem;margin-top:2.2rem;border-bottom:1px solid #e1e4e8;padding-bottom:.3rem}
table{border-collapse:collapse;width:100%;margin:.8rem 0}th,td{border:1px solid #e1e4e8;padding:.35rem .6rem;text-align:right;font-variant-numeric:tabular-nums}
th:first-child,td:first-child{text-align:left}th{background:#f6f8fa}
.meta{color:#586069;font-size:.9rem}.flag{color:#b31d28}.ok{color:#22863a}code{background:#f6f8fa;padding:.1rem .3rem;border-radius:3px}
"""


def esc(x: object) -> str:
    return html.escape(str(x))


def fmt_int(x: float) -> str:
    return f"{int(round(x)):,}"


def fmt_ns(ns: float) -> str:
    if ns < 1_000:
        return f"{ns:.0f} ns"
    if ns < 1_000_000:
        return f"{ns / 1_000:.1f} µs"
    return f"{ns / 1_000_000:.2f} ms"


# Roadmap failover target (ms) the chaos section reports against.
FAILOVER_TARGET_MS = 100
# Runs whose numbers include a known defect fixed later, keyed by commit prefix.
COMMIT_NOTES = {
    "aa1c7e3": "built before the risk-layer fix (commit 7971e42), so the slower risk "
    "layer is inside these numbers; not rerun yet",
}


def commit_note(commit: object) -> str:
    c = str(commit or "")
    for k, v in COMMIT_NOTES.items():
        if c.startswith(k):
            return f' <span class="flag">This run was {esc(v)}.</span>'
    return ""


def under_target(d: dict) -> tuple[int, int]:
    ms = [x["failover_ms"] for x in d.get("failovers", []) if x.get("failover_ms") is not None]
    return sum(1 for m in ms if m < FAILOVER_TARGET_MS), len(ms)


def load_all(results: Path, prefix: str) -> list[dict]:
    out = []
    for p in sorted(results.glob(f"{prefix}*.json")):
        try:
            d = json.loads(p.read_text())
        except json.JSONDecodeError:
            continue
        d["_file"] = p.name
        out.append(d)
    return out


def load_flag(load: float | None, cores: int | None) -> str:
    if load is None:
        return ""
    cores = cores or 10
    cls = "flag" if load > cores else "ok"
    note = " (above the core count: a lower bound, not a benchmark)" if load > cores else ""
    return f'<span class="{cls}">load {load:.1f}{note}</span>'


def section_bench(results: Path) -> str:
    runs = [d for d in load_all(results, "2026-") + load_all(results, "20") if "books" in d]
    if not runs:
        return "<p>No in-process benchmark recorded yet.</p>"
    d = runs[-1]
    m = d.get("machine", {})
    rows = []
    for book, b in d["books"].items():
        det = d.get("determinism", {}).get(book, {})
        rows.append(
            f"<tr><td>{esc(book)}</td><td>{fmt_int(b['msgs_per_sec_median'])}</td>"
            f"<td>±{b['msgs_per_sec_spread_pct'] / 2:.1f}%</td><td>{fmt_ns(b.get('p50_ns_median', 0))}</td>"
            f"<td>{fmt_ns(b.get('p99_ns_median', 0))}</td><td>{fmt_ns(b.get('p999_ns_median', 0))}</td>"
            f"<td>{'yes' if det.get('identical') else 'no'}</td></tr>"
        )
    inp = d.get("input", {})
    return (
        f'<p class="meta">{esc(d.get("timestamp_utc", ""))}, commit <code>{esc(str(d.get("commit", ""))[:7])}</code>, '
        f"{esc(m.get('cpu', ''))} ({m.get('cores', '?')} cores), {load_flag(m.get('load_avg_1m'), m.get('cores'))}. "
        f"Input {esc(inp.get('name', ''))}: {fmt_int(inp.get('messages', 0))} messages, {esc(inp.get('kind', ''))}. "
        f"Median of {d.get('repeat', '?')} runs; the noise column is half the max-min spread.</p>"
        "<table><tr><th>Book</th><th>msgs/s (median)</th><th>Noise</th><th>p50</th><th>p99</th><th>p99.9</th><th>Replay identical</th></tr>"
        + "".join(rows)
        + "</table>"
    )


def section_e2e(results: Path) -> str:
    runs = load_all(results, "e2e-")
    if not runs:
        return "<p>No end-to-end run recorded yet.</p>"
    d = runs[-1]
    m = d.get("machine", {})
    s = d["summary"]
    rows = [
        f"<tr><td>{d.get('shards')} shard(s), {esc(d.get('mode', ''))}</td><td>{fmt_int(d.get('rate', 0))}</td>"
        f"<td>{fmt_int(s['achieved_rate_median'])}</td><td>{fmt_ns(s['rtt_p50_ns'])}</td><td>{fmt_ns(s['rtt_p99_ns'])}</td>"
        f"<td>{fmt_ns(s['rtt_p999_ns'])}</td><td>{s['errors']}</td><td>{s['logs_reproduced']}/{s['logs_total']}</td></tr>"
    ]
    e = d.get("echo_summary")
    if e:
        rows.append(
            f"<tr><td>echo reference (no matching)</td><td>{fmt_int(d.get('rate', 0))}</td><td>{fmt_int(e['achieved_rate_median'])}</td>"
            f"<td>{fmt_ns(e['rtt_p50_ns'])}</td><td>{fmt_ns(e['rtt_p99_ns'])}</td><td>{fmt_ns(e['rtt_p999_ns'])}</td><td>{e['errors']}</td><td>n/a</td></tr>"
        )
    return (
        f'<p class="meta">{esc(d.get("timestamp_utc", ""))}, commit <code>{esc(str(d.get("commit", ""))[:7])}</code>, '
        f"{esc(m.get('cpu', ''))}, {load_flag(m.get('load_avg_1m'), m.get('cores'))}. Shards and load generator on one "
        f"machine over localhost gRPC; median of {d.get('repeat', '?')} runs.{commit_note(d.get('commit'))}</p>"
        "<table><tr><th>Setup</th><th>Offered/s</th><th>Achieved/s</th><th>RTT p50</th><th>RTT p99</th><th>RTT p99.9</th><th>Errors</th><th>Logs replayed</th></tr>"
        + "".join(rows)
        + "</table>"
    )


def chaos_stats(d: dict) -> tuple[dict, str, dict]:
    """Failover stats from the per-kill list, plus a note and the extra elections.

    Runs recorded before `failover_definition` existed timed the first ack after the
    kill, which can be the old leader acknowledging an order it committed just before
    SIGKILL (~0.1 ms). Those sub-millisecond entries are not failovers and are dropped
    here, with a note; newer runs time the first success of a call started after the
    kill and are used as recorded."""
    fos = [x for x in d.get("failovers", []) if x.get("failover_ms") is not None]
    ms = [float(x["failover_ms"]) for x in fos]
    note = ""
    if "failover_definition" not in d:
        dropped = [m for m in ms if m < 1.0]
        ms = [m for m in ms if m >= 1.0]
        if dropped:
            note = (
                f"Provisional until the quiet-machine re-run. {len(dropped)} sub-millisecond "
                "entries left out: this run's harness counted an acknowledgment the old leader "
                "sent for an order committed before the kill, which is not a failover."
            )
    ms.sort()
    stats = {"n": len(ms), "min": None, "median": None, "p90": None, "max": None}
    if ms:
        stats.update(
            min=round(ms[0], 1),
            median=round(statistics.median(ms), 2),  # mean of two middles: keep .05
            p90=round(ms[int(0.9 * (len(ms) - 1))], 1),
            max=round(ms[-1], 1),
        )
    terms = [x for x in fos if x.get("term_after") is not None]
    extra = d.get("extra_elections") or {
        "between_kills": sum(
            max(0, b["term_before"] - a["term_after"])
            for a, b in zip(terms, terms[1:], strict=False)
        ),
        "within_failovers": sum(max(0, x["term_after"] - x["term_before"] - 1) for x in terms),
    }
    return stats, note, extra


def section_chaos(results: Path) -> str:
    runs = load_all(results, "chaos-")
    if not runs:
        return "<p>No chaos run recorded yet.</p>"
    d = runs[-1]
    f, note, extra = chaos_stats(d)
    c = d["check"]
    under, n = under_target(d)
    met = n > 0 and under == n and d.get("kills") == n
    verdict = (
        f'<p><strong class="{"ok" if met else "flag"}">Roadmap target, failover under '
        f"{FAILOVER_TARGET_MS} ms on every kill: {'met' if met else 'not met'}.</strong> "
        f"{fmt_int(under)} of {fmt_int(n)} failovers were under {FAILOVER_TARGET_MS} ms.</p>"
    )
    others = [
        r
        for r in runs[:-1]
        if "failover_definition" in r and r.get("failover_ms", {}).get("median") is not None
    ]
    other_rows = "".join(
        f"<tr><td><code>{esc(r['_file'])}</code></td><td>{esc(str(r.get('commit') or 'not recorded'))}</td>"
        f"<td>{r.get('kills')}</td><td>{'on' if r.get('fsync') else 'off'}</td>"
        f"<td>{r['failover_ms']['median']}</td><td>{r['failover_ms']['max']}</td>"
        f"<td>{under_target(r)[0]} of {under_target(r)[1]}</td></tr>"
        for r in others
    )
    other_table = (
        "<p>Other chaos runs (same failover definition):</p><table><tr><th>Run</th><th>Commit</th>"
        f"<th>Kills</th><th>fsync</th><th>Median (ms)</th><th>Max (ms)</th><th>Under {FAILOVER_TARGET_MS} ms</th></tr>"
        f"{other_rows}</table>"
        if others
        else ""
    )
    return (
        f'<p class="meta">{esc(d.get("utc", ""))}, commit <code>{esc(str(d.get("commit", "not recorded")))}</code>, '
        f"{d.get('replicas')} replicas, {d.get('kills')} leader kills, "
        f"tick {d.get('tick_ms')} ms, fsync {'on' if d.get('fsync') else 'off'}, load {d.get('load_avg_1m_before')} to {d.get('load_avg_1m_after')}.</p>"
        + verdict
        + "<table><tr><th>Failover</th><th>min</th><th>median</th><th>p90</th><th>max</th></tr>"
        f"<tr><td>{f['n']} failovers (ms)</td><td>{f['min']}</td><td>{f['median']}</td><td>{f['p90']}</td><td>{f['max']}</td></tr></table>"
        + (f'<p class="meta">{esc(note)}</p>' if note else "")
        + "<table><tr><th>Check</th><th>Value</th></tr>"
        f"<tr><td>acknowledged orders</td><td>{fmt_int(c['acknowledged'])}</td></tr>"
        f"<tr><td>lost acknowledged</td><td>{c['lost_acknowledged']}</td></tr>"
        f"<tr><td>duplicate accepts</td><td>{c['duplicate_accepts']}</td></tr>"
        f"<tr><td>retried duplicate rejects</td><td>{c['retried_duplicate_rejects']}</td></tr>"
        f"<tr><td>elections between kills (restarted replicas)</td><td>{extra['between_kills']}</td></tr>"
        f"<tr><td>extra elections inside a failover</td><td>{extra['within_failovers']}</td></tr>"
        f"<tr><td>input logs identical across replicas</td><td>{'yes' if c['inputs_identical_across_replicas'] else 'no'}</td></tr>"
        f"<tr><td>event logs identical across replicas</td><td>{'yes' if c['events_identical_across_replicas'] else 'no'}</td></tr>"
        f"<tr><td>logs replay identically</td><td>{'yes' if c['logs_replay_identically'] else 'no'}</td></tr></table>"
        + other_table
    )


def section_pacing(results: Path) -> str:
    runs = load_all(results, "pacing-")
    if not runs:
        return "<p>No pacing simulation recorded yet.</p>"
    rows = []
    for d in runs:
        rows.append(
            f"<tr><td>{d['advertisers']}</td><td>{d['seed']}</td><td>{d['days']} × {fmt_int(d['per_day'])}</td>"
            f"<td>{d['within_1pct']}/{d['total']} ({100 * d['within_1pct'] / d['total']:.0f}%)</td>"
            f"<td>{100 * d['worst_dev']:.2f}%</td><td>{100 * d['mean_abs_dev']:.2f}%</td><td>{d['overspent']}</td>"
            f"<td>{d['load_avg'][0]:.1f}</td></tr>"
        )
    return (
        '<p class="meta">7-day simulation of the auction core: intraday value curve, lognormal private values, '
        "budgets at 20 to 80% of unthrottled spend. Target: within 1% of the daily budget on every advertiser-day.</p>"
        "<table><tr><th>Advertisers</th><th>Seed</th><th>Days × auctions</th><th>Within 1%</th><th>Worst</th><th>Mean abs</th><th>Overspent</th><th>Load</th></tr>"
        + "".join(rows)
        + "</table>"
    )


def section_compete(results: Path, out: Path) -> str:
    runs = load_all(results, "compete-")
    if not runs:
        return "<p>No competition recorded yet. The harness is <code>uv run compete</code> in sdk/python; results land here when a run is committed.</p>"
    d = runs[-1]
    link = ""
    if render_leaderboard and "leaderboard" in d:
        names = (
            {int(k): v for k, v in d.get("names", {}).items()}
            if isinstance(d.get("names"), dict)
            else None
        )
        (out / "leaderboard.html").write_text(
            render_leaderboard(d["leaderboard"], "Leaderboard", names)
        )
        link = ' <a href="leaderboard.html">Full leaderboard</a>.'
    return (
        f'<p class="meta">{esc(d.get("_file", ""))}: {d.get("bots")} bots, {d.get("seconds")} s, {fmt_int(d.get("messages", 0))} messages '
        f"({fmt_int(d.get('msgs_per_s', 0))}/s), {fmt_int(d.get('trades', 0))} trades, market data dropped: {d.get('md_dropped')}, "
        f"logs replayed identically: {'yes' if d.get('logs_replayed_identically') else 'no'}.{link}</p>"
    )


def section_auction(results: Path) -> str:
    runs = load_all(results, "auction-")
    if not runs:
        return "<p>No auction throughput run recorded yet.</p>"
    d = runs[-1]
    m = d["machine"]
    rows = "".join(
        f"<tr><td>{c['processes']}</td><td>{fmt_int(c['aggregate_per_s'])}</td>"
        f"<td>±{d['core_spread_pct'][str(c['processes'])]}%</td></tr>"
        for c in d["core"]
    )
    svc = "".join(
        f"<tr><td>{r['bidders']} {'in process' if r['kind'] == 'local' else 'over gRPC'}</td>"
        f"<td>{fmt_int(r['offered_rate'])}</td><td>{fmt_int(r['auctions_per_s'])}</td>"
        f"<td>{r['rtt_us']['p50']}</td><td>{r['rtt_us']['p99']}</td><td>{r['response_us']['p99']}</td>"
        f"<td>{r['errors']}</td><td>{'identical' if r['log_replay_identical'] else 'DIFFERENT'}</td></tr>"
        for r in d["service"]
    )
    return (
        f'<p class="meta">{esc(d["utc"])}, commit <code>{esc(d["commit"][:7])}</code>, '
        f"{esc(m.get('cpu', ''))}, {load_flag(m['state']['load_avg'][0], m.get('cores'))}. "
        f"Core alone: {d['core_bidders']} bidders, {fmt_int(d['core_count'])} auctions per process."
        f"{commit_note(d.get('commit'))}</p>"
        f"<table><tr><th>Processes</th><th>Auctions/s (aggregate)</th><th>Noise floor</th></tr>{rows}</table>"
        "<table><tr><th>Bidders</th><th>Offered/s</th><th>Achieved/s</th><th>RTT p50 (µs)</th>"
        f"<th>RTT p99 (µs)</th><th>Response p99 (µs)</th><th>Errors</th><th>Log replay</th></tr>{svc}</table>"
    )


def scale_svg(rows: list[dict]) -> str:
    """Aggregate rate against shard count, with the linear-scaling line from one shard."""
    w, h, pad, dash = 480, 260, 44, 4
    one = rows[0]["aggregate_msgs_per_sec"] / rows[0]["shards"]
    pmax = max(r["shards"] for r in rows)
    ymax = max(pmax * one, max(r["aggregate_msgs_per_sec"] for r in rows)) * 1.05

    def x(p: float) -> float:
        return round(pad + (w - 2 * pad) * p / pmax, 1)

    def y(v: float) -> float:
        return round(h - pad - (h - 2 * pad) * v / ymax, 1)

    pts = " ".join(f"{x(r['shards'])},{y(r['aggregate_msgs_per_sec'])}" for r in rows)
    zero, top = 0, ymax / 1e6
    dots = "".join(
        f'<circle cx="{x(r["shards"])}" cy="{y(r["aggregate_msgs_per_sec"])}" r="{pad / 11}"/>'
        for r in rows
    )
    ticks = "".join(
        f'<text x="{x(r["shards"])}" y="{h - pad / 2}" text-anchor="middle">{r["shards"]}</text>'
        for r in rows
    )
    return (
        f'<svg viewBox="{zero} {zero} {w} {h}" role="img" aria-label="aggregate throughput by shards">'
        f'<line x1="{x(zero)}" y1="{y(zero)}" x2="{x(pmax)}" y2="{y(pmax * one)}" '
        f'stroke="#bbb" stroke-dasharray="{dash}"/>'
        f'<polyline points="{pts}" fill="none" stroke="#246"/>{dots}{ticks}'
        f'<text x="{pad}" y="{pad / 2}">{top:.0f}M msgs/s</text>'
        f'<text x="{w / 2}" y="{h - pad / 8}" text-anchor="middle">shards</text></svg>'
    )


def section_scale(results: Path) -> str:
    runs = load_all(results, "scale-")
    if not runs:
        return "<p>No scale study recorded yet.</p>"
    d = runs[-1]
    m = d["machine"]
    one = d["rows"][0]["aggregate_msgs_per_sec"] / d["rows"][0]["shards"]
    rows = "".join(
        f"<tr><td>{r['shards']}</td><td>{fmt_int(r['aggregate_msgs_per_sec'])}</td>"
        f"<td>{100 * r['aggregate_msgs_per_sec'] / (r['shards'] * one):.0f}%</td></tr>"
        for r in d["rows"]
    )
    return (
        f'<p class="meta">{esc(d["utc"])}, commit <code>{esc(d["commit"][:7])}</code>, '
        f"{esc(m.get('cpu', ''))}, {load_flag(m.get('load_avg_1m'), m.get('cores'))}. "
        "Independent shards on separate cores, in process (no network); the dashed line is linear "
        "scaling from one shard.</p>"
        + scale_svg(d["rows"])
        + f"<table><tr><th>Shards</th><th>Aggregate msgs/s</th><th>Efficiency</th></tr>{rows}</table>"
    )


def runners_svg(series: list[tuple[str, str, list[tuple[int, float]]]], nmax: int) -> str:
    """Points per shard count for each (label, colour, [(n, msgs/s)]) series, one per runner."""
    w, h, pad, zero = 480, 260, 44, 0
    vmax = max(v for _, _, pts in series for _, v in pts) * 1.08

    def x(n: float) -> float:
        return round(pad + (w - 2 * pad) * n / nmax, 1)

    def y(v: float) -> float:
        return round(h - pad - (h - 2 * pad) * v / vmax, 1)

    marks, legend = "", ""
    for i, (label, colour, pts) in enumerate(series):
        marks += "".join(
            f'<circle cx="{x(n)}" cy="{y(v)}" r="{pad / 11}" fill="{colour}"/>' for n, v in pts
        )
        legend += (
            f'<text x="{pad}" y="{pad / 2 + 14 * (i + 1)}" fill="{colour}">{esc(label)}</text>'
        )
    ticks = "".join(
        f'<text x="{x(n)}" y="{h - pad / 2}" text-anchor="middle">{n}</text>'
        for n in sorted({n for _, _, pts in series for n, _ in pts})
    )
    return (
        f'<svg viewBox="{zero} {zero} {w} {h}" role="img" aria-label="throughput by shard count, one per runner">'
        f"{marks}{ticks}{legend}"
        f'<text x="{pad}" y="{pad / 2}">{vmax / 1e6:.0f}M msgs/s</text>'
        f'<text x="{w / 2}" y="{h - pad / 8}" text-anchor="middle">shards (one per runner)</text></svg>'
    )


def section_runners(results: Path) -> str:
    """The scored scaling run (scaling-score-*.json) with the ten-shards run's rounds as
    exploratory, unscored points."""
    runs = load_all(results, "scaling-score-")
    if not runs:
        return "<p>No one-shard-per-runner scaling run recorded yet.</p>"
    d = runs[-1]
    sums = [(p["n"], v) for p in d["per_n"] for v in p["sum_of_cell_rates"]]
    aggs = [(p["n"], v) for p in d["per_n"] for v in p["aggregate_rate"] if v]
    series = [
        ("aggregate, one window (scored run)", "#246", aggs),
        ("sum of the shards' own rates, separate windows", "#9a6", sums),
    ]
    old = load_all(results, "ten-shards-gha-")
    if old:
        e = old[-1]
        pts = [
            (r["cells"], r["aggregate_rate"])
            for r in e["rounds"]
            if r.get("aggregate_rate") and r.get("rate") == min(x["rate"] for x in e["rounds"])
        ]
        series.append((f"exploratory, unscored: run {e['run']}", "#bbb", pts))
    nmax = max(p["n"] for p in d["per_n"])
    worst = min(d["cell_ratios"], key=lambda r: r["ratio"] or 0)
    rows = "".join(
        f"<tr><td>{p['n']}</td>"
        f"<td>{' / '.join(fmt_int(v) for v in p['aggregate_rate'] if v)}</td>"
        f"<td>{' / '.join(fmt_int(v) for v in p['sum_of_cell_rates'])}</td>"
        f"<td>{esc(', '.join(sorted(set(m.replace(' Processor', '') for m in p['cpu_models']))))}</td></tr>"
        for p in d["per_n"]
    )
    verdict = "held" if d["row_met"] else "did not hold"
    return (
        f'<p class="meta">Run <code>{esc(d["run"])}</code>, commit <code>{esc(d["commit"][:7])}</code>, '
        "one shard and its load generator per runner, binary protocol over loopback, every shard offered "
        "more than it can answer. Each shard count ran twice (up, then down). Near-linear, as pre-registered "
        f"in <code>{esc(d['prediction'])}</code>: {verdict}. One of its claims, that every round's "
        "shards started together, held by construction and tested nothing: the load "
        "generator records its scheduled start, not when it began, and one that cannot start on time "
        "exits instead. The lowest ratio of a shard's rate with all "
        f"shards running to its own rate at its smallest shard count was {worst['ratio']} "
        f"({esc(worst['cpu_model'])}). Shards share nothing on the order path (no gateway, replication or "
        "market data in this run), so this shows no interference between shards, not a coordinated system "
        "scaling. The one-window aggregate is set by the slowest shard to finish; "
        "the grey points are an earlier run offered less than capacity, exploratory and not scored.</p>"
        + runners_svg(series, nmax)
        + "<table><tr><th>Shards</th><th>Aggregate, one window, msgs/s (up / down)</th>"
        f"<th>Sum of shard rates, separate windows</th><th>CPU models</th></tr>{rows}</table>"
    )


def build(results: Path, out: Path, commit: str | None) -> Path:
    out.mkdir(parents=True, exist_ok=True)
    sections = [
        ("In-process matching", section_bench(results)),
        ("Horizontal scale (in process)", section_scale(results)),
        ("Horizontal scale (one shard per runner)", section_runners(results)),
        ("End to end over gRPC", section_e2e(results)),
        ("Replicated shard under chaos", section_chaos(results)),
        ("Budget pacing", section_pacing(results)),
        ("Auction service throughput", section_auction(results)),
        ("Bot competition", section_compete(results, out)),
    ]
    body = "".join(f"<h2>{esc(t)}</h2>{s}" for t, s in sections)
    commit_line = f" Built from commit <code>{esc(commit[:7])}</code>." if commit else ""
    page = (
        "<!doctype html><html lang=en><head><meta charset=utf-8><title>exchange-engine results</title>"
        f"<meta name=viewport content='width=device-width,initial-scale=1'><style>{STYLE}</style></head><body>"
        "<h1>exchange-engine: measured results</h1>"
        "<p>A C++20 matching engine, Raft-replicated shards, market data, FIX, an RTB auction service. "
        'Source and method: <a href="https://github.com/Savi-Swar/exchange-engine">github.com/Savi-Swar/exchange-engine</a> '
        "(README and DESIGN.md). Every number below is read from a committed JSON result. Each section names "
        "the machine and the load average of its run, and its commit where the JSON records one (the budget pacing "
        f"runs predate that field); runs taken above the core count are flagged.{commit_line}</p>"
        + body
        + "</body></html>"
    )
    (out / "index.html").write_text(page)
    (out / ".nojekyll").write_text("")
    return out / "index.html"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--results", default="../bench/results")
    ap.add_argument("--out", default="../site")
    ap.add_argument("--commit", default=None)
    a = ap.parse_args(argv)
    p = build(Path(a.results), Path(a.out), a.commit)
    print(f"wrote {p}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
