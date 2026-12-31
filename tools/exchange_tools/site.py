"""Build the static results site (GitHub Pages) from committed results.

    uv run site-build [--results ../bench/results] [--out ../site] [--commit SHA]

Every number on the page comes from a JSON file in bench/results/; each section
names its run's commit where the JSON records one, the machine and the load
average; nothing is typed in.
Sections: in-process matching benchmark, end to end over gRPC, the scored
failover rows and the earlier chaos runs, budget pacing, auction service, bot
competition. Missing inputs produce an honest "not recorded yet".

Each section shows the newest committed result of each kind it covers (KINDS),
picked by the time or GitHub Actions run id the file itself records, never by
file name; the file is named on the page (`<code class="src" data-kind=...>`), and
older files of the kind are listed as earlier runs.
"""

from __future__ import annotations

import argparse
import html
import json
import statistics
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from exchange_tools import histogram_edges
from exchange_tools.bench import book_tags, edge
from exchange_tools.rounding import fmt, rounded, scaled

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


def fmt_int(x: float, favourable: str | None = None) -> str:
    """A whole number with thousands separators. A value that is not already whole is a
    rounded measurement, so it needs the direction that is unfavourable to the engine
    (exchange_tools.rounding): high for rates, low for costs, none for config values."""
    if float(x).is_integer():
        return f"{int(x):,}"
    if favourable is None:
        raise ValueError(f"fmt_int({x!r}) rounds: give favourable high, low, small or none")
    return fmt(x, 0, favourable, grouping=True)


def fmt_ns(ns: float, favourable: str = "low") -> str:
    """A latency in ns, µs or ms, rounded up (low) unless it is a baseline's."""
    if ns < 1_000:
        return f"{fmt(ns, 0, favourable)} ns"
    if ns < 1_000_000:
        return f"{fmt(ns / 1_000, 1, favourable)} µs"
    return f"{fmt(ns / 1_000_000, 2, favourable)} ms"


# Roadmap failover target (ms) the chaos section reports against.
FAILOVER_TARGET_MS = 100
# Runs whose numbers include a known defect fixed later, keyed by commit prefix.
COMMIT_NOTES = {
    "aa1c7e3": "built before the risk-layer fix (commit 7971e42), so the slower risk "
    "layer is inside these numbers",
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


@dataclass(frozen=True)
class Kind:
    """A family of committed results that answer the same question. `by` says which
    recorded field orders them: "date", the run's own UTC time (`timestamp_utc`, `utc`,
    or the earliest `machine_before.time` of its rows), or "run", its GitHub Actions run
    id (`run`, `run_id`, the largest run of its `runners`, or of its `dispatches`)."""

    what: str
    prefixes: tuple[str, ...] = ()
    by: str = "date"
    match: Callable[[dict], bool] | None = None  # a content test, for kinds not named by prefix


KINDS: dict[str, Kind] = {
    "bench": Kind("in-process matching benchmark", by="date", match=lambda d: "books" in d),
    "scale": Kind("in-process scale study", ("scale-",)),
    "scaling": Kind("scored one-shard-per-runner scaling run", ("scaling-score-",), by="run"),
    "ten-shards": Kind("ten-shards rounds (exploratory points)", ("ten-shards-gha-",), by="run"),
    "e2e-grpc": Kind(
        "the 3-shard cell over gRPC, client and shards on one Apple M4",
        ("e2e-", "m4-3shard-grpc-"),
    ),
    "failover-row": Kind("scored failover row", ("failover-row-score-",), by="run"),
    "failover-ab": Kind("scored failover fsync A/B", ("failover-ab-score-",), by="run"),
    "failover-floor": Kind("scored shared-disk floor run", ("failover-floor-score-",), by="run"),
    "chaos": Kind("single-machine chaos run", ("chaos-",)),
    "auction-1m": Kind(
        "scored 1M auctions/s run over binary entry", ("eba1-auction-1m-",), by="run"
    ),
    "auction-ceiling": Kind("auction ceiling by layer", ("ceiling-auction-gha-",), by="run"),
    "auction-callback": Kind(
        "auction gRPC callback-server A/B", ("callback-auction-ab-gha-",), by="run"
    ),
    "compete-week": Kind("scored competition week", ("week100m-score-gha-",), by="run"),
    "compete-diag": Kind("competition diagnosis run", ("compete-diag-",), by="run"),
}


def probe(d: object, k: str) -> object:
    """d[k] if d is an object holding k, else None: an ordering probe, not a rendered value
    (a missing field read with .get is what the site tests treat as a rendering bug)."""
    return d[k] if isinstance(d, dict) and k in d else None


def recorded_utc(d: dict) -> datetime | None:
    """The UTC time the result records for its run, or None."""
    for k in ("timestamp_utc", "utc"):
        if k in d and isinstance(d[k], str):
            t = datetime.fromisoformat(d[k])
            return t if t.tzinfo else t.replace(tzinfo=UTC)
    rows = probe(d, "rows")
    times = [
        t
        for r in (rows if isinstance(rows, list) else [])
        if isinstance(t := probe(probe(r, "machine_before"), "time"), str)
    ]
    if times:
        return min(datetime.fromisoformat(t) for t in times)
    return None


def recorded_run(d: dict) -> int | None:
    """The GitHub Actions run id the result records (the largest, for several), or None."""
    for k in ("run", "run_id"):
        if k in d and str(d[k]).isdigit():
            return int(d[k])
    runners = probe(d, "runners") or []
    if isinstance(runners, dict):
        runners = list(runners.values())
    ids = [int(r["run"]) for r in runners if str(probe(r, "run")).isdigit()]
    ids += [int(x) for x in probe(d, "dispatches") or [] if str(x).isdigit()]
    return max(ids) if ids else None


def of_kind(results: Path, kind: str) -> list[dict]:
    """Every committed result of a kind, oldest first by its recorded field. A file of
    the kind that records no such field is an error, not a silent skip."""
    k = KINDS[kind]
    if k.match:
        files = sorted(results.glob("*.json"))
    else:
        files = sorted(p for pre in k.prefixes for p in results.glob(f"{pre}*.json"))
    out = []
    for p in files:
        try:
            d = json.loads(p.read_text())
        except json.JSONDecodeError:
            continue
        if not isinstance(d, dict) or (k.match and not k.match(d)):
            continue
        key = recorded_utc(d) if k.by == "date" else recorded_run(d)
        if key is None:
            raise ValueError(f"{p.name}: no recorded {k.by} to order the {kind} kind by")
        d["_file"], d["_key"] = p.name, key
        out.append(d)
    return sorted(out, key=lambda d: d["_key"])


def newest(results: Path, kind: str) -> dict | None:
    runs = of_kind(results, kind)
    return runs[-1] if runs else None


def when(d: dict) -> str:
    k = d["_key"]
    return k.strftime("%Y-%m-%d %H:%M UTC") if isinstance(k, datetime) else f"run {k}"


def src(d: dict, kind: str) -> str:
    """The file a section shows, named on the page: the newest of its kind."""
    return f'<code class="src" data-kind="{esc(kind)}">{esc(d["_file"])}</code>'


def earlier(results: Path, kind: str) -> str:
    """Older files of a kind, named, so a reader can find them; their figures are not shown."""
    old = of_kind(results, kind)[:-1]
    if not old:
        return ""
    names = ", ".join(
        f'<code class="src-earlier">{esc(d["_file"])}</code> ({esc(when(d))})'
        for d in reversed(old)
    )
    return f'<p class="meta">Earlier results of this kind, newest first: {names}.</p>'


def present(d: dict, fields: list[tuple[str, str, Callable[[object], str]]]) -> str:
    """'label value' for each field the file has; a missing field is left out, never
    rendered as None."""
    return ", ".join(
        f"{label} {fmt(d[k])}".strip() for k, label, fmt in fields if k in d and d[k] is not None
    )


def load_flag(load: float | None, cores: int | None) -> str:
    if load is None:
        return ""
    cores = cores or 10
    cls = "flag" if load > cores else "ok"
    note = " (above the core count: a lower bound, not a benchmark)" if load > cores else ""
    return f'<span class="{cls}">load {fmt(load, 1, "none")}{note}</span>'


def lat_cell(b: dict, key: str, favourable: str) -> str:
    """A book's median percentile at its edge (bench.edge); a dash where the record lacks
    the median or the largest run's value the edge needs."""
    if key + "_median" not in b or key + "_max" not in b:
        return "-"
    return fmt_ns(edge(b, key, favourable), favourable)


def section_bench(results: Path) -> str:
    d = newest(results, "bench")
    if d is None:
        return "<p>No in-process benchmark recorded yet.</p>"
    m = d.get("machine", {})
    rows = []
    for book, b in d["books"].items():
        det = d.get("determinism", {}).get(book, {})
        rate, lat = book_tags(book)  # the map book is the baseline: the opposite tags
        rows.append(
            f"<tr><td>{esc(book)}</td><td>{fmt_int(b['msgs_per_sec_median'], rate)}</td>"
            f"<td>±{fmt(b['msgs_per_sec_spread_pct'] / 2, 1, 'low')}%</td><td>{lat_cell(b, 'p50_ns', lat)}</td>"
            f"<td>{lat_cell(b, 'p99_ns', lat)}</td><td>{lat_cell(b, 'p999_ns', lat)}</td>"
            f"<td>{'yes' if det.get('identical') else 'no'}</td></tr>"
        )
    inp = d.get("input", {})
    return (
        f'<p class="meta">{esc(d.get("timestamp_utc", ""))}, commit <code>{esc(str(d.get("commit", ""))[:7])}</code>, '
        f"{esc(m.get('cpu', ''))} ({m.get('cores', '?')} cores), {load_flag(m.get('load_avg_1m'), m.get('cores'))}. "
        f"Input {esc(inp.get('name', ''))}: {fmt_int(inp.get('messages', 0))} messages, {esc(inp.get('kind', ''))}. "
        f"Median of {d.get('repeat', '?')} runs; the noise column is half the max-min spread. "
        "The fast book's p50, p99 and p99.9 are histogram bucket upper edges, the map "
        "baseline's bucket lower edges. "
        f"Source {src(d, 'bench')}.</p>"
        "<table><tr><th>Book</th><th>msgs/s (median)</th><th>Noise</th><th>p50</th><th>p99</th><th>p99.9</th><th>Replay identical</th></tr>"
        + "".join(rows)
        + "</table>"
        + earlier(results, "bench")
    )


def section_e2e(results: Path) -> str:
    d = newest(results, "e2e-grpc")
    if d is None:
        return "<p>No end-to-end run recorded yet.</p>"
    body = e2e_rows_html(d) if "rows" in d else e2e_summary_html(d)
    return body + earlier(results, "e2e-grpc")


def e2e_rows_html(d: dict) -> str:
    """A 3-shard harness result (scripts/m4_3shard.py and its scored variants): one row
    per run, each client and arm, kept or voided as the file records."""
    rows = sorted(d["rows"], key=lambda r: (r["client"], r["arm"], r.get("block", 0), r["run"]))
    has_resp = any("response_time" in r["loadgen"] for r in rows)
    has_void = any("void" in r for r in rows)
    trs = []
    for r in rows:
        lg = r["loadgen"]
        logs = r.get("logs_replay_identical")
        logs_s = f"{sum(bool(x) for x in logs)}/{len(logs)}" if isinstance(logs, list) else "n/a"
        # the echo arm is the control (matching = engine - echo): rate up, latency down
        rate, lat = ("low", "high") if r["arm"] == "echo" else ("high", "low")

        def at_edge(v: float, lat: str = lat) -> str:  # ours: the bucket's upper edge
            return fmt_ns(v if lat == "high" else histogram_edges.edges(v)[1], lat)

        resp = f"<td>{at_edge(lg['response_time']['p99_ns'])}</td>" if has_resp else ""
        void = f"<td>{'voided' if r.get('void') else 'kept'}</td>" if has_void else ""
        trs.append(
            f"<tr><td>{esc(r['client'])}</td><td>{esc(r['arm'])}</td><td>{r.get('block', r['run'])}</td>"
            f"<td>{fmt_int(lg['achieved_rate'], rate)}</td><td>{at_edge(lg['rtt']['p99_ns'])}</td>{resp}"
            f"<td>{lg['errors']}</td><td>{logs_s}</td>{void}</tr>"
        )
    sc = d.get("scored") or {}
    status = sc.get("status") or {
        k: ("held" if v else "not held") for k, v in (sc.get("claims") or {}).items()
    }
    claims = (
        "<p>Claims as scored: "
        + "; ".join(f"<code>{esc(k)}</code> {esc(v)}" for k, v in status.items())
        + "</p>"
        if status
        else ""
    )
    pred = (
        f" Pre-registered in <code>{esc(sc['prediction'])}</code>." if sc.get("prediction") else ""
    )
    clients = "; ".join(
        f"<code>{esc(k)}</code>: <code>{esc(' '.join(v))}</code>" for k, v in d["clients"].items()
    )
    return (
        f'<p class="meta">{esc(when(d))}, commit <code>{esc(str(d.get("commit", ""))[:7])}</code>, '
        f"{esc(d.get('cpu_model', ''))}. {d['shards']} shards and the gRPC load generator on one "
        f"machine over loopback, {fmt_int(d['rate'], 'none')} orders/s offered in total ({esc(d.get('mode', ''))} mode), "
        f"input {esc(d.get('input', ''))}. Clients: {clients}. The echo arm answers without matching. "
        f"Latencies are the load generator's histogram buckets: the engine arm's are bucket upper edges, "
        f"the echo arm's (a control) bucket lower edges.{pred} Source {src(d, 'e2e-grpc')}.</p>"
        "<table><tr><th>Client</th><th>Arm</th><th>Block</th><th>Achieved/s</th><th>RTT p99</th>"
        + ("<th>Response p99 (from the intended send)</th>" if has_resp else "")
        + "<th>Errors</th><th>Shard logs replayed</th>"
        + ("<th>Run</th>" if has_void else "")
        + "</tr>"
        + "".join(trs)
        + "</table>"
        + claims
    )


def e2e_summary_html(d: dict) -> str:
    m = d.get("machine", {})
    s = d["summary"]

    def up(key: str) -> str:  # ours: the median of the runs' bucket upper edges
        if not d.get("runs"):
            return fmt_ns(s[f"rtt_{key}"])
        return fmt_ns(
            statistics.median(histogram_edges.edges(r["loadgen"]["rtt"][key])[1] for r in d["runs"])
        )

    rows = [
        f"<tr><td>{d.get('shards')} shard(s), {esc(d.get('mode', ''))}</td><td>{fmt_int(d.get('rate', 0), 'none')}</td>"
        f"<td>{fmt_int(s['achieved_rate_median'], 'high')}</td><td>{up('p50_ns')}</td><td>{up('p99_ns')}</td>"
        f"<td>{up('p999_ns')}</td><td>{s['errors']}</td><td>{s['logs_reproduced']}/{s['logs_total']}</td></tr>"
    ]
    e = d.get("echo_summary")
    if e:
        rows.append(
            # the echo row is the control (matching = engine - echo): rate up, latency down
            f"<tr><td>echo reference (no matching)</td><td>{fmt_int(d.get('rate', 0), 'none')}</td><td>{fmt_int(e['achieved_rate_median'], 'low')}</td>"
            f"<td>{fmt_ns(e['rtt_p50_ns'], 'high')}</td><td>{fmt_ns(e['rtt_p99_ns'], 'high')}</td><td>{fmt_ns(e['rtt_p999_ns'], 'high')}</td><td>{e['errors']}</td><td>n/a</td></tr>"
        )
    return (
        f'<p class="meta">{esc(d.get("timestamp_utc", ""))}, commit <code>{esc(str(d.get("commit", ""))[:7])}</code>, '
        f"{esc(m.get('cpu', ''))}, {load_flag(m.get('load_avg_1m'), m.get('cores'))}. Shards and load generator on one "
        f"machine over localhost gRPC; median of {d.get('repeat', '?')} runs. The engine's "
        f"percentiles are histogram bucket upper edges, the control's bucket lower edges."
        f"{commit_note(d.get('commit'))} "
        f"Source {src(d, 'e2e-grpc')}.</p>"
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
        up = lambda v, d: float(rounded(v, d, "low"))  # noqa: E731  failover time: round up
        stats.update(
            min=up(ms[0], 1),
            median=up(statistics.median(ms), 2),  # mean of two middles: keep .05
            p90=up(ms[int(0.9 * (len(ms) - 1))], 1),
            max=up(ms[-1], 1),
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


def held(x: object) -> str:
    return {True: "held", False: "not held", None: "not scored"}.get(x, esc(x))  # type: ignore[arg-type]


def claims_line(claims: dict) -> str:
    """Each claim as the scorer recorded it ({"held": bool} or a bare bool)."""
    items = [
        f"<code>{esc(k)}</code> {held(v.get('held') if isinstance(v, dict) else v)}"
        for k, v in claims.items()
    ]
    return f"<p>Claims as scored: {'; '.join(items)}.</p>" if items else ""


def failover_row_html(results: Path, d: dict) -> str:
    met = d["row_met"]
    trs = "".join(
        f"<tr><td>{esc(r['cpu_model'])}</td><td>{'on' if r['fsync'] else 'off'}</td><td>{fmt_int(r['kills'])}</td>"
        f"<td>{r['failover_median_ms']}</td><td>{r['failover_p99_ms']}</td><td>{r['failover_max_ms']}</td>"
        f"<td>{fmt_int(r['under_bound'])} of {fmt_int(r['failovers_timed'])}</td><td>{fmt_int(r['acknowledged'])}</td>"
        f"<td>{r['lost_acknowledged']}</td><td>{r['duplicate_accepts']}</td><td>{'yes' if r['logs_ok'] else 'no'}</td></tr>"
        for r in d["runs"]
    )
    return (
        f"<h3>Scored failover row: kill to the next accepted order</h3>"
        f'<p class="meta">Run <code>{esc(d["run"])}</code>, commit <code>{esc(d["commit"][:7])}</code>, '
        f"one runner per row, pre-registered in <code>{esc(d['prediction'])}</code>. Source {src(d, 'failover-row')}.</p>"
        f'<p><strong class="{"ok" if met else "flag"}">This run, failover under {FAILOVER_TARGET_MS} ms on '
        f"every kill: {'met' if met else 'not met'}.</strong> {fmt_int(d['under_100ms_total'])} of "
        f"{fmt_int(d['failovers_total'])} under {FAILOVER_TARGET_MS} ms; slowest {d['failover_max_ms']} ms.</p>"
        "<table><tr><th>Runner CPU</th><th>fsync</th><th>Kills</th><th>Median (ms)</th><th>p99 (ms)</th>"
        f"<th>Max (ms)</th><th>Under {FAILOVER_TARGET_MS} ms</th><th>Acknowledged</th><th>Lost</th>"
        f"<th>Accepted twice</th><th>Logs identical and replayed</th></tr>{trs}</table>"
        + claims_line(d["claims"])
        + earlier(results, "failover-row")
    )


def failover_ab_html(d: dict) -> str:
    cpus = ", ".join(sorted({r["cpu_model"] for r in d["runners"].values()}))
    trs = "".join(
        f"<tr><td><code>{esc(arm)}</code></td><td>{fmt_int(a['kills'])}</td>"
        f"<td>{fmt_int(a['under_100ms'])} of {fmt_int(a['kills'])}</td><td>{a['failover_median_ms']}</td>"
        f"<td>{a['failover_p99_ms']}</td><td>{a['failover_max_ms']}</td><td>{fmt_int(a['acknowledged'])}</td></tr>"
        for arm, a in d["arms"].items()
    )
    return (
        "<h3>Scored A/B: fsync on the Raft loop (<code>sync</code>) against "
        "<code>--raft-fsync-async</code> (<code>async</code>)</h3>"
        f'<p class="meta">Run <code>{esc(d["run"])}</code>, commit <code>{esc(d["commit"][:7])}</code>, '
        f"{len(d['runners'])} runners ({esc(cpus)}), pre-registered in <code>{esc(d['prediction'])}</code>. "
        f"Source {src(d, 'failover-ab')}.</p>"
        f"<table><tr><th>Arm</th><th>Kills</th><th>Under {FAILOVER_TARGET_MS} ms</th><th>Median (ms)</th>"
        f"<th>p99 (ms)</th><th>Max (ms)</th><th>Acknowledged</th></tr>{trs}</table>"
        + claims_line(d["claims"])
    )


def failover_floor_html(d: dict) -> str:
    cpus = ", ".join(sorted({d["jobs"][j]["cpu_model"] for j in d["informative_jobs"]}))
    rows = d["claims"].get("rows", {})
    trs = "".join(
        f"<tr><td><code>{esc(arm)}</code></td><td>{fmt_int(a['scored_kills'])}</td><td>{fmt_int(a['slow_kills'])}</td>"
        f"<td>{a['spurious_elections_per_h']}</td><td>{esc(rows.get(arm, {}).get('line', ''))}</td></tr>"
        for arm, a in d["arms"].items()
    )
    return (
        "<h3>Scored shared-disk floor run</h3>"
        f'<p class="meta">Dispatches {", ".join(f"<code>{esc(x)}</code>" for x in d["dispatches"])}, '
        f"commit <code>{esc(d['commit'][:7])}</code>, scored on the {len(d['informative_jobs'])} runners whose "
        f"disk probe qualified them ({esc(cpus)}), pre-registered in <code>{esc(d['prediction'])}</code>; "
        f"verdict: {esc(d['verdict'])}. Source {src(d, 'failover-floor')}.</p>"
        f"<table><tr><th>Arm</th><th>Scored kills</th><th>Kills at {FAILOVER_TARGET_MS} ms or more</th>"
        f"<th>Spurious elections an hour (kill-free time)</th><th>Row</th></tr>{trs}</table>"
    )


def section_chaos(results: Path) -> str:
    parts = []
    if (d := newest(results, "failover-row")) is not None:
        parts.append(failover_row_html(results, d))
    if (d := newest(results, "failover-ab")) is not None:
        parts.append(failover_ab_html(d))
    if (d := newest(results, "failover-floor")) is not None:
        parts.append(failover_floor_html(d))
    mac = chaos_mac_html(results)
    if not parts and not mac:
        return "<p>No chaos run recorded yet.</p>"
    if mac and parts:
        mac = "<h3>Earlier: single-machine chaos runs</h3>" + mac
    return "".join(parts) + mac


def chaos_mac_html(results: Path) -> str:
    d = newest(results, "chaos")
    if d is None:
        return ""
    runs = of_kind(results, "chaos")
    f, note, extra = chaos_stats(d)
    c = d["check"]
    under, n = under_target(d)
    met = n > 0 and under == n and d.get("kills") == n
    verdict = (
        f'<p><strong class="{"ok" if met else "flag"}">Roadmap target, failover under '
        f"{FAILOVER_TARGET_MS} ms on every kill, in this run: {'met' if met else 'not met'}.</strong> "
        f"{fmt_int(under)} of {fmt_int(n)} failovers were under {FAILOVER_TARGET_MS} ms.</p>"
    )
    others = [
        r
        for r in runs[:-1]
        if "failover_definition" in r and r.get("failover_ms", {}).get("median") is not None
    ]
    other_rows = "".join(
        f'<tr><td><code class="src-earlier">{esc(r["_file"])}</code></td><td>{esc(str(r.get("commit") or "not recorded"))}</td>'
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
        f"tick {d.get('tick_ms')} ms, fsync {'on' if d.get('fsync') else 'off'}, load {d.get('load_avg_1m_before')} to {d.get('load_avg_1m_after')}. "
        f"Source {src(d, 'chaos')}.</p>"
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
            f"<td>{d['within_1pct']}/{d['total']} ({fmt(scaled(d['within_1pct'] / d['total'], 100), 0, 'high')}%)</td>"
            f"<td>{fmt(scaled(d['worst_dev'], 100), 2, 'small')}%</td><td>{fmt(scaled(d['mean_abs_dev'], 100), 2, 'low')}%</td><td>{d['overspent']}</td>"
            f"<td>{fmt(d['load_avg'][0], 1, 'none')}</td></tr>"
        )
    return (
        '<p class="meta">7-day simulation of the auction core: intraday value curve, lognormal private values, '
        "budgets at 20 to 80% of unthrottled spend. Target: within 1% of the daily budget on every advertiser-day.</p>"
        "<table><tr><th>Advertisers</th><th>Seed</th><th>Days × auctions</th><th>Within 1%</th><th>Worst</th><th>Mean abs</th><th>Overspent</th><th>Load</th></tr>"
        + "".join(rows)
        + "</table>"
    )


def section_compete(results: Path, out: Path) -> str:
    parts = []
    if (w := newest(results, "compete-week")) is not None:
        parts.append(compete_week_html(w))
    if (d := newest(results, "compete-diag")) is not None:
        parts.append(compete_diag_html(d, out))
    if not parts:
        return "<p>No competition recorded yet. The harness is <code>uv run compete</code> in sdk/python; results land here when a run is committed.</p>"
    return "".join(parts)


def compete_week_html(d: dict) -> str:
    w, wk = d["raw"]["week"], d["summary"]["week"]
    c = w["check"]
    claims = d["claims"]
    n_held = sum(bool(v) for v in claims.values())
    met = claims.get("1_target_met") is True
    unit = w["target_unit"].replace("_", " ")
    return (
        f'<p class="meta">Run <code>{esc(d["run"])}</code>, commit <code>{esc(d["commit"][:7])}</code>, '
        f"pre-registered in <code>{esc(d['prediction'])}</code>: {n_held} of {len(claims)} claims held. "
        f"{sum(w['population'].values())} bots, {w['days_expected']} days, "
        f"{sum(int(v) for v in w['parts_per_day'].values())} chained parts on Actions runners. "
        f"Source {src(d, 'compete-week')}.</p>"
        f'<p><strong class="{"ok" if met else "flag"}">Target {fmt_int(w["target"])} {esc(unit)}: '
        f"{'met' if met else 'not met'}.</strong> {fmt_int(wk['new_orders'])} new orders in "
        f"{fmt_int(wk['messages'])} order messages, {fmt_int(wk['trades'])} trades; "
        f"incident-free: {'yes' if w['incident_free'] else 'no'}; every shard log replayed identically: "
        f"{'yes' if c['logs_replay_identically'] else 'no'}; account-days reconciled: "
        f"{fmt_int(c['reconciled_account_days'])}.</p>"
    )


def compete_diag_html(d: dict, out: Path) -> str:
    link = ""
    if render_leaderboard and "leaderboard" in d and isinstance(d["leaderboard"], dict):
        names = (
            {int(k): v for k, v in d.get("names", {}).items()}
            if isinstance(d.get("names"), dict)
            else None
        )
        (out / "leaderboard.html").write_text(
            render_leaderboard(d["leaderboard"], "Leaderboard", names)
        )
        link = ' <a href="leaderboard.html">Full leaderboard</a>.'
    yes_no = lambda v: "yes" if v else "no"  # noqa: E731
    facts = present(
        d,
        [
            ("bots", "bots:", str),
            ("day_seconds", "day length (s):", str),
            ("wall_s", "wall time (s):", str),
            ("messages", "messages:", fmt_int),
            ("msgs_per_s", "messages/s:", fmt_int),
            ("incidents", "incidents:", str),
            ("reconcile_mismatches", "reconcile mismatches:", str),
            ("logs_replay_identically", "logs replayed identically:", yes_no),
        ],
    )
    return (
        f'<p class="meta">Earlier: diagnosis run <code>{esc(d.get("run_id", ""))}</code>, not the scored '
        f"week. {esc(facts)}. Source {src(d, 'compete-diag')}.{link}</p>"
    )


def section_auction(results: Path) -> str:
    parts = []
    if (d := newest(results, "auction-1m")) is not None:
        parts.append(auction_1m_html(d))
    if (d := newest(results, "auction-ceiling")) is not None:
        parts.append(auction_ceiling_html(d))
    if (d := newest(results, "auction-callback")) is not None:
        parts.append(auction_callback_html(d))
    for x in load_all(results, "auction-"):
        m = x.get("machine") or {}
        load = ((m.get("state") or {}).get("load_avg") or [None])[0]
        parts.append(
            f'<p class="meta">Earlier service run, {esc(x.get("utc", ""))} on {esc(m.get("cpu", ""))}, '
            f"{load_flag(load, m.get('cores'))}: "
            f'<code class="src-earlier">{esc(x["_file"])}</code>; the runs above are later.</p>'
        )
    return "".join(parts) or "<p>No auction throughput run recorded yet.</p>"


def auction_1m_html(d: dict) -> str:
    trs = []
    for r in d["runners"]:
        c = r["claims"]
        agg = c["1"]["aggregates"]
        offered = [
            k.split("@")[1]
            for k, v in r["summary"]["rows"].items()
            if "@" in k and "aggregate_per_s" in v and v["aggregate_per_s"] == agg
        ]
        trs.append(
            f"<tr><td><code>{esc(r['run'])}</code></td><td>{esc(r['cpu_model'])}</td>"
            f"<td>{fmt_int(int(offered[0])) if offered else ''}</td>"
            f"<td>{' / '.join(fmt_int(v, 'high') for v in agg)}</td>"
            f"<td>{' / '.join(str(v) for v in c['3']['server_us'])}</td><td>{c['3']['ratio_to_grpc']}</td>"
            f"<td>{sum(bool(v.get('holds')) for v in c.values())} of {len(c)}</td></tr>"
        )
    return (
        "<h3>Auctions over binary entry, the roadmap's target rate</h3>"
        f'<p class="meta">Pre-registered in <code>{esc(d["prediction"])}</code>; claims held: '
        f"{esc(d['claims_held'])}. The shards and the load generator on each runner, bidders in process, "
        f"every answer checked against its shard's log. Source {src(d, 'auction-1m')}.</p>"
        "<table><tr><th>Run</th><th>Runner CPU</th><th>Offered/s</th><th>Answered/s (three rounds)</th>"
        "<th>Server CPU per auction (µs)</th><th>Ratio to the gRPC server's</th><th>Claims held</th></tr>"
        + "".join(trs)
        + "</table>"
    )


def auction_ceiling_html(d: dict) -> str:
    trs = []
    for r in d["runners"]:
        sm = r["summary"]
        inp = sm.get("inproc") or {}
        g = sm.get("grpc") or {}
        trs.append(
            f"<tr><td><code>{esc(r['run'])}</code></td><td>{esc(sm['cpu_model'])}</td>"
            f"<td>{fmt_int(inp['one_process_per_s'], 'high') if inp.get('one_process_per_s') else 'not measured'}</td>"
            f"<td>{fmt_int(g['ceiling_per_s'], 'high') if g.get('ceiling_per_s') else 'not measured'}</td>"
            f"<td>{g['server_cpu_us_per_auction'] if g.get('server_cpu_us_per_auction') else 'not measured'}</td></tr>"
        )
    return (
        "<h3>Auction ceiling by layer</h3>"
        f'<p class="meta">Commit <code>{esc(d["commit"][:7])}</code>, one runner per row, server and '
        f"load generator on the same runner; the file records no prediction. Source {src(d, 'auction-ceiling')}.</p>"
        "<table><tr><th>Run</th><th>Runner CPU</th><th>In process, one CPU (auctions/s)</th>"
        "<th>gRPC ceiling (auctions/s)</th><th>gRPC server CPU per auction (µs)</th></tr>"
        + "".join(trs)
        + "</table>"
    )


def auction_callback_html(d: dict) -> str:
    trs = []
    for r in d["runners"]:
        arms = r["summary"]["arms"]
        base = [v["ceiling_per_s"] for k, v in arms.items() if k.endswith("-base")]
        change = [v["ceiling_per_s"] for k, v in arms.items() if k.endswith("-change")]
        ratios = list(r["summary"]["score"]["ceiling_ratio_per_pair"].values())
        trs.append(
            f"<tr><td><code>{esc(r['run'])}</code></td><td>{esc(r['cpu_model'])}</td>"
            f"<td>{fmt_int(min(base), 'low')} to {fmt_int(max(base), 'low')}</td>"
            f"<td>{fmt_int(min(change), 'high')} to {fmt_int(max(change), 'high')}</td>"
            f"<td>{min(ratios)} to {max(ratios)}</td></tr>"
        )
    return (
        "<h3>gRPC callback server against the sync server, ceiling A/B</h3>"
        f'<p class="meta">Change <code>{esc(d["commit"][:7])}</code>; each runner ran both arms in alternating pairs in '
        f"one job. Source {src(d, 'auction-callback')}.</p>"
        "<table><tr><th>Run</th><th>Runner CPU</th><th>Sync server ceiling (auctions/s)</th>"
        "<th>Callback server ceiling (auctions/s)</th><th>Ratio per pair</th></tr>"
        + "".join(trs)
        + "</table>"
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
        f'<text x="{pad}" y="{pad / 2}">{fmt(top, 0, "none")}M msgs/s</text>'  # axis top, not a figure
        f'<text x="{w / 2}" y="{h - pad / 8}" text-anchor="middle">shards</text></svg>'
    )


def section_scale(results: Path) -> str:
    d = newest(results, "scale")
    if d is None:
        return "<p>No scale study recorded yet.</p>"
    m = d["machine"]
    one = d["rows"][0]["aggregate_msgs_per_sec"] / d["rows"][0]["shards"]
    rows = "".join(
        f"<tr><td>{r['shards']}</td><td>{fmt_int(r['aggregate_msgs_per_sec'], 'high')}</td>"
        f"<td>{fmt(scaled(r['aggregate_msgs_per_sec'] / (r['shards'] * one), 100), 0, 'high')}%</td></tr>"
        for r in d["rows"]
    )
    return (
        f'<p class="meta">{esc(d["utc"])}, commit <code>{esc(d["commit"][:7])}</code>, '
        f"{esc(m.get('cpu', ''))}, {load_flag(m.get('load_avg_1m'), m.get('cores'))}. "
        "Independent shards on separate cores, in process (no network); the dashed line is linear "
        f"scaling from one shard. Source {src(d, 'scale')}.</p>"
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
        f'<text x="{pad}" y="{pad / 2}">{fmt(vmax / 1e6, 0, "none")}M msgs/s</text>'  # axis top
        f'<text x="{w / 2}" y="{h - pad / 8}" text-anchor="middle">shards (one per runner)</text></svg>'
    )


def section_runners(results: Path) -> str:
    """The scored scaling run (scaling-score-*.json) with the ten-shards run's rounds as
    exploratory, unscored points."""
    d = newest(results, "scaling")
    if d is None:
        return "<p>No one-shard-per-runner scaling run recorded yet.</p>"
    sums = [(p["n"], v) for p in d["per_n"] for v in p["sum_of_cell_rates"]]
    aggs = [(p["n"], v) for p in d["per_n"] for v in p["aggregate_rate"] if v]
    series = [
        ("aggregate, one window (scored run)", "#246", aggs),
        ("sum of the shards' own rates, separate windows", "#9a6", sums),
    ]
    e = newest(results, "ten-shards")
    if e is not None:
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
        f"<td>{' / '.join(fmt_int(v, 'high') for v in p['aggregate_rate'] if v)}</td>"
        f"<td>{' / '.join(fmt_int(v, 'high') for v in p['sum_of_cell_rates'])}</td>"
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
        "the grey points are an earlier run offered less than capacity, exploratory and not scored. "
        f"Source {src(d, 'scaling')}"
        + (f", grey points {src(e, 'ten-shards')}" if e is not None else "")
        + ".</p>"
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
