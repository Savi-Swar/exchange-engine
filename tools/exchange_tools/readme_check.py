"""Every number in README.md is generated from committed JSON or declared.

Hand-typed numbers drift; tables generated from committed results do not. This
check enforces that split:

1. Generated blocks (between `<!-- NAME:start -->` and `<!-- NAME:end -->`) must
   equal a fresh render of a committed JSON in bench/results/: `bench` and `e2e`
   by their tools' own renderers (any committed run may be the one shown),
   `pacing` from all pacing runs, `chaos` from the latest chaos run, `auction`
   and `scale` from any committed run of their tools, `zones` (Raft simulator
   failover study) and `soak` likewise.
2. Every other number in README.md prose (outside code fences, inline code and
   link targets) must be covered by an entry in readme-numbers.json: either
   `measured`, which names a committed JSON file and a path whose value must
   match the number as printed (with `count_below`, the number of items in the
   list at that path whose field is below a bound), `computed`, a figure
   derived from committed files (a count, sum, min, max, median or arithmetic
   over paths; see `evaluate`), `quoted`, a constant whose text is in a
   committed file (a frozen prediction, a script, a config), or `literal`,
   which says why the number is not a measurement (a target, a section number,
   a protocol version, a config value written in the command next to it).
   Every literal carries a `kind`: date, name, label, target or config (not a
   measurement), or unsourced (a derived figure with no committed source yet).
   The unsourced count must equal `unsourced_literal_ceiling`: it may only go
   down, and each change lowers the ceiling with it.
   A measured number that is rounded rounds against the engine. Its entry says which
   way is favourable in `favourable`: `high` (more is better for the engine: the
   printed value must be the floor), `low` (less is better: the ceiling), `small`
   (nearer zero is better: rounded away from zero) or `none` with a `reason` (not
   the engine's result: rounded to nearest). An untagged rounded entry fails.
3. Numbers in the string literals of the results site generator (site.py) must
   be declared the same way under `site_literal`: everything else on the page
   is computed from JSON.

    uv run readme-check                 # CI: fails on any stale block or undeclared number
    uv run readme-check --update        # rewrite every block not written by its tool
"""

from __future__ import annotations

import argparse
import ast
import contextlib
import fnmatch
import json
import re
import statistics
import subprocess
import sys
from decimal import Decimal
from pathlib import Path, PurePosixPath

from exchange_tools import auction_bench, bench, e2e, histogram_edges, mdfanout, scale, soak, zones
from exchange_tools.rounding import DIRECTIONS, fmt, is_exact, rounded, scaled
from exchange_tools.site import chaos_stats, fmt_int, load_all

REPO = Path(__file__).resolve().parents[2]
BLOCK = re.compile(r"<!-- (\w+):start -->\n(.*?)\n?<!-- \1:end -->", re.S)
# A number: not glued to a word, path, flag or version on its left.
NUM = re.compile(r"(?<![\w.\-/+:#=])\d[\d,]*(?:\.\d+)?(?![\w.]*\d)")


# -- generated blocks ---------------------------------------------------------
def chaos_block(d: dict) -> str:
    f, note, extra = chaos_stats(d)
    c = d["check"]
    identical = c["inputs_identical_across_replicas"] and c["events_identical_across_replicas"]
    lo, hi = d.get("election_timeout_ms", [None, None])
    terms = [x for x in d.get("failovers", []) if x.get("term_after") is not None]
    raw = [x["failover_ms"] for x in d.get("failovers", []) if x.get("failover_ms") is not None]
    # A kill that took the term up by more than one needed extra elections.
    extra_kills = sum(1 for x in terms if x["term_after"] - x["term_before"] > 1)
    lines = [
        f"Run `{d['_file']}`: {d['replicas']} replicas, {d['kills']} leader kills, tick "
        f"{d['tick_ms']} ms (elections after {lo} to {hi} ms of silence), fsync "
        f"{'on' if d.get('fsync') else 'off'}, load average {d['load_avg_1m_before']} before "
        f"and {d['load_avg_1m_after']} after.",
        "",
        "| metric | value |",
        "|---|---:|",
        f"| client-observed failover, SIGKILL to next accepted order: median / p90 / max "
        f"over {f['n']} kills | {f['median']} / {f['p90']} / {f['max']} ms |",
        f"| orders acknowledged to the client | {fmt_int(c['acknowledged'])} |",
        f"| acknowledged orders missing from the final log | {c['lost_acknowledged']} |",
        f"| orders accepted twice | {c['duplicate_accepts']} |",
        f"| retried orders rejected as duplicates (retry after a deadline) | "
        f"{c['retried_duplicate_rejects']} |",
        f"| replicas with byte-identical input and event logs | "
        f"{'all' if identical else 'not all'} |",
        f"| logs reproduced by `replay` | {'yes' if c['logs_replay_identically'] else 'no'} |",
        f"| elections between kills (restarted replicas) | {extra['between_kills']} |",
        f"| extra elections inside a failover (kills affected) | "
        f"{extra['within_failovers']} ({extra_kills}) |",
    ]
    if "next_kill_waits_for_rejoin" in d:  # runs from the quiet-machine slot on
        ms = [x["failover_ms"] for x in d["failovers"] if x.get("failover_ms") is not None]
        under = sum(1 for m in ms if m < 100)
        lines.append(f"| failovers under 100 ms | {fmt_int(under)} of {fmt_int(len(ms))} |")
        over150 = sum(1 for m in ms if m > 150)
        over200 = sum(1 for m in ms if m > 200)
        lines.append(f"| failovers over 150 ms / over 200 ms | {over150} / {over200} |")
        missing = d["kills"] - len(ms)
        lines.append(f"| kills with no failover within 10 s | {missing} |")
        r = d.get("rejoin_ms") or {}
        if r.get("n"):
            lines.append(
                f"| restarted replica back to the leader's commit index: median / p90 / max "
                f"(first kill, last kill) | {r['median']} / {r['p90']} / {r['max']} ms "
                f"({r['first']}, {r['last']}) |"
            )
    if "catchup_s" in d:
        lines.append(f"| follower catch-up after the last kill | {d['catchup_s']} s |")
    if note:
        dropped = len(raw) - f["n"]
        lines += [
            "",
            f"Provisional. {dropped} of the {len(raw)} recorded failovers were under 1 ms. "
            "That was the harness, not the cluster: it counted an acknowledgment the old "
            "leader sent for an order it had committed just before the SIGKILL landed. "
            "They are left out above; with them the median would read "
            f"{fmt(statistics.median(raw), 2, 'low')} ms. The harness now measures from the kill "
            "to the first success of a call that started after it.",
        ]
    if terms and extra["between_kills"] == 0 and extra["within_failovers"] == 0:
        lines += [
            "",
            f"Terms went from {terms[0]['term_before']} to {terms[-1]['term_after']} over "
            f"{len(terms)} kills: exactly one election per kill, none between kills.",
        ]
    elif terms and "next_kill_waits_for_rejoin" in d:
        lines += [
            "",
            f"Terms went from {terms[0]['term_before']} to {terms[-1]['term_after']} over "
            f"{len(terms)} kills: {extra['between_kills']} elections between kills and "
            f"{extra['within_failovers']} extra elections inside {extra_kills} failovers.",
        ]
    elif terms:
        lines += [
            "",
            f"Terms went from {terms[0]['term_before']} to {terms[-1]['term_after']} over "
            f"{len(terms)} kills: {extra['between_kills']} elections happened between kills, "
            "caused by restarted replicas campaigning before they heard the leader. Raft "
            "pre-vote prevents that (DESIGN.md section 9); runs recorded before it show it.",
        ]
    return "\n".join(lines)


def pacing_block(runs: list[dict]) -> str:
    rows = [
        "| Advertisers | Seed | Days x auctions | Interval | Advertiser-days within 1% "
        "| Worst | Mean abs | Overspent | Load |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for d in sorted(runs, key=lambda d: (-d["advertisers"], d["seed"])):
        rows.append(
            f"| {d['advertisers']} | {d['seed']} | {d['days']} x {fmt_int(d['per_day'])} "
            f"| {d['interval']} | {d['within_1pct']}/{d['total']} "
            f"({fmt(scaled(d['within_1pct'] / d['total'], 100), 0, 'high')}%) "
            f"| {fmt(scaled(d['worst_dev'], 100), 2, 'small')}% "
            f"| {fmt(scaled(d['mean_abs_dev'], 100), 2, 'low')}% "
            f"| {d['overspent']} | {fmt(d['load_avg'][0], 1, 'none')} |"
        )
    return "\n".join(rows)


def expected_blocks(results: Path) -> dict[str, list[str]]:
    """Block name -> every render a committed JSON can produce for it."""
    out: dict[str, list[str]] = {
        "bench": [],
        "e2e": [],
        "pacing": [],
        "chaos": [],
        "auction": [],
        "scale": [],
        "zones": [],
        "soak": [],
        "mdfanout": [],
    }
    for p in sorted(results.glob("*.json")):
        d = json.loads(p.read_text())
        if "books" in d:
            with contextlib.suppress(KeyError):  # first runs predate fields it needs
                out["bench"].append(bench.markdown(d))
        elif p.name.startswith("e2e-"):
            out["e2e"].append(e2e.markdown(d))
        elif p.name.startswith("auction-"):
            out["auction"].append(auction_bench.markdown(d))
        elif p.name.startswith("scale-"):
            out["scale"].append(scale.markdown(d))
        elif p.name.startswith("mdfanout-"):
            out["mdfanout"].append(mdfanout.markdown(d))
        elif p.name.startswith(("zones-", "soak-")):
            d["_file"] = p.name
            kind = "zones" if p.name.startswith("zones-") else "soak"
            out[kind].append((zones if kind == "zones" else soak).markdown(d))
    pacing = load_all(results, "pacing-")
    if pacing:
        out["pacing"].append(pacing_block(pacing))
    chaos = load_all(results, "chaos-")
    if chaos:
        out["chaos"].append(chaos_block(chaos[-1]))
    return out


def check_blocks(text: str, results: Path) -> list[str]:
    errs = []
    exp = expected_blocks(results)
    found = {m.group(1): m.group(2) for m in BLOCK.finditer(text)}
    for name, content in found.items():
        if name not in exp:
            errs.append(f"block {name}: no generator")
        elif content not in exp[name]:
            errs.append(f"block {name}: does not match any render of the committed JSON")
    return errs


def update(text: str, results: Path) -> str:
    exp = expected_blocks(results)
    for name in ("pacing", "chaos", "auction", "scale", "zones", "soak", "mdfanout"):
        if exp[name]:  # renders are in file-name (timestamp) order: the last is the newest
            text = re.sub(
                rf"<!-- {name}:start -->\n.*?<!-- {name}:end -->",
                lambda _m, n=name: f"<!-- {n}:start -->\n{exp[n][-1]}\n<!-- {n}:end -->",
                text,
                flags=re.S,
            )
    return text


# -- prose numbers ------------------------------------------------------------
def prose(text: str) -> str:
    """README text a reader takes as claims: no generated blocks, code, link targets."""
    text = BLOCK.sub(" ", text)
    text = re.sub(r"```.*?```", " ", text, flags=re.S)
    text = re.sub(r"`[^`\n]*`", " ", text)
    text = re.sub(r"\]\([^)]*\)", "]", text)
    text = re.sub(r"<!--.*?-->", " ", text, flags=re.S)
    return re.sub(r"\s+", " ", text)


def lookup(d, path: str):
    """Walk a dotted path. A key that itself holds dots (a file name such as
    "fillgrade.json", where a record embeds the files it scored) is matched by joining
    the parts that follow until a key is found."""
    parts = path.split(".")
    i = 0
    while i < len(parts):
        if isinstance(d, list):
            d = d[int(parts[i])]
            i += 1
            continue
        j = i + 1
        while ".".join(parts[i:j]) not in d and j < len(parts):
            j += 1
        d = d[".".join(parts[i:j])]
        i = j
    return d


def load(path: Path):
    """A committed result: JSON, or JSON Lines (a list of records) for .jsonl files."""
    text = path.read_text()
    if path.suffix == ".jsonl":
        return [json.loads(ln) for ln in text.splitlines() if ln.strip()]
    return json.loads(text)


def resolve(d, path: str) -> list[tuple[str, object]]:
    """(concrete path, value) pairs at `path`. A `*` part stands for every item of a
    list (or every value of an object, by key), so "rows.*.errors" is one pair per row;
    `*[field=value]` keeps only the items whose `field` prints as `value`
    ("blocks.*[arm=v2].kills" is the kills of the v2 blocks). Other parts are walked
    as `lookup` walks them (negative list indexes allowed)."""
    segments = path.split("*")
    pairs: list[tuple[str, object]] = [("", d)]
    for k, seg in enumerate(segments):
        if k > 0:
            keep = None
            if seg.startswith("["):
                cond, seg = seg[1:].split("]", 1)
                field, want = cond.split("=", 1)
                keep = (field, want)
            expanded = []
            for p, v in pairs:
                if not isinstance(v, list | dict):
                    raise TypeError(
                        f"`*` after {p or 'the top'} needs a list or an object, not {v!r}"
                    )
                items = enumerate(v) if isinstance(v, list) else v.items()
                for key, x in items:
                    if keep and not _prints_as(x, *keep):
                        continue
                    expanded.append((f"{p}.{key}" if p else str(key), x))
            pairs = expanded
        seg = seg.strip(".")
        if seg:
            pairs = [(f"{p}.{seg}" if p else seg, lookup(v, seg)) for p, v in pairs]
    return pairs


def _prints_as(item, field: str, want: str) -> bool:
    try:
        v = lookup(item, field)
    except (KeyError, IndexError, TypeError):
        return False
    shown = str(v).lower() if isinstance(v, bool) else str(v)
    return shown == want


COMPARE = {
    "<": lambda a, b: a < b,
    "<=": lambda a, b: a <= b,
    ">": lambda a, b: a > b,
    ">=": lambda a, b: a >= b,
    "==": lambda a, b: a == b,
    "!=": lambda a, b: a != b,
}
AGGREGATES = ("count", "sum", "min", "max", "median")
ARITHMETIC = {
    "add": lambda a, b: a + b,
    "sub": lambda a, b: a - b,
    "mul": lambda a, b: a * b,
    "div": lambda a, b: a / b,
}


class Items(list):
    """The (file, concrete path, value) items a `*` path (or a list) gives an aggregate."""


def _has(item, field: str) -> bool:
    try:
        return lookup(item, field) is not None
    except (KeyError, IndexError, TypeError):
        return False


def _keep(item, where: list) -> bool:
    for field, cmp, bound in where:
        if cmp not in COMPARE:
            raise ValueError(
                f"where {field!r} {cmp!r}: the comparison is not one of {', '.join(COMPARE)}"
            )
        try:
            v = lookup(item, field) if field else item
        except (KeyError, IndexError, TypeError):
            return False
        if v is None or not COMPARE[cmp](v, bound):
            return False
    return True


EDGES = {  # a histogram percentile (the bucket's lower edge, ns) to either edge of its bucket
    "lower_edge": lambda v: histogram_edges.edges(v)[0],
    "upper_edge": lambda v: histogram_edges.edges(v)[1],
}


TICK_EDGES = {  # a ns value converted from a tick histogram's lower edge, and ticks per ns
    "tick_lower_edge": lambda v, r: histogram_edges.tick_edges(v, r)[0],
    "tick_upper_edge": lambda v, r: histogram_edges.tick_edges(v, r)[1],
}


class EdgeRead(tuple):
    """A (file, path) read that a lower_edge / upper_edge operator turned into a bucket
    edge, so the figure is printed from the instrument's edge, not its reported value."""


class TickEdgeRead(EdgeRead):
    """A read a tick_lower_edge / tick_upper_edge operator turned into a bucket edge of a
    histogram kept in TSC ticks and converted to ns (histogram-ticks)."""


def _pairs(kept: list, spec: dict) -> list:
    """Group items into pairs: the same list and the same `by` fields, one item per side
    (the value of field `side`, one of `sides`). Each pair becomes one item, a dict from
    side to (file, path, value), for the aggregate's `each`."""
    by, side, sides = spec["by"], spec["side"], spec["sides"]
    groups: dict = {}
    for f, p, v in kept:
        if f is None:
            raise ValueError("'pair' needs items read from a file")
        s = lookup(v, side)
        if s not in sides:
            raise ValueError(f"pair side {side}={s!r} at {f}:{p} is not one of {sides}")
        key = (f, p.rsplit(".", 1)[0], *(json.dumps(lookup(v, b)) for b in by))
        g = groups.setdefault(key, {})
        if s in g:
            raise ValueError(f"pair {key[1:]} in {f} has two {s!r} items")
        g[s] = (f, p, v)
    out = []
    for key, g in groups.items():
        if set(g) != set(sides):
            raise ValueError(f"pair {key[1:]} in {key[0]} lacks {sorted(set(sides) - set(g))}")
        out.append((key[0], g[sides[0]][1], g))
    return out


def evaluate(
    node: dict, repo: Path, cache: dict | None = None, item: tuple | None = None
) -> tuple[object, list]:
    """The value of a `computed` entry's tree, with the (file, concrete path) of every
    committed value it read. A node is one of:

    - {"file": F, "path": P}: the value at P in committed file F (a list when P has `*`);
    - {"const": x}: a constant written in the entry;
    - {"op": count|sum|min|max|median, "args": [...], "where": [[field, cmp, value]],
      "field": f}: over the items of every arg (lists are flattened one level), keep
      those whose `where` fields compare true (a missing field drops the item), take
      `field` of each (a list of fields: their sum; an item missing one is dropped),
      then count them or aggregate the values;
    - {"op": add|sub|mul|div, "args": [...]}: arithmetic on scalar args, left to right;
    - an aggregate may give "each" instead of "field": an expression worked out per kept
      item, in which {"field": f} is that item's field f (orders / drive_s of each run);
    - with "pair": {"by": [fields], "side": f, "sides": [a, b]} the kept items are first
      grouped into pairs (same list, same `by` values, one item per side) and "each" sees
      one pair, reading {"field": f, "side": a};
    - {"op": lower_edge|upper_edge, "args": [x]}: the edges of the histogram bucket whose
      lower edge is x ns (histogram_edges); an error when x is not a lower edge.
    - {"op": tick_lower_edge|tick_upper_edge, "args": [x, r]}: the same for a histogram
      kept in TSC ticks whose lower edge was converted to x ns at r ticks per ns
      (histogram_edges.tick_edges); an error unless exactly one tick bucket fits.
    """
    cache = {} if cache is None else cache
    if "const" in node:
        return node["const"], []
    if "field" in node and "op" not in node:
        if item is None:
            raise ValueError(f"{{'field': {node['field']!r}}} is only valid inside 'each'")
        if isinstance(item, dict) != ("side" in node):
            raise ValueError("'side' is given exactly when the aggregate pairs its items")
        f, p, v = item[node["side"]] if "side" in node else item
        return lookup(v, node["field"]), ([(f, f"{p}.{node['field']}")] if f else [])
    if "file" in node:
        f = node["file"]
        if f not in cache:
            cache[f] = load(repo / f)
        pairs = resolve(cache[f], node["path"])
        reads = [(f, p) for p, _ in pairs]
        if "*" in node["path"]:
            return Items((f, p, v) for p, v in pairs), reads
        p, v = pairs[0]
        if isinstance(v, list):  # a list at a plain path: its items, as with a final `*`
            return Items((f, f"{p}.{i}", x) for i, x in enumerate(v)), reads
        return v, reads
    op = node.get("op")
    vals, reads, scalar_reads = [], [], []
    for a in node.get("args", []):
        v, r = evaluate(a, repo, cache, item)
        vals.append(v)
        reads += r
        if not isinstance(v, Items):
            scalar_reads += r
    if op in AGGREGATES:
        items = []  # (file, path, value); a scalar arg is an item with no path of its own
        for v in vals:
            items += v if isinstance(v, Items) else [(None, None, v)]
        kept = [it for it in items if _keep(it[2], node.get("where", []))]
        field = node.get("field")
        if "pair" in node:
            if "each" not in node:
                raise ValueError("'pair' needs 'each'")
            kept = _pairs(kept, node["pair"])
        if "each" in node:  # a per-item expression; {"field": f} reads the item
            done, reads = [], []
            for f, p, v in kept:
                x, r = evaluate(node["each"], repo, cache, v if "pair" in node else (f, p, v))
                done.append((f, p, x))
                reads += r
            kept = done
        elif field:
            names = field if isinstance(field, list) else [field]
            kept = [(f, p, v) for f, p, v in kept if all(_has(v, n) for n in names)]
            reads = [(f, f"{p}.{n}") for f, p, _ in kept if f is not None for n in names]
            kept = [(f, p, sum(lookup(v, n) for n in names)) for f, p, v in kept]
        else:
            reads = [(f, p) for f, p, _ in kept if f is not None]
        reads += scalar_reads
        xs = [v for _, _, v in kept]
        if op == "count":
            return len(xs), reads
        if not xs:
            raise ValueError(f"{op} over no values")
        if op == "sum":
            return sum(xs), reads
        if op == "min":
            return min(xs), reads
        if op == "max":
            return max(xs), reads
        return statistics.median(xs), reads
    if op in EDGES:
        if len(vals) != 1 or isinstance(vals[0], Items):
            raise ValueError(f"{op} needs one scalar arg")
        return EDGES[op](vals[0]), [EdgeRead(r) for r in reads]
    if op in TICK_EDGES:
        if len(vals) != 2 or any(isinstance(v, Items) for v in vals):
            raise ValueError(f"{op} needs two scalar args: the ns value and ticks per ns")
        return TICK_EDGES[op](*vals), [TickEdgeRead(r) for r in reads]
    if op in ARITHMETIC:
        if any(isinstance(v, Items) for v in vals) or not vals:
            raise ValueError(f"{op} needs scalar args")
        out = vals[0]
        for v in vals[1:]:
            out = ARITHMETIC[op](out, v)
        return out, reads
    raise ValueError(f"unknown op {op!r}")


def matches(printed: str, value: float, scale: float = 1.0) -> bool:
    shown = float(printed.replace(",", ""))
    decimals = len(printed.split(".")[1]) if "." in printed else 0
    return round(float(value) * scale, decimals) == shown


def rounding_error(e: dict, value: float) -> str | None:
    """None when the entry's printed number rounds the way its tag says."""
    printed, scale, tag = e["number"], e.get("scale", 1.0), e.get("favourable")
    if tag is not None and tag not in DIRECTIONS:
        return f"favourable {tag!r} is not one of {', '.join(DIRECTIONS)}"
    if isinstance(value, str):  # a number written as text in the result ("0.5", a run id)
        try:
            value = float(value) if "." in value else int(value)
        except ValueError:
            return f"is not a number: {value!r}"
    if isinstance(value, bool) or not isinstance(value, int | float | Decimal):
        return f"is not a number: {value!r}"
    if tag == "none" and not e.get("reason"):
        return "favourable 'none' needs a reason"
    if "step" in e:  # printed to a round step (102,8xx as "about 100,000"): whole steps
        return step_error(e, value)
    decimals = len(printed.split(".")[1]) if "." in printed else 0
    x = scaled(value, scale)  # in decimal: float 100000 * 1e-6 would floor to 0.099
    exact = is_exact(x, decimals)
    if exact or tag == "none":
        return None if matches(printed, value, scale) else "!="
    shown = Decimal(printed.replace(",", ""))
    if shown not in (rounded(x, decimals, "high"), rounded(x, decimals, "low")):
        return "!="
    if tag is None:
        return f"is rounded ({value}): tag it favourable high, low, small or none"
    want = rounded(x, decimals, tag)
    if shown != want:
        return f"rounds the engine's way: favourable {tag} prints {want} ({value})"
    return None


def step_error(e: dict, value) -> str | None:
    """A figure printed to a whole number of `step`s, rounded against the engine like
    any other: `high` floors to the step, `low` ceils, `none` takes the nearest."""
    printed, tag = e["number"].rstrip(","), e.get("favourable")
    step = Decimal(str(e["step"]))
    shown = Decimal(printed.replace(",", ""))
    if step <= 0 or shown % step:
        return f"step {e['step']}: {printed} is not a whole number of steps"
    x = scaled(value, e.get("scale", 1.0)) / step
    if is_exact(x, 0) or tag == "none":
        want = rounded(x, 0, "none" if tag == "none" else "high") * step
        return None if want == shown else "!="
    if shown / step not in (rounded(x, 0, "high"), rounded(x, 0, "low")):
        return "!="
    if tag is None:
        return f"is rounded to a step ({value}): tag it favourable high, low, small or none"
    want = rounded(x, 0, tag) * step
    return None if want == shown else f"rounds the engine's way: favourable {tag} prints {want}"


LITERAL_KINDS = ("date", "name", "label", "target", "config", "unsourced")
CEILING = "unsourced_literal_ceiling"


def tracked_files(repo: Path) -> set[str] | None:
    """The files git tracks in `repo` (its index), relative paths; None when `repo` is
    not the top of a git checkout: a `git archive` export (the pre-push gate runs the
    check on one) or a tarball."""
    key = str(repo.resolve())
    if key not in _TRACKED:

        def git(*args: str) -> subprocess.CompletedProcess:
            return subprocess.run(
                ["git", "-C", key, *args], capture_output=True, text=True, check=False
            )

        top = git("rev-parse", "--show-toplevel")
        if top.returncode != 0 or Path(top.stdout.strip()).resolve() != Path(key):
            _TRACKED[key] = None  # not a checkout, or a directory inside another repo
        else:
            r = git("ls-files", "-z")  # a checkout whose index git cannot read: fail closed
            _TRACKED[key] = set(r.stdout.split("\0")) - {""} if r.returncode == 0 else set()
    return _TRACKED[key]


NO_CHECKOUT = (
    "readme-check: not a git checkout: quoted files are checked for presence and "
    "content only; whether git tracks them is checked in a clone (CI)"
)


_TRACKED: dict[str, set[str] | None] = {}  # per run: run() clears it


def quoted_error(e: dict, repo: Path) -> str | None:
    """None when the quote is in the committed file and holds the printed number (times
    `scale`, when the file writes it in other units: 1050000 for "1.05" M/s)."""
    if not e.get("reason"):
        return "needs a reason"
    rel = e.get("file") or ""
    path = (repo / rel).resolve()
    if not rel or Path(rel).is_absolute() or ".." in Path(rel).parts:
        return f"file {rel!r} must be a path inside the repo"
    if not path.is_relative_to(repo.resolve()):
        return f"file {rel!r} resolves outside the repo"
    tracked = tracked_files(repo)  # None in an export, whose files are the commit's own
    if not path.is_file() or (tracked is not None and rel not in tracked):
        return f"file {rel!r} is not a committed file (git ls-files does not list it)"
    flat = " ".join(path.read_text().split())
    quote = " ".join(e.get("quote", "").split())
    if not quote or quote not in flat:
        return f"quote {quote!r} is not in {e['file']}"
    want = Decimal(e["number"].rstrip(",").replace(",", ""))
    scale = Decimal(str(e.get("scale", 1)))
    for m in re.finditer(r"\d[\d,_]*(?:\.\d+)?", quote):
        tok = m.group(0).rstrip(",_").replace(",", "").replace("_", "")
        if tok and Decimal(tok) * scale == want:
            return None
    return f"quote {quote!r} does not hold {e['number']}"


def unsourced(manifest: dict) -> int:
    """Literal entries with no committed source: kind unsourced, or no kind at all."""
    return sum(1 for e in manifest.get("literal", []) if e.get("kind", "unsourced") == "unsourced")


def check_ratchet(manifest: dict) -> list[str]:
    errs = [
        f"literal {e['number']!r} in {e['context']!r}: kind {e['kind']!r} is not one of "
        f"{', '.join(LITERAL_KINDS)}"
        for e in manifest.get("literal", [])
        if "kind" in e and e["kind"] not in LITERAL_KINDS
    ]
    n, ceiling = unsourced(manifest), manifest.get(CEILING)
    if not isinstance(ceiling, int) or isinstance(ceiling, bool):
        errs.append(f"{CEILING} is missing: set it to the unsourced literal count, {n}")
    elif n > ceiling:
        errs.append(f"unsourced literal entries rose to {n}, above {CEILING} {ceiling}")
    elif n < ceiling:
        errs.append(f"unsourced literal entries fell to {n}: lower {CEILING} from {ceiling} to {n}")
    return errs


# what a wrong path, file, op or operand raises while a figure is computed
COMPUTE_ERRORS = (KeyError, IndexError, TypeError, ValueError, ArithmeticError, OSError)


def entry_value(e: dict, repo: Path, cache: dict):
    """The committed value a measured or computed entry is compared with."""
    if "compute" in e:
        return evaluate(e["compute"], repo, cache)[0]
    if e["file"] not in cache:
        cache[e["file"]] = load(repo / e["file"])
    value = lookup(cache[e["file"]], e["path"])
    if "count_below" in e:  # how many items of the list at path are below a bound
        f, bound = e["count_below"]["field"], e["count_below"]["value"]
        value = sum(1 for x in value if x.get(f) is not None and x[f] < bound)
    return value


RESULTS_DIR = ("bench", "results")


def entry_files(node) -> list[str]:
    """Every file a measured entry or a compute node reads."""
    if isinstance(node, dict):
        own = [node["file"]] if isinstance(node.get("file"), str) else []
        return own + [f for k, v in node.items() if k != "file" for f in entry_files(v)]
    if isinstance(node, list):
        return [f for v in node for f in entry_files(v)]
    return []


def outside_results(f: str) -> bool:
    parts = PurePosixPath(f).parts
    return len(parts) < 3 or parts[:2] != RESULTS_DIR or ".." in parts


def check_numbers(text: str, manifest: dict, repo: Path) -> list[str]:
    body = prose(text)
    covered: set[int] = set()
    errs = []
    cache: dict = {}
    for kind in ("measured", "computed", "quoted", "literal"):
        for e in manifest.get(kind, []):
            ctx = re.sub(r"\s+", " ", e["context"])
            starts = [m.start() for m in re.finditer(re.escape(ctx), body)]
            if not starts:
                errs.append(f"{kind} entry not in README (stale?): {ctx!r}")
                continue
            hits = [
                s + m.start()
                for s in starts
                for m in NUM.finditer(ctx)
                if m.group(0) == e["number"]
            ]
            if not hits:
                errs.append(f"{kind} entry: {e['number']!r} is not a number in {ctx!r}")
                continue
            if kind in ("measured", "computed"):
                bad = [f for f in entry_files(e) if outside_results(f)]
                if bad:
                    errs.append(
                        f"{kind} {e['number']!r} in {ctx!r} reads {bad[0]!r}: measured and "
                        "computed entries read only bench/results/; a figure from a prediction "
                        "or another committed file is a quote (a quoted entry)"
                    )
                    covered.update(hits)
                    continue
                try:
                    value = entry_value(e, repo, cache)
                except COMPUTE_ERRORS as x:
                    errs.append(f"{kind} {e['number']!r} in {ctx!r}: cannot compute: {x!r}")
                    covered.update(hits)
                    continue
                why = rounding_error(e, value)
                where = f"{e['file']}:{e['path']}" if kind == "measured" else "its compute"
                if why == "!=":
                    errs.append(f"{kind} {e['number']!r} in {ctx!r} != {where} = {value}")
                elif why:
                    errs.append(f"{kind} {e['number']!r} in {ctx!r} {why}")
            elif kind == "quoted":
                why = quoted_error(e, repo)
                if why:
                    errs.append(f"quoted {e['number']!r} in {ctx!r}: {why}")
            elif not e.get("reason"):
                errs.append(f"literal {e['number']!r} in {ctx!r} needs a reason")
            covered.update(hits)
    for m in NUM.finditer(body):
        if m.start() not in covered:
            around = body[max(0, m.start() - 50) : m.end() + 30]
            errs.append(f"undeclared number {m.group(0)!r}: ...{around}...")
    return errs


# -- machines and saturated cells ---------------------------------------------
CPU_KEYS = ("cpu", "cpu_model", "cpu_brand", "chip")
SATURATED_LABEL = "sender-saturated"


def cpu_model(d, depth: int = 0) -> str | None:
    """The CPU a result was measured on, from the first of `CPU_KEYS` holding a string
    (top level first, then nested objects such as `machine` or `state`). None when the
    file does not record one (older results); those are not compared."""
    if not isinstance(d, dict) or depth > 3:
        return None
    for k in CPU_KEYS:
        if isinstance(d.get(k), str):
            return d[k].strip()
    for v in d.values():
        m = cpu_model(v, depth + 1)
        if m:
            return m
    return None


LIST_CPU_KEYS = ("cpu_models", "cpu_model", "models")  # a record of several jobs' CPUs


def _cpus_here(node: dict) -> set[str]:
    """CPU models named by this object's own keys: a string under `CPU_KEYS`, or a list
    of strings under `LIST_CPU_KEYS`. A list stands for the whole object: a figure under
    it is taken to rest on every model listed (the conservative reading; a list does not
    say which job ran where)."""
    for k in CPU_KEYS:
        if isinstance(node.get(k), str):
            return {node[k].strip()}
    out: set[str] = set()
    for k in LIST_CPU_KEYS:
        v = node.get(k)
        if isinstance(v, list) and v and all(isinstance(x, str) for x in v):
            out |= {x.strip() for x in v}
    return out


def own_cpu(node) -> set[str]:
    """CPU keys on this object itself, or the one CPU its direct sub-objects agree on
    (`machine`). Sub-objects naming different CPUs (say `base` and `head` measured on
    different runners) give nothing here, so the caller looks further out."""
    if not isinstance(node, dict):
        return set()
    here = _cpus_here(node)
    if here:
        return here
    found = set().union(*(_cpus_here(v) for v in node.values() if isinstance(v, dict)))
    return found if len(found) == 1 else set()


def all_cpus(x) -> set[str]:
    """Every CPU model recorded anywhere under x, in objects and lists."""
    if isinstance(x, dict):
        out = _cpus_here(x)
        for v in x.values():
            out |= all_cpus(v)
        return out
    if isinstance(x, list):
        return set().union(*(all_cpus(v) for v in x)) if x else set()
    return set()


def cpu_models_at(d: dict | list, path: str) -> set[str]:
    """The CPU model(s) behind the number at `path`: the nearest CPU recorded on the
    path, from the number outwards; else, for a summary naming its run ("run": id),
    the CPUs of that run; else every CPU in the file (a file holding results from
    several runners, per-runner CPUs in lists or keyed objects, yields all of them).
    Empty when the file records none (older results): not compared."""
    nodes, node = [d], d
    for part in path.split("."):
        if isinstance(node, dict) and part in node:
            node = node[part]
        elif isinstance(node, list) and part.isdigit() and int(part) < len(node):
            node = node[int(part)]
        else:
            break
        nodes.append(node)
    runs = d.get("runs") if isinstance(d, dict) else None  # a .jsonl file is a list
    for n in reversed(nodes):
        m = own_cpu(n)
        if m:
            return m
        run = n.get("run") if isinstance(n, dict) else None
        if isinstance(run, str) and isinstance(runs, dict) and run in runs:
            return all_cpus(runs[run])
    return all_cpus(d)


# a negation, then only spaces, hyphens or markup (`code`, **bold**, quotes, a bracket)
NEGATION = re.compile(r"(?:\bnot|\bnon|\bnever|\bno|\bnor|n't)[\s\-*_`\"“'(]*$", re.IGNORECASE)


def affirms(para: str, word: str) -> bool:
    """True when `word` occurs in the paragraph at least once not negated ("not
    sender-saturated", "non-sender-saturated" and the like do not label a cell)."""
    return any(not NEGATION.search(para[: m.start()]) for m in re.finditer(re.escape(word), para))


# The saturation rule is mdfanout's (achieved_rate, sender_saturated): one threshold.
achieved_rate = mdfanout.achieved_rate
sender_saturated = mdfanout.sender_saturated


def saturated_cell(d: dict, path: str) -> bool:
    """True when `path` points into a run, or a summary row, whose order sender fell
    more than 5% short of the offered rate: its latencies are the sender's backlog."""
    parts = path.split(".")
    if len(parts) < 2 or not parts[1].isdigit() or not isinstance(d.get("runs"), list):
        return False
    if parts[0] == "runs":
        r = d["runs"][int(parts[1])]
        return isinstance(r, dict) and sender_saturated(r)
    if parts[0] == "summary" and isinstance(d.get("summary"), list):
        s = d["summary"][int(parts[1])]
        key = ("variant", "subscribers", "offered_rate")
        same = [r for r in d["runs"] if all(r.get(k) == s.get(k) for k in key)]
        return any(sender_saturated(r) for r in same)
    return False


def paragraphs(text: str) -> list[str]:
    """Blank-line separated blocks, with each list item a block of its own."""
    blocks = re.split(r"\n\s*\n", BLOCK.sub(" ", text))
    items = [i for b in blocks for i in re.split(r"\n(?=\s*[-*] )", b)]
    return [prose(i) for i in items if i.strip()]


def entry_reads(e: dict, repo: Path, cache: dict) -> list[tuple[str, str]]:
    """The (file, concrete path) of every committed value an entry reads: a computed
    entry's operands, each item a `*` path and its filters kept, so the CPU and
    saturation rules see every value a derived figure rests on."""
    if "compute" not in e:
        return [(e["file"], e["path"])]
    try:
        return evaluate(e["compute"], repo, cache)[1]
    except COMPUTE_ERRORS:
        return []  # check_numbers reports it


def check_machines(text: str, manifest: dict, repo: Path) -> list[str]:
    """Per README paragraph: numbers from results measured on different CPU models need
    a visible label (a `cross_machine` entry whose label is in the paragraph), and a
    number from a sender-saturated cell needs the word sender-saturated in the paragraph:
    a different machine or a sender that could not keep the offered rate changes what
    the number means. Within-run A/B arms share a machine and are not affected."""
    errs = []
    labels = manifest.get("cross_machine", [])
    for e in labels:
        if not e.get("reason"):
            errs.append(f"cross_machine label {e.get('label')!r} needs a reason")
        if len(set(e.get("models") or [])) < 2:
            errs.append(
                f"cross_machine label {e.get('label')!r} needs 'models': the CPU models it "
                "covers (at least two)"
            )
    cache: dict[str, dict] = {}
    used: set[str] = set()
    for para in paragraphs(text):
        models: dict[str, set[str]] = {}
        saturated: list[str] = []
        for e in manifest.get("measured", []) + manifest.get("computed", []):
            ctx = re.sub(r"\s+", " ", e["context"])
            if ctx not in para:
                continue
            for f, p in entry_reads(e, repo, cache):
                if f not in cache:
                    cache[f] = load(repo / f)
                d = cache[f]
                for m in cpu_models_at(d, p):
                    models.setdefault(m, set()).add(f)
                if saturated_cell(d, p):
                    saturated.append(f"{e['number']!r} ({f}:{p})")
        if len(models) > 1:
            here = [e for e in labels if e.get("label") and e["label"] in para]
            used.update(e["label"] for e in here)
            covers = [e for e in here if set(models) <= set(e.get("models") or [])]
            if not covers:
                why = f" (label(s) {[e['label'] for e in here]} do not cover them)" if here else ""
                errs.append(
                    "paragraph compares results from different CPU models without a label "
                    f"(cross_machine){why}: {sorted(models)}: ...{para[:120]}..."
                )
        if saturated and not affirms(para, SATURATED_LABEL):
            errs.append(
                f"number(s) from a sender-saturated cell without the word {SATURATED_LABEL!r} "
                f"in the paragraph: {', '.join(saturated)}: ...{para[:120]}..."
            )
    for e in labels:
        if e.get("label") and e["label"] not in used:
            errs.append(f"cross_machine label not needed or not in README (stale?): {e['label']!r}")
    return errs


PERCENTILE = re.compile(r"(?:^|[._])p(?:50|90|99|999|9999)(?:[._]|$)|_p(?:50|90|99|999)(?:_|$)")
NS_PERCENTILE = re.compile(r"(?:^|[._])p(?:50|90|99|999|9999)_ns$")
INSTRUMENTS = ("histogram", "histogram-ticks", "exact", "unknown")
RESOLUTION = (
    "are histogram bucket lower edges: the true value can be up to 6.25% above the printed one"
)
RESOLUTION_MAYBE = (
    "may be histogram bucket lower edges: the true value can be up to 6.25% above the printed one"
)


def instrument_of(decls: list, f: str, p: str) -> dict | None:
    """The first `instruments` declaration whose file globs match `f` and whose field
    globs (default every field) match the concrete path `p`."""
    for d in decls:
        if any(fnmatch.fnmatchcase(f, g) for g in d.get("files", [])) and any(
            fnmatch.fnmatchcase(p, g) for g in d.get("fields", ["*"])
        ):
            return d
    return None


def _ns_leaves(x, path: str = ""):
    if isinstance(x, dict):
        for k, v in x.items():
            yield from _ns_leaves(v, f"{path}.{k}" if path else str(k))
    elif isinstance(x, list):
        for i, v in enumerate(x):
            yield from _ns_leaves(v, f"{path}.{i}")
    elif isinstance(x, int | float) and not isinstance(x, bool):
        keys = [k for k in path.split(".") if not k.isdigit()]  # list indices: per-repeat values
        last = keys[-1] if keys else ""
        parent = keys[-2] if len(keys) > 1 else ""
        if NS_PERCENTILE.search(last) or (parent.endswith("_ns") and re.fullmatch(r"p\d+", last)):
            yield path, x


def sections(text: str) -> list[str]:
    """README sections: the text from one heading (## to ####) to the next, prose-normalised."""
    parts = re.split(r"\n(?=#{2,4} )", text)
    return [prose(p) for p in parts]


def check_instruments(text: str, manifest: dict, repo: Path) -> list[str]:
    """Percentile figures and the instrument that made them. Every percentile field a
    figure reads needs an `instruments` declaration naming its instrument and citing the
    producing code (each cited text must be in its file). A file declared histogram is
    checked: every ns percentile in it is a bucket lower edge, as LatencyHistogram
    reports. A figure on a histogram (or histogram-ticks) field must be printed from the
    bucket's edge (lower_edge / upper_edge on a histogram read, tick_lower_edge /
    tick_upper_edge on a histogram-ticks read; the other family is refused) or stand in a README
    section that states the resolution ("... are histogram bucket lower edges: the true
    value can be up to 6.25% above the printed one"); on an unknown field, the section
    says they "may be"."""
    errs: list[str] = []
    decls = manifest.get("instruments", [])
    for d in decls:
        name = f"instruments {d.get('files')} {d.get('fields', ['*'])}"
        kind = d.get("instrument")
        if kind not in INSTRUMENTS:
            errs.append(f"{name}: instrument {kind!r} is not one of {', '.join(INSTRUMENTS)}")
            continue
        if not d.get("chain"):
            errs.append(f"{name}: needs a 'chain' (what computes the value, what copies it)")
        cites = d.get("producer") or []
        if kind != "unknown" and not cites:
            errs.append(f"{name}: a {kind} declaration needs a 'producer' citation")
        for c in cites:
            src = repo / c.get("file", "")
            if not c.get("file") or not src.is_file():
                errs.append(f"{name}: producer file {c.get('file')!r} does not exist")
            elif not c.get("text") or c["text"] not in src.read_text():
                errs.append(f"{name}: producer text {c.get('text')!r} is not in {c['file']}")
        if kind.startswith("histogram") and not any(
            ".percentile(" in c.get("text", "") for c in cites
        ):
            errs.append(
                f"{name}: a {kind} declaration must cite a LatencyHistogram percentile() call"
            )
    cache: dict = {}
    for d in decls:  # exact values are rarely all bucket lower edges: a histogram mislabelled?
        if d.get("instrument") != "exact":
            continue
        for g in d.get("files", []):
            for path in sorted(repo.glob(g)):
                f = str(path.relative_to(repo))
                if f not in cache:
                    cache[f] = load(path)
                vals = [v for p, v in _ns_leaves(cache[f]) if instrument_of(decls, f, p) is d]
                if len(vals) >= 20 and all(
                    v == int(v) and v >= 0 and _is_edge(int(v)) for v in vals
                ):
                    errs.append(
                        f"{f}: declared exact, but all {len(vals)} of its ns percentiles are "
                        "histogram bucket lower edges"
                    )
    checked: set[str] = set()
    for d in decls:
        if d.get("instrument") != "histogram" or d.get("derived"):
            continue
        for g in d.get("files", []):
            for path in sorted(repo.glob(g)):
                f = str(path.relative_to(repo))
                if f in checked:
                    continue
                checked.add(f)
                if f not in cache:
                    cache[f] = load(path)
                for p, v in _ns_leaves(cache[f]):
                    own = instrument_of(decls, f, p)
                    if own is d and not (v == int(v) and v >= 0 and _is_edge(int(v))):
                        errs.append(
                            f"{f}:{p} = {v} is declared histogram but is not a bucket lower edge"
                        )
    secs = sections(text)
    for e in manifest.get("measured", []) + manifest.get("computed", []):
        reads = [r for r in entry_reads(e, repo, cache) if PERCENTILE.search(r[1])]
        if not reads:
            continue
        need = set()
        for r in reads:
            d = instrument_of(decls, r[0], r[1])
            if d is None:
                errs.append(
                    f"{e['number']!r} in {e['context']!r}: percentile {r[0]}:{r[1]} "
                    "has no instruments declaration"
                )
            elif d["instrument"] in ("histogram", "histogram-ticks"):
                ticks = d["instrument"] == "histogram-ticks"
                if isinstance(r, EdgeRead) and isinstance(r, TickEdgeRead) != ticks:
                    errs.append(
                        f"{e['number']!r} in {e['context']!r}: {r[0]}:{r[1]} is a "
                        f"{d['instrument']} read, so its edge op is "
                        f"{'tick_lower_edge/tick_upper_edge' if ticks else 'lower_edge/upper_edge'}"
                    )
                elif not isinstance(r, EdgeRead):
                    need.add(RESOLUTION)
            elif d["instrument"] == "unknown" and not isinstance(r, EdgeRead):
                need.add(RESOLUTION_MAYBE)
        if not need:
            continue
        ctx = prose(e["context"])
        home = [s for s in secs if ctx in s]
        if not home:
            continue  # check_numbers reports a context that is not in the README
        if RESOLUTION_MAYBE in need:
            ok = all(RESOLUTION_MAYBE in s for s in home)
        else:
            ok = all(RESOLUTION in s or RESOLUTION_MAYBE in s for s in home)
        if not ok:
            errs.append(
                f"{e['number']!r} in {e['context']!r} reads histogram percentiles: print it from "
                f"the bucket edge (lower_edge/upper_edge) or state in its section that they "
                f"{'may be' if RESOLUTION_MAYBE in need else 'are'} histogram bucket lower edges: "
                "the true value can be up to 6.25% above the printed one"
            )
    return errs


TABLE_UPPER = "Latencies of ours in this table are histogram bucket upper edges"
HEADLINE = "## Headline results"


def edge_side(e: dict) -> str | None:
    """Which bucket edge a computed entry prints: "upper", "lower", "mixed" (both ops in
    one expression, e.g. a ratio of ours over a baseline) or None (no edge op)."""
    ops = set(re.findall(r'"op": "(?:tick_)?(upper|lower)_edge"', json.dumps(e.get("compute", {}))))
    return None if not ops else ops.pop() if len(ops) == 1 else "mixed"


def label_units(text: str) -> list[tuple[str, int | None, str]]:
    """The units a figure's edge label must stand in: each paragraph (a list item counts
    as one), and each row of a table on its own, with the table's index and the
    paragraph just before the table (where a table-level sentence goes)."""
    blocks = [b for b in re.split(r"\n\s*\n", BLOCK.sub(" ", text)) if b.strip()]
    out: list[tuple[str, int | None, str]] = []
    for i, b in enumerate(blocks):
        lines = b.strip().splitlines()
        if all(ln.lstrip().startswith("|") for ln in lines):
            pre = prose(blocks[i - 1]) if i else ""
            out += [(prose(ln), i, pre) for ln in lines]
        else:
            out += [(prose(x), None, "") for x in re.split(r"\n(?=\s*[-*] )", b) if x.strip()]
    return out


def check_edge_labels(text: str, manifest: dict, repo: Path) -> list[str]:
    """A figure printed from a bucket edge says which edge, where it stands.

    - A figure through upper_edge (or tick_upper_edge) needs "upper edge" in its
      paragraph or table row; a table row may instead rely on the sentence TABLE_UPPER in
      the paragraph before its table, but only when every edge-printed figure in that
      table is an upper edge, and a lower-edge figure in such a table says "lower edge"
      in its own row.
    - Per row in the headline table: a figure on a histogram field printed with no edge
      op needs the resolution sentence in its own row; the section's does not count.
    """
    errs: list[str] = []
    units = label_units(text)
    headline = text.find(HEADLINE)
    head_end = text.find("\n## ", headline + 1) if headline >= 0 else -1
    head_rows = (
        {u for u, t, _ in label_units(text[headline:head_end]) if t is not None}
        if headline >= 0
        else set()
    )
    cache: dict = {}
    decls = manifest.get("instruments", [])
    sides: dict[int, set] = {}
    homes = []
    for e in manifest.get("measured", []) + manifest.get("computed", []):
        ctx = prose(e["context"])
        home = [u for u in units if ctx in u[0]]
        side = edge_side(e)
        homes.append((e, home, side))
        for _, t, _ in home:
            if t is not None and side:
                sides.setdefault(t, set()).add(side)
    for e, home, side in homes:
        where = f"{e['number']!r} in {e['context']!r}"
        for unit, t, pre in home:
            low = unit.lower()
            table_upper = t is not None and TABLE_UPPER in pre and sides.get(t) == {"upper"}
            if side == "upper" and "upper edge" not in low and not table_upper:
                errs.append(f"{where} is a bucket upper edge: say so in its paragraph or row")
            if (
                side in ("lower", "mixed")
                and t is not None
                and TABLE_UPPER in pre
                and "lower edge" not in low
            ):
                errs.append(
                    f"{where} reads a bucket lower edge in a table whose sentence says upper "
                    "edges: say so in its row"
                )
            if side is None and unit in head_rows and RESOLUTION not in unit:
                reads = entry_reads(e, repo, cache)
                if any(
                    PERCENTILE.search(r[1])
                    and (instrument_of(decls, r[0], r[1]) or {})
                    .get("instrument", "")
                    .startswith("histogram")
                    for r in reads
                ):
                    errs.append(
                        f"{where} reads a histogram percentile in a headline row: print it from "
                        "the bucket edge, or state the resolution in the row"
                    )
    return errs


def check_stale_resolution(text: str, manifest: dict, repo: Path) -> list[str]:
    """A section that says its percentiles are (or may be) histogram bucket lower edges
    must still print one read with no edge op: once every such figure is printed from an
    edge, the sentence is stale and goes or is corrected."""
    secs = sections(text)
    cache: dict = {}
    decls = manifest.get("instruments", [])
    bare: set[int] = set()
    for e in manifest.get("measured", []) + manifest.get("computed", []):
        reads = [
            r
            for r in entry_reads(e, repo, cache)
            if PERCENTILE.search(r[1]) and not isinstance(r, EdgeRead)
        ]
        kinds = [(instrument_of(decls, r[0], r[1]) or {}).get("instrument", "") for r in reads]
        if any(k.startswith("histogram") or k == "unknown" for k in kinds):
            ctx = prose(e["context"])
            bare |= {i for i, sec in enumerate(secs) if ctx in sec}
    return [
        f"section {sec[:60]!r} says its percentiles are histogram bucket lower edges but "
        "prints none with no edge op: correct or remove the sentence"
        for i, sec in enumerate(secs)
        if (RESOLUTION in sec or RESOLUTION_MAYBE in sec) and i not in bare
    ]


def _is_edge(v: int) -> bool:
    return histogram_edges.lower_bound(histogram_edges.bucket(v)) == v


def site_numbers(source: str) -> list[str]:
    """Numbers in the page text site.py writes: string literals that carry HTML, and
    the literal parts of f-strings. Docstrings, file globs and CSS are not page text."""
    tree = ast.parse(source)
    in_fstring = {id(v) for n in ast.walk(tree) if isinstance(n, ast.JoinedStr) for v in n.values}
    out = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Constant) and isinstance(node.value, str)):
            continue
        text = node.value
        if not (id(node) in in_fstring or "<" in text):
            continue
        if text.lstrip().startswith(("<style", "body", ":root")) or "{" in text:
            continue  # CSS: sizes and colours, not claims
        out += [m.group(0) for m in NUM.finditer(text)]
    return out


def check_site(source: str, manifest: dict) -> list[str]:
    allowed = {e["number"]: e for e in manifest.get("site_literal", [])}
    errs = [
        f"site literal {e['number']!r} needs a reason"
        for e in allowed.values()
        if not e.get("reason")
    ]
    for n in site_numbers(source):
        if n not in allowed:
            errs.append(f"undeclared number {n!r} in a site.py string literal")
    return errs


def run(readme: Path, results: Path, manifest_path: Path, site_py: Path) -> list[str]:
    _TRACKED.clear()  # git's index is read once per run
    text = readme.read_text()
    manifest = json.loads(manifest_path.read_text())
    if manifest.get("quoted") and tracked_files(manifest_path.parent) is None:
        print(NO_CHECKOUT, file=sys.stderr)
    return (
        check_blocks(text, results)
        + check_numbers(text, manifest, manifest_path.parent)
        + check_ratchet(manifest)
        + check_machines(text, manifest, manifest_path.parent)
        + check_instruments(text, manifest, manifest_path.parent)
        + check_edge_labels(text, manifest, manifest_path.parent)
        + check_stale_resolution(text, manifest, manifest_path.parent)
        + check_site(site_py.read_text(), manifest)
    )


def favourable_table(manifest: dict, repo: Path) -> str:
    """Markdown table of the rounding tags, grouped by tag, for review."""
    rows = []
    cache: dict[str, object] = {}
    for e in manifest.get("measured", []):
        tag = e.get("favourable")
        if tag is None:
            continue
        if e["file"] not in cache:
            cache[e["file"]] = json.loads((repo / e["file"]).read_text())
        value = scaled(lookup(cache[e["file"]], e["path"]), e.get("scale", 1.0))
        ctx = re.sub(r"\s+", " ", e["context"]).replace("|", "\\|")
        rows.append(
            (
                DIRECTIONS.index(tag),
                tag,
                e["number"],
                f"{value:.6g}",
                e["file"].split("/")[-1],
                e["path"],
                e.get("reason", ""),
                ctx,
            )
        )
    out = [
        "| tag | printed | value | file | path | reason (none) | context |",
        "|---|---|---|---|---|---|---|",
    ]
    for _, *cells in sorted(rows):
        out.append(
            "| " + " | ".join(f"`{c}`" if i in (3, 4) else c for i, c in enumerate(cells)) + " |"
        )
    return "\n".join(out)


def numbers_in(x, out: set | None = None) -> set:
    """Every number (not a bool) anywhere in a committed result, and every number text."""
    out = set() if out is None else out
    if isinstance(x, dict):
        for v in x.values():
            numbers_in(v, out)
    elif isinstance(x, list):
        for v in x:
            numbers_in(v, out)
    elif isinstance(x, int | float) and not isinstance(x, bool):
        out.add(Decimal(repr(x)) if isinstance(x, float) else Decimal(x))
    elif isinstance(x, str):
        with contextlib.suppress(ArithmeticError, ValueError):
            out.add(Decimal(x))
    return out


def literal_table(text: str, manifest: dict, repo: Path) -> str:
    """Markdown table of every literal entry and its kind, for review. A literal of a
    kind other than unsourced is flagged "possible derived" when its number is a value in
    a committed result that a measured or computed entry of the same paragraph reads:
    those are the first to sample for a derived figure tagged as a non-measurement."""
    cache: dict = {}
    values: dict[str, set] = {}
    paras = paragraphs(text)
    sourced = manifest.get("measured", []) + manifest.get("computed", [])
    rows = [
        "| # | kind | number | possible derived | reason | context |",
        "|---|---|---|---|---|---|",
    ]
    for i, e in enumerate(manifest.get("literal", [])):
        kind = e.get("kind", "unsourced")
        ctx = re.sub(r"\s+", " ", e["context"])
        flag = ""
        if kind != "unsourced":
            n = Decimal(e["number"].rstrip(",").replace(",", ""))
            files: list[str] = []
            for para in (p for p in paras if ctx in p):
                for x in sourced:
                    if re.sub(r"\s+", " ", x["context"]) in para:
                        files += [f for f, _ in entry_reads(x, repo, cache)]
            for f in dict.fromkeys(files):
                if f not in values:
                    if f not in cache:
                        cache[f] = load(repo / f)
                    values[f] = numbers_in(cache[f])
                if n in values[f]:
                    flag = f"yes ({f.split('/')[-1]})"
                    break
        cells = [str(i), kind, e["number"], flag, e.get("reason", ""), ctx]
        rows.append("| " + " | ".join(c.replace("|", "\\|") for c in cells) + " |")
    return "\n".join(rows)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--readme", type=Path, default=REPO / "README.md")
    ap.add_argument("--results", type=Path, default=REPO / "bench" / "results")
    ap.add_argument("--manifest", type=Path, default=REPO / "readme-numbers.json")
    ap.add_argument("--site", type=Path, default=REPO / "tools" / "exchange_tools" / "site.py")
    ap.add_argument(
        "--update",
        action="store_true",
        help="rewrite the pacing, chaos, auction, scale, zones and soak blocks",
    )
    ap.add_argument(
        "--favourable-table",
        action="store_true",
        help="print every tagged measured entry (tag, printed, value, source, reason) and exit",
    )
    ap.add_argument(
        "--literal-table",
        action="store_true",
        help="print every literal entry (kind, number, possible derived, reason) and exit",
    )
    a = ap.parse_args(argv)
    if a.literal_table:
        print(literal_table(a.readme.read_text(), json.loads(a.manifest.read_text()), REPO))
        return 0
    if a.favourable_table:
        print(favourable_table(json.loads(a.manifest.read_text()), REPO))
        return 0
    if a.update:
        a.readme.write_text(update(a.readme.read_text(), a.results))
    errs = run(a.readme, a.results, a.manifest, a.site)
    for e in errs:
        print(e)
    print(f"readme-check: {len(errs)} problem(s)")
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
