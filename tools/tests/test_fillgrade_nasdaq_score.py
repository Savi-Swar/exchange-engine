"""scripts/fillgrade_nasdaq_score.py (D30): the Nasdaq day's void rules, the logged
sha256 across dispatches, the claims it borrows from fillgrade_score.py, and the job's
--nasdaq invocation through the built tool."""

from __future__ import annotations

import copy
import gzip
import importlib.util
import json
import os
import re
import struct
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def load(name):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


nq = load("fillgrade_nasdaq_score")
fs = load("fillgrade_summarize")

COMMIT = "c8e130380846a9f2b55b2ae02b4182ec2e125bc3"
SHA = "ab" * 32
BID, ASK = 100_000, 100_100
JOB = REPO / "scripts" / "fillgrade_job.sh"


def row(stock, filled, mid2):
    r = {
        "stock": stock,
        "large_tick": stock % 2,
        "side": 0,
        "t_place": 0,
        "price": BID,
        "mid2_0": BID + ASK,
        "level0": 100,
        "c_with_display": 0,
    }
    for a in fs.ARMS:
        f = a in filled
        r[f"{a}_state"] = fs.FILLED if f else fs.WITHDRAWN
        r[f"{a}_why"] = "x"
        r[f"{a}_ts"] = 10 if f else 0
        for h in fs.HORIZONS:
            r[f"{a}_m{h}"] = mid2 if f else -1
    for age in fs.AGES:
        for q in fs.QUEUE_ARMS:
            r[f"q{age}_{q}_valid"] = 0
            r[f"q{age}_{q}_err"] = 0.0
            r[f"q{age}_{q}_truth"] = 0
            r[f"q{age}_{q}_level"] = 0
    return r


def day(large_tick=True):
    rows = []
    every = ["front", "front_no_c", "on_touch", "queue_all"]
    for s in range(50):
        up = BID + ASK + 2 * (s % 5)
        joint = ["truth", "truth_no_c", "l3_fifo", "queue_prorata", "queue_none", "queue_power2"]
        for r in (
            row(s, every, up),
            row(s, [*joint, *every], up),
            row(s, ["on_through"], up - 300),
        ):
            if not large_tick:
                r["large_tick"] = 0
            rows.append(r)
    return rows


def meta(n):
    return {
        "input": {"name": nq.INPUT_NAME, "bytes": nq.INPUT_BYTES},
        "config": dict(nq.CONFIG),
        "handler": {"messages": 1, "bytes_fed": 1, "anomalies": 0, "peak_live": 1},
        "counts": {
            "chosen": 50,
            "placed": n,
            "large_tick": 25,
            "skipped_after_end": 0,
            "markouts_no_mid": 0,
            "c_with_display": 0,
        },
        "arms": fs.ARMS,
    }


def make_artifacts(rows):
    m = meta(len(rows))
    agg = fs.summarize(rows, m, boot=300, seed=1)
    agg["bootstrap"] = dict(nq.BOOTSTRAP)
    host = {"mode": "nasdaq", "input_sha256": SHA, "seed": 1, "boot": 10_000}
    return {"fillgrade.json": agg, "fillgrade-meta.json": m, "fillgrade-host.json": host}


@pytest.fixture(scope="module")
def artifacts():
    return make_artifacts(day())


ETAG = '"64b3281599bfd51:0"'
LASTMOD = "Tue, 31 Dec 2019 05:13:48 GMT"
HEAD = (str(nq.INPUT_BYTES), ETAG, LASTMOD)


def dispatch(
    tmp_path,
    run,
    art=None,
    rc=0,
    ok=True,
    commit=COMMIT,
    sha=SHA,
    name=None,
    head=HEAD,
    checks="passed",
):
    d = tmp_path / run
    (d / "a").mkdir(parents=True)
    log = f"repo Savi-Swar/exchange-engine commit {commit}\nrunner x86_64\n"
    if head:
        log += f"head: content-length {head[0]} etag {head[1]} last-modified {head[2]} (D30)\n"
    if sha:
        log += f"input: {name or nq.INPUT_NAME} {nq.INPUT_BYTES} bytes sha256 {sha} (D30)\n"
    if checks == "passed":
        log += nq.CHECKS_PASSED + "\n"
    elif checks:
        log += f"input check failed: {checks} (D30)\n"
    log += "fillgrade_job ok\n" if ok else ""
    log += f"--- reaped 0 process(es)\n--- rc={rc} seconds=100\n"
    (d / "a" / "offload.log").write_text(log)
    for n, obj in (art or {}).items():
        (d / "a" / n).write_text(json.dumps(obj))
    return f"{run}={d}"


def test_a_clean_dispatch_scores_and_check_agrees(tmp_path, artifacts):
    out = tmp_path / "r.json"
    res = nq.build(out, COMMIT, [dispatch(tmp_path, "1", artifacts)])
    o = res["outcome"]
    assert o["status"] == "scored"
    assert o["primary"] == o["claims"]["c1_on_touch_half_qv"]["verdict"] == "held"
    assert o["qv_clearly_positive"] == "held"
    assert o["input_sha256"] == SHA
    assert o["report"]["large_tick_stocks"] == 25
    assert nq.check(out) == 0
    bad = json.loads(out.read_text())
    bad["outcome"]["qv_clearly_positive"] = "missed"
    out.write_text(json.dumps(bad))
    with pytest.raises(nq.ScoreError):
        nq.check(out)


def test_the_claims_are_fillgrade_scores_own_with_the_same_bands(artifacts):
    bx = nq.bx
    for k in ("C1_MIN_MULTIPLE", "C2_MAX_FILL_SHARE", "C4_MIN_PRECISION", "C4_MIN_RECALL"):
        assert getattr(nq, k) == getattr(bx, k), k
    assert nq.C4_MAX_ABS_MULTIPLE == bx.C4_MAX_ABS_MULTIPLE
    assert nq.CONFIG == bx.CONFIG and nq.BOOTSTRAP == bx.BOOTSTRAP and nq.H == bx.H
    agg = artifacts["fillgrade.json"]
    c = nq.claims(agg)
    assert {k: v for k, v in c.items() if k != "q_qv_clearly_positive"} == bx.claims(agg)


def test_qv_gate_lower_end_exactly_zero_is_missed_and_c1_undefined(artifacts):
    agg = copy.deepcopy(artifacts["fillgrade.json"])
    agg["groups"]["all"]["qv"]["h60"]["ci95"] = [0.0, 0.3]
    c = nq.claims(agg)
    assert c["q_qv_clearly_positive"]["verdict"] == "missed"
    assert c["c1_on_touch_half_qv"]["verdict"] == "undefined"
    agg["groups"]["all"]["qv"]["h60"]["ci95"] = [1e-9, 0.3]
    assert nq.claims(agg)["q_qv_clearly_positive"]["verdict"] == "held"


@pytest.mark.parametrize(
    "edit, reason",
    [
        (lambda a: a["fillgrade-host.json"].update(mode="bx"), "not nasdaq"),
        (lambda a: a["fillgrade-host.json"].update(input_sha256=None), "not recorded"),
        (lambda a: a["fillgrade-host.json"].update(input_sha256="AB" * 32), "not recorded"),
        (lambda a: a["fillgrade-host.json"].update(input_sha256="cd" * 32), "log's input line"),
        (lambda a: a["fillgrade-meta.json"]["input"].update(bytes=390_561_039), "name or size"),
        (lambda a: a["fillgrade-meta.json"]["input"].update(name="20191230.BX_ITCH_50.gz"), "name"),
        (lambda a: a["fillgrade-meta.json"]["handler"].update(anomalies=1), "anomalies"),
        (lambda a: a["fillgrade-meta.json"]["handler"].update(messages=0), "no messages"),
        (lambda a: a["fillgrade-meta.json"]["config"].update(seed=2), "configuration"),
        (lambda a: a["fillgrade-host.json"].update(boot=100), "bootstrap count"),
        (lambda a: a["fillgrade.json"]["bootstrap"].update(resamples=100), "bootstrap settings"),
        (lambda a: a["fillgrade-meta.json"]["counts"].update(skipped_after_end=3), "truncated"),
        (lambda a: a["fillgrade-meta.json"]["counts"].update(chosen=49), "stocks chosen"),
        (lambda a: a["fillgrade-meta.json"]["counts"].update(markouts_no_mid=1), "no mid"),
        (lambda a: a["fillgrade.json"]["groups"]["all"].update(orders=1), "order count"),
        (lambda a: a["fillgrade.json"]["groups"]["all"].update(stocks=49), "stock count"),
        (lambda a: a.pop("fillgrade-host.json"), "missing artifact"),
    ],
)
def test_void_rules(artifacts, edit, reason):
    a = copy.deepcopy(artifacts)
    edit(a)
    v = nq.void_reasons(a, SHA)
    assert any(reason in x for x in v), v


def test_a_summary_that_is_not_the_tools_voids(artifacts):
    a = copy.deepcopy(artifacts)
    a["fillgrade.json"]["meta"]["handler"] = dict(
        a["fillgrade.json"]["meta"]["handler"], messages=2
    )
    assert any("summary's handler" in x for x in nq.void_reasons(a, SHA))


def test_the_clean_fixture_has_no_void_reason(artifacts):
    assert nq.void_reasons(artifacts, SHA) == []
    assert any("log's input line" in x for x in nq.void_reasons(artifacts, None))


def test_attempts_and_the_stopping_rule(tmp_path, artifacts):
    out = tmp_path / "r.json"
    one = dispatch(tmp_path, "1", rc=1)
    two = dispatch(tmp_path, "2", artifacts, ok=False)
    res = nq.build(out, COMMIT, [one, two])
    assert [a["status"] for a in res["attempts"]] == ["no_result", "no_result"]
    assert res["outcome"]["status"] == "open"
    three = dispatch(tmp_path, "3", rc=1, sha=None)
    assert nq.build(out, COMMIT, [one, two, three])["outcome"]["status"] == "not measured"
    with pytest.raises(nq.ScoreError):
        nq.build(out, COMMIT, [one, two, three, dispatch(tmp_path, "4", artifacts)])
    good = dispatch(tmp_path, "5", artifacts)
    with pytest.raises(nq.ScoreError, match="after the result"):
        nq.build(out, COMMIT, [good, one])
    with pytest.raises(nq.ScoreError, match="commit"):
        nq.build(out, COMMIT, [dispatch(tmp_path, "6", artifacts, commit="0" * 40)])
    with pytest.raises(nq.ScoreError, match="twice"):
        nq.build(out, COMMIT, [one, one])


def test_every_dispatch_must_log_the_same_sha256(tmp_path, artifacts):
    out = tmp_path / "r.json"
    first = dispatch(tmp_path, "1", rc=1, sha="cd" * 32)
    with pytest.raises(nq.ScoreError, match="differs between dispatches"):
        nq.build(out, COMMIT, [first, dispatch(tmp_path, "2", artifacts)])
    with pytest.raises(nq.ScoreError, match="another file"):
        nq.build(out, COMMIT, [dispatch(tmp_path, "3", artifacts, name="other.gz")])


def test_a_void_dispatch_counts_as_an_attempt(tmp_path, artifacts):
    a = copy.deepcopy(artifacts)
    a["fillgrade-meta.json"]["handler"]["anomalies"] = 2
    a["fillgrade.json"]["meta"]["handler"] = a["fillgrade-meta.json"]["handler"]
    out = tmp_path / "r.json"
    res = nq.build(out, COMMIT, [dispatch(tmp_path, "1", a), dispatch(tmp_path, "2", artifacts)])
    assert res["attempts"][0]["status"] == "void"
    assert res["outcome"]["status"] == "scored" and res["outcome"]["run"] == "2"


def test_no_large_tick_stock_still_scores(tmp_path):
    art = make_artifacts(day(large_tick=False))
    out = tmp_path / "r.json"
    res = nq.build(out, COMMIT, [dispatch(tmp_path, "1", art)])
    assert res["outcome"]["report"]["large_tick"] == {"orders": 0, "stocks": 0}
    assert nq.check(out) == 0


def test_the_constants_restate_the_prediction():
    text = (REPO / nq.PREDICTION).read_text()
    for s in ("0.5", "0.9", "0.25", "10,000", "seed 1", nq.INPUT_NAME, "3,524,013,057"):
        assert s in text, s


# ------------------------------------------- the job's own --nasdaq invocation


def fillgrade_bin() -> Path:
    env = os.environ.get("EXCHANGE_ITCH_FILLGRADE")
    for c in ([Path(env)] if env else []) + [REPO / "build" / "src" / "itch" / "itch_fillgrade"]:
        if c.is_file() and os.access(c, os.X_OK):
            return c
    pytest.skip("itch_fillgrade not built (set EXCHANGE_ITCH_FILLGRADE or build into ./build)")


def job_value(name: str) -> str:
    m = re.search(rf'^{name}="?([^"\n]+)"?$', JOB.read_text(), re.M)
    assert m, name
    return m.group(1)


def test_the_job_names_the_nasdaq_day_and_logs_the_line_the_scorer_reads():
    text = JOB.read_text()
    assert job_value("NQ_NAME") == nq.INPUT_NAME
    assert int(job_value("NQ_BYTES")) == nq.INPUT_BYTES
    assert job_value("NQ_URL") == "https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/$NQ_NAME"
    assert '--nasdaq) mode=nasdaq NAME=$NQ_NAME URL=$NQ_URL BYTES=$NQ_BYTES SHA256=""' in text
    line = 'echo "input: $NAME $got bytes sha256 $SHA256 (D30)"'
    assert line in text
    example = f"input: {nq.INPUT_NAME} {nq.INPUT_BYTES} bytes sha256 {SHA} (D30)"
    assert nq.SHA_LINE.match(example)
    # the BX path keeps its pinned checksum
    assert 'if [[ $mode == bx ]]; then\n    echo "$SHA256  $work/in/$NAME" | sha256sum -c' in text


def test_a_gzip_run_named_as_the_nasdaq_job_names_it_is_not_void(tmp_path, monkeypatch):
    """The built tool, streaming a gzip file named as the job names the Nasdaq day."""
    tool = fillgrade_bin()
    stream = struct.pack(">H", 12) + b"S" + struct.pack(">HH", 1, 0) + (0).to_bytes(6, "big")
    stream += b"O"
    src = tmp_path / "in" / nq.INPUT_NAME
    src.parent.mkdir()
    # two gzip members, as a concatenated file would be
    src.write_bytes(gzip.compress(stream[:5], mtime=0) + gzip.compress(stream[5:], mtime=0))
    meta_path = tmp_path / "fillgrade-meta.json"
    subprocess.run(
        [str(tool), str(src), "--seed", "1", "--orders", str(tmp_path / "orders.csv")]
        + ["--json", str(meta_path)],
        check=True,
        capture_output=True,
        timeout=60,
    )
    tm = json.loads(meta_path.read_text())
    on_disk = src.stat().st_size
    assert tm["input"] == {"name": nq.INPUT_NAME, "bytes": on_disk}
    assert tm["handler"]["bytes_fed"] == len(stream)
    assert tm["config"] == nq.CONFIG
    rows = day()
    m = meta(len(rows))
    m["input"], m["config"] = tm["input"], tm["config"]
    art = make_artifacts(rows)
    art["fillgrade-meta.json"] = m
    art["fillgrade.json"] = fs.summarize(rows, m, boot=300, seed=1)
    art["fillgrade.json"]["bootstrap"] = dict(nq.BOOTSTRAP)
    assert nq.void_reasons(art, SHA) == ["input name or size differs"]
    monkeypatch.setattr(nq, "INPUT_BYTES", on_disk)
    assert nq.void_reasons(art, SHA) == []


def test_a_damaged_gzip_file_fails_the_tool(tmp_path):
    tool = fillgrade_bin()
    stream = struct.pack(">H", 12) + b"S" + struct.pack(">HH", 1, 0) + (0).to_bytes(6, "big")
    z = bytearray(gzip.compress(stream + b"O", mtime=0))
    z[-8] ^= 0xFF  # the stored CRC-32
    src = tmp_path / nq.INPUT_NAME
    src.write_bytes(bytes(z))
    r = subprocess.run(
        [
            str(tool),
            str(src),
            "--orders",
            str(tmp_path / "o.csv"),
            "--json",
            str(tmp_path / "m.json"),
        ],
        capture_output=True,
        timeout=60,
    )
    assert r.returncode != 0
    assert b"damaged" in r.stderr


def test_a_preflight_log_is_never_a_result(tmp_path, artifacts):
    d = tmp_path / "p" / "a"
    d.mkdir(parents=True)
    (d / "offload.log").write_text(
        f"repo Savi-Swar/exchange-engine commit {COMMIT}\nfillgrade_job preflight ok\n"
        "--- rc=0 seconds=60\n"
    )
    for n, obj in artifacts.items():
        (d / n).write_text(json.dumps(obj))
    res = nq.build(tmp_path / "r.json", COMMIT, [f"p={tmp_path / 'p'}"])
    assert res["attempts"][0]["status"] == "no_result"
    text = JOB.read_text()
    assert 'echo "fillgrade_job preflight ok"' in text
    assert text.index("preflight ok") < text.index('curl -sSfL --retry 3 -o "$work/in/$NAME"')


def test_the_primary_is_claim_1_not_its_qv_line(tmp_path, artifacts):
    a = copy.deepcopy(artifacts)
    m = a["fillgrade.json"]["groups"]["all"]["estimators"]["on_touch"]["h60"]["multiple_of_qv"]
    m["ci95"] = [0.4, 1.2]
    res = nq.build(tmp_path / "r.json", COMMIT, [dispatch(tmp_path, "1", a)])
    assert res["outcome"]["qv_clearly_positive"] == "held"
    assert res["outcome"]["primary"] == "missed"


def test_check_refuses_scored_artifacts_edited_into_a_void(tmp_path, artifacts):
    out = tmp_path / "r.json"
    nq.build(out, COMMIT, [dispatch(tmp_path, "1", artifacts)])
    bad = json.loads(out.read_text())
    bad["artifacts"]["fillgrade-host.json"]["mode"] = "bx"
    out.write_text(json.dumps(bad))
    with pytest.raises(nq.ScoreError, match="now void"):
        nq.check(out)


def test_two_input_lines_in_one_log_are_refused():
    line = f"input: {nq.INPUT_NAME} {nq.INPUT_BYTES} bytes sha256 {SHA} (D30)\n"
    log = f"repo Savi-Swar/exchange-engine commit {COMMIT}\n{line}{line}--- rc=0 seconds=1\n"
    with pytest.raises(nq.ScoreError, match="more than one"):
        nq.parse_log(log)


# ------------------------------------------- the HEAD's size, ETag and Last-Modified


def test_the_scored_outcome_carries_the_head(tmp_path, artifacts):
    res = nq.build(tmp_path / "r.json", COMMIT, [dispatch(tmp_path, "1", artifacts)])
    assert res["outcome"]["head"] == list(HEAD)


@pytest.mark.parametrize(
    "other",
    [
        (str(nq.INPUT_BYTES), '"0000:0"', LASTMOD),
        (str(nq.INPUT_BYTES), ETAG, "Wed, 01 Jan 2020 00:00:00 GMT"),
        ("3524013058", ETAG, LASTMOD),
        (str(nq.INPUT_BYTES), "none", LASTMOD),  # absent in one dispatch, present in another
    ],
)
def test_a_head_that_differs_between_dispatches_is_refused(tmp_path, artifacts, other):
    first = dispatch(tmp_path, "1", rc=1, sha=None, head=other)
    with pytest.raises(nq.ScoreError, match="differs between dispatches"):
        nq.build(tmp_path / "r.json", COMMIT, [first, dispatch(tmp_path, "2", artifacts)])


def test_absent_headers_logged_alike_do_not_crash_and_still_score(tmp_path, artifacts):
    head = (str(nq.INPUT_BYTES), "none", "none")
    runs = [
        dispatch(tmp_path, "1", rc=1, sha=None, head=head),
        dispatch(tmp_path, "2", artifacts, head=head),
    ]
    res = nq.build(tmp_path / "r.json", COMMIT, runs)
    assert res["outcome"]["status"] == "scored"
    assert res["outcome"]["head"] == list(head)
    assert nq.check(tmp_path / "r.json") == 0


def test_a_result_without_a_head_line_is_void(tmp_path, artifacts):
    res = nq.build(tmp_path / "r.json", COMMIT, [dispatch(tmp_path, "1", artifacts, head=None)])
    assert res["attempts"][0]["status"] == "void"
    assert res["attempts"][0]["void"] == [nq.NO_HEAD]
    assert res["outcome"]["status"] == "open"


def test_check_refuses_a_scored_dispatch_edited_to_have_no_head_line(tmp_path, artifacts):
    out = tmp_path / "r.json"
    nq.build(out, COMMIT, [dispatch(tmp_path, "1", artifacts)])
    bad = json.loads(out.read_text())
    bad["attempts"][0]["head_line"] = None
    bad["outcome"]["head"] = None
    out.write_text(json.dumps(bad))
    with pytest.raises(nq.ScoreError, match="head line"):
        nq.check(out)


def test_two_head_lines_in_one_log_are_refused():
    line = f"head: content-length {nq.INPUT_BYTES} etag {ETAG} last-modified {LASTMOD} (D30)\n"
    log = f"repo Savi-Swar/exchange-engine commit {COMMIT}\n{line}{line}--- rc=0 seconds=1\n"
    with pytest.raises(nq.ScoreError, match="more than one head line"):
        nq.parse_log(log)


def test_the_jobs_header_parsing_gives_the_line_the_scorer_reads(tmp_path):
    """Runs the job's own head_value function (bash + awk, as on the runner) on a redirect
    followed by the real response's headers, one header absent."""
    text = JOB.read_text()
    fn = next(ln for ln in text.splitlines() if ln.strip().startswith("head_value()"))
    echo = next(ln for ln in text.splitlines() if 'echo "head: content-length' in ln)
    hdr = (
        'HTTP/2 301\nlocation: elsewhere\netag: "old"\n\nHTTP/2 200\n'
        f"Content-Length: {nq.INPUT_BYTES}\nlast-modified: {LASTMOD}\n"
    )
    script = (
        f"hdr=$'{hdr}'\nmode=nasdaq\n{fn.strip()}\n"
        "len=$(head_value content-length)\netag=$(head_value etag)\n"
        f"lastmod=$(head_value last-modified)\n{echo.strip()}\n"
    )
    r = subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=30)
    assert r.returncode == 0, r.stderr
    log = f"repo Savi-Swar/exchange-engine commit {COMMIT}\n{r.stdout}"
    # the redirect's etag is not the file's: the last response counts, and its etag is absent
    assert nq.parse_log(log)["head_line"] == [str(nq.INPUT_BYTES), "none", LASTMOD]


# ------------------------------------------- dispatches whose size or CRC check failed


def test_a_crc_failed_dispatch_is_void_and_does_not_block_a_clean_one(tmp_path, artifacts):
    other = (str(nq.INPUT_BYTES), '"0000:0"', "Wed, 01 Jan 2020 00:00:00 GMT")
    first = dispatch(tmp_path, "1", rc=1, ok=False, sha="cd" * 32, head=other, checks="crc")
    res = nq.build(tmp_path / "r.json", COMMIT, [first, dispatch(tmp_path, "2", artifacts)])
    assert res["attempts"][0]["status"] == "void"
    assert res["attempts"][0]["void"] == ["input failed its crc check"]
    assert res["outcome"]["status"] == "scored" and res["outcome"]["run"] == "2"
    assert res["outcome"]["input_sha256"] == SHA and res["outcome"]["head"] == list(HEAD)
    assert nq.check(tmp_path / "r.json") == 0


def test_two_checked_dispatches_with_different_sha256s_still_refuse(tmp_path, artifacts):
    first = dispatch(tmp_path, "1", rc=1, ok=False, sha="cd" * 32)  # checks passed, later failed
    with pytest.raises(nq.ScoreError, match="sha256 differs"):
        nq.build(tmp_path / "r.json", COMMIT, [first, dispatch(tmp_path, "2", artifacts)])


def test_a_size_failed_dispatch_is_void(tmp_path, artifacts):
    first = dispatch(tmp_path, "1", rc=1, ok=False, sha=None, checks="size")
    res = nq.build(tmp_path / "r.json", COMMIT, [first])
    assert res["attempts"][0] == {
        "run": "1",
        "rc": 1,
        "commit": COMMIT,
        "input_line": None,
        "head_line": list(HEAD),
        "checks_passed": False,
        "status": "void",
        "void": ["input failed its size check"],
    }
    assert res["outcome"]["status"] == "open"


def test_three_void_dispatches_end_not_measured(tmp_path, artifacts):
    runs = [dispatch(tmp_path, str(i), rc=1, ok=False, checks="crc") for i in range(3)]
    assert nq.build(tmp_path / "r.json", COMMIT, runs)["outcome"]["status"] == "not measured"
    runs[2] = dispatch(tmp_path, "c", artifacts)
    assert nq.build(tmp_path / "r.json", COMMIT, runs)["outcome"]["status"] == "scored"


def test_a_result_without_the_checks_line_is_void(tmp_path, artifacts):
    res = nq.build(tmp_path / "r.json", COMMIT, [dispatch(tmp_path, "1", artifacts, checks=None)])
    assert res["attempts"][0]["status"] == "void"
    assert res["attempts"][0]["void"] == [nq.NO_CHECKS]


def test_a_log_with_both_check_lines_is_refused():
    log = f"repo Savi-Swar/exchange-engine commit {COMMIT}\n{nq.CHECKS_PASSED}\n"
    log += "input check failed: crc (D30)\n--- rc=0 seconds=1\n"
    with pytest.raises(nq.ScoreError, match="both passed and failed"):
        nq.parse_log(log)


def test_check_refuses_a_scored_dispatch_edited_to_unchecked(tmp_path, artifacts):
    out = tmp_path / "r.json"
    nq.build(out, COMMIT, [dispatch(tmp_path, "1", artifacts)])
    bad = json.loads(out.read_text())
    bad["attempts"][0]["checks_passed"] = False
    out.write_text(json.dumps(bad))
    with pytest.raises(nq.ScoreError, match="size and CRC"):
        nq.check(out)


def test_the_job_prints_the_check_lines_the_scorer_reads():
    text = JOB.read_text()
    assert text.count('echo "input check failed: size (D30)"; exit 1; }') == 2
    assert 'grep -q "gzip stream" "$work/tool.log" && echo "input check failed: crc (D30)"' in text
    assert nq.CHECK_FAILED.match("input check failed: size (D30)")
    assert nq.CHECK_FAILED.match("input check failed: crc (D30)")
    passed = f'[[ $mode == nasdaq ]] && echo "{nq.CHECKS_PASSED}"'
    assert passed in text
    # printed only once the tool has exited 0, after the failure branch
    assert text.index('echo "itch_fillgrade rc=$rc"') < text.index(passed)


# ------------------------------------------- the preflight, run with stub commands


def run_job(tmp_path, args, free_kb):
    """The job script under bash with sudo, cmake, df and curl stubbed: curl answers a HEAD
    with the day's headers and records, then fails, any GET."""
    stub = tmp_path / "stub"
    stub.mkdir()
    gets = tmp_path / "gets.txt"
    (stub / "sudo").write_text("#!/bin/sh\nexit 0\n")
    (stub / "cmake").write_text("#!/bin/sh\nexit 0\n")
    (stub / "df").write_text(
        "#!/bin/sh\necho 'Filesystem 1024-blocks Used Available Capacity Mounted'\n"
        f"echo 'stub 999999999 1 {free_kb} 1% /'\n"
    )
    (stub / "curl").write_text(
        "#!/bin/sh\n"
        'case " $* " in *" -sSfIL "*)\n'
        f"  printf 'HTTP/2 200\\r\\ncontent-length: {nq.INPUT_BYTES}\\r\\n"
        'etag: "e"\\r\\nlast-modified: L\\r\\n\'; exit 0 ;;\n'
        "esac\n"
        f'echo "GET $*" >> "{gets}"\nexit 22\n'
    )
    for f in stub.iterdir():
        f.chmod(0o755)
    out = tmp_path / "out"
    out.mkdir()
    tmp = tmp_path / "rt"
    tmp.mkdir()
    env = dict(os.environ, PATH=f"{stub}:{os.environ['PATH']}", OUT=str(out), RUNNER_TEMP=str(tmp))
    r = subprocess.run(
        ["bash", str(JOB), *args], cwd=REPO, env=env, capture_output=True, text=True, timeout=60
    )
    return r, (gets.read_text() if gets.exists() else "")


def test_the_preflight_stops_before_any_download(tmp_path):
    r, gets = run_job(tmp_path, ["--nasdaq", "--preflight"], free_kb=89_481_188)
    assert r.returncode == 0, r.stdout + r.stderr
    lines = r.stdout.strip().splitlines()
    assert lines[-1] == "fillgrade_job preflight ok"
    assert f'head: content-length {nq.INPUT_BYTES} etag "e" last-modified L (D30)' in lines
    assert gets == ""  # no GET was made
    assert "fillgrade_job ok" not in lines


def test_the_preflight_stops_without_room_for_twice_the_file(tmp_path):
    r, gets = run_job(tmp_path, ["--nasdaq", "--preflight"], free_kb=nq.INPUT_BYTES // 1024)
    assert r.returncode == 1
    assert "disk:" in r.stdout and "preflight ok" not in r.stdout
    assert gets == ""


def test_preflight_goes_only_with_nasdaq(tmp_path):
    r, gets = run_job(tmp_path, ["--bx", "--preflight"], free_kb=89_481_188)
    assert r.returncode == 2
    assert "--preflight goes with --nasdaq" in r.stdout
    assert gets == ""


# ------------------------------------------- the tool on streams the unit tests do not cover


def test_a_gzip_stream_ending_mid_message_fails_the_tool(tmp_path):
    tool = fillgrade_bin()
    stream = struct.pack(">H", 12) + b"S" + struct.pack(">HH", 1, 0) + (0).to_bytes(6, "big")
    src = tmp_path / nq.INPUT_NAME
    src.write_bytes(gzip.compress(stream + b"O" + stream[:5], mtime=0))  # 5 bytes of a message
    r = subprocess.run(
        [
            str(tool),
            str(src),
            "--orders",
            str(tmp_path / "o.csv"),
            "--json",
            str(tmp_path / "m.json"),
        ],
        capture_output=True,
        timeout=60,
    )
    assert r.returncode != 0
    assert b"5 trailing bytes are not a whole message" in r.stderr


def test_bytes_fed_counts_every_chunk_of_a_stream_over_16_mib(tmp_path):
    tool = fillgrade_bin()
    msg = struct.pack(">H", 12) + b"S" + struct.pack(">HH", 1, 0) + (0).to_bytes(6, "big") + b"O"
    n = 1_300_000  # 14 bytes each: 18.2 MB, past one 16 MiB chunk
    stream = msg * n
    assert len(stream) > 16 * 2**20
    src = tmp_path / nq.INPUT_NAME
    src.write_bytes(gzip.compress(stream, compresslevel=1, mtime=0))
    meta_path = tmp_path / "m.json"
    subprocess.run(
        [str(tool), str(src), "--orders", str(tmp_path / "o.csv"), "--json", str(meta_path)],
        check=True,
        capture_output=True,
        timeout=120,
    )
    tm = json.loads(meta_path.read_text())
    assert tm["handler"]["bytes_fed"] == len(stream)
    assert tm["handler"]["messages"] == n
