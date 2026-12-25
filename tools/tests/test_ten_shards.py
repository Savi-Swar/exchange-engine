"""The 10-shard run's harness and scorer (bench/predictions/2026-12-18-ten-shards.md):
scripts/ten_shards_cell.py on loopback (two cells, one common start, an idle round), and
scripts/ten_shards_score.py verdicts on made-up cell results: one edge per bound, that a
missing cell or figure makes its claim false, and that `check` catches an edited result."""

from __future__ import annotations

import copy
import importlib.util
import json
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
BUILD = REPO / "build"
SERVER = BUILD / "src" / "server" / "exchange_server"


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


sys.path.insert(0, str(REPO / "scripts"))
sc = load("ten_shards_score")
cell = load("ten_shards_cell")

ROUNDS = "1@1000000,2@1000000,4@1000000,10@1000000,10@1250000x5,10@1500000x5,10@2000000x5"
T0_MS = 1_800_000_000_000
PERIOD_S = 45.0
CPU = "AMD EPYC 7763 64-Core Processor"


def made_row(k: int, rd: dict, rate_ratio: float = 0.9995, p99: int = 400_000) -> dict:
    """A cell's round that answered everything: rate_ratio x offered over its window."""
    count = int(rd["rate"] * rd["seconds"])
    start_ms = T0_MS + int(k * PERIOD_S * 1000)
    seconds = count / (rd["rate"] * rate_ratio)
    return {
        "round": k, **rd, "count": count, "idle": False, "start_unix_ms": start_ms,
        "loadgen_rc": 0,
        "loadgen": {
            "messages": count, "errors": 0, "status_frames": 0, "seconds": seconds,
            "start_unix_ns": start_ms * 1_000_000,
            "end_unix_ns": start_ms * 1_000_000 + int(seconds * 1e9),
            "rtt": {"p99_ns": p99},
        },
        "replay": {"identical": True},
        "server_cpu_us_per_msg": 0.8, "loadgen_cpu_us_per_msg": 0.5, "busy_cores": 2.1,
    }  # fmt: skip


def made_cells(n: int = 10, ceiling: dict[int, int] | None = None) -> dict[int, dict]:
    """n cells running ROUNDS; cell c keeps every rung up to ceiling[c] (default 1.5M)."""
    spec = cell.parse_rounds(ROUNDS, 10.0)
    out = {}
    for c in range(n):
        top = (ceiling or {}).get(c, 1_500_000)
        rows = []
        for k, rd in enumerate(spec):
            if c >= rd["cells"]:
                rows.append({"round": k, **rd, "idle": True})
            else:
                rows.append(made_row(k, rd, 0.9995 if rd["rate"] <= top else 0.9))
        out[c] = {"cell": c, "cpu_model": CPU, "rounds_spec": spec, "rounds": rows}
    return out


def verdicts(cells: dict[int, dict], n: int = 10) -> dict[str, bool]:
    doc = sc.score(cells, n, "1", "abc")
    return {k: v["held"] for k, v in doc["claims"].items()}


def test_every_claim_holds_on_good_cells():
    doc = sc.score(made_cells(), 10, "1", "abc")
    assert all(v["held"] for v in doc["claims"].values()), doc["claims"]
    r10 = next(r for r in doc["rounds"] if r["cells"] == 10 and r["rate"] == 1_000_000)
    # 10 cells x 10M answered over one 10.005 s window
    assert r10["complete"] and r10["all_ok"]
    assert r10["aggregate_rate"] == pytest.approx(10 * 999_500, rel=1e-6)
    assert doc["claims"]["2_ceiling_1_25_to_2m"]["ceilings"]["3"] == 1_500_000


def test_a_missing_cell_fails_every_claim_that_needs_it():
    cells = made_cells()
    del cells[7]
    v = verdicts(cells)
    assert not v["1_cell_sustains_1m"] and not v["2_ceiling_1_25_to_2m"]
    assert not v["4_aggregate_10m"] and not v["5_scaling_within_2pct"]
    # rounds that cell 7 sits out are still complete
    doc = sc.score(cells, 10, "1", "abc")
    assert [r["complete"] for r in doc["rounds"][:3]] == [True, True, True]


def test_claim_1_edge_990k():
    cells = made_cells()
    r = cells[4]["rounds"][3]  # 10@1M
    r["loadgen"]["seconds"] = r["count"] / 990_000
    assert verdicts(cells)["1_cell_sustains_1m"]
    r["loadgen"]["seconds"] = r["count"] / 989_999
    assert not verdicts(cells)["1_cell_sustains_1m"]


def test_claim_1_needs_an_identical_replay_and_no_errors():
    cells = made_cells()
    cells[0]["rounds"][0]["replay"]["identical"] = False
    assert not verdicts(cells)["1_cell_sustains_1m"]
    cells = made_cells()
    cells[2]["rounds"][2]["loadgen"]["errors"] = 1
    assert not verdicts(cells)["1_cell_sustains_1m"]


def test_claim_2_ceiling_range_and_the_ladder_stops_at_the_first_miss():
    assert verdicts(made_cells(ceiling={5: 1_250_000}))["2_ceiling_1_25_to_2m"]
    assert verdicts(made_cells(ceiling={5: 2_000_000}))["2_ceiling_1_25_to_2m"]
    assert not verdicts(made_cells(ceiling={5: 1_000_000}))["2_ceiling_1_25_to_2m"]
    # 1.25M missed but 1.5M kept: the ceiling is 1.0M, not 1.5M
    cells = made_cells()
    r = cells[1]["rounds"][4]
    r["loadgen"]["seconds"] = r["count"] / (0.98 * r["rate"])
    doc = sc.score(cells, 10, "1", "abc")
    assert doc["claims"]["2_ceiling_1_25_to_2m"]["ceilings"]["1"] == 1_000_000
    assert not doc["claims"]["2_ceiling_1_25_to_2m"]["held"]


def test_claim_3_edge_2ms():
    cells = made_cells()
    cells[9]["rounds"][3]["loadgen"]["rtt"]["p99_ns"] = 1_999_999
    assert verdicts(cells)["3_rtt_p99_under_2ms_at_1m"]
    cells[9]["rounds"][3]["loadgen"]["rtt"]["p99_ns"] = 2_000_000
    assert not verdicts(cells)["3_rtt_p99_under_2ms_at_1m"]


def test_claim_4_counts_one_window_to_the_latest_last_answer():
    cells = made_cells()
    # one cell's last answer 0.2 s late stretches every cell's window: 100M / 10.2 s < 9.9M
    r = cells[6]["rounds"][3]["loadgen"]
    r["end_unix_ns"] += 200_000_000
    v = verdicts(cells)
    assert not v["4_aggregate_10m"]
    # the same cells summed one by one would still pass: the sum is not the window
    assert sum(sc.answered_rate(cells[c]["rounds"][3]) for c in range(10)) > 9_900_000


def test_claim_5_edge_2pct():
    cells = made_cells()
    # N=2 round: stretch both windows so the per-cell rate is 980,000 then just under
    for c in (0, 1):
        r = cells[c]["rounds"][1]["loadgen"]
        r["end_unix_ns"] = r["start_unix_ns"] + int(10_000_000 / 980_000 * 1e9)
    assert verdicts(cells)["5_scaling_within_2pct"]
    for c in (0, 1):
        r = cells[c]["rounds"][1]["loadgen"]
        r["end_unix_ns"] = r["start_unix_ns"] + int(10_000_000 / 979_000 * 1e9)
    assert not verdicts(cells)["5_scaling_within_2pct"]


def test_check_catches_an_edited_result(tmp_path):
    files = []
    for c, d in made_cells().items():
        p = tmp_path / f"cell-{c}.json"
        p.write_text(json.dumps(d))
        files.append(str(p))
    out = tmp_path / "score.json"
    assert sc.main(["build", str(out), "--cells", "10", "--run", "9", "--commit", "x", *files]) == 0
    assert sc.main(["check", str(out)]) == 0
    doc = json.loads(out.read_text())
    edited = copy.deepcopy(doc)
    edited["raw"]["3"]["rounds"][3]["loadgen"]["errors"] = 5
    out.write_text(json.dumps(edited))
    assert sc.main(["check", str(out)]) == 1


def test_parse_rounds():
    assert cell.parse_rounds("2@1e6,10@1500000x5", 10.0) == [
        {"cells": 2, "rate": 1_000_000, "seconds": 10.0},
        {"cells": 10, "rate": 1_500_000, "seconds": 5.0},
    ]
    for bad in ("", "0@1000", "2@0", "2@1000x0"):
        with pytest.raises(ValueError):
            cell.parse_rounds(bad, 10.0)


@pytest.mark.skipif(not SERVER.exists(), reason="needs the gRPC build")
def test_two_cells_on_loopback_start_together_and_score(tmp_path, cells):
    """Two ten_shards_cell.py processes, one common start: round 0 runs on cell 0 only
    (cell 1 records it idle), round 1 on both. Every log replays identically, each
    loadgen starts at its round's instant, and the scorer aggregates the window."""
    from exchange_tools import wire as w

    flow = tmp_path / "flow.bin"
    recs = [w.MSG.pack(w.NEW, w.BUY if n % 2 else w.SELL, w.GTC, 0, n % 8, n + 1, 0, 7, 0,
                       100 + n % 5, 1 + n % 3) for n in range(4000)]  # fmt: skip
    flow.write_bytes(b"".join(recs))
    t0 = int(time.time() * 1000) + 3000
    procs = [
        cells(
            [
                sys.executable,
                "-B",
                str(REPO / "scripts" / "ten_shards_cell.py"),
                "--build",
                str(BUILD),
                "--input",
                str(flow),
                "--out",
                str(tmp_path / f"c{c}.json"),
                "--cell",
                str(c),
                "--rounds",
                "1@20000x0.2,2@20000x0.2",
                "--seconds",
                "0.2",
                "--start-unix-ms",
                str(t0),
                "--period-s",
                "6",
                "--work",
                str(tmp_path / f"w{c}"),
            ],
            tmp_path / f"w{c}",
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )  # fmt: skip
        for c in (0, 1)
    ]
    for p in procs:
        _, err = p.communicate(timeout=120)
        assert p.returncode == 0, err.decode()[-2000:]
    c0 = json.loads((tmp_path / "c0.json").read_text())
    c1 = json.loads((tmp_path / "c1.json").read_text())
    assert not c0["partial"] and not c1["partial"]
    assert c1["rounds"][0]["idle"] and not c0["rounds"][0]["idle"]
    for doc in (c0, c1):
        for r in doc["rounds"]:
            if r["idle"]:
                continue
            assert r["loadgen_rc"] == 0 and r["replay"]["identical"], r
            assert r["loadgen"]["messages"] == 4000 and r["loadgen"]["errors"] == 0
            assert r["loadgen"]["pace"] == "file" and r["loadgen"]["binary_client"] == "tick"
            start = r["start_unix_ms"] * 1_000_000
            assert abs(r["loadgen"]["start_unix_ns"] - start) < 1_000_000
    assert c0["rounds"][1]["start_unix_ms"] == t0 + 6000
    out = tmp_path / "score.json"
    assert sc.main(["build", str(out), "--cells", "2", "--run", "0", "--commit", "x",
                    str(tmp_path / "c0.json"), str(tmp_path / "c1.json")]) == 0  # fmt: skip
    doc = json.loads(out.read_text())
    r1 = doc["rounds"][1]
    assert r1["complete"] and r1["all_ok"] and r1["answered"] == 8000
    # 8,000 answered within a window of at least the 0.2 s the input spans
    assert 8000 / (r1["window_s"]) == pytest.approx(r1["aggregate_rate"], rel=1e-3)
    assert r1["window_s"] >= 0.1999
    assert sc.main(["check", str(out)]) == 0


@pytest.mark.skipif(not SERVER.exists(), reason="needs the gRPC build")
def test_sigterm_mid_round_stops_the_cells_shard_and_loadgen(tmp_path, cells):
    """A cell stopped by SIGTERM in the middle of a round stops that round's shard and
    loadgen before it exits; none is left for the fixture to reap (it would fail the test).
    Before this, SIGTERM ended the cell at once and its shard ran on for a day (pid 42561)."""
    from exchange_tools import procstop
    from exchange_tools import wire as w

    flow = tmp_path / "flow.bin"
    recs = [w.MSG.pack(w.NEW, w.BUY if n % 2 else w.SELL, w.GTC, 0, n % 8, n + 1, 0, 7, 0,
                       100 + n % 5, 1 + n % 3) for n in range(20000)]  # fmt: skip
    flow.write_bytes(b"".join(recs))
    work = tmp_path / "w0"
    cmd = [sys.executable, "-B", str(REPO / "scripts" / "ten_shards_cell.py"),
           "--build", str(BUILD), "--input", str(flow), "--out", str(tmp_path / "c0.json"),
           "--cell", "0", "--rounds", "1@1000", "--seconds", "20", "--work", str(work)]  # fmt: skip
    # stdout and stderr to files: the shard inherits the cell's stdout, so with a pipe
    # communicate() would wait for the shard too and hide a cell that left it running
    log = tmp_path / "cell.log"
    p = cells(cmd, work, stdout=subprocess.DEVNULL, stderr=log.open("w"))
    end = time.monotonic() + 30
    while time.monotonic() < end:  # the round is under way once its loadgen is recorded
        if any(n == "loadgen" for n, _ in procstop.recorded([work])):
            break
        assert p.poll() is None, log.read_text()[-2000:]
        time.sleep(0.05)
    else:
        pytest.fail("the round's loadgen never started")
    started = procstop.recorded([work])
    assert [n for n, _ in started] == ["exchange_server", "loadgen"]
    time.sleep(0.5)
    p.send_signal(signal.SIGTERM)
    p.wait(timeout=60)
    assert p.returncode == 128 + signal.SIGTERM
    # nothing it started is still running, so stopping them by pid finds nothing to stop
    assert procstop.stop_pids(started, 0.5) == []


def test_a_cell_killed_mid_run_fails_claims_1_to_3():
    """The harness appends a row per round, so a job killed in round 2 leaves rows for
    rounds 0 and 1 only: claim 1 counts all 17 cell-rounds at 1M, not the rows present."""
    cells = made_cells()
    cells[0]["rounds"] = cells[0]["rounds"][:2]
    v = verdicts(cells)
    assert not v["1_cell_sustains_1m"] and not v["2_ceiling_1_25_to_2m"]
    assert not v["3_rtt_p99_under_2ms_at_1m"]
    doc = sc.score(cells, 10, "1", "abc")
    c1 = doc["claims"]["1_cell_sustains_1m"]
    assert (c1["cell_rounds_expected"], c1["cell_rounds_present"]) == (17, 15)


def test_claim_2_covers_every_cell_not_only_those_with_a_2m_row():
    cells = made_cells()
    cells[5]["rounds"] = cells[5]["rounds"][:4]
    v = verdicts(cells)
    assert not v["2_ceiling_1_25_to_2m"]
    assert v["1_cell_sustains_1m"] and v["3_rtt_p99_under_2ms_at_1m"]


def test_claim_2_rung_1m_is_round_3_only():
    """Cell 0 at 0.98 of offered in round 0 fails claim 1 but not claim 2's 1.0M rung."""
    cells = made_cells()
    r = cells[0]["rounds"][0]
    r["loadgen"]["seconds"] = r["count"] / (0.98 * r["rate"])
    v = verdicts(cells)
    assert v["2_ceiling_1_25_to_2m"] and not v["1_cell_sustains_1m"]


def test_claim_3_needs_claim_1():
    cells = made_cells()
    r = cells[2]["rounds"][2]
    r["loadgen"]["seconds"] = r["count"] / 989_000  # every p99 still 0.4 ms
    v = verdicts(cells)
    assert not v["1_cell_sustains_1m"] and not v["3_rtt_p99_under_2ms_at_1m"]


def test_an_ok_round_sent_every_message():
    cells = made_cells()
    cells[8]["rounds"][3]["loadgen"]["messages"] -= 1  # no error counted, one never sent
    assert not sc.row_ok(cells[8]["rounds"][3])
    assert not verdicts(cells)["1_cell_sustains_1m"]


def test_a_run_with_another_round_table_scores_nothing():
    cells = made_cells()
    cells[3]["rounds_spec"] = cell.parse_rounds(ROUNDS.replace("x5", "x4"), 10.0)
    doc = sc.score(cells, 10, "1", "abc")
    assert not doc["rounds_as_predicted"]
    assert not any(v["held"] for v in doc["claims"].values())
    assert cell.parse_rounds(ROUNDS, 10.0) == sc.EXPECTED_ROUNDS


def test_the_workflow_defaults_are_the_predicted_rounds():
    """A push to claude/ten-shards-run runs the workflow's defaults: they must be the
    prediction's table, or the scored run would score nothing."""
    import re

    wf = (REPO / ".github" / "workflows" / "ten-shards.yml").read_text()
    used = set(re.findall(r"inputs\.rounds \|\| '([^']+)'", wf))
    assert len(used) == 1, used
    secs = set(re.findall(r"inputs\.seconds \|\| '([^']+)'", wf))
    assert secs == {"10"}, secs
    assert cell.parse_rounds(used.pop(), 10.0) == sc.EXPECTED_ROUNDS
    cells = set(re.findall(r"inputs\.cells \|\| '([^']+)'", wf))
    assert cells == {"10"}, cells


def test_a_rung_counts_only_where_the_cell_is_ok():
    """Claim 2: a rung passes where the cell is OK, not on its rate alone."""
    cells = made_cells()
    cells[4]["rounds"][5]["replay"]["identical"] = False  # 1.5M, rate fine
    doc = sc.score(cells, 10, "1", "abc")
    assert doc["claims"]["2_ceiling_1_25_to_2m"]["ceilings"]["4"] == 1_250_000
    assert doc["claims"]["2_ceiling_1_25_to_2m"]["held"]
    cells[4]["rounds"][4]["loadgen"]["errors"] = 3  # 1.25M not OK either: ceiling 1.0M
    assert not verdicts(cells)["2_ceiling_1_25_to_2m"]


def test_claims_4_and_5_need_every_cell_ok():
    """One cell in round 3 with a good rate but a log that did not replay identically."""
    cells = made_cells()
    cells[6]["rounds"][3]["replay"]["identical"] = False
    doc = sc.score(cells, 10, "1", "abc")
    r3 = doc["rounds"][3]
    assert r3["complete"] and not r3["all_ok"] and r3["aggregate_rate"] >= sc.AGG_MIN
    v = {k: c["held"] for k, c in doc["claims"].items()}
    assert not v["4_aggregate_10m"] and not v["5_scaling_within_2pct"]


RESULT = REPO / "bench/results/ten-shards-gha-50549981570.json"


def test_the_committed_run_rescores_to_its_outcome():
    """The scored run (ten-shards 50549981570): check rebuilds it from the raw cells, and
    the figures the outcome and README quote are the ones it holds."""
    d = json.loads(RESULT.read_text())
    assert sc.main(["check", str(RESULT)]) == 0
    held = [k for k, c in d["claims"].items() if c["held"]]
    assert held == ["1_cell_sustains_1m", "4_aggregate_10m", "5_scaling_within_2pct"]
    assert d["rounds_as_predicted"] and d["cells_reported"] == list(range(10))
    assert round(d["rounds"][3]["aggregate_rate"]) == 9_964_045
    ceilings = d["claims"]["2_ceiling_1_25_to_2m"]["ceilings"]
    assert sorted(c for c, v in ceilings.items() if v == 1_000_000) == ["3", "8"]
    assert [c for c, v in ceilings.items() if v == 1_500_000] == ["5"]
    assert d["claims"]["3_rtt_p99_under_2ms_at_1m"]["max_p99_ns"] == 218_103_808


def test_the_cells_ports_come_from_below_the_ephemeral_range():
    """A cell's shard ports (auction_ceiling.free_port) are exchange_sdk.ports': below
    the kernel's ephemeral range and each given once. They were the OS's pick from
    that range (a bind to port 0, released at once), open to any process until the
    shard bound them; the stand-in shard below then never listened (offload
    51558991821 at 13e31a9: "nothing listening on 51731")."""
    from exchange_sdk.ports import LOWEST, ephemeral_range

    lo, _ = ephemeral_range()
    if lo <= LOWEST + 1000:
        pytest.skip(f"no room below this host's ephemeral range ({lo})")
    ports = [cell.ac.free_port() for _ in range(200)]
    assert len(set(ports)) == len(ports), ports
    assert all(LOWEST <= p < lo for p in ports), (lo, sorted(ports)[-3:])


def test_the_cells_ports_are_distinct_without_the_sdk_package():
    """The workflows run the cell with the runner's python3, where exchange_sdk does
    not import and auction_ceiling loads ports.py by path. That module must be
    loaded once per process: loaded on each call, its record of ports given out
    started empty every time, and the shard's two ports could be the same one
    (Verifier 2, offload 51582512673: 10 equal pairs in 300,000)."""
    code = (
        "import sys; sys.modules['exchange_sdk'] = None; "
        f"sys.path.insert(0, {str(REPO / 'scripts')!r}); import auction_ceiling as ac; "
        "assert ac._sdk_ports() is ac._sdk_ports(); "
        "ps = [ac.free_port() for _ in range(1000)]; "
        "print(ac._sdk_ports().__name__, len(set(ps)))"
    )
    r = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True)
    assert r.returncode == 0 and r.stdout.split() == ["exchange_sdk_ports", "1000"], (
        r.stdout,
        r.stderr[-1500:],
    )


def test_a_shard_that_exits_before_listening_fails_the_cell_with_its_stderr(tmp_path):
    """A shard that dies at start (here: its port is taken) ends the cell at once,
    and the error carries the shard's stderr, not a bare 10 s timeout."""
    srv_dir = tmp_path / "build" / "src" / "server"
    srv_dir.mkdir(parents=True)
    (srv_dir / "exchange_server").write_text(
        f"#!{sys.executable}\nimport sys\nsys.exit('bind: Address already in use')\n"
    )
    (srv_dir / "exchange_server").chmod(0o755)
    flow = tmp_path / "flow.bin"
    flow.write_bytes(bytes(48 * 2000))
    cmd = [sys.executable, "-B", str(REPO / "scripts" / "ten_shards_cell.py"),
           "--build", str(tmp_path / "build"), "--input", str(flow),
           "--out", str(tmp_path / "c0.json"), "--cell", "0", "--rounds", "1@1000",
           "--seconds", "1", "--work", str(tmp_path / "w0")]  # fmt: skip
    t0 = time.monotonic()
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    assert r.returncode != 0 and time.monotonic() - t0 < 8, (r.returncode, r.stderr[-500:])
    assert "the server exited (1)" in r.stderr and "Address already in use" in r.stderr, r.stderr


SLOW_SHARD = """#!{py}
# Stand-in exchange_server: on SIGTERM marks the file and takes 1.5 s. Its handler is in
# place before it listens, as exchange_server's is (since 2026-12-25): the cell takes a
# connectable port as ready, and a SIGTERM that beat the handler killed this stand-in
# outright, so the test waited 10 s for a mark that never came (a pre-push flake at load 8).
import signal, socket, sys, time
from pathlib import Path
def bye(*_):
    Path({mark!r}).write_text("term")
    time.sleep(1.5)
    sys.exit(0)
signal.signal(signal.SIGTERM, bye)
args = sys.argv[1:]
socks = []
for flag in ("--port", "--binary-port"):
    if flag in args:
        s = socket.socket()
        s.bind(("127.0.0.1", int(args[args.index(flag) + 1])))
        s.listen()
        socks.append(s)
time.sleep(120)
"""


def test_a_second_sigterm_during_cleanup_still_waits_for_the_shard(tmp_path, cells):
    """The cell holds SIGTERM off while it stops its round: a second SIGTERM in the
    middle of that cleanup must not end the cell with its shard still running. Stand-in
    binaries, so this runs without the gRPC build: the shard takes 1.5 s to stop."""
    from exchange_tools import procstop

    mark = tmp_path / "shard-got-term"
    srv_dir = tmp_path / "build" / "src" / "server"
    srv_dir.mkdir(parents=True)
    for name, body in (
        ("exchange_server", SLOW_SHARD.format(py=sys.executable, mark=str(mark))),
        ("loadgen", f"#!{sys.executable}\nimport time\ntime.sleep(120)\n"),
    ):
        (srv_dir / name).write_text(body)
        (srv_dir / name).chmod(0o755)
    flow = tmp_path / "flow.bin"
    flow.write_bytes(bytes(48 * 20000))
    work = tmp_path / "w0"
    cmd = [sys.executable, "-B", str(REPO / "scripts" / "ten_shards_cell.py"),
           "--build", str(tmp_path / "build"), "--input", str(flow),
           "--out", str(tmp_path / "c0.json"), "--cell", "0", "--rounds", "1@1000",
           "--seconds", "20", "--work", str(work)]  # fmt: skip
    log = tmp_path / "cell.log"  # files, not pipes: see the test above
    p = cells(cmd, work, stdout=subprocess.DEVNULL, stderr=log.open("w"))
    end = time.monotonic() + 30
    while not any(n == "loadgen" for n, _ in procstop.recorded([work])):
        assert p.poll() is None, log.read_text()[-2000:]
        assert time.monotonic() < end, "the round's loadgen never started"
        time.sleep(0.05)
    started = procstop.recorded([work])
    p.send_signal(signal.SIGTERM)
    end = time.monotonic() + 10
    while not mark.exists():  # the cell is in its cleanup, waiting for the shard to stop
        assert time.monotonic() < end, "the shard never got SIGTERM"
        time.sleep(0.02)
    time.sleep(0.2)
    p.send_signal(signal.SIGTERM)
    p.wait(timeout=30)
    assert p.returncode == 128 + signal.SIGTERM
    # the cell exited only after its shard: nothing it started is still running
    assert procstop.stop_pids(started, 0.2) == []
