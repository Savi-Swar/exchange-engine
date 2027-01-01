"""The scope beside the replication figures: the load the kill and fault runs were under, the
Raft tick each row ran at, and what the no-election sentences do not cover. Each sentence is
held word for word and its figures are recomputed from the committed runs, our rates rounded
down."""

from __future__ import annotations

import json
import math
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
RESULTS = REPO / "bench" / "results"
README = " ".join((REPO / "README.md").read_text().split())
DESIGN = " ".join((REPO / "DESIGN.md").read_text().split())
ETCD = "[the etcd head-to-head](#replicated-order-entry-against-etcd-fsync-on-both-2026-12-31)"


def load(name: str | Path) -> dict:
    return json.loads((RESULTS / name).read_text())


def span(rates: list[float]) -> tuple[str, str]:
    return f"{math.floor(min(rates)):,}", f"{math.floor(max(rates)):,}"


def kill_rate(d: dict) -> float:
    return d["client_ok"] / d["wall_s"]


def fault_rate(d: dict) -> float:
    return d["client"]["acknowledged"] / d["wall_s"]


HEAD = load("chaos-20261204T153020Z.json")
KILLS = [load(p) for p in sorted(RESULTS.glob("soaks-kills1000-*-[0-2].json"))]
AB = [load(p) for p in sorted(RESULTS.glob("failover-ab-51657856929/kills-ab-*.json"))]
ROW = [load(f"soaks-kills1000-50984031518-{i}.json") for i in range(3)]
CHECK = load("repl-h2h-etcd-facts-3-2027-01-01.json")["leader_check"]["ours_grpc"]


def no_fsync_loop_rates() -> tuple[str, str]:
    runs = sorted((RESULTS / "soaks-chaos-ab-48079182533").glob("*-async.json"))
    assert len(runs) == 10
    return span([fault_rate(load(p)) for p in runs])


def checked(where: str) -> str:
    """The etcd head-to-head's leader check, as each place says it."""
    return (
        f"the rule's leader check failed in {CHECK['failed_leader_check']} of "
        f"{CHECK['attempts']} gRPC attempts {where}: {CHECK['election']['attempts']} had an "
        f"election, and in {CHECK['follower_refound_leader']['attempts']} one follower lost the "
        "leader and found the same one again; cause not established"
    )


def test_the_rows_give_their_tick_and_load():
    only = f"{math.floor(kill_rate(HEAD)):,}"
    assert (HEAD["tick_ms"], HEAD["kills"], HEAD["fsync"]) == (5, 1000, False)
    assert (
        "| 1,000 leader kills, 3 Raft replicas, fsync off, 5 ms Raft tick, "
        f"{only} acknowledged orders/s |"
    ) in README
    assert {d["tick_ms"] for d in ROW} == {5}
    lo, hi = span([kill_rate(d) for d in ROW])
    assert f"5 ms Raft tick, {lo} to {hi} acknowledged orders/s, the code of 2026-12-22" in README


def test_the_tick_and_load_paragraph():
    assert (len(KILLS), len(AB)) == (21, 12)
    assert {d["tick_ms"] for d in [*KILLS, *AB]} == {5}
    assert {tuple(d["election_timeout_ms"]) for d in [*KILLS, *AB]} == {(50, 100), (50, 85)}
    assert HEAD["election_timeout_ms"] == [50, 100]
    lo, hi = span([kill_rate(d) for d in [*KILLS, *AB]])
    seg = load("soaks-chaos48-48359006636-segments.json")["segments"]
    s_lo, s_hi = span([fault_rate(d) for d in seg])
    assert (
        "**Raft tick and load.** The replicated latency rows (pipelined replication, Raft over "
        "TCP) and the etcd head-to-head ran at `--raft-tick-ms 50`: an election comes after 500 "
        "to 850 ms of silence. The failover rows and the kill runs ran at the default tick of 5 "
        "ms: 50 to 85 ms, or 50 to 100 ms in the earliest runs, the 1,000-kill row's among them "
        "(one arm of the shared-disk study ran at 2 ms). No run shows those failover times and "
        "those latencies in one configuration. The kills came under light load: "
        f"{math.floor(kill_rate(HEAD)):,} acknowledged orders/s in the 1,000-kill row's run, and "
        f"{lo} to {hi} over the `kills1000` runs and the fsync A/B's blocks on Actions, across "
        "the runners' CPU models. The 48 h fault soak on `31e6ecb` acknowledged "
        f"{s_lo} to {s_hi} orders/s in each segment."
    ) in README
    assert f"Limits: {s_lo} to {s_hi} acknowledged orders/s in each segment; one run" in README


def test_the_latency_runs_used_the_long_tick():
    for name in (
        "pipeline-ab-gha-49334040036-20261214.json",
        "rafttcp-ab-gha-49711686121-20261216.json",
    ):
        for r in load(name)["runners"]:
            for arm in ("base_args", "change_args"):
                assert "--raft-tick-ms 50" in r["result"][arm], name


def test_no_elections_is_limited_to_the_load_it_was_seen_at():
    lo, hi = no_fsync_loop_rates()
    assert (
        f"Limits: light load, {lo} to {hi} acknowledged orders/s with fsync off the loop, so it "
        f"does not cover a loaded shard: in {ETCD}, with the same flag and no fault injected, "
        f"{checked('over its three CPU models')}."
    ) in README
    assert (
        "and none happened with `--raft-fsync-async`, which takes the leader's fsync off the "
        f"Raft loop (soak table), at {lo} to {hi} acknowledged orders/s. That does not carry to "
        f"a loaded shard: in {ETCD}, with the same flag and no fault injected, "
        f"{checked('over its three CPU models')}."
    ) in README
    assert (
        "heartbeats no longer wait for a disk (measured on Actions runners with slow disks at "
        f"{lo} to {hi} acknowledged orders/s: README, soak table, `chaos-ab`). That is not a "
        "claim about a loaded shard: with the same flag and no fault injected, "
        f"{checked('of the etcd head-to-head')}"
    ) in DESIGN


def test_the_132_runs_say_their_rates_protocol_and_window():
    ab = [
        (x, r["result"])
        for r in load("pipeline-ab-gha-49334040036-20261214.json")["runners"]
        for x in r["result"]["rows"]
        if x["arm"] == "change"
    ]
    prof = [
        (x, r["result"])
        for r in load("rewrite-profile-gha-49404714310-20261214.json")["runners"]
        for x in r["result"]["rows"]
    ]

    def split(rows):
        cells = [x["cell"] for x, _ in rows]
        return [cells.count(f"sleep-engine-{n}") for n in (25000, 50000)]

    assert split(ab) == [36, 36] and split(prof) == [30, 30]
    for x, res in [*ab, *prof]:
        assert x["elections_during_run"] == 0 and res["window_s"] == 6.0
        assert round(x["loadgen"]["seconds"]) == (24 if x["cell"].endswith("-25000") else 12)
        assert "--raft-tick-ms 50" in res["change_args"] and "fsync" not in res["change_args"]
        assert "--mode binary" in res["change_loadgen_args"]
    assert (
        "Main's path ran 132 runs with no election and no leader change: 72 in this A/B's change "
        "arm (36 at 25,000 orders/s, 36 at 50,000) and 60 in the rewrite profile below (30 and "
        "30). All of them used the binary protocol, `--raft-tick-ms 50` and no fsync, sent for "
        "about 24 s at the lower rate and 12 s at the higher, and measured a 6 s window; they say "
        "nothing of higher rates, longer runs or the gRPC path."
    ) in DESIGN
