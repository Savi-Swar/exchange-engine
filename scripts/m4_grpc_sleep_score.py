#!/usr/bin/env python3
"""Score: the sleep-paced gRPC client on a quiet Apple M4.

bench/predictions/2026-12-24-m4-grpc-sleep-pacing.md

  m4_grpc_sleep_score.py build RESULT.json INPUT.bin   record the input's hash, then add
                                                       `scored` (scripts/m4_3shard.py ...)
  m4_grpc_sleep_score.py check RESULT.json             recompute `scored`, exit 1 on any
                                                       difference

The run is the #3 run's design unchanged (bench/predictions/2026-12-24-m4-grpc-quiet.md:
the same command, clients, ABBA blocks, gate and quiet record), so claims 1 and 2 and the
settings check come from scripts/m4_grpc_quiet_score.py. Here cb1sleep (the same client
with --wait sleep) is primary, and cb1conn is the reference in the same blocks.

loadgen records RTT from the actual send and response time from the intended send, both
in the same histogram (16 buckets per power of two). A reported 950,272 ns means under
983,040 ns, so under 1 ms; 983,040 ns straddles 1 ms; more is over.

Claims, as the prediction words them:
  1 sound, every run (as #3, with its settings check)
  2 quiet, every run (as #3)
  3 fair, needs 1 and 2: every cb1sleep run achieved at least 99% of the offered rate,
    and in every block and arm cb1sleep's response p99 is at most cb1conn's
  4 the target (primary), needs 1 to 3: every cb1sleep engine run's RESPONSE p99 reads
    at most 950,272 ns
  4b needs 1 to 3: every cb1sleep engine run's RTT p99 reads at most 950,272 ns
  5 needs 1 to 3: every cb1sleep echo run's response p99 reads at most 950,272 ns
  6 the mechanism, needs 1 to 3: in every block and arm cb1sleep used fewer loadgen
    cores than cb1conn
`status` gives each claim as met, not met, not scored (needs 1 / needs 2), or void
(claim 3). A claim that needs a figure a run did not record is false. Recorded only:
max_behind_schedule per run, both clients' median RTT and response p99, and cb1sleep's
RTT and response p99 over cb1conn's per block. Standard library only.

Since the prediction's 2026-12-24 addendum (Verifier 2, round 1):
  - `unvoided_reading` gives claims 4, 4b, 5 and 6 on the figures alone, without claims
    1 to 3, with each run's reading against the bound. It is the addendum's reading,
    printed beside the verdict, never the verdict: `claims` and `status` are unchanged.
  - (round 3) when claim 1 is false the unvoided reading draws nothing: its claims and
    per-run words are None, and `plain_reading` says "none: from an unsound run"; the
    per-run figures stay as recorded.
  - `tails` records, per run and for both clients, RTT and response p99, p99.9 and max
    from the loadgen JSON, in no claim.
  - claims 1 and 2 come from scripts/m4_grpc_quiet_score.py at run time; a test pins
    that file's sha256.
"""

from __future__ import annotations

import importlib.util
import json
import statistics
import sys
from pathlib import Path

_spec = importlib.util.spec_from_file_location(
    "m4_grpc_quiet_score", Path(__file__).with_name("m4_grpc_quiet_score.py")
)
q = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(q)

PREDICTION = "bench/predictions/2026-12-24-m4-grpc-sleep-pacing.md"
PRIMARY, REFERENCE = "cb1sleep", "cb1conn"
CLIENTS, ARMS, BLOCKS = (REFERENCE, PRIMARY), q.ARMS, q.BLOCKS
MET_MAX_NS = q.MET_MAX_NS  # 950,272: the bucket ends at 983,040 ns
SOUND_SHARE = q.SOUND_SHARE
NEEDS_3 = ("4_", "4b_", "5_", "6_")


def score(d: dict) -> dict:
    offered = float(d.get("rate") or q.SETTINGS["rate"])  # an absent rate is a mismatch
    missing: list[str] = []
    runs = [q.per_run(r, offered, missing) for r in d["rows"]]
    cell = {(x["block"], x["client"], x["arm"]): x for x in runs}
    want = {(b, c, a) for b in BLOCKS for c in CLIENTS for a in ARMS}
    if len(cell) != len(runs) or set(cell) != want:
        raise SystemExit(
            "not a scored set (a partial window, or not the predicted runs): "
            f"runs are not 3 blocks x {list(CLIENTS)} x {list(ARMS)} once each: "
            f"{sorted(want ^ set(cell))}, {len(runs)} runs"
        )
    sha = (d.get("input_detail") or {}).get("sha256")
    if sha is None:
        missing.append("input_detail.sha256")
    mismatch = q.settings_mismatch(d)
    sound = sha == q.INPUT_SHA256 and not mismatch and all(x["sound"] for x in runs)
    quiet = all(x["quiet"] for x in runs)

    def of(client: str, arm: str) -> list[dict]:
        return [cell[(b, client, arm)] for b in BLOCKS]

    def le(x, y) -> bool:
        return x is not None and y is not None and x <= y

    # from the unrounded rate, as claim 1 reads it (achieved_share is rounded to 4 places)
    rate_kept = all(
        ((r.get("loadgen") or {}).get("achieved_rate") or 0) / offered >= SOUND_SHARE
        for r in d["rows"]
        if r["client"] == PRIMARY
    )
    no_hidden_wait = all(
        le(
            cell[(b, PRIMARY, a)]["response_p99_ns"],
            cell[(b, REFERENCE, a)]["response_p99_ns"],
        )
        for b in BLOCKS
        for a in ARMS
    )
    fair = sound and quiet and rate_kept and no_hidden_wait
    base = fair

    def under(arm: str, key: str) -> bool:
        return all(le(x[key], MET_MAX_NS) for x in of(PRIMARY, arm))

    fewer_cores = all(
        cell[(b, PRIMARY, a)]["loadgen_cores"] is not None
        and cell[(b, REFERENCE, a)]["loadgen_cores"] is not None
        and cell[(b, PRIMARY, a)]["loadgen_cores"] < cell[(b, REFERENCE, a)]["loadgen_cores"]
        for b in BLOCKS
        for a in ARMS
    )
    claims = {
        "1_sound": sound,
        "2_quiet": quiet,
        "3_fair": fair,
        "4_cb1sleep_engine_response_p99_under_1ms_every_run": base
        and under("engine", "response_p99_ns"),
        "4b_cb1sleep_engine_rtt_p99_under_1ms_every_run": base and under("engine", "rtt_p99_ns"),
        "5_cb1sleep_echo_response_p99_under_1ms_every_run": base
        and under("echo", "response_p99_ns"),
        "6_cb1sleep_fewer_loadgen_cores_every_block_and_arm": base and fewer_cores,
    }

    def word(k: str) -> str:
        if k.startswith(("3_", *NEEDS_3)) and not sound:
            return "not scored (needs 1)"
        if k.startswith(("3_", *NEEDS_3)) and not quiet:
            return "not scored (needs 2)"
        if k.startswith(NEEDS_3) and not fair:
            return "void (claim 3)"
        return "met" if claims[k] else "not met"

    def med(xs: list) -> float | None:
        return None if None in xs else statistics.median(xs)

    def ratio(b: int, a: str, key: str) -> float | None:
        x, y = cell[(b, PRIMARY, a)][key], cell[(b, REFERENCE, a)][key]
        return None if x is None or not y else round(x / y, 4)

    def readings(key: str) -> list[str | None]:
        return [None if x[key] is None else q.reading(x[key]) for x in of(PRIMARY, "engine")]

    def runs_read(arm: str, key: str) -> list[list]:
        return [
            [x["block"], x[key], None if x[key] is None or not sound else q.reading(x[key])]
            for x in of(PRIMARY, arm)
        ]

    # the addendum's reading: claims 4 to 6 on the figures alone, never the verdict
    # an unsound run (claim 1 false) gives its figures as recorded and no reading
    def drawn(x: bool) -> bool | None:
        return x if sound else None

    unvoided = {
        "label": "the addendum's reading without claims 1 to 3; not the verdict",
        "held": {"1_sound": sound, "2_quiet": quiet, "3_fair": fair},
        "plain_reading": ("drawn" if sound else "none: from an unsound run, figures as recorded"),
        "4_engine_response_p99_under_1ms_every_run": drawn(under("engine", "response_p99_ns")),
        "4b_engine_rtt_p99_under_1ms_every_run": drawn(under("engine", "rtt_p99_ns")),
        "5_echo_response_p99_under_1ms_every_run": drawn(under("echo", "response_p99_ns")),
        "6_fewer_loadgen_cores_every_block_and_arm": drawn(fewer_cores),
        "readings": {
            "4_engine_response_p99": runs_read("engine", "response_p99_ns"),
            "4b_engine_rtt_p99": runs_read("engine", "rtt_p99_ns"),
            "5_echo_response_p99": runs_read("echo", "response_p99_ns"),
        },
    }

    def tail(r: dict) -> dict:
        lg = r.get("loadgen") or {}
        out = {"client": r["client"], "block": r["block"], "arm": r["arm"]}
        for m in ("rtt", "response_time"):
            h = lg.get(m) or {}
            for k in ("p99_ns", "p999_ns", "max_ns"):
                out[f"{m}_{k}"] = h.get(k)
        return out

    tails = [tail(r) for r in d["rows"]]

    return {
        "prediction": PREDICTION,
        "claims": claims,
        "status": {k: word(k) for k in claims},
        "fair_parts": {
            "rate_kept": rate_kept,
            "response_at_most_reference": no_hidden_wait,
        },
        "settings_mismatch": mismatch,
        "failed_runs": [
            [x["block"], x["client"], x["arm"], x["error"]] for x in runs if x["error"]
        ],
        "missing": missing,
        "input_sha256": sha,
        "unsound_runs": [[x["block"], x["client"], x["arm"]] for x in runs if not x["sound"]],
        "unquiet_runs": [[x["block"], x["client"], x["arm"]] for x in runs if not x["quiet"]],
        "primary_engine_response_readings": readings("response_p99_ns"),
        "primary_engine_rtt_readings": readings("rtt_p99_ns"),
        # recorded only
        "median_ns": {
            c: {
                a: {k: med([x[k] for x in of(c, a)]) for k in ("rtt_p99_ns", "response_p99_ns")}
                for a in ARMS
            }
            for c in CLIENTS
        },
        "cb1sleep_over_cb1conn": {
            a: {
                k: [ratio(b, a, k) for b in BLOCKS]
                for k in ("rtt_p99_ns", "response_p99_ns", "loadgen_cores")
            }
            for a in ARMS
        },
        "max_behind_schedule_ms": {
            c: {a: [x["max_behind_schedule_ms"] for x in of(c, a)] for a in ARMS} for c in CLIENTS
        },
        "unvoided_reading": unvoided,
        "tails": tails,
        "runs": runs,
    }


def main(argv: list[str]) -> int:
    if len(argv) == 3 and argv[0] == "build" or len(argv) == 2 and argv[0] == "check":
        path = Path(argv[1])
        d = json.loads(path.read_text())
        if argv[0] == "build":
            d["input_detail"] = q.input_detail(Path(argv[2]))
        s = score(d)
        if argv[0] == "build":
            d["scored"] = s
            path.write_text(json.dumps(d, indent=2) + "\n")
        elif d.get("scored") != s:
            print("scored differs from the recomputed block")
            return 1
        print(f"claims {s['status']}")
        print(f"median (ns) {s['median_ns']}")
        u = {k: v for k, v in s["unvoided_reading"].items() if k[0] in "456"}
        print(f"unvoided reading (the addendum's, not the verdict) {u}")
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
