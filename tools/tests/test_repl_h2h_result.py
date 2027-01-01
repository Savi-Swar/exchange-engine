"""The etcd head-to-head's outcome as committed: the scorer's record, the facts read after the
series and the prediction's result addendum agree with each other; the README row, its
section and the addendum are held here sentence by sentence, every figure rebuilt from the
record and rounded against this repo, so a caveat that is deleted, softened or reversed
fails, and so does a figure that leaves the record."""

from __future__ import annotations

import hashlib
import json
import math
import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))

import repl_h2h_rules as R  # noqa: E402
import repl_h2h_score as S  # noqa: E402

RECORD = REPO / "bench" / "results" / "repl-h2h-etcd-2027-01-01.json"
FACTS = REPO / "bench" / "results" / "repl-h2h-etcd-facts-2027-01-01.json"
MORE = REPO / "bench" / "results" / "repl-h2h-etcd-facts-2-2027-01-01.json"
THIRD = REPO / "bench" / "results" / "repl-h2h-etcd-facts-3-2027-01-01.json"
PREDICTION = REPO / "bench" / "predictions" / "2026-12-30-repl-h2h-etcd.md"
README = REPO / "README.md"
DESIGN = REPO / "DESIGN.md"
# The record as the scorer wrote it at the pin, byte for byte.
RECORD_SHA256 = "3a2959de8793cdeb157f02b9c14ab9cd39f8e4e736d45c58eb7fa96c010e2b1d"
# The first facts file, as pushed: what was read later is in the second one.
FACTS_SHA256 = "93609eac8d7b87f7f8f21c7c6dbdee88a58a2e4e786972f5214b25442a9ffa1d"
MORE_SHA256 = "0530b7408d0a6605e06dc860e72e40cad40853a7b8037b4c7b0d411a81bbeddf"
PIN = "b3aff701674172ed0fa31238269df5ee630e1aa9"
# The prediction as merged at the pin, both earlier addenda included.
PIN_TEXT_BYTES = 56_259
PIN_TEXT_SHA256 = "4c3678957d4d9e20cf592f3fbe0009e4a95876579bd4683fe304a1565fbb388e"
# The file as pushed with its first result addendum: frozen whole. Corrections are in the second
# addendum, after these bytes.
PUSHED_BYTES = 67_962
PUSHED_SHA256 = "2dd7112a7e7f7278a1632af720b4fab9015a9cf18e75182b9eb9ecfc318d13a8"
# The same with the second addendum: frozen too.
SECOND_BYTES = 70_401
SECOND_SHA256 = "bf911e8bdf6f1fb31fa94ae56399c8978259e09c8640744e4c3d74c99c15b14b"
# And with the third.
THIRD_BYTES = 72_512
THIRD_SHA256 = "8c7bedc43af7cbdeb8fe88f854980b321c0c4c2a5c2962c4d9109e8fd4c54318"
RUNS = ["53026877667", "53038444704", "53043122357", "53048067771", "53052776146", "53057366482"]
SENT = ["19:39", "21:07", "21:44", "22:24", "23:04", "23:45"]  # UTC, 2026-12-31

DOC = json.loads(RECORD.read_text())
FACT = json.loads(FACTS.read_text())
EXTRA = json.loads(MORE.read_text())
CHECK = json.loads(THIRD.read_text())["leader_check"]
SERIES, WORDING = DOC["series"], DOC["sentences"]
CLAIMS = SERIES["claims"]
JOBS = [e["scored"] for e in SERIES["jobs"]]
SUS = FACT["sustain"]
OURS, ETCD, BINARY = R.OURS_GRPC, R.ETCD, R.OURS_BINARY
SHORT = {
    "AMD EPYC 7763 64-Core Processor": "EPYC 7763",
    "AMD EPYC 9V45 96-Core Processor": "EPYC 9V45",
    "Intel(R) Xeon(R) 6975P-C": "Xeon 6975P-C",
}
MODELS = [SHORT[j["cpu_model"]] for j in JOBS]
AFTER = "read after the series, part of no claim"
PROTOCOL = "a different client protocol from etcd's gRPC"
NO_LEAD = "The ratios come from 15 s windows, and this run does not show a lead holding for 60 s."
ALONE = "each job measured alone"
NOT_CAUSE = "The cause is not established."


def down(x: float) -> str:  # our rates
    return f"{math.floor(x):,}"


def up(x: float) -> str:  # etcd's rates
    return f"{math.ceil(x):,}"


def pct_down(x: float) -> str:
    return f"{math.floor(x * 10) / 10:.1f}%"


def pct_up(x: float) -> str:
    return f"{math.ceil(x * 10) / 10:.1f}%"


def times(x: float | None) -> str:  # a ratio, rounded down
    return "no ratio" if x is None else f"{math.floor(x * 100) / 100:.2f}x"


def span(claim: str) -> str:
    return f"{times(CLAIMS[claim]['min'])} to {times(CLAIMS[claim]['max'])}"


def of(claim: str) -> str:
    return f"{CLAIMS[claim]['under_threshold']} of {FACT['credited'][claim]['run_orders']}"


def frozen(claim: str) -> str:
    return f'"{WORDING[claim]}"'


def rng(system: str, field: str) -> str:
    f = down if system == OURS else up
    return f"{f(SUS[field][system]['min'])} to {f(SUS[field][system]['max'])}"


def changed(system: str) -> str:
    a = FACT["leader"][system]
    return f"{a['leader_changed']} of {a['attempts']}"


def on_model(system: str, model: str) -> int:
    """How many of a system's leader changes came on one CPU model."""
    by = FACT["leader"][system]["by_model"]
    return sum(m["leader_changed"] for name, m in by.items() if SHORT[name] == model)


def jobs_on(model: str) -> int:
    return MODELS.count(model)


# ---------------------------------------------------------------- the words, built once


def worse_better() -> str:
    n = SUS["jobs"]
    return (
        f"our worse attempt was below etcd's worse one in {SUS['ours_worse_under_etcd_worse']} "
        f"of {n} jobs, and our better one below etcd's better one in "
        f"{SUS['ours_better_under_etcd_better']} of {n}"
    )


def mount() -> str:
    (opts,) = {",".join(j["mount_options"]) for j in FACT["jobs"]}
    return opts


def power_loss() -> str:
    return (
        f"The disk was mounted `{mount()}` in every job, which the prediction did not say: the "
        "sync calls are made and waited for, but this run does not show that an acknowledged "
        "write would survive a power loss, and that is the same for both sides."
    )


def timers() -> str:
    tick, lo, hi = 50, 10, 17
    return (
        f"Ours ran with `--raft-tick-ms {tick}`, so a heartbeat every {3 * tick} ms and an "
        f"election after {lo * tick} to {hi * tick} ms without one (longer when a replica's own "
        "loop runs late); etcd ran its defaults, a "
        "100 ms heartbeat and a 1,000 ms election timeout."
    )


def models_line() -> str:
    return (
        f"{jobs_on('EPYC 7763')} of the {len(JOBS)} jobs ran on one CPU model (EPYC 7763), and "
        f"through gRPC only the Xeon 6975P-C reached {S.THRESHOLD}x."
    )


# The five functions below are the README's and the second addendum's: the first addendum was
# pushed without them, and its text (built from the functions above) stays as it was.


def down_to(x: float, places: int) -> str:
    """Rounded down: etcd's failed share understated, never overstated."""
    k = 10**places
    return f"{math.floor(x * k) / k:,.{places}f}"


def failed_share() -> str:
    e = EXTRA["sustain"][ETCD]
    lo, hi = (down_to(e["failed_pct_of_offered"][k], 2) for k in ("min", "max"))
    return (
        f"Any failed request fails an attempt: etcd's failed requests were {lo}% to {hi}% of what "
        f"it was offered, and under 1% in {e['attempts_failed_under_1_pct']} of its "
        f"{e['attempts']} attempts."
    )


def late_rule() -> str:
    e, limit = EXTRA["sustain"][ETCD], EXTRA["late_over_ms"]
    lag = e["send_lag_rule_reading_ms"]
    return (
        f"The client counts as late when the p99 of its send lag is over {limit:.0f} ms, a tenth "
        "of the bound, read at the upper edge of its histogram bucket; in etcd's "
        f"{e['attempts']} attempts that reading was {down_to(lag['min'], 1)} ms to "
        f"{down_to(lag['max'], 0)} ms."
    )


def platform() -> str:
    *rest, last = EXTRA["jobs"]
    (kernel,), (device,), (mem,) = (
        {j[k] for j in rest} for k in ("kernel", "work_device", "mem_total_kb")
    )
    return (
        f"Job {last['dispatch']}, the one on the Xeon, was also on a different cloud platform: "
        f"kernel `{last['kernel']}` against `{kernel}` in jobs {rest[0]['dispatch']} to "
        f"{rest[-1]['dispatch']}, a work disk device named `{last['work_device']}` against "
        f"`{device}`, and {last['mem_total_kb']:,} kB of memory against {mem:,} kB. So the CPU "
        "model was not the only difference, and no cause is stated."
    )


def flush(source: str = "") -> str:
    return (
        "With `nobarrier`, ext4 does not ask the device to flush its write cache on a sync"
        f"{source}, so every ratio here is for such syncs, on both sides."
    )


def binary_attempts() -> str:
    top = FACT["leader"][BINARY]["at_ladder_top"]
    return (
        f"{top['attempts']} of those {FACT['leader'][BINARY]['attempts']} attempts were offered "
        f"{FACT['ladder_top_per_s']:,}/s."
    )


ETCD_SOURCE = "https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/raft.go"
RAFT_SOURCE = "https://github.com/etcd-io/raft/blob/v3.7.0/raft.go"


def split_on(kind: str, model: str) -> int:
    by = CHECK[OURS][kind]["by_model"]
    return sum(n for name, n in by.items() if SHORT[name] == model)


def failed_check(system: str) -> str:
    return f"{CHECK[system]['failed_leader_check']} of {CHECK[system]['attempts']}"


def election_split() -> list[str]:
    """What the attempts that failed the leader check were, for the README and addendum 3."""
    c = CHECK[OURS]
    return [
        f"{c['election']['attempts']} of the {c['failed_leader_check']} had an election "
        f"({split_on('election', 'EPYC 7763')} on the EPYC 7763, "
        f"{split_on('election', 'EPYC 9V45')} on the EPYC 9V45).",
        f"In the other {c['follower_refound_leader']['attempts']}, all on the EPYC 7763, one "
        "follower lost the leader and found the same one again, with no election.",
    ]


# The README's only: both addenda were frozen without it.
PLATFORM_SOURCE = (
    "The platform is read from the kernels' names (`-aws`, `-azure`) and the disk device's name; "
    "the record has no provider field."
)
KERNEL_DOC = "https://www.kernel.org/doc/html/v7.0/admin-guide/ext4.html"
KERNEL_SOURCE = "https://github.com/torvalds/linux/blob/v7.0/fs/ext4/fsync.c"


def expected_label() -> str:
    return (
        "**Replicated order entry against etcd**: this repo's three-replica shard, taking New "
        "limit orders, and a three-member etcd v3.7.5 cluster, fsync on both; the highest "
        "acknowledged writes per second with p99 under a bound; all six servers and the client "
        "on one 4-vCPU GitHub-hosted VM, one shared virtual disk mounted "
        f"`{mount()}`, loopback; one pre-registered series of {len(JOBS)} jobs on "
        f"{len(set(MODELS))} CPU models ({jobs_on('EPYC 7763')} on an AMD EPYC 7763, "
        f"{jobs_on('EPYC 9V45')} on an AMD EPYC 9V45, {jobs_on('Xeon 6975P-C')} on an Intel "
        "Xeon 6975P-C), every ratio formed inside one job, dated 2026-12-31"
    )


def expected_result() -> list[str]:
    under = FACT["credited"]["S20"]["ratio_under_1"]
    none = CLAIMS["S20"]["etcd_only_client_limited"]
    n = SUS["jobs"]
    return [
        "**The primary claim missed**, through the same gRPC client as etcd and with p99 under "
        f"300 ms, in the frozen wording: {frozen('C1')}",
        f"**The 100 ms and 20 ms claims missed too**, each under {S.THRESHOLD}x in "
        f"{of('S100')} run orders: {span('S100')} etcd's with p99 under 100 ms, and "
        f"{span('S20')} with p99 under 20 ms, where the other {none} run orders have no ratio.",
        f"The {times(CLAIMS['S20']['min'])} is a loss: with p99 under 20 ms etcd came out ahead "
        f"in {under} run orders.",
        f"**Neither side held its own highest passing rate for 60 s** ({AFTER}): both failed in "
        f"{SUS['jobs_failed_300_ms'][OURS]} of {n} jobs.",
        failed_share(),
        f"The client was late in all {SUS['client_limited_300_ms'][ETCD]} of those and in "
        f"{SUS['client_limited_300_ms'][OURS]} of ours (the p99 of its send lag over "
        f"{EXTRA['late_over_ms']:.0f} ms, a tenth of the bound).",
        f"Offered different rates, ours acknowledged {rng(OURS, 'acked_per_s')}/s over the 60 s "
        f"and etcd {rng(ETCD, 'acked_per_s')}/s; {worse_better()}.",
        NO_LEAD,
        f"**The rule's leader check failed in {failed_check(OURS)} of our gRPC attempts and in "
        f"{failed_check(ETCD)} of etcd's** ({AFTER}).",
        *election_split(),
        "Every member was alive and no correctness check failed; the cause is not established.",
        f"**The binary order entry claim held**, through {PROTOCOL}: at least "
        f"{times(CLAIMS['C2']['min'])} etcd's with p99 under 300 ms in every run order "
        f"({span('C2')}); ours passed {FACT['ladder_top_per_s']:,}/s in every run order, the top "
        "of the ladder, so its side of that ratio is a floor.",
        f"Limits: {models_line()}",
        platform(),
        power_loss(),
        flush(),
        timers(),
        "See [the head-to-head](#replicated-order-entry-against-etcd-fsync-on-both-2026-12-31)",
    ]


HEADING = "### Replicated order entry against etcd, fsync on both (2026-12-31)"
ROW = "| **Replicated order entry against etcd**"


def ratio_table() -> list[str]:
    cols = [
        f"Job ({ALONE})",
        "CPU model",
        "Primary: same gRPC client, p99 under 300 ms",
        "Same gRPC client, p99 under 100 ms",
        "Same gRPC client, p99 under 20 ms",
        f"Binary order entry, {PROTOCOL}, p99 under 300 ms",
    ]
    out = [f"| {' | '.join(cols)} |", "|---" * len(cols) + "|"]
    for i, j in enumerate(JOBS):
        cells = [" / ".join(times(p["ratios"][c]["ratio"]) for p in j["pairs"]) for c in S.CLAIMS]
        out.append(f"| {i + 1} | {MODELS[i]} | {' | '.join(cells)} |")
    return out


def sustain_table() -> list[str]:
    cols = [
        f"Job, 60 s rungs ({ALONE})",
        "CPU model",
        "Ours: offered/s",
        "Ours: acknowledged/s, two attempts",
        "etcd: offered/s",
        "etcd: acknowledged/s, two attempts",
    ]
    out = [f"| {' | '.join(cols)} |", "|---" * len(cols) + "|"]
    for i, j in enumerate(FACT["jobs"]):
        a, b = j["sustain"][OURS], j["sustain"][ETCD]
        cells = [
            f"{a['offered_per_s']:,}",
            " and ".join(map(down, a["acked_per_s"])),
            f"{b['offered_per_s']:,}",
            " and ".join(map(up, b["acked_per_s"])),
        ]
        out.append(f"| {i + 1} | {MODELS[i]} | {' | '.join(cells)} |")
    return out


def sustain_sentences() -> list[str]:
    n, why = SUS["jobs"], SUS["why_failed_300_ms"]
    lim, att = SUS["client_limited_300_ms"], SUS["attempts"]
    pct = SUS["acked_pct_of_offered"]
    assert set(why[ETCD]) == {"errors"} and sum(why[OURS].values()) == att[OURS]
    return [
        "After its ladders each gRPC side ran again for 60 s at its own highest passing rate of "
        "the job, two attempts at most; the prediction gave each side 0.6 to hold it in every "
        f"job, and both failed in {SUS['jobs_failed_300_ms'][OURS]} of {n}.",
        f"The two sides were offered different rates: ours {rng(OURS, 'offered_per_s')}/s, etcd "
        f"{rng(ETCD, 'offered_per_s')}/s.",
        f"Ours acknowledged {rng(OURS, 'acked_per_s')}/s and etcd {rng(ETCD, 'acked_per_s')}/s; "
        f"{worse_better()}.",
        f"Of what it was offered, ours acknowledged {pct_down(pct[OURS]['min'])} to "
        f"{pct_down(pct[OURS]['max'])}, and etcd {pct_up(pct[ETCD]['min'])} to "
        f"{pct_up(pct[ETCD]['max'])}.",
        f"Ours failed {why[OURS]['acknowledged under 99% of offered']} of its {att[OURS]} "
        f"attempts by acknowledging under 99% of what was offered and {why[OURS]['errors']} by "
        f"failed requests; etcd failed all {why[ETCD]['errors']} of its by failed requests, and "
        f"the client was late by the client-limited rule at 300 ms in all {lim[ETCD]} of those "
        f"and in {lim[OURS]} of ours.",
        NO_LEAD,
    ]


def leader_sentences() -> list[str]:
    top = FACT["leader"][BINARY]["at_ladder_top"]
    by = FACT["leader"][OURS]["by_rate"]
    return [
        f"The leader changed in {changed(OURS)} of our gRPC attempts (ladder and 60 s rungs), "
        f"against {changed(ETCD)} of etcd's and {changed(BINARY)} of ours over binary order "
        f"entry, {top['attempts']} of those offered {FACT['ladder_top_per_s']:,}/s.",
        f"Of our {FACT['leader'][OURS]['leader_changed']}, {on_model(OURS, 'EPYC 7763')} were on "
        f"the EPYC 7763 ({jobs_on('EPYC 7763')} of the {len(JOBS)} jobs), "
        f"{on_model(OURS, 'EPYC 9V45')} on the EPYC 9V45 and "
        f"{on_model(OURS, 'Xeon 6975P-C') or 'none'} on the Xeon 6975P-C.",
        f"All of them came at {by['lowest_changed_per_s']:,}/s offered or above "
        f"({by['attempts_from_there_up']} attempts) and none at "
        f"{by['highest_rate_below_per_s']:,}/s or below ({by['attempts_below']} attempts), which "
        "is a pattern, not a cause.",
        f"{'No' if not FACT['members_died'] else 'A'} member died and "
        f"{'no' if not FACT['checks_failed'] else 'a'} correctness check failed in any attempt.",
        "An attempt in which the leader changes fails, on both sides.",
        NOT_CAUSE,
    ]


def c2_sentences() -> list[str]:
    return [
        f"In the frozen wording: {frozen('C2')}",
        f"Ours passed {FACT['ladder_top_per_s']:,}/s in every run order, the top of the ladder, "
        "so its side of that ratio is a floor; it has no 60 s rung.",
    ]


NOT_SHOWN = [
    "**Not a network.** All six servers and the client share one runner and talk over loopback.",
    "**Not three disks.** The three members of either system sync to one shared virtual disk.",
    "**Not the same state machine.** etcd keeps a versioned key-value store; this repo matches "
    "orders and writes an event log. Each does work per write that the other does not.",
    "**Not the same language or runtime.** C++ against Go.",
    "**Not etcd tuned.** It runs on its defaults apart from `--quota-backend-bytes`.",
    "**Not this repo's whole order flow.** The writes are New limit orders only: no cancels, no "
    "replaces.",
    "**Not open-source consensus systems in general.** Every claim is against etcd v3.7.5 as run "
    "here.",
]


def credited_line() -> str:
    c = FACT["credited"]["C1"]
    return (
        "With p99 under 300 ms ours is credited the rate it acknowledged at its highest passing "
        f"rung, {down(c['ours_per_s']['min'])} to {down(c['ours_per_s']['max'])}/s, and etcd the "
        "larger of its lowest failing rate that counts under the client-limited rule and its own "
        "benchmark tool's figure, "
        f"{up(c['etcd_per_s']['min'])} to {up(c['etcd_per_s']['max'])}/s."
    )


def readme_sustain() -> list[str]:
    *body, last = sustain_sentences()
    assert last == NO_LEAD
    return [*body, failed_share(), late_rule(), NO_LEAD]


def readme_leader() -> list[str]:
    top = FACT["leader"][BINARY]["at_ladder_top"]
    by = FACT["leader"][OURS]["by_rate"]
    return [
        "The rule asks for the same leader, the same term on every member and no member that saw "
        "a leader change.",
        f"That failed in {failed_check(OURS)} of our gRPC attempts (ladder and 60 s rungs), "
        f"against {failed_check(ETCD)} of etcd's and {failed_check(BINARY)} of ours over binary "
        "order entry.",
        *election_split(),
        f"Of the 6 jobs, {jobs_on('EPYC 7763')} were on the EPYC 7763; the Xeon 6975P-C had none.",
        "etcd's own counter of leader changes, which the check reads, also counts a member that "
        f"loses its leader and finds it again ([source]({ETCD_SOURCE})).",
        f"All {CHECK[OURS]['failed_leader_check']} came at {by['lowest_changed_per_s']:,}/s "
        f"offered or above ({by['attempts_from_there_up']} attempts) and none at "
        f"{by['highest_rate_below_per_s']:,}/s or below ({by['attempts_below']} attempts), which "
        "is a pattern, not a cause.",
        f"{top['attempts']} of the {failed_check(BINARY).split()[-1]} binary attempts were "
        f"offered {FACT['ladder_top_per_s']:,}/s.",
        "No member died and no correctness check failed in any attempt.",
        "An attempt that fails the leader check fails, on both sides.",
        NOT_CAUSE,
    ]


def expected_section() -> list[str]:
    """The section's paragraphs, in order."""
    rel = [p.relative_to(REPO) for p in (PREDICTION, RECORD, FACTS, MORE)]
    source = f" (upstream kernel [documentation]({KERNEL_DOC}) and [source]({KERNEL_SOURCE}))"
    return [
        "**The primary claim missed.** In the frozen wording: "
        f"{frozen('C1')} ([prediction]({rel[0]}), [record]({rel[1]}), "
        f"[facts read after the series]({rel[2]}) and [more of them]({rel[3]}))",
        f"**The 100 ms and 20 ms claims missed too.** In the frozen wording: {frozen('S100')} "
        f"And: {frozen('S20')} The {times(CLAIMS['S20']['min'])} is a loss: with p99 under 20 ms "
        f"etcd came out ahead in {FACT['credited']['S20']['ratio_under_1']} run orders.",
        f"**Neither side held its own highest passing rate for 60 s** ({AFTER}; "
        f"{ALONE}). {' '.join(readme_sustain())}",
        "\n".join(sustain_table()),
        "**Our gRPC arm failed the rule's leader check under load and etcd did not** "
        f"({AFTER}; {ALONE}). {' '.join(readme_leader())}",
        f"**The binary order entry claim held, through {PROTOCOL}.** {' '.join(c2_sentences())}",
        "Every ratio, ours over etcd, run order 1 / run order 2, rounded down:",
        "\n".join(ratio_table()),
        "\n".join(
            [
                f"- **Scope:** {len(JOBS)} jobs on {len(set(MODELS))} CPU models. {models_line()} "
                f"{platform()} {PLATFORM_SOURCE} {credited_line()}",
                f'- **What "fsync on" means here:** {power_loss()} {flush(source)}',
                f"- **Timers:** {timers()}",
                "- **What it does not show:**",
                *(f"  - {x}" for x in NOT_SHOWN),
                f"- **The series:** {len(JOBS)} dispatches of the cap of 8 at the tag "
                f"`repl-h2h-pin` ({len(JOBS)} jobs on {len(set(MODELS))} CPU models), every one "
                "scored and none void; it stopped by its rule at the "
                "third CPU model. Eight readings of the rules were set before the pin, because "
                "the frozen text does not spell them out; the prediction's result addendum "
                "lists them. Their record from before the pin is the lane's ledger, which is not "
                "committed. A second and a third result addendum correct and complete the first. "
                "Savi has not signed off on the pin.",
            ]
        ),
    ]


LIMIT = (
    "- Replicated order entry against etcd: one series of 6 jobs on 3 CPU models, 4 of them on one "
    "model; everything on one 4-vCPU GitHub-hosted VM, one shared virtual disk mounted "
    "`nobarrier,data=writeback` and loopback, so durability against power loss is not shown. "
    "The one job to reach 1.5x through gRPC was on a different cloud platform from the other five "
    "as well as a different CPU model. "
    "Neither side held its rate for 60 s. The rule's leader check failed in 22 of our 185 gRPC "
    "attempts and in none of etcd's 198: 18 had an election, and in 4 one follower lost the leader "
    "and found the same one again; no cause is established. The binary order entry "
    "figure is through a different client protocol from etcd's gRPC."
)


# ---------------------------------------------------------------- the addendum

READINGS = [
    "a repeated CPU model is scored and counted like any other job, and adds no model",
    "nothing but 3 CPU models or 8 dispatches ends the series, not a claim already lost",
    "a dispatch that leaves no result file is a void and uses its number",
    "a dispatch the runner service never accepted is not a dispatch",
    "a failed download is fetched again and is not a void",
    "a void that comes from our side is stated in the lead with its dispatch number",
    "between dispatches only void reasons, the CPU model and whether the series has ended are "
    "read, with no rate, latency or ratio",
    "the scorer's `build` runs once, after the end, on every folder in dispatch order, and then "
    "its `check`",
]
ODDS = {  # the prediction's claims table: P(holds), 80% band and median of the ratio
    "C1": ("0.42", "1.2 to 4.0", "2.2"),
    "S100": ("0.32", "0.9 to 4.0", "2.0"),
    "S20": ("0.10", "0 to 2.5", "0.8"),
    "C2": ("0.65", "1.5 to 8.0", "3.5"),
}


def odds(claim: str) -> str:
    p, band, median = ODDS[claim]
    return f"P stated {p}, band {band}, median {median}"


def dispatch_table() -> list[str]:
    out = ["  | # | Offload run | Sent (UTC) | CPU model | Status |", "  |---|---|---|---|---|"]
    for i, (run, at, j) in enumerate(zip(RUNS, SENT, JOBS, strict=True)):
        out.append(f"  | {i + 1} | `{run}` | 2026-12-31 {at} | {j['cpu_model']} | scored |")
    return out


def sync_line() -> str:
    c, t = (
        {s: FACT["serial_syncs"][s][f] for s in (OURS, ETCD)}
        for f in ("counter_syncs", "strace_syncs")
    )
    return (
        f"Before anything was timed, each side answered {R.SERIAL_WRITES:,} serial writes in every "
        "job. Summed over its three members, ours counted "
        f"{c[OURS]['min']:,} to {c[OURS]['max']:,} syncs and etcd {c[ETCD]['min']:,} to "
        f"{c[ETCD]['max']:,} by their own counters ({t[OURS]['min']:,} to {t[OURS]['max']:,} and "
        f"{t[ETCD]['min']:,} to {t[ETCD]['max']:,} calls seen by strace); the rule asks for at "
        f"least {R.SERIAL_SYNCS_MIN:,}. A single member counted 1,998 or 1,999 in some jobs, on "
        "both sides; no cause is established for that either."
    )


def expected_addendum() -> str:
    """Everything after the addendum's heading line."""
    sus = [f"  - {x}" for x in sustain_sentences()]
    readings = "; ".join(f"({i}) {x}" for i, x in enumerate(READINGS, 1))
    parts = [
        "Appended by script after `date -u`; every figure is read from the scorer's record "
        f'`{RECORD.relative_to(REPO)}` (`build` run once at the pin, `check` reports "same") and '
        f"from `{FACTS.relative_to(REPO)}`, which `scripts/repl_h2h_facts.py` derives from that "
        'record, not typed. The text above is unchanged (a byte prefix), so its "Results (none '
        'yet)" stays as pushed; this is the result. Our rates and every ratio round down, '
        "etcd's rates up.",
        "\n".join(
            [
                f"- **Missed: C1, the primary** ({odds('C1')}). {WORDING['C1']}",
                f"- **Missed: S100** ({odds('S100')}). {WORDING['S100']}",
                f"- **Missed: S20** ({odds('S20')}). {WORDING['S20']} The "
                f"{times(CLAIMS['S20']['min'])} is a loss: with p99 under 20 ms etcd came out "
                f"ahead in {FACT['credited']['S20']['ratio_under_1']} run orders.",
                f"- **Neither side held its own highest passing rate for 60 s** ({AFTER}):",
                *sus,
            ]
        ),
        "\n".join(f"  {x}" for x in sustain_table()),
        "\n".join(
            [
                f"- **Our leader changed under load and etcd's did not** ({AFTER}). "
                f"{' '.join(leader_sentences())}",
                f"- **Held: C2,** through {PROTOCOL} ({odds('C2')}). {WORDING['C2']} "
                f"{c2_sentences()[1]}",
                "- **Every ratio,** ours over etcd, run order 1 / run order 2, each formed "
                "inside one job:",
            ]
        ),
        "\n".join(f"  {x}" for x in ratio_table()),
        "\n".join(
            [
                f"- **What was credited.** {credited_line()}",
                "- **The mount, which the text above does not say.** The members' files were on "
                f"ext4. {power_loss()}",
                f"- **The durability check.** {sync_line()}",
                f"- **Timers.** {timers()}",
                f"- **Scope.** {models_line()} One class of runner, with all six servers and the "
                "client on it. Every put wrote a new key. etcd ran its documented defaults apart "
                'from the quota flag. The list under "What this is, and what it is not" applies '
                "to every line here.",
                "- **Set without data.** The 300, 100 and 20 ms bounds were chosen before any "
                "data, and the probabilities were set before #252 and not revised after it. The "
                "list of files the two programs are built from was read on macOS.",
                f"- **The dispatches,** at the pin tag `repl-h2h-pin` (commit `{PIN}`): "
                f"{len(JOBS)} of the cap of 8, none void, from our side or any other. The series "
                "ended at the third CPU model, and that was recorded before any figure was read.",
            ]
        ),
        "\n".join(dispatch_table()),
        "\n".join(
            [
                "- **Savi has not signed off on the pin.** It was made on the coordinator's word, "
                "after an independent verifier's clearance.",
                "- **Eight readings of the rules,** set before the pin because the frozen text "
                f"does not spell them out: {readings}.",
                "- **One more unit run after Addendum 2:** 53012821002, rc 0, all 9 records as "
                "expected. It times nothing.",
            ]
        ),
    ]
    return "\n\n".join(parts) + "\n"


def expected_second_addendum() -> str:
    """Everything after the second addendum's heading line."""
    top = FACT["leader"][BINARY]
    quoted = (
        f"0 of {top['attempts']} of ours over binary order entry, 22 of those offered 128,000/s"
    )
    source = f" (upstream kernel 7.0: its documentation, {KERNEL_DOC}, and {KERNEL_SOURCE})"
    parts = [
        "Appended by script after `date -u`, after an independent verifier had read the addendum "
        "above. No claim, ratio or rate changes: C1, S100 and S20 missed, neither side held its "
        f"rate for 60 s, and C2, through {PROTOCOL}, held. The new figures are read from the same "
        f"record by `scripts/repl_h2h_facts.py build-more` into `{MORE.relative_to(REPO)}`, not "
        "typed. The record, the first facts file and the text above are unchanged. etcd's share "
        "of failed requests and the client's send lag round down.",
        "\n".join(
            [
                f"- **Omitted: how etcd failed its 60 s attempts** ({AFTER}). {failed_share()} "
                f"{late_rule()}",
                f'- **Can be misread: the leader changes over binary order entry.** "{quoted}" '
                f"means this: {binary_attempts()} The leader changed in {top['leader_changed']} "
                f"of the {top['attempts']}.",
                '- **Corrected: "One class of runner".** In every job the six servers and the '
                "client were on one runner, but the six runners were not one class. "
                f"{models_line()} {platform()}",
                f"- **Omitted: what a sync is on this mount.** {flush(source)} The runners ran "
                "distribution builds of 7.0.0, whose source was not read.",
                "- **Omitted: where the eight readings of the rules are recorded.** Their record "
                "from before the pin is the lane's ledger, which is not committed.",
            ]
        ),
    ]
    return "\n\n".join(parts) + "\n"


def expected_third_addendum() -> str:
    """Everything after the third addendum's heading line."""
    first = CHECK[ETCD]["first_term"]
    parts = [
        "Appended by script after `date -u`. No count, claim or verdict changes. The split is "
        "read from the same record by `scripts/repl_h2h_facts.py build-leader` into "
        f"`{THIRD.relative_to(REPO)}`, not typed; the record, both earlier facts files and the "
        "text above are unchanged.",
        "\n".join(
            [
                '- **Corrected: "Our leader changed under load and etcd\'s did not" and "The '
                f'leader changed in {changed(OURS)} of our gRPC attempts".** '
                f"The {failed_check(OURS)} are the attempts that failed the rule's leader check "
                f"({AFTER}): the same leader, "
                "the same term on every member, and no member that saw a leader change. "
                f"{' '.join(election_split())} The cause is not established for either.",
                "- **How they were told apart.** Every attempt is a fresh cluster, and every one "
                f"of ours that passed the check ended at term {CHECK[OURS]['first_term']}. With an "
                "election, all three replicas ended at a later term and each had counted a "
                "second leader. "
                "Without one, all three ended at that first term, which has one leader, and one "
                "follower had counted it twice.",
                "- **Both systems count the second kind.** In etcd v3.7.5 a member's "
                "`etcd_server_leader_changes_seen_total` goes up when it has a leader other than "
                "the one it last held, and it holds none once it has lost its leader "
                f"({ETCD_SOURCE}); its Raft library clears the leader when a follower's election "
                f"timeout fires, pre-vote included ({RAFT_SOURCE}). So a member that loses its "
                "leader and hears from it again adds one, as in this repo's "
                "`src/server/replica.h`. This was read in the source, not shown by a run.",
                f"- **etcd had neither.** In all {CHECK[ETCD]['attempts']} attempts every member "
                f"ended at term {first}, etcd's first leader's term here, and had seen one leader. "
                "The timers differ: ours starts an election after 500 to 850 ms without a "
                "heartbeat, etcd after at least 1,000 ms.",
            ]
        ),
    ]
    return "\n\n".join(parts) + "\n"


def third_addendum() -> tuple[str, str]:
    """The third result addendum's heading and its text."""
    text = PREDICTION.read_bytes()[SECOND_BYTES:THIRD_BYTES].decode()
    head, rest = text.lstrip("\n").split("\n\n", 1)
    return head, rest


def second_addendum() -> tuple[str, str]:
    """The second result addendum's heading and its text."""
    text = PREDICTION.read_bytes()[PUSHED_BYTES:SECOND_BYTES].decode()
    head, rest = text.lstrip("\n").split("\n\n", 1)
    return head, rest


def addendum() -> tuple[str, str]:
    """The result addendum's heading and its text, without any later addendum."""
    text = PREDICTION.read_bytes()[PIN_TEXT_BYTES:PUSHED_BYTES].decode()
    head, rest = text.lstrip("\n").split("\n\n", 1)
    return head, rest


def readme_row() -> tuple[str, str]:
    rows = [x for x in README.read_text().splitlines() if x.startswith(ROW)]
    assert len(rows) == 1
    label, result = rows[0].strip("|").split(" | ", 1)
    return label.strip(), result.strip()


def section() -> str:
    text = README.read_text()
    assert text.count(HEADING) == 1
    return text.split(HEADING, 1)[1].split("\n### ", 1)[0].strip()


# ---------------------------------------------------------------- the tests


def test_the_record_is_the_scorers_bytes():
    assert hashlib.sha256(RECORD.read_bytes()).hexdigest() == RECORD_SHA256


def test_the_record_is_the_six_dispatches_at_the_pin_and_none_is_void():
    assert DOC["commit"] == PIN and SERIES["ended"] is True
    assert [j["offload_run"] for j in FACT["jobs"]] == RUNS
    assert [e["void"] for e in SERIES["jobs"]] == [None] * 6 and SERIES["void_jobs"] == []
    # "stopped by its rule at the third CPU model": the last job brought it, not an earlier one
    assert len(set(MODELS)) == 3 and len(set(MODELS[:-1])) == 2
    assert {c: v["outcome"] for c, v in CLAIMS.items()} == {
        "C1": S.NOT_HELD,
        "S100": S.NOT_HELD,
        "S20": S.NOT_HELD,
        "C2": S.HELD,
    }


def test_the_sentences_are_what_the_frozen_scorer_writes_from_the_record():
    again = S.score_series(DOC["commit"], DOC["raw"])
    assert {c: S.sentence(again, c) for c in S.CLAIMS} == WORDING


def test_the_pinned_prediction_is_a_byte_prefix():
    raw = PREDICTION.read_bytes()
    assert hashlib.sha256(raw[:PIN_TEXT_BYTES]).hexdigest() == PIN_TEXT_SHA256
    assert raw[PIN_TEXT_BYTES:].startswith(b"\n## Result addendum ")


def test_the_result_addendum_is_frozen_as_pushed():
    raw = PREDICTION.read_bytes()
    assert hashlib.sha256(raw[:PUSHED_BYTES]).hexdigest() == PUSHED_SHA256
    assert raw[PUSHED_BYTES:].startswith(b"\n## Result addendum 2, ")


def test_the_first_facts_file_is_as_pushed():
    assert hashlib.sha256(FACTS.read_bytes()).hexdigest() == FACTS_SHA256


def test_the_second_facts_file_is_as_pushed():
    assert hashlib.sha256(MORE.read_bytes()).hexdigest() == MORE_SHA256


def test_the_second_addendum_is_frozen():
    raw = PREDICTION.read_bytes()
    assert hashlib.sha256(raw[:SECOND_BYTES]).hexdigest() == SECOND_SHA256
    assert raw[SECOND_BYTES:].startswith(b"\n## Result addendum 3, ")


def test_the_third_addendum_is_frozen():
    raw = PREDICTION.read_bytes()
    assert hashlib.sha256(raw[:THIRD_BYTES]).hexdigest() == THIRD_SHA256
    later = raw[THIRD_BYTES:]
    assert later == b"" or re.match(rb"\n## [^\n]*addendum[^\n]* \d{4}-\d\d-\d\d", later, re.I)


def test_the_addendum_is_these_sentences():
    head, text = addendum()
    assert re.fullmatch(
        r"## Result addendum 2027-01-01 \d\d:\d\d UTC: six scored dispatches; the primary claim "
        r"and both tighter bounds missed, neither side held its rate for 60 s, the claim through "
        rf"{PROTOCOL} held",
        head,
    )
    assert text == expected_addendum()


def test_the_second_addendum_is_these_sentences():
    head, text = second_addendum()
    assert re.fullmatch(
        r"## Result addendum 2, 2027-01-01 \d\d:\d\d UTC: corrections and omissions in the one "
        "above",
        head,
    )
    assert text == expected_second_addendum()
    # what it quotes from the first is there
    first = addendum()[1]
    assert "0 of 101 of ours over binary order entry, 22 of those offered 128,000/s." in first
    assert "One class of runner, with all six servers and the client on it." in first


def test_the_third_addendum_is_these_sentences():
    head, text = third_addendum()
    assert re.fullmatch(
        r"## Result addendum 3, 2027-01-\d\d \d\d:\d\d UTC: what the leader counts above count",
        head,
    )
    assert text == expected_third_addendum()
    first = addendum()[1]
    assert "**Our leader changed under load and etcd's did not**" in first
    assert "The leader changed in 22 of 185 of our gRPC attempts" in first


def test_the_leader_split_words_are_the_records():
    ours, etcd = CHECK[OURS], CHECK[ETCD]
    kinds = ("election", "follower_refound_leader")
    assert [ours[k]["attempts"] for k in kinds] == [18, 4]
    # the third file splits the first file's count, and CPU models, and nothing else
    for s in (OURS, ETCD, BINARY):
        assert failed_check(s) == changed(s)
        assert sum(CHECK[s][k]["attempts"] for k in kinds) == CHECK[s]["failed_leader_check"]
    for m in ("EPYC 7763", "EPYC 9V45", "Xeon 6975P-C"):
        assert sum(split_on(k, m) for k in kinds) == on_model(OURS, m)
    # "all on the EPYC 7763", "the Xeon 6975P-C had none", "etcd had neither"
    assert split_on("follower_refound_leader", "EPYC 7763") == 4 and on_model(OURS, MODELS[5]) == 0
    assert etcd["failed_leader_check"] == 0 and len(JOBS) == 6
    after = [
        x
        for j in DOC["raw"]
        for r in j["raw"]["records"]
        if r["kind"] in ("ladder", "sustain") and r["system"] == ETCD
        for x in r["after"]
    ]
    assert {(x["term"], x["leader_changes"]) for x in after} == {(etcd["first_term"], 1)}
    # what this repo's own counter does: one more when a leader is held that was not held before
    host = (REPO / "src" / "server" / "replica.h").read_text()
    assert "if (snapshot_leader_) ++leader_changes_;\n          last_leader" in host
    pre_vote = (REPO / "src" / "raft" / "raft.cpp").read_text().split("::start_pre_vote()", 1)[1]
    assert "leader_.reset();" in pre_vote.split("\n}\n", 1)[0]


def test_no_text_of_the_readme_or_design_calls_all_22_a_leader_change():
    for name in ("README.md", "DESIGN.md"):
        text = " ".join((REPO / name).read_text().replace("**", "").split())
        assert not re.search(r"leader changed (in 22|under load)", text), name


def test_what_the_later_words_say_is_what_the_record_says():
    """The words of the README and the second addendum that carry no figure."""
    *rest, last = EXTRA["jobs"]
    # "the one job to reach 1.5x through gRPC", "the one on the Xeon", "a different platform"
    assert [j["grpc_ratios_at_threshold"] > 0 for j in EXTRA["jobs"]] == [False] * 5 + [True]
    assert [SHORT[j["cpu_model"]] for j in EXTRA["jobs"]] == MODELS
    assert MODELS.index("Xeon 6975P-C") == 5 and MODELS.count("Xeon 6975P-C") == 1
    assert {j["kernel"].rsplit("-", 1)[1] for j in rest} == {"azure"}
    assert last["kernel"].endswith("-aws")
    assert {j["kernel"].split("-")[0] for j in EXTRA["jobs"]} == {"7.0.0"}
    # "the record has no provider field": all it holds about the machine
    for j in DOC["raw"]:
        host = j["raw"]["host"]
        assert set(host) == {"cpu_models", "cpus", "kernel", "mem_total_kb", "work_mount"}
        assert set(host["work_mount"]) == {"device_kind", "fs", "options"}
    # "any failed request fails an attempt", "a tenth of the bound", "late in all 12 of those"
    r = next(
        r for r in DOC["raw"][1]["raw"]["records"] if r["kind"] == "sustain" and r["system"] == ETCD
    )
    c = {**r["client"], "errors": 1, "acked": r["client"]["offered"] - 1}
    assert R.timing_fails({**r, "client": c}, ETCD, 300) == "errors"
    assert EXTRA["late_over_ms"] * 10 == 300
    assert EXTRA["sustain"][ETCD]["send_lag_rule_reading_ms"]["min"] > EXTRA["late_over_ms"]
    assert EXTRA["sustain"][OURS]["send_lag_rule_reading_ms"]["max"] < EXTRA["late_over_ms"]
    assert SUS["client_limited_300_ms"] == {OURS: 0, ETCD: EXTRA["sustain"][ETCD]["attempts"]}
    assert "nobarrier" in mount()


def test_the_readme_says_one_class_of_runner_nowhere():
    assert "class of runner" not in " ".join(README.read_text().split()).lower()


def test_the_addendums_odds_are_the_predictions():
    pinned = PREDICTION.read_bytes()[:PIN_TEXT_BYTES].decode()
    for claim, (p, band, median) in ODDS.items():
        (row,) = [x for x in pinned.splitlines() if re.match(rf"\| (\*\*)?{claim}\b", x)]
        assert row.endswith(f"| {p} | {band}, median {median} |"), claim
    assert "P(ours holds 60 s at 300 ms in every scored job) 0.6; the same\nfor etcd 0.6." in pinned


def test_the_prediction_said_nothing_of_the_mount():
    pinned = PREDICTION.read_bytes()[:PIN_TEXT_BYTES].decode().lower()
    assert not [w for w in ("barrier", "writeback", "mounted") if w in pinned]
    assert mount() == "nobarrier,data=writeback"


def test_the_row_is_these_sentences():
    label, result = readme_row()
    assert label == expected_label()
    assert result == " ".join(expected_result())


def test_the_section_is_these_sentences():
    assert section().split("\n\n") == expected_section()


def test_the_limits_list_has_the_item():
    text = README.read_text()
    limits = text.split("\n## Limits\n", 1)[1].split("\n## ", 1)[0]
    assert LIMIT in [" ".join(x.split()) for x in re.split(r"\n(?=- )", limits)]
    assert LIMIT.startswith("- Replicated order entry against etcd: one series of 6 ")
    assert len(JOBS) == 6 and jobs_on("EPYC 7763") == 4


def test_the_misses_come_first_everywhere():
    marks = {
        "row": (readme_row()[1], frozen("C1"), span("S100"), span("S20")),
        "section": (section(), *(WORDING[c] for c in ("C1", "S100", "S20"))),
        "addendum": (addendum()[1], *(WORDING[c] for c in ("C1", "S100", "S20"))),
    }
    for name, (text, *misses) in marks.items():
        at = [text.index(x) for x in misses]
        at.append(text.index("Neither side held its own highest passing rate for 60 s"))
        at.append(text.index(f"{FACT['leader'][OURS]['leader_changed']} of 185"))
        at.append(text.index(f"{times(CLAIMS['C2']['min'])} etcd's"))
        assert at == sorted(at), name


def test_every_sentence_with_a_binary_ratio_names_the_client_protocol():
    """The held ratio never stands without "a different client protocol from etcd's gRPC" in
    the same sentence (or, in a table, in its column's header)."""
    figures = {times(CLAIMS["C2"][k]) for k in ("min", "max")}
    for text in (
        README.read_text(),
        *(a()[1] for a in (addendum, second_addendum, third_addendum)),
    ):
        prose = "\n".join(x for x in text.splitlines() if not x.strip().startswith("|"))
        prose += "\n" + "\n".join(x for x in text.splitlines() if x.startswith(ROW))
        for s in re.split(r"(?<=[.:])\s+(?=[A-Z*(])", prose.replace("**", "")):
            if any(f in s for f in figures):
                assert PROTOCOL in s, s
    assert PROTOCOL in ratio_table()[0]


def test_what_the_words_say_is_what_the_records_say():
    """The words that carry no figure, against the record and the facts."""
    # "through gRPC only the Xeon reached 1.5x"
    for model, m in FACT["models"].items():
        reached = m["C1_at_threshold"] + m["S100_at_threshold"] + m["S20_at_threshold"]
        assert (reached > 0) == (SHORT[model] == "Xeon 6975P-C")
    # "each under 1.5x in 10 of 12"
    assert of("S100") == of("S20") == of("C1")
    # "both failed"; "ours passed the top of the ladder in every run order"
    assert SUS["jobs_failed_300_ms"] == {OURS: SUS["jobs"], ETCD: SUS["jobs"]}
    assert all(
        p["sides"][f"{BINARY}@300"]["floor"] == FACT["ladder_top_per_s"]
        for j in JOBS
        for p in j["pairs"]
    )
    # the windows, "with every member alive and no correctness check failed"
    assert (FACT["ladder_window_s"], FACT["sustain_window_s"]) == (15, 60)
    assert FACT["members_died"] == FACT["checks_failed"] == 0
    # "it has no 60 s rung"
    assert all(set(j["sustain"]) == {OURS, ETCD} for j in JOBS)
    # "The members' files were on ext4"
    assert {j["fs"] for j in FACT["jobs"]} == {"ext4"}


def test_the_timers_are_the_ones_both_sides_ran_with():
    for j in DOC["raw"]:
        ours = j["raw"]["flags"]["ours"]
        assert ours[ours.index("--raft-tick-ms") + 1] == "50"
        assert j["raw"]["flags"]["etcd"] == ["--quota-backend-bytes", str(R.ETCD_QUOTA_BYTES)]
    header = (REPO / "src" / "raft" / "raft.h").read_text()
    for x in (
        "election_timeout_min = 10;",
        "election_timeout_max = 17;",
        "heartbeat_interval = 3;",
        "adaptive_timeout = true;",
    ):
        assert x in header, x
    assert "heartbeat 100 ms\nand election timeout 1,000 ms" in PREDICTION.read_text()


def test_the_single_member_counts_are_the_records():
    low = {OURS: set(), ETCD: set()}
    for j in DOC["raw"]:
        for r in j["raw"]["records"]:
            if r["kind"] == "serial":
                low[r["system"]] |= {x for x in r["counter_syncs"] if x < R.SERIAL_WRITES}
    assert low[OURS] and low[ETCD] and low[OURS] | low[ETCD] == {1998, 1999}


def test_the_rows_link_reaches_the_section():
    slug = re.sub(r"[^\w\- ]", "", HEADING.removeprefix("### ").lower()).replace(" ", "-")
    assert f"(#{slug})" in readme_row()[1]


def test_no_cause_is_named():
    for text in (
        " ".join(readme_row()),
        section(),
        addendum()[1],
        second_addendum()[1],
        third_addendum()[1],
        LIMIT,
    ):
        low = text.lower()
        assert not [w for w in ("because the leader", "starv", "contention", "due to") if w in low]
