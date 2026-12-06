"""bench: several replay processes per book combine into one median, and the README text says so."""

from exchange_tools.bench import combine, markdown, summarize


def raw(mps: list[float], pcore: list[float] | None = None) -> dict:
    runs = []
    for i, x in enumerate(mps):
        r = {"msgs_per_sec": x, "events": 10, "trades": 3}
        if pcore is not None:
            r["pcore_frac"] = pcore[i]
        runs.append(r)
    return {
        "runs": runs,
        "timer_overhead_ns": 0,
        "latency_sampled": False,
        "qos": "user_interactive",
    }


def result(books: dict, invocations: int) -> dict:
    return {
        "timestamp_utc": "2026-12-05T00:00:00+00:00",
        "commit": "abc1234",
        "machine": {"cpu": "Apple M4", "cores": 10, "memory_gb": 16, "load_avg_1m": 1.0},
        "repeat": 3,
        "invocations": invocations,
        "input": {"name": "f.bin", "messages": 30, "symbols": 1, "kind": "synthetic"},
        "books": books,
        "determinism": {b: {"sha256": "0" * 64, "identical": True} for b in books},
    }


def test_one_invocation_is_the_summary_unchanged() -> None:
    s = summarize(raw([1.0, 2.0, 3.0]))
    assert combine([s]) is s
    assert s["qos"] == "user_interactive"
    assert "pcore_frac_min" not in s  # replay did not report it


def test_headline_is_the_median_of_invocation_medians_and_the_floor_their_spread() -> None:
    invs = [
        summarize(raw([10.0, 11.0, 12.0], [1.0, 1.0, 0.9])),  # median 11
        summarize(raw([20.0, 21.0, 22.0], [1.0, 1.0, 1.0])),  # median 21
        summarize(
            raw([14.0, 15.0, 99.0], [0.2, 1.0, 1.0])
        ),  # median 15; 99 is one run, not a median
    ]
    s = combine(invs)
    assert s["msgs_per_sec_median"] == 15.0
    assert (s["msgs_per_sec_min"], s["msgs_per_sec_max"]) == (11.0, 21.0)
    assert s["msgs_per_sec_spread_pct"] == (21.0 - 11.0) / 15.0 * 100
    assert s["invocation_medians"] == [11.0, 21.0, 15.0]
    assert s["pcore_frac_min"] == 0.2
    assert s["invocation_pcore_frac_min"] == [0.9, 1.0, 0.2]


def test_readme_text_names_the_processes_and_the_lowest_pcore_share() -> None:
    s = combine([summarize(raw([float(x)] * 3, [0.97, 1.0, 1.0])) for x in (5, 6, 7)])
    md = markdown(result({"fast": s}, 3))
    assert "median over 3 separate replay processes" in md
    assert "lowest was 97%" in md
    assert "| fast | 6 | ±16.7% (5 to 7) |" in md


def test_old_results_render_as_before() -> None:
    # A committed JSON from before --invocations and the P-core share has neither key.
    s = summarize(raw([1.0, 2.0, 3.0]))
    r = result({"fast": s}, 1)
    del r["invocations"]
    md = markdown(r)
    assert "Each number is the median of 3 back-to-back runs; the noise floor" in md
    assert "performance cores" not in md
