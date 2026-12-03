# exchange-engine

A sharded matching engine and ad-auction core, written in C++20, exposed over
gRPC, deployable on Kubernetes. Deterministic: the same input file produces a
byte-identical trade log every run, and CI checks it.

## Problem

Exchanges and ad exchanges are the same shape of system: an ordered stream of
requests, a state machine that must be fast and provably correct, and a service
boundary that must not undo the speed. This project builds that shape from the
order book up and measures each layer separately: the matching core in
process, then gRPC on top, then shards on Kubernetes.

## Planned result

Quarter 1 (Dec 2026 to Feb 2027) targets, on one Apple M4 shard:

| Metric | Target |
|---|---|
| In-process throughput | 1M orders/s |
| In-process latency | median < 1 µs, p99 < 10 µs |
| gRPC end to end, 3 shards | p99 < 1 ms at 50k orders/s per shard |
| Replay | byte-identical trade log |

Measured numbers replace this table as they land. Design, data model, and
benchmark methodology are in [DESIGN.md](DESIGN.md).

## Results

<!-- bench:start -->
Measured 2026-12-03 at commit `9cb917b` on Apple M4 (10 cores, 16 GB), macOS-27.2.1-arm64-arm-64bit. Release build (`-O3`), single thread, one shard.

Input: `flow_1m_4sym.bin`, 1,000,000 messages over 4 symbol(s), **synthetic Poisson flow (tools/exchange_tools/gen_flow.py)**. Each number is the median of 10 back-to-back runs; the noise floor is the spread (max minus min) of those runs.

| Book | Throughput (msgs/s) | Noise floor | mean | p50 | p99 | p99.9 | max | Trades/run | Replay identical |
|---|---|---|---|---|---|---|---|---|---|
| fast | 1,601,665 | ±80.1% (785,463 to 3,352,452) | 536 ns | 142 ns | 1.01 µs | 10.24 µs | 52176.31 µs | 152,346 | yes (`1d0effd5da97`) |
| map | 1,407,107 | ±29.6% (1,078,175 to 1,911,429) | 1.72 µs | 248 ns | 1.63 µs | 61.44 µs | 157610.08 µs | 152,346 | yes (`1d0effd5da97`) |

Mean is total run time divided by messages (no per-message timer). The percentiles are `steady_clock` around each `apply()` call in the same process, from separate runs so the timer does not slow the throughput loop. \* The clock ticks every 41 ns on this machine, so a p50 at or below one tick means the median message is faster than the clock can resolve; p99 and above are well over one tick and are real. Histogram resolution is 6.25% (16 sub-buckets per power of two). The max is scheduler preemption: macOS, no core isolation.
<!-- bench:end -->

## How to run

```bash
cmake -S . -B build -G Ninja && cmake --build build      # C++20, Release
ctest --test-dir build --output-on-failure               # GoogleTest
cd tools && uv sync && uv run pytest -q                  # differential tests vs Python reference book
```

Generate flow and replay it:

```bash
cd tools && uv run gen-flow ../bench/flow_1m.bin -n 1000000 -k 4
./build/src/replay/replay bench/flow_1m.bin --latency --repeat 3 --out /tmp/events.bin
```

## Limits

To be written with the first measurement.

## License

MIT.
