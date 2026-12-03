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
Measured 2026-12-03 at commit `f0c1c50` on Apple M4 (10 cores, 16 GB), macOS-27.2.1-arm64-arm-64bit. Release build (`-O3`), single thread, one shard.

Input: `flow_1m_4sym.bin`, 1,000,000 messages over 4 symbol(s), **synthetic Poisson flow (tools/exchange_tools/gen_flow.py)**. Each number is the median of 10 back-to-back runs; the noise floor is the spread (max minus min) of those runs.

| Book | Throughput (msgs/s) | Noise floor | p50 | p99 | p99.9 | max | Trades/run | Replay identical |
|---|---|---|---|---|---|---|---|---|
| fast | 15,880,808 | ±17.2% (13,808,563 to 19,267,436) | 42 ns | 448 ns | 896 ns | 814.65 µs | 152,346 | yes (`bc404ce9c6a5`) |
| map | 9,894,868 | ±28.2% (5,090,794 to 10,664,207) | 42 ns | 448 ns | 832 ns | 838.35 µs | 152,346 | yes (`bc404ce9c6a5`) |

Latency is `steady_clock` around each `apply()` call, in the same process; the timer itself costs about 0 ns per sample and is included in the per-message numbers (not subtracted). Histogram resolution is 6.25% (16 sub-buckets per power of two). Throughput runs are separate from latency runs so the timer does not slow the throughput loop.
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
