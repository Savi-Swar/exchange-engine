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
None yet. See DESIGN.md section 5 for how they will be measured.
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
