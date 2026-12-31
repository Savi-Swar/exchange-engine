# exchange-engine

C++20 matching engine + second-price ad auction core, gRPC front end, sharded on
Kubernetes. Deterministic by construction; CI checks the event log hash.
Design, data model and benchmark method: [DESIGN.md](DESIGN.md). Roadmap:
`~/Projects/career/roadmap-2027.md` section 2.

## Commands

```bash
# build (Release is the default; Ninja)
cmake -S . -B build -G Ninja && cmake --build build
# unit tests (GoogleTest, both level containers)
ctest --test-dir build --output-on-failure
# debug build with sanitizers
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined" && cmake --build build-asan && ctest --test-dir build-asan
# python tooling (uv, in tools/)
cd tools && uv sync && uv run ruff check . && uv run ruff format . && uv run pytest -q
# generate synthetic flow, replay it, benchmark it
cd tools && uv run gen-flow ../bench/flow_1m.bin -n 1000000 -k 4 -s 1
./build/src/replay/replay bench/flow_1m.bin --latency --repeat 3
# the server's per-message path in process: risk + engine + market-data builder (--md), with the
# input replayed K times as fresh ids so the book grows (--loops); JSON reports resting_orders
./build/src/replay/replay bench/flow_1m.bin --md --loops 5 --repeat 3 --json /tmp/r.json
# shard memory per resting order: RSS slope over Info.resting_orders under loadgen --loops (Linux runners)
cd tools && uv run python ../scripts/mem_per_order.py --build ../build --input ../bench/flow_600k_24sym.bin --symbols 24 --loops 5 --out /tmp/m.json
#   [--server-arg=--initial-orders --server-arg=65536]: books built as before 2026-12-30 (the figures committed then);
#   without it the id map starts at 1,024 per book and its doublings fall inside the fitted slope
cd tools && uv run bench --replay ../build/src/replay/replay --input ../bench/flow_1m.bin --repeat 10 --invocations 11 --update-readme ../README.md   # median of 11 processes; each run records its P-core share
# ring vs mutex handoff to one matching thread, in process, no gRPC (Actions runners only: offload)
./build/src/tools/handoff_bench --input bench/flow_1m_8sym.bin --mode mutex|ring [--wait spin|yield] --producers 4 [--rate 100000] [--window 1] [--seconds 3] --json -
cd tools && uv run gen-flow ../bench/flow_1m_8sym.bin -n 1000000 -k 8 -s 1 && uv run handoff-matrix --bin ../build/src/tools/handoff_bench --input ../bench/flow_1m_8sym.bin --repeat 5 --out /tmp/handoff.json
# determinism gate exactly as CI runs it
./build/src/replay/replay fixtures/flow_20k.bin --out /tmp/e.bin >/dev/null && echo "$(cat fixtures/flow_20k.events.sha256)  /tmp/e.bin" | shasum -a 256 -c -
# gRPC server + load generator (needs brew install grpc protobuf)
cmake -S . -B build -G Ninja -DEXCHANGE_BUILD_GRPC=ON && cmake --build build
./build/src/server/exchange_server --port 50051 --shard 0 --shards 3 --symbols 24 --log-dir /tmp/s0 [--echo] [--max-order-qty Q --max-notional N --max-position P --max-open-orders K]
./build/src/server/loadgen --targets 127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053 --input bench/flow_600k_24sym.bin --rate 150000 --warmup 30000 --mode unary|stream
#   --mode stream --stream-client callback [--wait sleep] [--stream-pacers N] [--stream-channels per-target]: the same
#   streams on gRPC's callback API, paced by a few threads (sync, a sender and a reader thread per symbol, is the
#   default and every stream result before 2026-12-17); tools/tests/test_loadgen_stream.py runs both
# the 3-shard cell on this Mac under the HARD bench lock: client variants in rotated blocks, scored against its prediction
python3 scripts/m4_3shard.py --build build --input bench/flow_3m_24sym.bin --out /tmp/m4.json --mode stream --repeat 3 --client sync= --client 'cb1conn=--stream-client callback --stream-channels per-target'
python3 scripts/m4_grpc_clients_score.py build|check bench/results/m4-3shard-grpc-clients-20261217.json
# the same cell on a quiet M4 (bench/predictions/2026-12-24-m4-grpc-quiet.md; HARD lock, AC power): cb1conn primary,
#   cb1sleep recorded only, --gate 0.5 --gate-cap-s 600; rows carry `foreign` (other processes' CPU by category)
python3 scripts/m4_grpc_quiet_score.py build RESULT.json bench/flow_3m_24sym.bin   # then: check RESULT.json
# the sleep-paced client under a frozen void-and-replace rule (bench/predictions/2026-12-29-m4-grpc-submsec.md; HARD
#   lock, AC power): m4_3shard's run_once with --indexing-detail (rows add `indexing`: the indexing category by part
#   and per interval, and `sampler`: the harness's own CPU), then up to 3 replacements for void (sound, not quiet)
#   runs in void order; the void decision sees only CPU, power and soundness fields and goes to --void-log first
python3 scripts/m4_grpc_submsec.py --build build --input bench/flow_3m_24sym.bin --out OUT/RESULT.json --void-log OUT/void.jsonl --replace-max 3 --mode stream --repeat 3 --gate 0.5 --gate-cap-s 600 --client 'cb1conn=--stream-client callback --stream-channels per-target' --client 'cb1sleep=--stream-client callback --stream-channels per-target --wait sleep'
python3 scripts/m4_grpc_submsec_score.py build OUT/RESULT.json bench/flow_3m_24sym.bin   # then: check; claims = the sleep scorer on the scored set
# binary order entry (EBO1, DESIGN.md 17) beside gRPC on an unreplicated shard; loadgen --mode binary targets that port
./build/src/server/exchange_server --port 50051 --shard 0 --shards 1 --symbols 8 --log-dir /tmp/s0 --binary-port 50061 [--binary-threads K]
./build/src/server/loadgen --targets 127.0.0.1:50061 --input bench/flow_600k_8sym.bin --rate 50000 --warmup 30000 --mode binary
cd tools && uv run pytest -q tests/test_binary_entry.py   # same events as SubmitStream, bytes == events.bin, backpressure
#   --binary-client shared (default since 2026-12-12: one sender + one poll() reader) | per-symbol (earlier results; DESIGN.md 17.1)
#   | tick (--binary-tick-us U, default 50; needs --rate): shared's threads and pacing, one send() per connection per
#   tick with every request due by then (shared's per-request send capped a runner near 200k/s); binary_sends in JSON
#   --start-at-unix-ms T: message 0 due at that wall-clock instant (loadgens on several runners start together);
#   start_unix_ns/end_unix_ns in every run's JSON
#   shared and tick open every connection before stamping the start (since 2026-12-25; connect_ns in the JSON),
#   so 24 slow connects across hosts are no longer a backlog sent at the start of the run
# per-read shard residence on an unreplicated shard: exchange_server --order-trace (needs --log-dir for the clock file; off by default)
#   writes Batch records + order-trace-clock.json; scripts/serve_trace_summary.py DIR... gives per-second quantiles.
#   scripts/path_sampler.py: TCP/ss/wg counters at 10 Hz per second (aggregates only, never ss's lines).
#   scripts/trace_cost_ab.py: their cost single host, A/B plus A/A blocks (offload; tools' uv env for numpy)
# the 10-shard run (bench/predictions/2026-12-18-ten-shards.md): 10 hosted runners, one shard + tick loadgen each,
#   rounds N@R[xS] started on one wall-clock instant; scripts/ten_shards_cell.py is a cell, the workflow's last job
#   scores the cells' JSON (scripts/ten_shards_score.py build|check)
git push origin <sha>:refs/heads/claude/ten-shards-run    # or: gh workflow run ten-shards.yml -f rounds=10@1000000
# the 10-shard tail diagnosis (bench/predictions/2026-12-24-tenshard-diag.md; exploratory, not scored): one
#   runner per offload job, ROUNDS in scripts/tenshard_diag.py. exchange_server --order-trace on an unreplicated
#   shard records Batch (per connection per worker pass), LogWrite and LogFlush (src/server/order_trace.h;
#   --order-trace-file F without --log-dir); loadgen --trace is the client half; a 10 ms /proc sampler (schedstat,
#   steal, SMT siblings). Reduced on the runner to aggregates; per-request files never leave it
~/Projects/bin/offload -t 60 Savi-Swar/exchange-engine <sha> bash scripts/tenshard_diag_job.sh
#   separation arms (addendum): ... tenshard_diag_job.sh --set arms (r1m, then r1m-buf1m / r1m-reserve / r1m-both:
#   exchange_server --log-buffer-bytes N, a supplied stdio buffer (glibc ignores setvbuf's size with a null one:
#   4 KiB on ext4); --initial-orders N, BookConfig::initial_orders and initial_ids; both off by default, event log
#   unchanged; since 2026-12-30 every round also gets --initial-orders 65536 first, the study's reserve: STUDY_RESERVE)
cd tools && uv run python ../scripts/tenshard_diag.py build OUT.json --commit SHA --run-id RUN=job.json [--job-commit RUN=SHA] ... | check OUT.json
#   build recomputes every verdict, agree and agree_by_model (per CPU model); it takes exactly 3 finished jobs per
#   set (the job file's "set"): rules 1-6 vote over the plan jobs, rule 7 over the arm jobs, a strict 2 of 3 or
#   mixed; an arm round must show its flags took effect (book_reserve: the server's "books reserve" stderr line,
#   read back from the books; each log's buffer size) or the arm reads void and build refuses the job
#   --pace file (shared client): message n of the input at start + n / rate, symbols interleaved as in the file
#   (the default paces each symbol at rate / symbols; a real day's symbols have unequal counts)
# the scored ten-shard attempt with the order reserve set for the run's size (bench/predictions/2026-12-25-tenshard-reserve.md):
#   one ten-shards.yml dispatch at the pin tag, ten cells at once, one 10M-message round at 1M/s, every shard at
#   --initial-orders 524288 --book-stats (exchange_server prints per book at shutdown: resting, peak = pool size, pool
#   capacity and id slots, beside the capacity and slots the book was built with; growth = they differ; no counters on
#   the order path); inputs server_args / omit_host / scorer (defaults = the 12-18 run); ten_shards_cell.py
#   --server-arg ARG (repeat) --omit-host; the workflow runs the scorer's `aggregate` (exit 2 = refused: REFUSED in the
#   step summary, rc + output in tenshard-reserve-gha-RUN.rc.json, job stays green; any other failure fails it)
gh workflow run ten-shards.yml --ref tenshard-reserve-pin -f cells=10 -f rounds=10@1000000 -f seconds=10 -f server_args="--initial-orders 524288 --book-stats" -f omit_host=true -f scorer=tenshard_reserve
cd tools && uv run python ../scripts/tenshard_reserve_score.py build OUT.json --run RUN --commit SHA cell-*.json | check OUT.json
#   the scored run's outcome: bench/results/tenshard-reserve-gha-51776372289.json (the workflow's aggregate, byte for byte; check repeats it)
cd tools && uv run python ../scripts/tenshard_reserve_sizing.py FLOW.bin --out OUT.json   # per-book peaks, reference book (the plan's table)
# the 3-shard gRPC run (bench/predictions/2026-12-20-grpc-shards.md): the same cells with --client grpc
#   (callback stream client, per-target channel, --wait sleep, --warmup 30000), 3 runners, 50k/s each;
#   .github/workflows/grpc-shards.yml, scored by scripts/grpc_shards_score.py build|check
gh workflow run grpc-shards.yml          # from main, no inputs = the predicted round table
# the BX day timed (bench/predictions/2026-12-17-bx-timed-replay.md; HARD lock, AC power): in process, then 3 shards
python3 scripts/bx_inproc.py --build build --input bx=data/itch/bx_20191230_top24.bin --input synthetic=bench/flow_4811565_24sym.bin --out /tmp/inproc.json
python3 scripts/m4_3shard.py --build build --input bench/flow_4811565_24sym.bin --out /tmp/e2e.json --client "bx=--input data/itch/bx_20191230_top24.bin --pace file" --client "synthetic=--pace file"
python3 scripts/bx_replay_score.py build|check /tmp/inproc.json /tmp/e2e.json bench/results/bx-replay-score-<date>.json
#   m4_3shard.py --gate B --gate-cap-s S: wait for at most B busy cores (default 1.5) for up to S s (default 180)
#   before each run; the quiet-gate BX cell (--gate 0.5 --gate-cap-s 600) is scored by scripts/bx_quiet_score.py build|check
# multi-host on free runners (bench/predictions/2026-12-17-multihost-cell.md): TCP between hosted runners is
#   blocked, so both jobs punch UDP through their NATs (public STUN) and run kernel WireGuard on that port (root
#   makes the key; only public keys cross; an always() step shreds it). scripts/multihost_probe.py is the
#   feasibility probe (.github/workflows/multihost-probe.yml); scripts/multihost_cell.py --role shards|client is
#   the cell (.github/workflows/multihost.yml, runs on pushes to claude/multihost-run); scored by
#   scripts/multihost_score.py build|check. Regions vary per run (12 to 60 ms RTT): read RTT minus the tunnel's ping-pong
#   since bench/predictions/2026-12-24-multihost-trace.md the workflow passes CELL_FLAGS (--rows remote --trace
#   --probe-hz 1000): loadgen --trace is reduced on the runner to exact quantiles and deleted (aggregates only), an
#   open-loop probe times the tunnel during and around each row; the punch falls back to one-sided (multihost_probe.plan:
#   an endpoint-dependent NAT, e.g. an AWS-hosted runner, aims at the other side, which learns its address); every
#   result records the NAT pair; a run with no tunnel writes tunnel_error and exits 0 (not a result, at most 3
#   redispatches). Scored by scripts/multihost_trace_score.py build|check (client results only; claim 1 needs the
#   predicted config incl. the input's sha256); the stopping rule over every dispatched attempt, in order:
#   multihost_trace_score.py outcome build|check attempts.json (hand entries no_tunnel_report / tunnel_up_no_result;
#   the client logs TUNNEL_UP). loadgen's seconds end at the last answer, before the trace write
#   since bench/predictions/2026-12-25-multihost-connect-first.md CELL_FLAGS add --steady-late-ms 50 (steady window
#   opens at the first second k >= 2 whose second k - 1 sent nothing over 50 ms late, by loadgen's own schedule) and
#   --diag-blocks 2 (4 rows after the scored 6 with shard --order-trace + path samplers, residence per second;
#   clocks compared over the control channel); scored by scripts/multihost_connect_score.py build|check|outcome
#   (claim 6 is three-valued: True held, False not held, None void with claim6.reason)
#   the scored run's outcome: bench/results/multihost-connect-gha-51816551771-20261225.json (the client artifact
#   byte for byte plus build's "scored"; check repeats it) and multihost-connect-attempts-20261225.json (outcome check)
# gRPC vs binary A/B on a runner: scripts/e2e_profile.py ... --base-args '--binary-port {BPORT}' --change-args '--binary-port {BPORT}'
#   --change-loadgen-args '--mode binary --targets 127.0.0.1:{BPORT}'; scored by scripts/binentry_score.py
# end-to-end benchmark: starts shards, runs loadgen, replays every shard log, writes README block
cd tools && uv run e2e --input ../bench/flow_600k_24sym.bin --shards 3 --symbols 24 --rate 150000 --repeat 3 --with-echo --update-readme ../README.md
# market data: UDP multicast/unicast feed (--md-udp) and gRPC SubscribeMarketData stream
./build/src/server/exchange_server --port 50051 --shard 0 --shards 1 --symbols 4 --log-dir /tmp/s0 --md-udp 127.0.0.1:30100
./build/src/tools/mdsub --port 30100 --seconds 5          # UDP subscriber: counts, gaps, reorders
cd tools && uv run mdwatch --target 127.0.0.1:50051 --seconds 5 --symbols 0,1   # gRPC stream watcher
./build/src/server/md_ws_gateway --port 8080 --targets 127.0.0.1:50051 --symbols 4   # external feed: ws://host:8080/?symbols=0,1 (JSON frames)
#   [--max-buffer-bytes B] (slow-consumer cut, 1009) [--close-timeout-ms MS] (a closing connection is closed MS
#   after it started closing, sent or not; default 5000, 0 = none) [--writers K]; --help lists them
cd tools && uv run pytest -q tests/test_md_ws.py                                     # snapshot then deltas, two clients == gRPC stream
# FIX 4.4 gateway in front of the shards; certification suite drives it with simplefix
./build/src/server/fix_gateway --port 9878 --targets 127.0.0.1:50051 --symbols 4 [--max-msg-rate 1000 --msg-burst 200 --max-cancel-rate 5000 --cancel-burst 1000 --max-out-bytes 16777216 --max-msg-bytes 65536 --submit-deadline-ms 2000 --pass-budget-ms 50]
cd tools && uv run pytest -q tests/test_fix_cert.py       # 26 session + order scenarios, needs the gRPC build
# SDKs and bots: Python SDK (sdk/python), C++ SDK header (sdk/cpp), competition harness
cd sdk/python && uv sync && uv run pytest -q                 # book, leaderboard, bots vs fake venue
cd sdk/python && uv run compete --build ../../build --shards 2 --symbols 4 --bots 12 --seconds 30 --html ../../site/leaderboard.html
./build/sdk/cpp/sdk_mm_bot --targets 127.0.0.1:50051 --account 42 --symbol 0 --seconds 10
./build/sdk/cpp/sdk_bot_host --targets 127.0.0.1:50051 --symbols 4 --seconds 10 --group '[{"kind":"mm","account":1001,"seed":1}]' --out /tmp/bh   # compiled bot host
./build/sdk/cpp/sdk_bot_host --targets 127.0.0.1:50051 --symbols 4 --seconds 10 --md ws --ws ws://127.0.0.1:8080/ --fix 127.0.0.1:9878 --group '[{"kind":"fix","account":1101,"seed":1},{"kind":"badfix","account":1102,"seed":2}]' --out /tmp/bh   # compiled FIX bots
cd tools && uv run pytest -q tests/test_cpp_fix_bots.py   # compiled FIX bots reconcile with the shard log; badfix == Python's
# simulated competition: one process per bot over gRPC + FIX + websocket, adversarial clients,
# replay + per-bot reconciliation; the full week runs on Actions only (one job per day), never locally
cd sdk/python && uv run compete-week --build ../../build --shards 2 --symbols 4 --bots 12 --days 1 --day-messages 20000 --target 20000 --out /tmp/cw.json
#   --think-ms mm=150,noise=150,vanish=150,fix=225,flood=300 --flood-burst 5: per-kind think times (each group
#   member's "tick_ms"; kinds without one use --tick-ms), recorded in config.think_ms; the workflow's defaults
cd sdk/python && uv run compete-merge --days 7 --target 100000000 --out week.json day-*.json
gh workflow run compete-week -f days=7     # or label a PR `compete-week`; artifacts: day-N, compete-week
# ITCH 5.0 feed handler (src/itch, DESIGN.md 19, DECISIONS.md): every stock's L3 book from a whole day in memory
./build/src/itch/itch_handler data/20191230.BX_ITCH_50.gz --levels vector|map --repeat 5 --warmup 1 --json /tmp/h.json [--top N | --symbols A,B]
./build/src/itch/itch_handler data/20191230.BX_ITCH_50.gz --facts /tmp/f.json        # the day's shape (refs, price ranges), aggregates only
./build/src/itch/itch_handler data/20191230.BX_ITCH_50.gz --truth /tmp/t.json [--top 24] [--truth-detail data/itch/rows.csv --truth-seq data/itch/t.seq]   # queue truth (19.1); detail/seq per order: data/ only
cd tools && uv run itch-truth --handler ../build/src/itch/itch_handler --input ../data/20191230.BX_ITCH_50.gz --top 24 --takers ../data/itch/bx-top24.takers --events ../data/itch/bx-top24.events.bin --converter-stats ../data/itch/bx-top24.bin.stats.json --detail-dir ../data/itch --out /tmp/truth.json   # + engine disagreement classes
ctest --test-dir build -R Itch                                             # hand-built messages, 1M-message differential fuzz
cd tools && uv run itch-crosscheck ../data/20191230.BX_ITCH_50.gz --handler ../build/src/itch/itch_handler --top 24 --every 1000000 --out /tmp/x.json   # == the Python converter per stock
cd tools && uv run python ../scripts/itch_bench.py --handler ../build/src/itch/itch_handler --input ../data/20191230.BX_ITCH_50.gz --out /tmp/b.json   # vector/map ABBA + Python + top-N
# tick to trade over loopback UDP (itch_t2t; predictions bench/predictions/2026-12-2*-itch-t2t*.md, runners only for timing):
#   --ring-arm ring (default; predictions 1 and 2) | ring_send (prediction 3: a changed ring arm, the send moved to a
#   third thread behind a second ring, stamp 5b at its pop); --blind for dry runs; per order feed_wait and send_queue
./build/src/itch/itch_t2t --synthetic 2000000 --rounds 2 --ring-arm ring_send --json /tmp/t.json
#   the queue model (no sockets, no timing; costs from the committed record): aggregates only
python3 -I scripts/itch_t2t_queue_model.py build/src/itch/itch_t2t data/20191230.BX_ITCH_50.gz /tmp/qm.json bench/results/itch-t2t-bx-2-20261224.json@0 bench/results/itch-t2t-bx-20261224.json@2
python3 scripts/itch_t2t_score_3.py build OUT.json COMMIT LOG... | check OUT.json
# Project B, fill estimators vs ITCH truth (DECISIONS.md D23-D29, bench/predictions/2026-12-26-fill-grade.md):
#   one pass of the src/itch/fillgrade.h observer; per-order rows stay local, the summary is aggregates only
./build/src/itch/itch_fillgrade --synthetic 400000 --orders /tmp/o.csv --json /tmp/meta.json [--seed S] [--cut-ns T]
python3 -I scripts/fillgrade_summarize.py --orders /tmp/o.csv --meta /tmp/meta.json --out /tmp/agg.json --boot 1000
ctest --test-dir build -R FillGrade                                        # each rule by hand, synthetic day, prefix cut
~/Projects/bin/offload -L -t 30 Savi-Swar/exchange-engine <sha> bash scripts/fillgrade_job.sh --synthetic 5000000   # dry run; --bx = the BX day (D17), only as the prediction says
python3 scripts/fillgrade_score.py build OUT.json --commit SHA RUN=DIR ... | check OUT.json
# the Nasdaq main-exchange follow-up (DECISIONS.md D30, bench/predictions/2026-12-26-fill-grade-nasdaq.md): one day,
#   offload only; the tool streams a file (stream_file in load.h, never loaded whole); no published checksum, so
#   the job logs the sha256 it computes and the scorer requires every dispatch to log the same one
~/Projects/bin/offload -L -t 30 Savi-Swar/exchange-engine <sha> bash scripts/fillgrade_job.sh --nasdaq --preflight   # build + HEAD + disk, no download
python3 -I scripts/fillgrade_nasdaq_score.py build OUT.json --commit SHA RUN=DIR ... | check OUT.json
# the book head-to-head against Liquibook (bench/predictions/2026-12-30-book-h2h.md; src/h2h): Liquibook is
#   fetched and compiled only on runners (job script, pinned commit + header sha256 manifest); locally the
#   adapter is tested against the stand-in tests/h2h_fake. Modes: parity | time [--blind] | counters | dump | alloc
./build/src/h2h/book_h2h --mode parity --arm map --stream phases --json /tmp/p.json    # ours vs map book, lockstep
./build/tests/h2h_standin_tests && ctest --test-dir build -R H2h                     # adapter vs stand-in, rewrite, ITCH
scripts/book_h2h_native_check.sh build data/20191230.BX_ITCH_50.gz 24                # C++ mapping == converter bytes (D11)
~/Projects/bin/offload -L -t 60 Savi-Swar/exchange-engine <sha> 'bash scripts/book_h2h_job.sh --stage unit|dry|scored'
python3 scripts/book_h2h_score.py build OUT.json SHA DIR... | check OUT.json DIR...
# every local build/test goes through the gate: refuses under another session's HARD lock or at 1-min load >= 6
scripts/lock-gate.sh cmake --build build -j2
# continue a stopped unreplicated shard on its own log dir, same flags (exit 3 unless input.bin replays to events.bin)
./build/src/server/exchange_server --port 50051 --shard 0 --shards 3 --symbols 24 --log-dir /tmp/s0 --resume
# a compete day in two chained jobs: part 1 resumes part 0's shard logs (--logroot), bots adopt their resting orders
cd sdk/python && for k in 0 1; do uv run compete-week --build ../../build --shards 2 --symbols 4 --bots 12 --days 1 --day-messages 20000 --day-seconds 90 --host-impl cpp --parts 2 --part $k --logroot /tmp/cw-parts --out /tmp/cw-p$k.json; done
# replicated shard: 3 replicas of shard 0 (Raft over gRPC), then the chaos harness
for i in 0 1 2; do ./build/src/server/exchange_server --port 5008$((i+1)) --shard 0 --shards 1 --symbols 2 --log-dir /tmp/r$i --replicas 127.0.0.1:50081,127.0.0.1:50082,127.0.0.1:50083 --replica-id $i & done
cd sdk/python && uv run chaos --build ../../build --kills 20 --out ../../bench/results/chaos-$(date -u +%Y%m%dT%H%M%SZ).json
#   --client binary (pipelined EBO1 on every replica's --binary-port) --faults mixed (half the failures
#   SIGSTOP the followers 100-300 ms before the kill: what catches ack-before-commit) --seed N
cd sdk/python && uv run python ../../scripts/chaos_campaign.py --build ../../build --seeds 1,2,3 --kills 50 -- --client binary --faults mixed
# replicated A/B: scripts/e2e_profile.py --replicas 3 (loadgen at the leader, CPU/run-queue per replica); scored by scripts/binrepl_score.py
#   each row's raft_before/raft_after carry Info.raft_stages (the Raft loop's time per step, src/raft/stage_stats.h);
#   scripts/raft_stage_report.py build|check turns an A/A (both arms the same flags) into per-order times and quantiles
#   scripts/rewrite_profile_report.py build|check does the same for the log rewrite's parts
#     (Info raft_stages rewrite_close..rewrite_open, rewrite_cpu; raft/rewrite_profile.h):
#     mean wall, CPU and not-running time per rewrite, entries and KiB written, context switches.
#   e2e_profile.py prints each finished run as a ROUND_JSON line (a killed runner keeps them in its
#     job log) and records the machine's lowest MemAvailable during the run.
#   pipelined replication A/B: base arm adds --raft-stop-and-wait to --base-args; scored by scripts/pipeline_score.py build|check
#   per-order hop times (DESIGN.md 17.6): change args add --order-trace, change loadgen args --trace {TRACE};
#     rows get order_trace; scripts/order_trace_profile.py build|check. --perf CELL with --replicas: perf -a -g,
#     rows get perf_split (scripts/perf_kernel_split.py build|check)
#   Raft over plain TCP (DESIGN.md 17.7), the default since 2026-12-16: --raft-tcp {RTCP} (replica i on 127.0.0.1:50911+i),
#     else each replica's port + 1000; the gRPC stream arm adds --raft-transport grpc. Tests: TCP / GRPC in test_replication.py
# cross-zone failover study on the Raft simulator (simulated time, seed 42; README block via readme-check)
./build/tests/raft_zone_study --failures 1000 --json bench/results/zones-sim-$(date -u +%Y%m%dT%H%M%SZ).json
# market data fan-out: N gRPC subscribers, latency from intended send to receipt (roadmap: 1,000 at p99 < 2 ms)
./build/src/server/md_fanout --target 127.0.0.1:50051 --subscribers 1000 --channels 10 --rate 1000 --seconds 20 --json bench/results/mdfanout-$(date -u +%Y%m%dT%H%M%SZ).json
cd tools && uv run mdfanout --build ../build --subscribers 100,1000 --rate 1000 --repeat 3 --out /tmp/mdf.json   # repeats, expected-update check, server/client/machine CPU (Linux)
# the same over the shard's UDP multicast feed: N sockets joined to the group (the shard gets --md-udp from the variant)
cd tools && uv run mdfanout --build ../build --subscribers 1000 --rate 100 --client-variant 'udp3=--client udp --udp 239.255.0.1:30200 --udp-threads 3' --out /tmp/mdu.json
# the same over the websocket gateway: mdfanout starts md_ws_gateway on the variant's port for each run
cd tools && uv run mdfanout --build ../build --subscribers 1000 --rate 100 --client-variant 'ws3=--client ws --ws 127.0.0.1:30300 --ws-threads 3' --out /tmp/mdw.json
#   --gateway-writers K in a ws variant goes to md_ws_gateway as --writers K (the writer sweep: scripts/ws_writers_score.py);
#   --gateway-wait poll|epoll and --gateway-write copy|shared go to its --writer-wait and --write-mode
# unscored poll+copy vs epoll+shared exploration on one runner (offload; JSON labelled UNSCORED)
scripts/ws_epoll_explore.sh build OUT/wsexplore.json 20 3
gh workflow run fanout -f base_ref=<sha>   # fan-out on one Actions runner, never the Mac; or label a PR `fanout` (this head) / `fanout-ab` (PR base vs head, alternating)
# soak: hours of steady load, then dropped/duplicated count and replay of every shard log
cd tools && uv run soak --input ../bench/flow_600k_24sym.bin --shards 3 --rate 2000 --hours 24 --out ../bench/results/soak-$(date -u +%Y%m%dT%H%M%SZ).json
# every quiet-machine measurement in one go (hold ~/Projects/.bench-lock): scripts/bench-slot.sh
# regenerate Python gRPC stubs after a proto change (sdk and tools)
scripts/gen-py-stubs.sh
# budget pacing: 7-day simulation of the auction core; writes JSON with load average
./build/src/auction/pacing_sim --days 7 --per-day 1000000 --advertisers 20 --seed 1 --json bench/results/pacing-$(date -u +%Y%m%dT%H%M%SZ)-20adv-s1.json
# auction service: exchange + simulated bidders + load generator + log replay check
./build/src/server/bidder_sim --port 50201 --mean-micros 1000000 & ./build/src/server/bidder_sim --port 50202 --delay-ms 80 &
./build/src/server/auction_server --port 50100 --bidders 127.0.0.1:50201,127.0.0.1:50202@50000000000 --tmax-ms 50 --log-dir /tmp/auc
./build/src/server/auction_loadgen --target 127.0.0.1:50100 --rate 200 --count 500 --threads 16 [--schedule even] --json /tmp/auc/load.json  # burst (default): threads send together
./build/src/server/auction_loadgen --verify-log /tmp/auc/auctions.bin --seed 1     # replays the exchange log: identical or DIFFERENT
./build/src/server/auction_loadgen --inproc 20 --count 5000000                     # core-only auctions/s, no gRPC (benchmark: quiet machine)
cd tools && uv run pytest -q tests/test_auction_service.py                          # timeouts, breaker, pacing cap, replay
# auction throughput by layer (Linux runners; offload): in-process core x P processes, then the gRPC
#   front end (--local-bidders) per offered rate and loadgen thread count, with server/loadgen/machine CPU
python3 scripts/auction_ceiling.py --build build --out /tmp/ceil.json --rates 10000,40000,160000 --threads 16,64
# binary auction entry (EBA1, DESIGN.md 11.3): in-process bidders only; one client drives S shards, auction i to i mod S
./build/src/server/auction_server --port 50100 --local-bidders 20 --log-dir /tmp/a0 --seed 101 --binary-port 50110 [--binary-threads K]
./build/src/server/auction_loadgen --mode binary --targets 127.0.0.1:50110,127.0.0.1:50111 --rate 100000 --count 500000 --responses-dir /tmp/r --json /tmp/b.json
./build/src/server/auction_loadgen --verify-log /tmp/a0/auctions.bin --responses /tmp/r/responses-0.bin --seed 101   # every answer == the log at its seq
cd tools && uv run pytest -q tests/test_auction_binary.py   # in order, exactly once, answers == logs, bad frame, refused remote bidders
# the 1M auctions/s cell (bench/predictions/2026-12-17-auction-1m.md): offload only, scored by scripts/auction_1m_score.py build|check
~/Projects/bin/offload -t 30 Savi-Swar/exchange-engine <sha> bash scripts/auction_1m_job.sh
# cost per million messages on GKE Autopilot, estimated from committed runs' CPU and the list prices in
# bench/prices/ (DESIGN.md 18; nothing runs on GKE): rewrite or check bench/results/cost-per-million-*.json
python3 scripts/cost_model.py build|check
# README numbers: generated blocks must match committed JSON, every other number declared
cd tools && uv run readme-check            # --update rewrites the pacing and chaos blocks from bench/results
# soak summaries (bench/results/soaks-kills1000-<run>.json, soaks-chaos-ab-<run>.json): recompute from the run
# files committed beside them and compare; --write rewrites the summary
python3 scripts/summarize_soaks.py kills 48072445941
cd sdk/python && uv run python ../../scripts/summarize_soaks.py ab 48079182533
# results site (GitHub Pages, built by .github/workflows/pages.yml from bench/results/*.json)
cd tools && uv run site-build --results ../bench/results --out ../site && open ../site/index.html
# before every push: every CI job's equivalent (Linux GCC build+tests in Docker, image, local ctest,
# determinism gate, Python suites, e2e/compete/chaos smokes, ASan+UBSan build in build-asan/)
scripts/ci-local.sh            # --no-docker --no-python --no-smoke --no-asan to skip parts while iterating
# rkv client (src/rkv/, DESIGN.md section 15): codec + client tests, then the live kit on Actions
ctest --test-dir build -R "Rkv"
gh workflow run rkv.yml --ref <branch>     # or label a PR `rkv`; pins storage-engine in rkv.yml + fixtures/rkv/SOURCE
# CI bar: ci.yml's grpc-build passes 741 and skips 10, the ten being test_replication.py's rkv-only
#   store-down, streams, writer-thread and own-compaction tests; rkv.yml's replication-on-rkv runs them on every main push that is not docs-only (top-level *.md, bench/)
# kubernetes (kind): docker build -t exchange-engine:dev . then k8s/README.md; k8s/podkill.sh times pod recovery
#   k8s/podkill_phases.py --kills N --out F: the same kill split into phases (old pod stopped, gone, new pod
#   running, Ready) by one kubectl get per poll. The scored run (bench/predictions/2026-12-21-podkill.md):
#   gh workflow run podkill.yml (4 runners x 4 fresh-cluster blocks of 30 kills, base vs change in ABBA/BAAB,
#   k8s/podkill_cell.sh per runner), scored by scripts/podkill_score.py build|check
#   the warm-node run (bench/predictions/2026-12-21-podkill-warm.md): gh workflow run podkill.yml -f warm_s=30
#   (each block's first kill 30 s after its rollout), scored by scripts/podkill_warm_score.py build|check
#   the variant run (bench/predictions/2026-12-25-podkill-deployments.md): gh workflow run podkill-variant.yml
#   (8 runners x 9 fresh-cluster blocks of 8 kills; arms: k8s/exchange.yaml at 1 CPU, the same at 500m, and
#   k8s/exchange-deployments.yaml, the non-default per-shard Deployments at 500m), k8s/podkill_variant_cell.sh
#   per runner (podkill_phases.py --selector --journal-node --node-facts), scored by
#   scripts/podkill_variant_score.py build|check
#   the committed result: scripts/podkill_variant_outcome.py build RUNNER_SCORE JOBS.tsv OUT | check OUT
#   (raw identifiers replaced by stand-ins, outcome aggregates: attempts, both overlap clocks)
# UDP fan-out target on 8 runners (bench/predictions/2026-12-21-udp-target.md): 8 offload jobs at one commit, each
#   CONFIGS=target scripts/udp_cost_profile.sh build OUT/udptarget.json 20 3 (1,000 subscribers, exact p99 from
#   md_fanout's latency_exact_us); scripts/udp_target_score.py build OUT --commit SHA RUN=FILE... (RUN=- if none) | check
# websocket fan-out target on 8 runners (bench/predictions/2026-12-25-ws-target.md): 8 offload jobs at the pin, one at
#   a time, each bash scripts/ws_target_job.sh (old_w4c3 poll+copy vs new_w4c3 epoll+shared, 3 repeats, alternating);
#   scripts/ws_target_score.py build OUT --commit SHA RUNID=DIR... | check OUT;
#   the committed result: bench/results/ws-target-score-20261225.json (MISSED, 0 of 8 under 2 ms; keeps each runner's raw files)
# shard scaling 1 to 10 (bench/predictions/2026-12-21-scaling.md): ten-shards.yml with the rounds in
#   scripts/scaling_score.py ROUNDS (each count twice, 2.5M/s offered per shard, saturating), scored from the cell
#   artifacts by scripts/scaling_score.py build OUT --cells 10 --run RUN --commit SHA cell-*.json | check
# failover row (bench/predictions/2026-12-21-failover.md): gh workflow run soaks.yml -f suites=kills1000
#   -f kills_runs=3 -f kills_fsync=true on main; the 3 chaos-kills1000-N.json artifacts go to
#   bench/results/soaks-kills1000-RUN-N.json and scripts/failover_row_score.py build OUT --run RUN --commit SHA
#   FILES | check scores them (every failover < 100 ms, none lost, twice or reordered, logs identical).
#   chaos verify(ack_order=True), on for the one-call-in-flight gRPC client, counts reordered_acknowledged
#   scored 2026-12-21 (run 50874261080): not met, 2,526 of 3,000 under 100 ms. scripts/failover_prevote_report.py
#   build OUT SET=F0,F1,F2 ... | check splits each set's kills by pre-vote rounds from kill_detail
#   (bench/results/failover-prevote-50874261080.json: 46% took a second round vs 7% in the 12-07/12-08 runs)
#   cause: raft_tcp::Sender wrote into a connection the restarted peer had closed (lost the first pre-vote);
#   fixed by a peek before send + one resend (raft_tcp_test). Rerun: bench/predictions/2026-12-21-failover-stale-tcp.md,
#   scored with failover_row_score.py build ... --prediction <that file>; A/B: bench/results/failover-tcp-ab-20261221.json
#   rerun scored 2026-12-22 (run 50984031518, 3d87352): not met, 2,986 of 3,000; second rounds 7.1% (fix holds);
#   12 of 14 slow kills = survivor loop stalls (fsync on the loop), 2 = timeout near the 85 ms top + client
#   which part of a stalled pass: EXCHANGE_RAFT_SLOW_PASS_MS=N on a replica logs each Raft loop pass whose late
#   wake + duration >= N ms, split into step/meta/snapshot/rewrite/append/send/restore/apply/image, thread CPU
#   and context switches (raft/slow_pass.h); chaos --slow-pass-ms N attaches survivors' passes to kill_detail
#   failover A/B (bench/predictions/2026-12-24-failover-fsync-loop-ab.md): gh workflow run soaks.yml
#   -f suites=kills_ab -f kills_runs=3 on main. Per runner 4 blocks of 500 kills, --raft-fsync vs
#   --raft-fsync-async in ABBA (even matrix runs) / BAAB (odd), v2 files, slow passes at 20 ms
#   (scripts/kills_ab_block.sh), scripts/kills_disk_probe.py beside the replicas; artifacts unchanged into
#   bench/results/failover-ab-RUN/, scored by scripts/failover_ab_score.py build OUT --run RUN --commit SHA DIR | check
#   -f suites=kills_ab_dry -f kills_runs=1: the same job at 20 kills per block (a check of the job, never scorable);
#   scripts/failover_timeout_table.py prints the prediction's fault-free timeout table from the 3d87352 runs
```

## Architecture (five lines)

1. `src/exchange/` is a header-only matching core: `OrderBook<Levels>` (price-time
   priority, intrusive FIFO per level, order pool + open-addressing `IdMap`),
   `Engine` (books by symbol, one sequence counter), `EventSink` (48-byte events).
   `handoff.h` is the SPSC ring + `RingHandoff`/`MutexHandoff` measured by
   `src/tools/handoff_bench.cpp` (bench only; the server still uses its mutex).
2. Two level containers with one interface: `MapLevels` (std::map baseline) and
   `ArrayLevels` (dense array + two-level bitmap, the fast path). Tests run both.
3. `src/auction/` is the second-price auction with reserve and budget pacing
   (rate controller on measured demand: actual spend plus the counterfactual
   price of every held-back bid; DESIGN.md section 10). `pacing_sim` is its
   7-day simulation.
4. `src/replay/` turns an input file of 48-byte `Message`s into an event log and
   a latency histogram; `tools/` (uv) generates flow, has the Python reference
   book for differential tests, and runs/records benchmarks to `bench/results/`.
5. `src/server/` (gRPC, optional) and `k8s/` wrap one `Engine` per shard pod.
6. `src/fix/` is the FIX 4.4 framing and session state machine (no sockets;
   unit-tested with an injected clock); `src/server/fix_gateway_main.cpp` is the
   poll()-loop acceptor that maps ClOrdID/CompID to engine ids/accounts and turns
   events into ExecutionReports. `tools/exchange_tools/fixclient.py` is the
   simplefix reference client and the seed of the Python SDK.
7. `sdk/python` (uv package `exchange-sdk`) is the client library: gRPC order
   entry, `SubscribeExecutions` drop copy, feed + `L2Book`, FIX client, the bot
   framework (`Bot`/`Context`/`BotRunner`), the log-derived leaderboard and the
   `compete` harness. `tools/` depends on it (editable) for `wire` and `fixclient`.
   `sdk/cpp/include/exchange_sdk/client.h` is the C++ equivalent (header-only).
   `bot_core.h` beside it is the network-free port of the bot framework (L2Book,
   Account, OrderCtx, the five hostable strategies, ws frame parser; tested in
   `tests/bot_core_test.cpp` without gRPC); `sdk/cpp/examples/bot_host.cpp`
   (`sdk_bot_host`) runs a group of them for `compete-week --host-impl cpp`.
   `fix_client.h` is the C++ FIX initiator (FixWire framing/sequence layer over
   `src/fix/fix_message.h`, FixClient on a socket) and `fix_bot.h` the port of
   botproc's FixTrader (tested in `tests/fix_bot_test.cpp`); the host runs kinds
   `fix` and `badfix` with `--fix host:port`, each on its own session.
   Change a bot rule in `bots.py`/`botproc.py` and `bot_core.h`/`fix_bot.h` together.
   compete-week records each day's CPU per process (`days[].cpu`: every venue
   process over the day, each host, single bots by kind, and the hot spot) and its
   busy cores from /proc/stat each monitor pass (`days[].cpu_busy`: median, p90,
   max, cores; `over_limit` when the median passes `CPU_BUSY_LIMIT_SHARE` = 0.9 x
   the CPU count, data and not an incident; `cpu_over_limit_days` lists them, in
   the week too). It marks a saturated runner; threads can queue below it (fan-out
   run 48158018505: RTT p99 4x at 2.0 of 4 cores busy). The 1-min load
   (`days[].load_1m`) is data only since 2026-12-08: it is not a CPU measure (19 to
   27 with 2.0 of 4 cores busy in that run). Days recorded before that keep
   `load_over_limit_days` (2 x the CPU count).
8. `src/server/replica.h` (`RaftHost`) runs `raft::Node` inside the server when
   `--replicas` is given: one loop thread owns the node, one sender thread per
   peer (unary `Raft.Step`, AppendEntries coalesced), append-only `raft.log` +
   `raft.meta` in the log dir. Submit on the leader returns at once and is
   finished from the Raft loop when its entry commits (`RaftHost::submit` takes a
   completion; its deadline is checked every loop pass); followers answer
   UNAVAILABLE with trailing metadata `leader`.
9. `src/exchange/market_data.h` derives L2 deltas, trades and snapshots from the
   event stream outside the core; `md_udp.h` frames them as `MDv1` UDP packets with
   gap detection, and the server fans the same updates out over a gRPC stream.
10. `src/auction/auction_server_main.cpp` is the RTB exchange (`proto/auction.proto`,
    OpenRTB-shaped): fan-out to bidders with the gRPC callback API under one
    deadline per call, per-bidder circuit breaker, then the `Auctioneer` under a
    mutex and an append-only log of the bids it saw; `bidder_sim` is the reference
    bidder (lognormal prices, configurable delay and hangs); `auction_loadgen`
    drives it, replays the log (`--verify-log`) and measures the core alone
    (`--inproc`). Binaries land in `build/src/server/` with the other gRPC targets.
11. `src/server/md_ws_gateway_main.cpp` is the external leg of the feed: it
    subscribes to every shard's `SubscribeMarketData` stream, keeps an L2 book per
    symbol, and serves websocket clients (RFC 6455 framed by hand, JSON per frame:
    snapshot_begin/snap/snapshot_end, then l2/trade/heartbeat); slow clients are
    closed at `--max-buffer-bytes`. No dependency beyond gRPC. `--writers K`
    (default 1): the main thread accepts and hands connection i to writer i mod K
    (thread `ws-write-<i>`, its own poll loop, handshake to live stream); the gRPC
    reader frames each update once and queues it to every writer under that
    writer's mutex, one wake per batch. Opt-in paths, defaults unchanged:
    `--writer-wait epoll` (Linux; one epoll set per writer, EPOLLOUT only while a
    connection has unsent bytes) and `--write-mode shared` (one writev of the shared
    frames per connection per batch, only the unsent tail copied; same 1009 cutoff
    rule as copy). `EXCHANGE_WS_WRITER_WAIT`/`EXCHANGE_WS_WRITE_MODE` set their
    defaults (run a whole suite on the new path); `EXCHANGE_TEST_WS_SNDBUF` is test
    only. Each writer prints per-pass stats at exit (`writer <i> passes ...`:
    wall, CPU, wake to first write, queue to wake, loop work, short writes), which
    mdfanout keeps as `ws_gateway.writer_stats`. Tests: `tools/tests/test_md_ws_paths.py`.

12. `src/itch/` is the ITCH 5.0 feed handler (header-only, library `itch`): `itch.h` parses
    framed messages in place (big-endian views, unknown types and bad lengths counted),
    `book.h` holds the order pool, the reference table (open addressing, backward-shift
    delete) and the two level containers (`SortedVecLevels` default, `MapLevels`),
    `handler.h` applies A F E C X D U per stock locate with the converter's anomaly
    semantics, `snapshot.h` is the per-stock digest the cross-check compares. Change the
    anomaly rules in `handler.h` and `itch.py` together or `itch-crosscheck` fails.
    `Handler<L, Obs>` takes an optional observer (hooks behind `if constexpr`, none by
    default); `truth.h`'s `TruthStudy` is the one used by `--truth` and `itch-truth`.

## Gotchas

- The id map starts small (since 2026-12-30): `BookConfig::initial_ids` = 1,024 orders (2,048 slots), while the
  order pool keeps `initial_orders` = 65,536. Every result committed before then ran with each book's id map built
  for 65,536 orders. On the server `--initial-orders N` sets both, so `--initial-orders 65536` builds books as
  before (ten_shards_cell.py/ten-shards.yml `--server-arg`/`server_args`, mem_per_order.py `--server-arg`,
  e2e_profile.py `--base-args`/`--change-args`); harnesses with no pass-through (e2e, m4_3shard, soak, compete-week,
  chaos, multihost) and the in-process tools (replay, book_h2h, handoff_bench) reproduce an older result at its own
  commit. The A/B and its evidence: `scripts/idmap_ab_job.sh --stage inproc|server [--only e2e]`,
  `scripts/idmap_ab_report.py build|check` (record `bench/results/idmap-ab-20261230.json`). A cost of the
  default: mem_per_order's slope at defaults includes each map's doublings (128.6 against 74.9 B per resting
  order at 24 books x ~39k; final RSS within 1%).

- Order-id namespaces: SDK clients use `(account << 48) | n` with account in
  1..65279; the FIX gateway uses `(0xFF00 | gateway_id) << 48`; synthetic flow
  from `gen-flow` uses small ids. Never mix a gateway and gen-flow on one shard.
- FIX CompID `A<n>` trades as account n (shares the SDK account space); other
  CompIDs get accounts from 0xFF01. The gateway reports fills on its resting
  orders hit by other front ends from a per-shard `SubscribeExecutions` reader,
  and fills its own orders aggressed from the `Submit` response; keep that split
  (maker ours and taker not -> drop copy) or fills get reported twice. Before a
  Cancelled/Replaced on a resting order it waits for the drop copy to reach that
  event's seq (`sync_drop_copy`), or a fill still in flight is lost. Its poll
  loop reads at most 8 KB per connection per pass; never drain one socket to
  EAGAIN there (a pipelining client starves every other session). Each pass reads
  sessions not yet logged on first (a Logon costs no Submit), then the rest
  round-robin until `--pass-budget-ms` (default 50) of work, so a new session's
  Logon waits at most one pass: the budget plus one 8 KB read's Submits, which
  still block the thread (`test_fix_logon_under_load.py`;
  `FIX_GATEWAY_TEST_SUBMIT_DELAY_MS` slows every Submit, test only). It also
  throttles each session (`--max-msg-rate`, default 1,000/s, burst 200; cancels
  have their own bucket, `--max-cancel-rate` 5,000/s, burst 1,000;
  BusinessMessageReject 35=j when exceeded) and drops a session whose unread
  replies pass `--max-out-bytes`, or whose message declares a BodyLength over
  `--max-msg-bytes` (64 KiB; refused at the header, the body never buffered); a
  test that pipelines on purpose passes `--max-msg-rate 0`.
  A new order whose `Submit` times out (`--submit-deadline-ms`) gets PendingNew
  (150=A) and its outcome from the drop copy (`watch_`/`pending_`); never turn
  that back into a reject, and never retry with the same engine id (the
  engine remembers only the last N to 2N - 1 accepted or fenced ids per
  symbol, `--id-history`, default 2^15, DESIGN.md 14.2; a Status query is how to
  settle one). `exchange_server` refuses an `--id-history` below
  `--peak-new-rate` x `--retry-window-ms` (defaults 2,000/s and 6 s, the FIX
  gateway's 3 x `--submit-deadline-ms`); raise both together with the gateway's deadline.
  Its duplicate check is free only while each id prefix (`id >> 48`) issues
  increasing ids; an id below its prefix's high-water mark costs a hash lookup. A timed-out cancel or
  replace is PendingCancel/PendingReplace (150=6/E), resolved from the drop
  copy through `watch_x_`/`pending_x_` with a stored copy of the request; a
  second cancel/replace of that order meanwhile gets 102=3.
- The server's `route_executions` routes each event to the owner the book
  reported for it (`EventSink::owners` through `RiskEngine::owners()`, an
  `OwnerSpan` valid for the last message only: `apply_locked` clears it before
  every message, and an owner is read only where `covers(i)` and `known`). The
  market-data builder reads the same span for the side, price and remaining of
  the order an event touches; neither keeps a per-order copy any more (DESIGN.md
  16). A Rejected for a Cancel/Replace of a resting order carries that order's
  owner; a risk reject of a Replace is outside the span and looks the original
  up in the book. Fills on resting orders reach their owner only through
  `SubscribeExecutions`. Submit responses only carry the caller's events.

- Pre-trade risk (`src/exchange/risk.h`) sits in front of the engine in both the
  server and `replay`; its rejects (RejectReason 8..11) are in the event log, so
  replay a risk-enabled shard's log with the same `--max-*` flags or the hash differs.
- A shard server rejects symbols it does not serve (`shard_owns`, `types.h`) as
  UnknownSymbol and logs them, so a shard's log replays only under its layout.
  The server writes it, with the id history N, to `<log-dir>/shard.meta`
  (version 2; it refuses a dir written under another layout or N, or a version 1
  meta that did not record N); `replay` reads the file beside its input and
  refuses `--shard/--shards/--symbols/--id-history` that contradict it. A bare
  `input.bin` copied without it needs those flags. `exchange_server` disables
  SO_REUSEPORT, so a second server on a taken port fails to bind (gRPC would
  otherwise share the port on Linux and hand it another shard's connections).
- Order ids are client-assigned and must be unique per symbol; 0 is reserved.
  Replace carries a NEW id in `order_id` and the resting one in `orig_order_id`.
- Changing any matching rule means changing `tools/exchange_tools/refbook.py` too,
  then regenerating `fixtures/flow_20k.events.sha256`. CI fails until both match.
- Trades print at the maker price; self-trade cancels the resting order.
- Pacing needs >= 200 controller steps per day (`pacing_interval` <= 0.5% of
  `auctions_per_day`) and cannot pace a budget worth a few impressions to 1%.
  Bids are capped at the remaining budget, not rejected; tests assume that.
- googletest (when no installed GTest is found: Linux CI, the image) comes from
  `cmake/fetch_deps.cmake`: URL + SHA256, 5 tries with backoff, into
  `EXCHANGE_DEPS_CACHE` (CMake var; env of the same name is its default). CI
  caches `.deps-cache` (actions/cache), the Dockerfile fetches in its own layer
  for test builds. Bump a dependency there, not in CMakeLists.txt.
- The Dockerfile copies `sdk/cpp`, `tests` and `fixtures` because the build
  stage can build the tests (`scripts/ci-local.sh` passes `EXCHANGE_BUILD_TESTS=ON`);
  a new top-level `add_subdirectory` needs a matching `COPY` or the image build fails.
- Never push to main without `scripts/ci-local.sh` passing: macOS/Clang passing
  says nothing about GCC (`-Wsign-conversion` on `uint64_t` vs `unsigned long
long`, `-Wformat-truncation`) or the Docker build context. Iterate on a branch.
- gRPC market data streams share one `MdLog` (`src/exchange/md_log.h`); a stream
  more than `--md-queue-max` entries behind (default 4,096, every symbol's entries
  count) or following a restored state ends with flags = 1.
  `SubscribeMarketData` is a raw callback method (`src/server/md_publisher.h`):
  `--md-fanout-threads` senders (default 2); sender 0 alone reads MdLog and
  encodes each entry once into the shared `MdFanoutRing`, then wakes the others
  (only if they have streams); with no stream on any sender it does not read MdLog
  at all (waits on `idle_cv_` until a subscription registers, then reads the
  backlog or restarts the ring at the oldest entry on Overrun), so no subscriber
  means no sender wake per order; every sender writes the shared slices to its own
  streams, one write in flight per stream; the first subscription goes to
  sender 0. StartWrite/Finish run with the stream's lock released, and a stream
  is deleted only by its sender's thread after OnDone.
  `EXCHANGE_TEST_MD_STALL_FILE` names a file whose presence holds every sender
  (no reads, no writes, no heartbeats; test only; `tools/tests/test_md_stream.py`).
  `EXCHANGE_MD_TRACE_FILE` makes the server write per-entry fan-out timings at
  exit (CSV; `md_fanout --trace` is the client half, `scripts/md_trace_report.py`
  joins them, `scripts/md_trace_profile.sh` is the runner study, `CONFIGS=ab`
  with `BASE_SERVER` for a base/change A/B). Sender threads are named `md-send-<i>`;
  `scripts/md_write_profile.sh` profiles them with perf on a runner. Diagnostics only.
  The shard's UDP feed (`--md-udp`) makes its sendto calls on the order path,
  under `mu_`, by default (`--md-udp-publisher inline`). `--md-udp-publisher
thread` hands them to `AsyncUdpPublisher` (`src/exchange/md_udp_async.h`, thread
  `md-udp-pub`): the order path copies each publish into an SPSC ring under `mu_`
  and returns; the ring is single-producer, so every `publish` must stay under
  `mu_`. A full ring makes the order path wait, never drop. Order RTT p50 fell to
  0.18-0.43x with the thread but fan-out p99 rose 1.10-1.25x at 1,000 loopback
  subscribers, hence inline stays the default
  (`bench/predictions/2026-12-11-udp-publisher.md`). `EXCHANGE_TEST_MD_UDP_DELAY_US`
  sleeps before every publish on the sending thread (a slow sendto; test only).
  `EXCHANGE_MD_UDP_TRACE_FILE` makes the shard's `UdpPublisher` write one row per
  publish at exit (sendto wall start/end on steady_clock, packets, thread CPU,
  `t_enq_ns` = the order path's hand-over, so the report's `queue` stage);
  `md_fanout --udp-passes` logs each UDP reader wait; `scripts/udp_cost_report.py`
  joins them with `--trace`, and `scripts/udp_cost_profile.sh` is the runner study
  (`bench/predictions/2026-12-11-udp-cost.md`; `CONFIGS=pub` for the publisher
  A/B, scored by `scripts/udp_publisher_score.py RESULT.json`). Diagnostics only.
- exchange_server has NO sync gRPC method (since 2026-12-11): mixing sync methods
  with a callback one (PR 84 to then) made gRPC 1.51 hold a sync reply ~90 ms about
  once a second whenever no callback call was active (9 of 1,000 SDK Submits at
  100/s with no subscriber; replicated shards 14-18 over 20 ms;
  `bench/predictions/2026-12-11-no-sync-grpc.md`). The Exchange service derives
  from `ExchangeCallbackBase` (every method `WithCallbackMethod_*`, md raw); Raft is
  `Raft::CallbackService`; no reflection plugin. `serve()` exits 1 if a registered
  service has a sync method, so a new rpc needs its `WithCallbackMethod_` added to
  `ExchangeCallbackBase`. Never block a callback thread: a replicated Submit
  finishes from the Raft loop; the `EXCHANGE_TEST_SUBMIT_DELAY_*` hook sleeps on
  its own thread. `SubscribeExecutions` is `ExecStream` (one write in flight; a
  heartbeat thread sends an empty batch to streams idle 200 ms, checked every
  50 ms; StartWrite/Finish with no lock held, because StartWrite can run
  OnWriteDone inline). The startup line ends `callback API only`.
  `tools/tests/test_no_sync_methods.py` (both kinds of shard: no SDK Submit over
  20 ms at 100/s with no subscriber in at least one of up to 4 rounds of 5 s; the
  stall hits every round. With `CI` or `GITHUB_ACTIONS` set it always runs and prints
  `paced stall test ran: N rounds (<kind>)`; elsewhere it skips, with the load and
  the limit in the reason, when the 1-minute load is above half the core count (so in
  `scripts/ci-local.sh`'s Docker step too, which does not set CI): a
  loaded Mac's scheduling delay alone put Submits over 20 ms in all four rounds in
  5 of 9 runs at load 8.1 to 17.2. Limits: a stall that clears in any one of the
  four rounds passes, and a local run on a loaded machine does not judge at all; on
  Linux no `grpcpp_sync_ser` thread) and
  `test_submit_stream.py` run in CI's gRPC job. On the callback path order handling
  runs on gRPC's callback threads (2 `nexting_thread`s on Linux gRPC 1.51), shared
  with the market-data streams, and blocks one on `mu_`.
- `scripts/server_cpu_breakdown.py` (Linux runners, perf) splits the server's CPU
  per order into gRPC, protobuf, kernel network/scheduling/other, matching, risk,
  market data, logging and glue by call stack (`--call-graph fp`: build with
  `-DCMAKE_CXX_FLAGS=-fno-omit-frame-pointer`); its rules are tested in
  `tools/tests/test_server_cpu_breakdown.py`. Inlined code counts toward its caller.
- Binary order entry (`src/server/binary_entry.h` wire, `binary_server.h` loop): a
  worker reads at most 64 KiB per connection per pass and applies that batch under one
  hold of `mu_` through `apply_locked`; never drain a socket to EAGAIN there. A
  connection with over 1 MiB unsent is not read until it drains. The response body
  is the engine's Event bytes, so a change to `Event` changes the wire (and the test
  comparing responses with `events.bin` catches it). The gRPC test delay hooks do not apply.
  On a replicated shard (DESIGN.md 17.2) the worker hands a read to
  `RaftHost::submit_batch` and returns; answers come from the Raft loop through
  `BinaryServer::finish`, released in request order per connection (`Ordered`), and a
  follower answers a status frame (NotLeader + leader index) at once. A Timeout status
  (`--binary-commit-timeout-ms`) is outcome unknown, never a reject: resend the same id.
  A half-closed connection stays open until every started request is answered; never
  close on EOF while `Ordered` has requests in flight (loadgen half-closes after its
  last send). The Python client is `exchange_sdk/binentry.py` (tools re-exports it).
- loadgen's `errors` = requests never answered with events (stream mode counts every
  order after a failed stream's last answer); `status_frames` and `streams_failed` are
  separate and also make loadgen exit 1. In binary mode `--binary-stall-s` (default 30)
  is also each connection's send timeout: a send that moves nothing that long (a server
  that stopped reading) gives up on the connection, names the target on stderr and counts
  in `binary_send_stalled_connections` (exit 1); it no longer blocks the sender for ever. On a 4-vCPU runner a 3-replica group at the
  default 5 ms Raft tick loses its leader under 25,000/s; replicated latency is
  measured at `--raft-tick-ms 50` (the tick gates heartbeats and elections only,
  DESIGN.md 17.2), with `elections_during_run` on every e2e row.
- md_ws_gateway: each writer's poll loop takes its newly handed connections at the
  top of a pass, and only connections that were polled are read in that pass (a
  connection handed over mid-pass has no pollfd until the next one). A closing connection (slow-consumer
  cut, close echo, socket error) is flushed on POLLOUT (EPOLLOUT under `--writer-wait epoll`) like any other and closed once its buffer, the
  close frame, is out; its client's input meanwhile is read and dropped (a FIN stops the reads, the
  flush goes on). Before 2026-12-25 only the next batch's flush sent it, so with the upstream
  silent it never went out and the writer spun on POLLOUT/POLLERR (`test_md_ws_slow_consumer.py`,
  which silences the shard with `EXCHANGE_TEST_MD_STALL_FILE`; `EXCHANGE_TEST_WS_SNDBUF` sets
  SO_SNDBUF on every client socket, test only). On SIGTERM run() cancels each reader's open
  call through `CancelSlots` (`src/server/cancel_slots.h`, gtest `CancelSlots.*`): a reader holds
  its ClientContext with a guard declared after it, and a hold after the stop cancels at once;
  before 2026-12-25 a shard that was up but silent held the shutdown for ever.
  Websocket tests must use a second account for
  the aggressor or self-trade prevention cancels the resting order instead of trading.
- Auction exchange: bids are sorted by advertiser before the auction because
  arrival order is not reproducible; the log records that order, so `--verify-log`
  replays it exactly. A bidder's connection setup counts against `tmax`; the
  exchange starts connecting at registration, and the Python test waits for a
  bidder to be ready before registering it.
  `auction_server` has no sync gRPC method (since 2026-12-15, DESIGN.md 11.2):
  `Auction::CallbackService`, no reflection plugin. Its start-up
  `has_synchronous_methods()` check cannot fire for that class (every method,
  new ones too, is a callback method); the Linux `grpcpp_sync_ser` test is the
  real check. Each auction is a `PendingAuction` settled exactly once
  (`claim()` under its mutex) by the last bidder callback, the `DeadlineTimer`
  thread (deadline + 5 ms, weak pointer) or the handler; `TryCancel` runs with
  no lock held (a precaution: an inline callback would take the auction's
  mutex, not confirmed to happen), and nothing blocks a callback thread.
  `AUCTION_TEST_RPC_DEADLINE_EXTRA_MS` (test only) moves the bidder RPC
  deadlines later so the timer settles with calls open
  (`tools/tests/test_auction_deadline_timer.py`); `bidder_sim` returns early
  when its call is cancelled and reports `N cancelled` at exit.
  `scripts/auction_ceiling.py --verify-log` replays the server's log after the
  gRPC rounds; `scripts/auction_callback_ab_report.py build|check` scores the
  callback A/B.
  Binary auction entry (`--binary-port`, `src/auction/auction_entry.h` on
  `BasicBinaryServer<Codec>`): a read batch runs under one hold of the locks
  through `run_locked`, the same deterministic part `settle` uses; change one,
  change both. It serves in-process bidders only (the server refuses `--bidders`,
  `RegisterBidder` fails). `counters.json` in the log dir is written at exit; the
  server's binary port also counts readiness probes as connections.
  `auction_loadgen --mode binary` fails a stall instead of hanging: a send that moves
  no bytes for `--stall-timeout-ms` (default 10,000) prints the target on stderr
  and ends the run with exit 1 (`send_stalled` in its JSON); the reader waits the
  same time from the end of sending for answers, and runs until the sender ends, so a
  reset connection is named by the sender's failed send, never a stall.
- `-Werror` with `-Wconversion -Wsign-conversion` is on. Cast explicitly.
- Never commit `bench/*.bin` (gitignored); `bench/results/*.json` are committed.
  `site/` is generated (gitignored); the Pages workflow rebuilds it from the
  committed JSON on every push that touches `bench/results/` or `site.py`.
- `scripts/ci-local.sh` needs the Docker daemon up (`open -a Docker`); a
  "Killed: 9" on the docker build step means the daemon went away, not a
  compile failure. Capture its exit code directly, never through `| tail`.
- README numbers: the bench and e2e blocks come from `uv run bench/e2e
  --update-readme`, the other generated blocks from `uv run readme-check
  --update`; never edit a block by hand. Every other number in README prose needs
  a `readme-numbers.json` entry: `measured` (JSON file + path, value checked),
  `computed` (count, sum, min, max, median or arithmetic over committed results;
  `evaluate` in readme_check.py), `quoted` (text in a committed file: a frozen
  prediction or verdict, a script, a config; a verdict figure is labelled as the
  verdict's) or `literal` with a `kind` (date, name, label, target, config, or
  `unsourced`: no committed source yet) and a `reason`. The unsourced count must equal
  `unsourced_literal_ceiling` (the checker enforces equality; reviewers hold it
  to lowering only, in the same commit).
  site.py page text uses `site_literal`. Rounding goes against the engine
  (`favourable` high, low, small, or none with a reason). Histogram percentiles:
  our own latencies print the bucket upper edge, rounded up (`upper_edge`, low);
  comparators, baselines and controls the lower edge, rounded down (`lower_edge`,
  high); tick histograms use `tick_upper_edge`/`tick_lower_edge`. That is the
  rule for the headline table and for new or changed figures; sections under a
  resolution sentence ("... are histogram bucket lower edges") and a frozen
  verdict's or scorer's own readings still print lower edges and say so. Every
  figure on a percentile field also needs an `instruments` declaration
  (`check_instruments`). Check from `tools/` with `uv run readme-check` and
  `uv run pytest -q tests/test_readme_*.py tests/test_histogram_edges.py`.
  Two more rules per README paragraph (each list item counts as one): numbers
  from results on different CPU models need a `cross_machine` entry whose `label`
  text is in the paragraph and whose `models` list covers every model there; a
  number from an md_fanout cell whose order sender kept under 95% of the offered
  rate needs the word "sender-saturated" there, not negated ("not
  sender-saturated" does not count; its latency is the sender's backlog). A
  number's CPU is `readme_check.cpu_models_at`: the nearest CPU key (`cpu`,
  `cpu_model`, `cpu_brand`, `chip`) on its JSON path, else the CPUs of the run a
  summary names (`"run": id`), else every CPU in the file. Result writers record
  `cpu_model`; mdfanout records `achieved_rate` and `sender_saturated`, and a
  saturated row never meets the target. "0 problems" does not mean every
  comparison was checked: result files with no CPU model are not compared (87 of
  the 121 under bench/results on 2026-12-10, 32 of the 49 the README cites; older
  chaos/soak/compete-week results). Keep labels honest: the checker sees that a
  label is there and not negated right before it, not that it is true.
- Never benchmark while anything else heavy runs (other sessions' builds, Docker,
  kind). Check `uptime` first; the scripts record the load average and flag
  results taken above 10 (the core count) as lower bounds.
- FIX session layer: a sequence gap sends one ResendRequest and drops the
  out-of-order message (the counterparty resends); too-low without PossDupFlag
  is Logout. Admin messages are not stored, so resends gap-fill them.
- Raft snapshots: the server images its whole state machine every
  `--snapshot-every` applied entries (books in queue order, risk accounts, the
  feed's last seq, event seq, log lengths; `src/exchange/shard_image.h` over
  `state_io.h`, fail-closed reader; L2 levels are rebuilt from the books) into `raft.snap`, then rewrites `raft.log` from a base header. A
  restart from its own snapshot truncates `input.bin`/`events.bin` to the lengths
  the image recorded; a follower that installs the leader's image starts a new
  log segment and writes `logs.base` (messages, events before it), so its logs
  are a suffix. The replaced segment is dropped unless the server runs with
  `--keep-history` (then it stays as `input.<base>.bin`/`events.<base>.bin`);
  the chaos harness always passes it and `chaos.verify` stitches the history
  from every replica's segments, failing on a gap. Compare only after
  `Info.commit_index` agrees.
  Anything added to the server's state machine must go into `shard_image.h`
  or a restored replica diverges (`tests/state_image_test.cpp`), and into
  `apply_state` (`src/exchange/shard_state.h`), not `apply_locked`, or the image
  thread's copy diverges: images are made off the Raft loop from that copy
  (DESIGN.md 17.3; `--image-on-loop` is the old path), and
  `EXCHANGE_TEST_IMAGE_VERIFY=1` checks each one against the live state. That
  thread also publishes `raft.snap` before the loop compacts, so `raft.snap` can
  be ahead of `raft.log`'s base. Without `--raft-fsync` the file store syncs
  nothing and renames nothing over an existing file: the old `raft.snap` or
  `raft.log` is renamed aside (`raft.snap.old`, `raft.log.old.<n>`), the new one
  into the free name, and `load()` mends a stop in between (DESIGN.md 17.4;
  `--raft-rename-over` is the earlier path, for A/Bs). Replicas replicate
  pipelined (DESIGN.md 17.5): the node sends a peer entries without waiting
  for its answers (`raft::Config::pipeline`, off by default in the simulator;
  ctest `RaftSimPipelined` runs the simulator tests with it on), and the host
  sends them, merging what is queued (`src/raft/outbox.h`), over one plain TCP
  connection per peer (DESIGN.md 17.7; the default since 2026-12-16) or with
  `--raft-transport grpc` on one `Raft.Pipe` stream per peer.
  `--raft-stop-and-wait` is the earlier path, for A/Bs; a replicated test that
  depends on the path takes `REPLICATION_PATHS` (tcp, grpc, stop-and-wait) or
  `TRANSPORTS`. The test `Cluster` gives every replica `--raft-tcp` on free
  ports (`raft_tcp=False` leaves it to derive port + 1000); chaos and chaos-soak
  take `--raft-transport`, and the soak's partition drops both ports. A build
  before 2026-12-16 has no TCP listener: a test or deploy mixing it with a new
  build gives the new one `--raft-transport grpc` (`test_mixed_versions.py` does). A
  stopped follower now catches up from what was already written to its socket:
  a test that needs an image install passes `--raft-pipeline-window 8`, and
  one that needs a stream write to block sets `EXCHANGE_TEST_SMALL_WINDOWS=1`
  (`EXCHANGE_TEST_NO_PIPE=1` makes a replica refuse `Pipe` like an older
  build; `EXCHANGE_TEST_PIPE_STUCK_MS` sets how long a write may be stopped
  before the loop cancels it, 100 ms otherwise). `Info.step_calls` counts
  unary Step calls: none on a pipelined group but images. Replicas take
  their images at different indexes (`--image-phase`, `raft/image_schedule.h`):
  never assert that replicas share a `snapshot_index`. The image
  version is its magic: `EEXIMAG3` is written; `EEXIMAG2` (builds before
  2026-12-10, with per-order market-data and ownership records) is read through
  a checked migration, and `--image-version 2` writes it for a rolling upgrade
  (upgrade followers first: an old build refuses a v3 image and exits 3).
  `tests/legacy/` holds frozen copies of the old builder and writer; never edit them.
- `raft.log` records are term|len|crc32c|payload (`src/raft/raft_log.h`). A torn
  last record is dropped on restart; a bad checksum mid-log makes the replica
  exit 3. Logs written before the checksum (2026-12-03) do not load: delete them.
  `--raft-files v1|v2` (default v2 since 2026-12-24, `ReplicaConfig::raft_files`) picks the store:
  v1 is `raft::files_v1::FileLogStore` (`src/raft/files_v1/`, main's v1 store and
  formats frozen; never edit beyond the v2-dir refusal, exit 3) and v2 is
  `raft::FileLogStore`. v2 became the default after the NVMe A/B scored it a net win;
  tests of v1 behaviour pass `--raft-files v1` (`V1_FILES` in test_replication.py;
  `FILES` runs v1 by its flag and v2 as the default, `on_v2(files)` tells them apart),
  and `test_the_default_raft_files_are_v2` pins the default. Reproduce paths keep v1,
  the arm of every result before 2026-12-24: chaos/chaos-soak default `--raft-files v1`
  (always passed), soaks.yml `raft_files` input (default v1), e2e_profile pins v1 on a
  replicated arm that names no `--raft-files`; pass v2 to run the default.
  The v2 files (DESIGN.md "Raft files, v2"): `raft.log` has a
  4096-byte `EXRLOG02` header, records from byte 4096, and stays preallocated with
  written zeros (a zero record header ends the data; torn bytes are zeroed at load,
  never truncated); `raft.meta` is two 4096-byte checksummed slots written in place
  (`src/raft/raft_meta.h`). Appends and term saves are pwrite + fdatasync, never a
  rename or dir fsync; never `fallocate` the log (unwritten extents bring the journal
  commit back). The extender writes most zeros (the loop only on a no-spare rewrite,
  a rewrite outgrowing its spare, an append past the headroom, and at load): it grows the live file in
  256 KiB chunks under the append lock (a wait for one is an extension stall) and
  builds a spare under `raft.log.spare.tmp` (only from spare state None; never
  open a path the loop may hold) and renames it to `raft.log.spare`, which the next
  rewrite takes (state Taken), fills and renames into place (not
  on `--raft-rename-over` without fsync: ext4 flushes a file renamed over another
  inside rename(), on the loop). The extender also closes a replaced raft.log
  (`close_later`): closed on the loop before the rename, its last reference went in
  rename() and ext4 freed its preallocated blocks there (0.5 ms a rewrite). A new
  replica writes `raft.log` before `raft.meta` (an old build must meet the v2 log).
  v2 converts v1 files on first start; a v1 server refuses v2 files ("raft.log is
  a v2 file ...", exit 3) and an older build a v2 log ("raft.log fails its checksum
  ...", exit 3). Test hooks: `EXCHANGE_TEST_KILL_POINT=
  name[:n]` (abort at a write point, names in `kill_point_names`),
  `EXCHANGE_TEST_EXTEND_DELAY_MS`, `EXCHANGE_TEST_LOG_STEP_BYTES`. Python readers of
  raft.log go through `raft_log_scan` in `test_replication.py` (both versions).
- `RaftHost` keeps its Raft state through `raft::LogStore` (`src/raft/log_store.h`):
  `persist()` works out what changed and calls `save_meta`/`save_snapshot`/
  `replace_log`/`append`. The files are `raft::FileLogStore`
  (`src/raft/file_log_store.h`, no gRPC, tested in `tests/log_store_test.cpp`);
  another store goes in through `ReplicaConfig::store`. A store ends the process
  when it cannot keep a change; never make one return an error the host ignores.
- `--raft-fsync-async` (`raft::Config::durable_acks`, on exactly when the store's
  `trailing_durability()` is true): the loop writes appended entries, the file
  store's `raft::LogSyncer` thread fsyncs them, and only durable entries are
  acknowledged or counted by the leader for itself. `set_durable()` is called at
  the start of a pass only, while the log is what the last `persist()` wrote;
  `replace_log()` tells the syncer first (`LogSyncer::replaced()`), so a sync of
  the old file counts for nothing. Anything new that truncates the log must lower
  `durable_index_` too. `EXCHANGE_TEST_FSYNC_DELAY_FILE` names a file holding the
  milliseconds each such fsync sleeps first (test only; read at every fsync).
- Raft pre-vote is on (`raft::Config::pre_vote`): a restarted or partitioned
  replica does not bump the term, so tests may assert term stability. `PreVote`/
  `PreVoteResp` are appended to `MsgType` because the wire carries the raw
  number; never reorder that enum.
- Bot `Account` state is fed by two threads (Submit responses and the drop copy),
  so `apply` takes a lock, dedupes on (symbol, seq) because seq is per shard, and
  counts fills on orders already replaced/cancelled (the response path can run
  ahead). BotRunner waits on drop-copy heartbeats, not sleeps: one per stream
  before trading (subscribed), two after the bots stop (drained). compete's
  `fill_mismatches` must be empty; CI asserts it.
- Every gRPC server here (exchange_server, auction_server, bidder_sim) accepts its
  own connections: `exchange::net::OwnListener` (`src/server/own_listener.h`) binds,
  accepts and hands each socket to gRPC through `AddExternalConnectionAcceptor`,
  whose per-connection handling closes a socket it cannot use and leaves the
  listener running (that is what keeps the server accepting; OwnListener's own
  drop of sockets without a peer address is only a pre-check). Order matters:
  `start()` after `BuildAndStart()`, `stop()` before `Shutdown()` (gRPC leaks a
  socket handed over outside that window). Never go back to `AddListeningPort`:
  gRPC's EventEngine listener (1.85.4, macOS) stops accepting for good after one
  connection reset before accept (`tools/tests/test_listener.py`; a Raft follower
  stopped 120 s never rejoined, `scripts/pause_rejoin.py`). Linux gRPC 1.51 (CI, the
  image) was not affected. A new gRPC server uses OwnListener and joins that test.
- Every server installs its SIGINT/SIGTERM handlers before it binds a port (since 2026-12-25),
  and after any start-up wait that can last without bound (exchange_server: RaftHost's state load
  through the rkv store), so no port is open while a signal still kills the process and a signal
  during that wait still does. Harnesses SIGTERM as soon as a port connects. A new server does
  the same and joins `tools/tests/test_server_stop.py` (`--test-delay-*-bind-ms`, test only).
- Every gRPC client of the venue caps its reconnect backoff (100 ms initial, 500 ms
  max): `src/server/channel_args.h` for C++, `exchange_sdk.client.CHANNEL_OPTIONS`/
  `channel()` for Python. gRPC's default (1 s x1.6 up to 120 s, shared by every
  channel to the address) left a restarted shard or replica unreachable for 5 to 7 s
  after 10 s down (tools/tests/evidence/reconnect_backoff.md). A new client channel
  uses these args; replica-to-replica channels keep their own (replica.h).
- Never measure failover under `taskpolicy -b`: replicas inherit background QoS and
  the 5 ms Raft ticks get coalesced (failover median ~1 s instead of ~80 ms).
- Chaos failover = SIGKILL to the first success of a call that STARTED after the
  kill (`chaos.failover_ms`). Each kill also records `election_ms` and, after the
  restart, `client_backoff_ms` (the client's own channel vs a new one). Runs
  recorded before the failover definition (no `failover_definition` key) include
  old-leader acks of ~0.1 ms; the site drops those with a note.
  `extra_elections.between_kills` counts terms no kill explains (pre-vote's job).
- `exchange_tests` links Homebrew's gtest, which is not built with ASan. A
  `std::vector<std::string>` instantiated in code the tests compile makes the macOS
  ASan build abort in gtest's JSON test listing (container-overflow: our
  instrumented `__vallocate` poisons, gtest's uninstrumented copy fills). Use
  another container there (bot_core.h logs are a deque); Linux libstdc++ is unaffected.
- `--warmup` runs in `replay` use a fresh EventSink; sequence numbers must start
  at 1 in every measured run or the determinism hashes drift.
