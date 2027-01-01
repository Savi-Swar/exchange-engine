# Decisions: ITCH feed handler and tick-to-trade path

Design and research choices for the ITCH 5.0 handler (DESIGN.md 19) and the work
that follows it: the queue truth check, the SPSC ring A/B, the tick-to-trade
harness. Each entry gives the default the code uses, the alternatives, why, and a
line for Savi's sign-off. Work proceeds on the defaults; a changed decision gets a
dated note under its entry, not an edit of the original text.

Facts the choices rest on come from the Nasdaq BX TotalView-ITCH 5.0 file of
2019-12-30 (`data/`, not committed), measured by the handler itself
(`itch_handler --facts`, committed as `bench/results/itch-facts-bx-20261224.json`;
the peak from the benchmark JSON):
29,156,757 messages; 7,380 stocks with prices; references from 2 to 89,116,748,
not increasing (4.2M of the 14.0M orders created had a lower reference than the one
before); at most 76,126 orders live at once and none at the end of the day; a
stock's price range over the day is 602 cents at the median and 12,044 at the 99th
percentile, and 14 stocks range over more than 65,536 cents; 78,279 orders (adds and replaces) are priced off the penny.

## D1. Which stocks get a book

- **Default:** every stock in the file (every locate with an add).
- **Alternatives:** a chosen set (`--top N`, `--symbols`), with every other stock's
  book messages counted and not decoded; the 24 stocks the converter covers.
- **Why:** the deliverable is every symbol, and a whole-day number over every stock
  is the honest throughput figure. The chosen-set mode gives a 10-book row of the same
  shape as poenitens-42's cited figure (D10); it is labelled wherever it is used.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D2. Price levels: sorted vector, not an array by price offset

- **Default:** per side, a sorted vector of {price, level index} with the best price
  at the back. A lookup scans 8 entries from the best end, then bisects.
- **Alternatives:**
  - a dense array by price offset with a bitmap, as the engine's `ArrayLevels`;
  - `std::map` (built: the reference arm);
  - a hash of price to level plus a separately tracked best price.
- **Why:** prices are raw 1/10000 dollars with sub-penny orders, and 14 stocks range
  over more than 65,536 cents in the day (the engine's dense window; 12,044 at the 99th
  percentile). So a per-stock dense array needs a moving
  window and a fallback, which is the complexity a sorted vector avoids. Books are
  shallow and the work sits near the touch, so the scan usually ends within a few
  entries.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D3. Reference to order: open addressing, sized from a cap

- **Default:**
  - linear probing with Fibonacci hashing and backward-shift deletion (no tombstones);
  - 2^18 slots to start (4 MB), doubled at half load, every doubling counted. The BX
    day never doubles: peak 76,126 live against 131,072 at half load.
- **Alternatives:**
  - a direct array by reference: 89.1M entries, 2.1 GB at 24 B, for 1.8 MB of live orders;
  - identity hashing (`ref & mask`): tried once, informally, on a loaded machine, and
    within the run-to-run spread; it also degrades on patterned references;
  - `std::unordered_map`;
  - sizing from a first pass. That costs a second pass, and a cap does the job,
    because doubling is counted and is 0 on the day.
- **Why:** the live set is small and the references are sparse, so a small table
  stays cache-resident and a direct array would not.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D4. The order record and queue position

- **Default:**
  - 24-byte pooled orders: price, shares, level, prev, next, locate, side;
  - a LIFO free list, so freed slots are reused while still cached;
  - each level's queue is a doubly linked FIFO in Nasdaq's time priority;
  - queue position (orders and shares ahead) is a walk towards the head;
  - each order's reference sits in a side array, written on add and never read on
    the hot path.
- **Alternatives:**
  - the reference inside the order (32 bytes);
  - running shares-ahead counters per order, which cost O(level) on every
    execution and cancel.
- **Why:** project B needs exact queue position per order, but only when it asks.
  The walk is O(orders ahead), and the hot path stays 24 bytes.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D5. Untracked stocks are skipped before decoding

- **Default (only when a set is chosen):** a 64 KiB per-locate flag is checked after
  the type count; book messages of other stocks are counted in `untracked`.
- **Alternatives:** decode then drop (what poenitens-42 measured as its next cost).
- **Why:** the locate sits at a fixed offset in every message.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D6. Input: the whole file in memory before the clock starts

- **Default:** read the file and gunzip it (zlib, optional at build time) into one
  buffer, then time the walk over it.
- **Alternatives:**
  - stream through the decompressor (what the converter does);
  - `mmap` a plain file.
- **Why:** the number should be parsing plus books, not gzip or the disk. A live feed
  has no gzip; the handler's `feed()` already takes arbitrary chunks and leaves a
  partial frame for the caller, which is what the UDP path in step 4 needs.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D7. Anomalies are counted, never fatal, with the converter's semantics

- **Default:**
  - an unknown type byte or a wrong length is counted and skipped by its framing;
  - unknown and duplicate references, zero-share messages, executions over the
    shares left (clamped), and a locate that is not the order's are counted per type;
  - the duplicate check comes before the zero-share check; a replace onto a live new
    reference is skipped. All of this follows `itch.py`, with these differences:
  - a reference of 0 counts as a duplicate, because it is the table's empty key and
    Nasdaq references start at 1 (the converter accepts it);
  - a replace to 0 shares is `replace_to_zero` here and `zero_shares U` there; the
    cross-check adds the two.
  - The cross-check's anomaly test is one-sided: the converter's count, over its 24
    stocks, must not exceed the handler's over every stock. `cancel_to_zero` and
    `locate_mismatch` have no converter counterpart and are not compared.
- **Alternatives:** fail on the first anomaly (the converter fails on unknown types
  and lengths).
- **Why:** a feed handler must survive a bad message. Strictness belongs to the
  check, and the BX day has none of these anomalies (every counter is 0).
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D8. Cross-check against the converter: summaries at checkpoints, with a queue digest

- **Default:**
  - every 1,000,000 messages and at the end, compare each of the converter's 24
    stocks: live orders, shares and levels per side, best bid and ask, book messages,
    add orders, and a digest over each level's references, shares and queue order;
  - the converter's side is rebuilt from its own live-order dict, whose insertion
    order is the queue order;
  - whole-file per-type counts and timestamps are compared too.
- **Alternatives:**
  - compare only end-of-day counts: vacuous, because every book is empty at the end;
  - replay the converter's records through the engine and compare books: that
    measures the engine's queue disagreement (DESIGN.md 5.6), not the handler.
- **Why:** it compares the state an order-level consumer reads, at points where the
  books are full (27,563 live orders summed over the 30 checkpoints of the BX day),
  and it fails on a swapped queue (`test_the_digest_sees_queue_order`). It refuses a
  vacuous pass: a stock with no add orders, or no live order at any checkpoint, is a
  difference (`test_a_ticker_not_in_the_file_is_not_a_pass`).
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D9. Timing method on the M4

- **Default:**
  - each arm is a fresh process: load, 1 untimed pass, 5 timed whole-day passes;
  - arms alternate per round (vector, map, map, vector, then map, vector, vector, map);
  - the figure is the median of process medians; the noise floor is the spread of
    the process medians;
  - QoS user-interactive, P-core share recorded per pass;
  - start only in a quiet window (1-minute load under 1.5, no foreign 1 GB+
    process), then hold the HARD bench lock for the timed runs alone and run the
    harness at normal priority (`GUARDED_OWNER`); release by `rm`;
  - every process starts after a gate of at most 1.5 busy cores and a 1-minute load
    under 1.5 (120 s cap); load, swap, foreign CPU users, 1 GB+ processes,
    `pmset -g`, power, clamshell and the lock line are recorded before and after;
  - a process is flagged `contended` if the gate was not met or a foreign process
    held half a core or more (or 1 GB+) just before or after it; figures are given
    with and without the flagged processes;
  - the committed JSON keeps counts and the top three processes as categories with
    their CPU share (`CATEGORIES`: claude/session, build/compile, browser, docker/vm,
    system, other), never names, pids or paths, and `pmset`'s sleep-preventing
    processes as a count and categories; the named samples stay in `data/itch/`
    (gitignored). (Control, 2026-12-24: privacy.)
  - (2026-12-24, after Verifier 1 and Verifier 2: the first run held no lock, ran at
    nice 10 and flagged only 1 GB+ processes, so it said 0 contended beside foreign
    full-core processes. It is not committed.)
- **Alternatives:**
  - run without the lock at nice 10 (other lanes keep working, but the numbers are a
    busy desktop's);
  - per-message latency percentiles. The M4's counter ticks every 41.67 ns, longer
    than a message takes, so those wait for the x86 runners' TSC in step 4.
- **Why:** whole-pass throughput is resolvable on this clock, and the per-round
  pairing and both orders guard against drift.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D10. References for the handler's speed

- **Default:**
  - (a) the Python converter's own `_Converter.consume` on the same day in memory,
    for its 24 stocks (how it is used) and once for every stock;
  - (b) the same handler with `std::map` levels;
  - (c) poenitens-42/cpp-hft-project cited from its README, read 2026-12-24 at commit
    bcaa121: 99.0M msg/s, 10.1 ns/msg over the whole file, "full replay into 10
    books", Nasdaq BX 2020-03-02 (109,386,091 messages), Ryzen 7 7730U, one isolated
    core. The repository has no license, so it is cited, not built, run or vendored,
    and a same-hardware comparison is not possible. Its figure is shown as a cited
    reference with its own conditions, beside this handler's `--top 10` row with its
    conditions (another day, another CPU); no "faster than" and no ratio between them.
- **Why:** (a) is what the handler replaces, (b) isolates the level container, and
  (c) is the best public student figure.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D11. Data handling

- **Default:**
  - the BX file stays in the gitignored `data/`;
  - committed results carry aggregates only (message counts, timings, equal or not),
    never tickers, per-stock rows or orders (distributions over stocks, such as the
    price-range percentiles, name no stock);
  - per-stock cross-check detail stays in `data/itch/`.
- **Downloads:** Savi's relayed OK of 2026-12-24 covers free sample days from
  emi.nasdaq.com, including runners fetching `20191230.BX_ITCH_50.gz`. Each fetch
  is logged here (name, URL, size, sha256) and checked against the Mac copy's
  sha256 (below). This PR downloads nothing.
- **The Mac copy:** `20191230.BX_ITCH_50.gz`, 390,561,039 bytes, sha256 in
  `bench/results/itch-handler-bx-20261224.json` (`input.sha256`).
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). The signature takes no new data day: any day beyond D17's BX file and D30's one Nasdaq day needs its own OK (D17). New data days, money, accounts and public releases still need a specific OK.

## D12. Queue truth check: an observer on the handler, and a reachability join with the engine

- **Default:**
  - `Handler<L, Obs = NoObserver>` calls `before`, `linked` and `exec` on the observer
    behind `if constexpr`; `TruthStudy` (`itch/truth.h`) classes each E and C
    against the handler's queue (DESIGN.md 19.1);
  - `itch-truth` joins the handler's 24-stock execution sequence one to one with
    the converter's takers and the replay's event log, and classes each engine
    disagreement as direct, knock-on (through orders the divergence touched first,
    in event order) or other;
  - committed JSON holds counts only; per-execution rows and the sequence stay in
    `data/itch/`;
  - no prediction file: every figure is an exact count with no pass/fail band, and
    the classes were found on the day they describe. The result is labelled exploratory;
    a confirmatory day waits for a download OK.
- **Alternatives:**
  - (a) a copy of the handler with the study code inline (two handlers to keep in
    step);
  - (b) a runtime callback or virtual observer (a branch or indirect call on the
    timed path);
  - (c) re-running the engine with each order's hidden ranked price restored (ITCH
    carries no such price, so this cannot be built from the feed);
  - (d) pre-registering a band such as "at least 99% of executions on the first
    order" (the figure was already seen in step 1, so a band would not test anything).
- **Why:** the template keeps one handler and leaves the timed code unchanged (the
  same disassembly before and after the change), and the join uses only what the
  feed and the engine's log contain.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D13. The feed-path ring: the engine's SpscRing, against the strategy inline

- **Default:** the ring arm reuses `exchange::SpscRing` (`src/exchange/handoff.h`:
  fixed slots, Rigtorp-style cached indices on separate cache lines, power-of-two
  capacity, a busy-spinning consumer). The A/B is the strategy inline in the handler
  thread against handler -> ring -> a strategy thread on another physical core.
- **Alternatives:** a new ring written for the feed path; order entry ring vs mutex
  again.
- **Why:** the ring already exists and is tested, and ring vs mutex for order entry
  was measured on 2026-12-08 (`handoff_bench`, Xeon 6975P, ring round trip p50
  1.02 µs); what is new here is the cost of moving the decision off the handler
  thread.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D14. Stamps and the counter: rdtsc at six points, calibrated per run

- **Default:** `lfence; rdtsc` (`src/itch/tsc.h`) at packet received, message start,
  book updated, decision made, order encoded and order sent; the rate from 5
  windows of 200 ms against `steady_clock` (mean rate, worst-window residual); the
  run records `constant_tsc`, `nonstop_tsc`, `tsc_known_freq` and the clocksource
  and is void without invariant TSC or with a residual above 0.2%. Transport is
  MoldUDP64 over loopback UDP (`src/itch/mold.h`), one packet every 20 µs, whole
  messages up to 1,400 bytes a packet.
- **Alternatives:** `clock_gettime` (slower, coarser on some VMs); `rdtscp`; a NIC
  timestamp (no NIC on a hosted runner); replaying at the file's own timestamps
  (bursts would measure queueing, not the path).
- **Why:** rdtsc is the cheapest stamp with sub-ns resolution and is the instrument
  HFT readers expect; a fixed gap keeps the handler from queueing so each stamp
  pair measures work, not backlog.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D15. Toy strategy: one stock, one tick inside, cancel-replace

- **Default:** watch the stock with the most adds (chosen in the run, never named);
  on a best bid or ask price change, bid one tick inside if the spread is at least two
  ticks, else join the bid; 100 shares; the first order is new and every later one a
  replace; a 32-byte order sent back over a second UDP socket.
- **Alternatives:** a strategy per stock; a signal model.
- **Why:** its own time is small next to decode and book, so the A/B measures the
  handoff, and it fires 211,221 times on the BX day, enough for a p99.9.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D16. Runners: offload's ubuntu-latest (26.04), one CPU model per scored run

- **Default:** offload `-L` (`ubuntu-latest` = Ubuntu 26.04), 4 vCPUs as 2 cores x 2
  SMT threads; handler and strategy on different physical cores, the sender and the
  order receiver on the handler core's sibling; the scored model is the first dry
  run's (Xeon Platinum 8370C). Dry runs are synthetic and blind. The rules are in
  `bench/predictions/2026-12-24-itch-t2t.md`.
- **Alternatives:** `ubuntu-24.04` (the proposal above); scoring whichever model
  lands; pooling models.
- **Why:** the hosted fleet mixes models (the dry runs landed on three), and a
  number is only comparable within one model.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.
- *2026-12-24 (coordinator's ruling, before any BX-day run):* the scored run is the
  first dispatch on any of the three dry-run models (8370C, EPYC 9V45, 6975P-C), the
  model recorded with the result; the scored command gets at most 3 dispatches,
  counting every wrong model and every void (exit 75 is not a dispatch). Addendum
  in `bench/predictions/2026-12-24-itch-t2t.md`.

## D17. Download: the BX day on the runners

- **File:** `20191230.BX_ITCH_50.gz`, from
  `https://emi.nasdaq.com/ITCH/Nasdaq%20BX%20ITCH/20191230.BX_ITCH_50.gz`,
  390,561,039 bytes (HEAD `content-length` on 2026-12-24), sha256
  `b7a56dafeaa8300308e24828b21f5595909b0fff3b5182b5c2f160917f76302f` (the Mac copy's;
  the runner checks its download against it and stops if it differs). Date of the
  OK: 2026-12-24.
- **OK:** Savi: "ya both downloads are good" (relayed by Control, 2026-12-24). It
  covers this one file onto offload runners only; any other day needs its own OK.
- **Handling:** fetched only inside the offload command with a plain HTTPS GET into
  its own empty directory outside the artifact directory, read in place by the
  harness (no extraction, no Python), deleted at the end of the job; never
  committed, never in an artifact or a log; logs and artifacts carry aggregates only.
- Savi: signed as recorded (this one BX file, onto offload runners only): "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D18. The second tick-to-trade prediction: the sender re-anchors, the set widens

- **Default:** the first prediction ended "not measured" (2 dispatches on an EPYC 7763,
  outside its set; 1 void: 3 packets lost in the unscored warm-up after a VM stall).
  A fresh prediction, `bench/predictions/2026-12-24-itch-t2t-2.md`, scored by
  `scripts/itch_t2t_score_2.py`, new dispatches only: the sender re-anchors its
  schedule after a stall of more than 50 gaps (the catch-up burst is not sent; each
  re-anchor recorded); an A/A or scored pass voids over 10 re-anchors or 623 packets
  re-timed; a warm-up loss of at most 6 packets is recorded, not void; the set adds
  the EPYC 7763 and the 9V74 (the dry run of this build landed on it, lossless);
  bands, claims and the 3-dispatch stopping rule unchanged.
- **Alternatives:** an addendum to the first prediction (refused by Control: its
  attempts' figures exist); larger socket buffers instead of re-anchoring (absorbs
  longer stalls but keeps the bursts); keeping the warm-up loss rule.
- **Why:** the loss came from a catch-up burst after a stall, which can hit any pass;
  re-anchoring removes the burst from the measured load, and the caps keep a pass
  that was re-timed enough to move a p99 out of the result. The p99 figures are about
  the scheduled-rate load, not burst handling, and say so.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.
- *2026-12-24:* rulings by the coordinator and Control, recorded in the prediction.

## D19. Kubernetes, the unreplicated shards: keep the StatefulSet, or per-shard Deployments (proposed, not adopted)

This entry is outside the ITCH handler's scope. It is the one decision the pod-kill
variant run leaves for Savi. Nothing changes until he signs. `k8s/exchange.yaml` stays
the default, and the README's deploy steps use it.

- **Default (unchanged):** the StatefulSet `k8s/exchange.yaml`, 1 CPU request per shard.
  Cold, on a node that has just come up, it missed "every pod kill under 5 s": 10 of 192
  kills took 5 s or more in run 51713681072 (at most 7.187 s), and 6 of 240 in run
  50772755866. After a 30 s node warm-up it met the target, 480 of 480.
- **Proposed alternative:** make `k8s/exchange-deployments.yaml` the default for the
  unreplicated shards. That is one Deployment of one pod per shard, at 500m CPU request
  each, with a NodePort Service `exchange-N` per shard.
- **What the run showed** (`bench/results/podkill-variant-score-51713681072.json`, 8
  runners of three CPU models, kind v0.33.0, one dispatch, scored against
  `bench/predictions/2026-12-25-podkill-deployments.md`; Verifier 1's own score from its
  own download agreed):
  - 192 of 192 kills recovered in under 5 s cold, at most 2.437 s, and first kills at
    most 2.322 s;
  - all 6 primary claims held.
  - The replacement's sandbox started at most 0.905 s after the delete. A StatefulSet's
    replacement waits for the old container's stop to return.
- **What it gives up:**
  - **At most one pod per shard.** For a short time two processes of one shard run at
    once. The Kubernetes documentation (EndpointSlices,
    https://kubernetes.io/docs/concepts/services-networking/endpoint-slices/, read
    2026-12-25) says a deleted pod's endpoint is not removed at once. It is marked
    `terminating` (and so not `ready`), and Service proxies may still route traffic to an
    endpoint that is both `serving` and `terminating` when all available endpoints are
    terminating. That is the state between the delete and the replacement's Ready, so
    connections may still reach the old shard process then. This run did not measure where
    traffic went. The manifest does nothing to prevent
    this (no lock, no shared volume). Each pod has its own emptyDir log directory and its
    own address, so the two share no files and no port. Measured, on 192 kills:
    - by containerd's exit event, the old container outlived the replacement's Ready on
      2 kills, by at most 0.125 s;
    - by the API poll (the old container reported stopped), it did so on 20 kills, by at
      most 2.648 s;
    - the API poll saw every stop after the exit event, by 0.089 to 3.637 s.
    - The bound written before the run is the kubelet's termination start plus the 5 s
      grace period, after the replacement's Ready.
    - **The judgement this entry asks Savi to make:** the proposal holds that the overlap
      is acceptable for today's unreplicated shard, because it restarts with an empty book
      anyway and the two pods share no files or port. It would not be acceptable with a
      shared log, a shared volume or anything that assumes one writer per shard.
  - **Stable pod names.** The shard index moves from the hostname to the args and labels.
    Clients use the Service `exchange-N`, not `exchange-N.exchange`.
  - **CPU per shard.** The request drops from 1 to 500m, so that a replacement fits next
    to the old pod. On a 4-CPU kind node the requests came to 3.95 CPUs with three 1-CPU
    shards (no room for a fourth 1-CPU pod) and 2.45 with three 500m shards. The limit
    stays at 2 CPUs.
- **What stays unmeasured:**
  - a real cluster (GKE, several nodes, image pulls);
  - whether a client ever reaches the old process after the replacement is Ready;
  - a process slower to stop than this shard: in this run, its exit event came a median
    0.039 s after the kubelet's StopContainer call, at most 0.13 s;
  - throughput at load with a 500m request;
  - which component adds the API's lag behind containerd's exit event.
  - The run also cannot say whether the gain comes from the controller kind or from the
    request (claim 5 was secondary; no attribution is made).
- **Never applies to:** `k8s/replicated.yaml`. Raft replicas need their identity and at
  most one pod each, and the replicated shard keeps its StatefulSet whatever is decided
  here.
- **Status:** proposed by the pod-kill lane, 2026-12-25; not adopted.
- Savi: signed as the default (keep the StatefulSet; per-shard Deployments not adopted): "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D20. md_ws_gateway: a closing connection is closed after 5 s (proposed)

Not an ITCH decision: recorded here because it changes what a deployed binary does by
default.

- **Default:** `md_ws_gateway --close-timeout-ms 5000`. A connection marked closing (a
  slow-consumer cut at `--max-buffer-bytes`, the echo of a client's close frame, a
  socket error) is closed 5 s after it started closing, with whatever is still unsent;
  until then it gets its close frame as soon as the socket takes it. The value 5 s was
  chosen by Control. `--close-timeout-ms 0` turns it off: wait for the close frame
  however long, the behaviour before 2026-12-25.
- **Alternatives:** no limit (a client that never reads again keeps its socket and
  the bytes queued for it until it goes away); closing at once on a cut (a slow
  client that reads again soon never learns why it was dropped).
- **Why:** the cut exists to stop one client holding the gateway's memory, and
  without a limit a client that stops reading for good still holds its socket and
  everything queued before its close frame. A client that reads within 5 s gets every
  frame and the close frame (`tools/tests/test_md_ws_slow_consumer.py`).
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D21. Books: keep the 65,536-order default reserve, or reserve for the expected depth (proposed, not adopted)

The scored ten-shard attempt (`bench/predictions/2026-12-25-tenshard-reserve.md`) runs the
shard with `--initial-orders 524288`. This entry is the decision it leaves for Savi.
Nothing changes until he signs. `BookConfig::initial_orders` stays 65,536, and every
deployment and README figure uses it.

- **Default (unchanged):** 65,536 orders per book. The pool and id map double as a book
  grows, on the binary worker, under `mu_`. On the ten-shard input that means three
  doublings per book inside a 10M-message round, and the ten-shard RTT p99 row is missed
  (62.9 to 218.1 ms, run 50549981570).
- **Proposed alternative:** reserve for the expected depth. Either make 524,288 the
  default, or size it from a deployment's symbols and expected resting orders (a flag the
  k8s manifests set).
- **Cost:** per book, 24 MiB of pool (reserved, touched as used) and 16 MiB of id map
  (touched at start). That is 320 MiB reserved per 8-symbol shard and 3,200 MiB (3.1 GiB)
  across ten, against 40 MiB per shard today. The scored run records RSS and start-up
  time at the reserve; its outcome adds them here.
- **Limits:** a reserve only moves the growth later. A shard that outgrows it doubles
  again, under `mu_`, with the same pause. Chunked or incremental growth would remove the
  pause itself, and is not built.
- **Outcome of the scored run (2026-12-25, run 51776372289 at `tenshard-reserve-pin`,
  `0c1f92f`):** at the reserve, no book grew in any of the 80 books (largest peak 401,724
  resting orders, under 524,288). The largest shard peak RSS was 335,444 kB, and start-up
  took 0.1016 to 0.1026 s. RTT p99 MISSED the 2 ms claim: cell 0's p99 was 113.2 ms, against
  0.26 to 1.38 ms in the other nine cells (cell 0's runner: Xeon Platinum 8370C), so the
  row stays missed with or without the reserve. Result: `bench/results/tenshard-reserve-gha-51776372289.json`.
- **Status:** proposed by the ten-shard lane, 2026-12-25; not adopted.
- Savi: signed as the default (keep the 65,536-order reserve; the depth reserve not adopted): "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D22. The cross-host cell after the connect-first run (record)

The third cross-host prediction (`bench/predictions/2026-12-25-multihost-connect-first.md`)
is scored. This entry records what it leaves; no default changes.

- **Outcome of the scored run (2026-12-25, run 51816551771 at `multihost-connect-first-pin`,
  `d2f3e1d`):** B1, the primary claim, MISSED: RTT p99 was 4.62 to 7.66 ms over the
  tunnel's own p99 against at most 5 ms, over in 5 of 6 rows. Sound met; B2 and B3 met
  (secondary, not the target); the connect fix MISSED on part a (30.9 to 159.4 ms behind
  schedule against at most 50 ms); the diagnostic is void. Pair: AMD EPYC 9V74 client in
  Azure northcentralus, AMD EPYC 9V45 shards in Azure eastus. Result:
  `bench/results/multihost-connect-gha-51816551771-20261225.json`.
- **What stays:** the README's cross-host row stays missed. The prediction allows nothing
  after its scored run, so there is no further attempt under it; a new cross-host run needs
  a fresh prediction.
- **Open:** the client's control socket gives the shard runner 5 s to answer a stop, and
  the traced diagnostic stop took longer, which voided claim 6. A separate change gives that
  reply a longer, still bounded, wait.
- Savi: signed as recorded: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D23. Project B: the question, the day, and what leaves the runner

Project B (approved by Savi on 2026-12-24, after Project A) grades the fill estimators a
backtester can build against the fills Nasdaq's queue would have given, and prices each
estimator's error. D23 to D29 are its decisions; nothing is built yet.

- **Default:**
  - **Question:** how wrong is each estimator (D25) about whether, and when, a resting
    order fills, against the truth from the handler's per-order queue (D24), and what does
    that error do to the order's P&L, in units of the value of queue position (D28)?
  - **Data:** `20191230.BX_ITCH_50.gz` only, fetched on offload runners under D17 (size and
    sha256 checked, read in place, deleted at the end of the job). Savi's 2026-12-24 OK
    covers this file only; no other Nasdaq day is used without his OK, and if one turns out
    to be needed the lane says so and stops. Project B does not read the Mac copy.
  - **What leaves the runner:** aggregates only, per D11: counts, means, quantiles and
    bootstrap intervals over the whole sample or a named group (D26), never a ticker, a
    locate, a per-stock or per-order row, or hex. Offload logs and artifacts are public, so
    the reduction to aggregates runs inside the job, before anything is printed or
    uploaded; the per-stock sums the bootstrap needs are made and dropped there.
- **Alternatives:**
  - run on the Mac copy, as Project A's truth check did (D11 allows it, but it would give
    BX figures before the prediction and leave per-order files on the Mac);
  - a second day as a confirmation set (needs Savi's OK; not asked for now);
  - LOBSTER sample files (another venue and year, and no truth check behind them).
- **Why:** one day of one venue whose L3 queue the handler already rebuilds and D12 has
  checked, on a download path Project A proved.
- **The day is not unseen.** Project A read it (D12, DESIGN.md 5.6 and 19.1). The
  past-display class that D24 refuses as a fill, which is the main difference between
  `l3_fifo` and truth (D25), was found on this day and counted exactly (2,686 C
  executions). So any claim about `l3_fifo` against truth is informed by those counts, not
  blind, and the prediction says so. No estimator's fills, queue error or P&L has been
  computed on the day.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D24. Truth: the hypothetical order, and when it is truly filled

- **Default:** the artificial orders of Moallemi and Yuan's backtest (their section 5.1,
  D28), with one change from D12. An order is infinitesimal: it changes no one's behaviour
  and fills, or not, at one instant. A **regular** order joins the back of the best level
  on its side; a **front** order (their "touch order") joins its front and exists only
  for the yardstick (D28).
  Truth is the handler's per-order FIFO (D4), as D12 checked it. For a buy at price p (a
  sell mirrors it):
  - **Join:** at placement time t, on the book after every message stamped before t.
    Every displayed order at p then is ahead of the regular order; every order that joins
    p later is behind, including a replaced order (a U loses its place). An X keeps an
    order's place. Built as a join number given to each order when it is linked (the
    observer's `linked` hook): ahead means joined before the placement.
  - **Shares ahead** (the true queue position): the displayed shares left on the orders
    ahead.
  - **Filled** at the first of:
    - (a) an E or C on the buy side at an execution price equal to p, on an order that is
      not ahead (Moallemi and Yuan's rule: a later order at the same price executes);
    - (b) an E or C on the buy side at an execution price below p (a trade-through);
    - (c) a P (a match against a non-displayed order) at a price at or below p, by price
      alone (the side byte is not used). This rests on BX's price/display/time priority:
      at one price, every order with a display attribute ranks ahead of every order with
      a non-display attribute (Rule 4757(a), "Execution Algorithm - Price/Display/Time",
      as set out in SR-BX-2022-020 Exhibit 5, sec.gov, read 2026-12-26; the text in force
      on 2019-12-30 was not read, the caveat DESIGN.md 19.1 gives for Rule 4702). So a
      hidden order at p executes only after the displayed queue at p, the regular order
      included, and one below p only after every displayed order at p. Under that rule a
      P at p cannot print while displayed orders at p remain, so (c) should fire only in
      the same-nanosecond window below. Set before the run: the result reports how many
      regular orders' truth fills came first from (c) while displayed orders at p were
      still present; if that is not 0, the headline metrics are also reported with (c)
      turned off.
  - **Not a fill:** an E or C on an order ahead (it moves the order up), and a C priced
    past the display price. That is D12's class: such an order ranks at a better,
    non-displayed price, so it is ahead of every displayed order at p whenever it joined
    (the committed counts: `bench/results/itch-truth-bx-20261224.json`,
    `every_stock.by_price.C_past_displayed`, 1,442 on the first order and 1,244 on an
    order with others ahead, 2,686 in all).
  - **The front order** fills at the first E or C on its side at execution price p or
    worse, on any order, or at (c).
  - **Withdrawn**, worth 0, at the first of:
    - a better price on the same side (an A, F or U above p): the order is no longer at
      the best (Moallemi and Yuan's rule);
    - the level at p holding no displayed order, unless a fill event of the same model,
      or a sell added at or below p, follows in the same nanosecond, which is a fill. For
      truth the fill events are (a) to (c); for each estimator they are its own fill rule
      on its own data (D25), never truth's. The emptying and an opposite add are both
      visible in L2. This extends Moallemi and Yuan's "every other order cancelled" rule
      to a level emptied by executions, so the order never sits alone at a price no real
      order holds; a sweep that went on past p would have reached it;
    - the stock's trading state leaving `T` (an H message);
    - 15:59:00, so every 60 s markout ends by 16:00, before the closing cross.
  - **Decisions are final at the end of each nanosecond.** A fill or withdrawal stamped t
    reads only messages stamped t or earlier: the same-nanosecond rule above looks ahead
    within one nanosecond at most, and nothing stamped later changes it.
  - **Non-printable C** executions are truth executions (they fill or advance the order
    by the rules above); L2 has no print for them and sees a size drop, a cancel to the
    estimators. E has no printable flag and is always a print.
- **Alternatives:**
  - Moallemi and Yuan's fill rule as written (any later order at p executes, whatever the
    C's price): it counts D12's past-display executions as fills. Kept as the `l3_fifo`
    estimator (D25);
  - a 100-share order with partial fills: needs each aggressor's size, which ITCH does not
    show (only the resting orders' fills);
  - an order that stays at its price when the market moves away: it would rest alone where
    no real order is, in a book that never existed, and ITCH cannot show what would have
    traded with it;
  - queue position from a walk over references (the same answer as join numbers, D4).
- **Why:** every rule reads only what ITCH shows; the infinitesimal order is the standard
  no-impact assumption (Moallemi and Yuan, 5.1); and the fill rule reads execution prices
  because D12 found executions one cent past the display price on orders behind displayed
  ones.
- **Limits:** an order displayed at p but ranked at a better hidden price, and behind the
  regular order in time, is ahead of it in truth but invisible until it executes, so the
  true shares ahead leave it out (its execution is still handled: it is not a fill).
  Non-displayed orders show only as P. The counterfactual is that of every backtest: real
  participants would have traded differently against a real order.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D25. The estimators

- **Default:** seven estimators, each fed only what a backtester with that data has, and
  each with no parameter fitted to the day.
  - **The L2 stream:** for every ITCH message on a sampled stock, the displayed size at the
    affected price before and after, and a print (price, shares, time) for each E (E has
    no printable flag), each C marked printable, at the C's price, and each P. An ITCH
    message is either a trade or a depth change, so this stream tells a depth drop from a
    trade exactly: the best case for a market-by-price backtester. Snapshot or bar data
    would do worse; the result says so and does not measure it.
  - All share D24's placement and withdrawal rules, which L2 can see, and differ only in
    when they call an order filled; the same-nanosecond exception uses each estimator's
    own fill rule (D24). For a buy at p, with Q̂ the estimated shares ahead:
  1. **`on_touch`:** filled at the first print at or below p. No queue (a bar backtest's
     "the low reached the limit").
  2. **`on_through`:** filled at the first print below p. No queue.
  3. **The queue family:** Q̂ starts at the displayed size at p at placement (the back of
     the level). A print at p of v shares fills the order if v > Q̂, and otherwise takes v
     off Q̂ (a restatement: hftbacktest rounds a negative Q̂ to whole lots, which differs
     from v > Q̂ when Q̂ is fractional, as under `queue_prorata` and `queue_power2`). A
     print below p fills it. A size increase at p is behind it. A size drop of Δ at p
     with no print at p is a cancel to a backtester (D12's past-display executions
     land here: they print one cent away). Then, with L the size before the drop, and
     Q̂ = min(Q̂, size after) in every variant:
     - **`queue_none`:** no cancel is ahead (hftbacktest's `RiskAdverseQueueModel`);
     - **`queue_prorata`:** Q̂ loses Δ·Q̂/L (hftbacktest's `ProbQueueModel` with
       `PowerProbQueueFunc`, n = 1);
     - **`queue_all`:** Q̂ = max(0, Q̂ − Δ): every cancel is ahead;
     - **`queue_power2`:** hftbacktest's `ProbQueueModel` with `PowerProbQueueFunc`,
       n = 2 (its examples' "SquareProbQueueModel"): with front = Q̂ and back = L − Q̂,
       prob = back² / (back² + front²) is the chance a drop is behind, and
       Q̂ ← front − (1 − prob)·Δ + min(back − prob·Δ, 0). The expected value, no random
       draw.
  4. **`l3_fifo`:** the exact queue from L3, by display price (hftbacktest's
     `L3FIFOQueueModel`, and Moallemi and Yuan's rule as written): filled when an order
     displayed at p that joined after it executes, whatever a C's price, or when an
     execution is priced below p; P is not used. It differs from truth only where a C's
     price is not its order's display price (D12's class, known from Project A, D23) and
     on P.
  - The hftbacktest models are read at commit 5f3ec40 (MIT,
    `hftbacktest/src/backtest/models/queue.rs`, 2026-12-26) and restated here; no code is
    copied.
- **Alternatives:**
  - a fitted fill-hazard model: it needs a day to fit on, and fitting on this day is
    look-ahead. It waits for a second day (D23);
  - random draws in the probability models: the same expectation plus seed noise;
  - hftbacktest's log functions and n = 3: left out, because n = 1 and n = 2 are the
    common choices and each extra arm is another comparison;
  - a learned L2 estimator trained on L3 states (Firoozye and Treleaven, arXiv 2612.36065,
    2026-12-22, which reports queue-position error, not fills or P&L): it needs training
    data beyond this day.
- **Why:** these are the rules backtesters ship: fill on touch, fill on trade-through, a
  queue under three cancel assumptions and one probabilistic rule, and an L3 FIFO. Each is
  built from its data alone, so its error against truth is the error a backtest makes.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D26. The sample: stocks, times, sides, and no look-ahead

- **Default:**
  - **Stocks:** rank by E and C executions from 09:30:00 to 10:00:00, before the first
    placement, and take the top 50. Leave out a stock with a best bid under $1.00 at any
    1-second sample of that window, or a trading state other than `T` in it. The
    **large-tick** group (Moallemi and Yuan's domain) is the stocks whose BX spread is
    exactly $0.01 at half or more of those samples. Stocks are chosen in the run and never
    named.
  - **Thin stocks:** every one of the 50 stays in, however few truth fills it has; there
    is no minimum and nothing is dropped after the run. The bootstrap resamples stocks
    with all their placements, so a thin stock adds few fills and widens the intervals
    instead of being cut. The run reports, as aggregates, how many stocks have fewer than
    10 truth fills of regular orders, and how many have none.
  - **Times:** per stock, 1,000 placement times drawn uniformly from 10:00:00 to 15:30:00
    (Moallemi and Yuan's 1,000 per stock-day in the same window) by a generator whose seed
    the prediction fixes, with a buy and a sell at each: up to 100,000 placements, each
    with a regular and a front order. A placement is skipped, and counted, when
    a side is empty, the book is locked or crossed, or the stock is not in `T`.
  - **No look-ahead:**
    - a placement reads the book before its time only;
    - estimators read the L2 or L3 stream up to the current message and never truth's
      state;
    - the stock set and the groups use 09:30 to 10:00 only;
    - nothing is fitted on the day (n = 2 is hftbacktest's example, not a fit);
    - the markout reads the mid after the fill: it is the outcome being scored, the same
      for every estimator and truth, never an input to a decision.
    - A test checks that cutting the input at any nanosecond boundary changes no decision
      stamped before the cut (D24: decisions are final at the end of each nanosecond).
- **Alternatives:**
  - rank by the whole day's executions (the sample then depends on the afternoon it is
    scored on);
  - every stock (thin books, where few orders fill);
  - Moallemi and Yuan's random side (half the orders for the same pass);
  - a placement at every book event (oversamples busy moments).
- **Why:** queue value is large only where the tick binds and the queue is long, so the
  sample is the most active stocks with a large-tick group; the window and the seed are
  fixed before the scored day is read.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D27. Metrics

- **Default**, for each estimator against truth, over each order's life:
  - **Fill classification:** both fill, estimator only (a false fill), truth only (a
    missed fill), neither; the estimated fill rate minus the true one; precision and
    recall.
  - **Fill-time error,** on orders both fill: estimated minus true fill time, median and
    10th and 90th percentiles, and the shares earlier, in the same nanosecond, and later.
  - **Queue-position error** (the queue family; `l3_fifo` is exact by construction;
    `on_touch` and `on_through` keep no queue): Q̂ minus the true shares ahead, in shares
    and as a fraction of the level's displayed size, at 1, 5, 10, 30 and 60 s after
    placement, while both orders are live and unfilled; signed median and mean absolute.
  - **Bias direction:** optimistic if the estimator fills more often, earlier, or values
    the orders higher than truth (D28); pessimistic the other way; "mixed" when these
    disagree. Each component is reported with its sign.
  - **Uncertainty:** a bootstrap over stocks (10,000 resamples, seed in the prediction)
    for every mean and difference; one day, so stocks are the unit.
- **Alternatives:** queue error per book event (weights busy moments); scoring cancel
  attribution (Firoozye and Treleaven's measure, which says nothing about fills).
- **Why:** a backtest goes wrong by filling the wrong orders, filling at the wrong time,
  or holding the wrong place in the queue; these measure each, and their sign.
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D28. P&L: markouts, and Moallemi and Yuan's queue value as the yardstick

- **Source:** Ciamac C. Moallemi and Kai Yuan, "A Model for Queue Position Valuation in a
  Limit Order Book", Columbia Business School working paper (initial version December
  2016, revised June 2017; SSRN 2996221), read 2026-12-26.
- **What is taken from it:**
  - the value of an order as fill probability times (liquidity premium minus adverse
    selection), their equation (1);
  - their backtest protocol (section 5.1) for truth (D24);
  - their measured value of an artificial order: the execution price against the mid one
    minute after the execution, in ticks, 0 if not filled;
  - the yardstick: the front (their "touch") order's value minus the regular (back)
    order's, the value of queue position. In their Table 3 (nine large-tick stocks,
    NASDAQ ITCH, averaged over 30 trading days in 2013) the simulated regular values are
    −0.04 to 0.15 ticks, the touch values 0.03 to 0.31, and the gap 0.05 to 0.17 ticks.
  - Not taken: their parametric model (its calibration needs trade-size, price-jump and
    cancel fits and a market-impact constant from other data) and their 0.3-tick rebate.
- **Default:**
  - **Value of an order:** V = p − m for a sell and m − p for a buy, in ticks of $0.01,
    with m the BX mid 60 s after the fill (the last two-sided mid at or before then); 0 if
    unfilled. An estimator's V̂ uses its own fill time.
  - **Decomposition** (their equation 1): α the fill rate; δ, the order's price against
    the mid at placement (half the spread for an order at the best); AS, the mid's move
    against the order from placement to 60 s after the fill. On a fill V = δ − AS.
  - **P&L error:** mean V̂ minus mean V over all placements, in ticks per order, split into
    false fills, missed fills and the timing of joint fills.
  - **Yardstick:** QV = mean V of truth's front orders minus mean V of truth's regular
    orders, on the same placements. Each estimator's error is reported as a multiple of
    QV, and of the mean half-spread. A multiple of 1 or more means the estimator's error
    is as large as the whole value of being first in the queue.
  - Secondary markouts at 1 s and 10 s.
  - **A QV near 0:** a multiple of QV is reported with its bootstrap interval (the ratio
    computed in each resample) only when QV's own 95% interval excludes 0. Otherwise the
    multiple is reported as undefined and the error stands in ticks and in half-spreads
    alone. The same rule applies to the large-tick group.
- **Alternatives:**
  - the NBBO mid (not in ITCH; BX's own quote is what the file has);
  - fees and rebates: BX's 2019 schedule is not modelled; its effect scales with the fill
    count, which D27 reports;
  - calibrating their model and comparing its predicted values (above).
- **Why:** an estimator's fill errors matter through the P&L a backtest reports, and
  queue value is the natural unit, because it is what a correct queue model is worth over
  assuming the front.
- **Limits:** BX's mid is not the NBBO; one day, and a 60 s markout is noisy (Moallemi and
  Yuan pooled 30 days).
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D29. Runs: one pass, a frozen prediction, offload

- **Default:**
  - one C++ observer on `Handler` (as D12's `TruthStudy`) runs truth and the seven
    estimators in one pass over the day; the reduction to aggregates runs in the same
    offload job (Python with `-I`);
  - D17's "no Python" holds for the file: only the C++ tool reads the ITCH file. Python
    reads only the observer's per-order output, which is written beside the downloaded
    file in its own directory, outside the artifact directory, never printed or
    uploaded, and deleted with the file at the end of the job;
  - a dry run on synthetic ITCH first, then a frozen prediction with its scorer, cleared
    by a verifier, before any BX run; the primary claim and bands are set there;
  - the scored run on offload: one job in flight, judged by `--- rc=`, raw aggregate JSON
    written after each part, jobs of about 10 minutes or split by stock. Nothing is timed,
    so the CPU model is recorded but not gated. If the run is split by stock, a complete
    dispatch means every part completed, each with the same stock set: every part
    computes the 50 by the D26 rule in its own pass, and the parts must agree on the
    set's counts (stocks, and large-tick stocks among them) or the dispatch is
    incomplete; no stock list or digest leaves the runner (D11);
  - stopping rule: the scored result is the first dispatch that completes with the sha256
    matching; a dispatch that ends with no result may be repeated twice; no dispatch after
    a result has been read.
- **Alternatives:** a Python truth simulator over the converter (it keeps 24 stocks and
  takes 45 times as long as the handler on them, DESIGN.md 19); a pass per estimator
  (more dispatches, the same answer).
- **Why:** the handler already holds the exact queue, and an observer leaves its timed
  code unchanged (D12).
- Savi: signed as the default: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## D30. Project B follow-up: one Nasdaq main-exchange day

Project B's scored BX run left its primary claim undefined: QV's 60 s interval reached 0
on BX's 2019-12-30 day, where only 3 of the 50 chosen stocks were large-tick (README,
"Backtest fill estimators against the BX day's true queue"). The follow-up asks the same
question on a venue whose queues should be worth more: is QV clearly positive there?

- **OK:** Control asked Savi "Do you OK one free Nasdaq main-exchange sample day for a
  follow-up?" and Savi typed "okaying everhting" (quoted as typed, around 2026-12-26
  20:19Z; relayed word for word by Control). Control read it as answering that pending
  one-day question, so as approving one day. Savi did not name the file; lane B chose it,
  for the reasons below. The terms below are Control's conditions, in the manner of D17,
  not Savi's words: exactly one free Nasdaq main-exchange ITCH 5.0 sample day from
  emi.nasdaq.com,
  - downloaded and processed on offload runners only, never on the Mac;
  - the data is never committed and never in an artifact or a log; nothing per stock or
    per order leaves the runner (no tickers, no hex, D11); public outputs are aggregates
    only;
  - the file's name, size and sha256 are logged and its checksum is verified;
  - no second day without another OK.
- **File:** `12302019.NASDAQ_ITCH50.gz`, from
  `https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/12302019.NASDAQ_ITCH50.gz`, 3,524,013,057
  bytes (HEAD `content-length` on 2026-12-26; `last-modified` 2019-12-31). Read from the
  directory listing and a HEAD request only; nothing from inside the file has been read.
- **Checksum:** the listing names a `.md5sum` file beside it, but the server answers 404
  for it (2026-12-26), so there is no published checksum to compare with. The check is
  the file's own: the gzip stream's CRC-32 and length, which zlib verifies when the
  stream is read to its end (the tool fails otherwise), plus the size against the HEAD
  figure above. The job logs the size and the sha256 of what it downloaded.
  D17's checksum verification is replaced for this file by size, gzip member CRC and cross-dispatch sha256 equality, because Nasdaq publishes no checksum (the .md5sum link returns 404, checked 2026-12-26 21:58 UTC).
  Each dispatch also logs the HEAD response's ETag and Last-Modified beside the size
  (`"64b3281599bfd51:0"` and `Tue, 31 Dec 2019 05:13:48 GMT` at that check), and the scorer
  refuses to score dispatches that differ in any of the three (Control, 2026-12-26).
  These are compared only across dispatches whose size and CRC checks passed; a dispatch
  that failed either check is void, still listed, and counts toward the three allowed.
  "Verified" for this file therefore means undamaged (size and every member's CRC-32 and
  length) and the same file on every dispatch; it does not mean authenticated against a
  hash Nasdaq published, since there is none.
- **Why this day:**
  - It is the same date as the BX day Project B scored, so the venue is the one thing
    that changes, not the market's day.
  - The main exchange is the primary listing venue, with the deepest displayed queues; a
    one-tick spread, which makes a stock large-tick here (D26), should be common there
    for the most active names, against 3 of 50 on BX. That expectation rests on the
    venue, not the date: nothing public that is not per stock ranks the listed days by
    how many names are large-tick.
  - It is the smallest of the listed 2019-2020 days (3.5 GB against 3.7 to 5.6 GB for
    the other seven), and far smaller than the 2021-2026 `S…-v50.txt.gz` days and the
    two `itch50_…` files (4.7 to 17.9 GB), which leaves room on a runner's disk and
    memory.
  - Against it: it is a holiday-week day, so volume is likely below a typical day's, and
    prices were higher than earlier in 2019 (a tick is a smaller share of a higher
    price, which works against one-tick spreads). Both cut the same way for every
    venue; the paired date was judged worth more.
- **Handling:** as D17 and D29, with one change: the tool reads the gzip stream as it
  decompresses, in chunks, instead of loading the file and its decompressed copy whole
  (the decompressed size is not known before the run, and both copies at once could
  exceed a runner's memory). The prediction names this change and its test.
- **The day is not fully unseen.** The Nasdaq file itself has not been read by any
  project. Its date's BX file has (D23), and Project B's BX outcome is known: the
  prediction for this day is informed by it and says so.
- **Alternatives:**
  - `01302019.NASDAQ_ITCH50.gz` (lower prices than December 2019, so ticks are a larger
    share of price; but another date, so venue and day both change);
  - a 2021-2026 `S…-v50.txt.gz` day (4.7 to 17.9 GB: larger, with less room on a
    runner, and another date);
  - a second BX day (not a main-exchange day, and not what the OK covers).
- Savi: "okaying everhting" (as typed, around 2026-12-26 20:19Z; relayed by Control); signed again: "are you waiting on things for me. i okay everything!" (as typed, 2026-12-29 16:48Z; relayed by Control). New data days, money, accounts and public releases still need a specific OK.

## Proposed for the next steps (not built yet)

- **D12, the truth check (step 2):** count executions whose named order is at the
  front of its level and of the best level (`exec_front`, `exec_front_at_best`, already
  counted). Classify the rest by what the book shows at that moment: queue position,
  a level other than the best, an order hit after a replace.
  - *2026-12-24:* built as D12 above. Each execution off the first order is a C
    one cent past the display price at the best level (DESIGN.md 19.1).
- **D13, the ring (step 3):**
  - a single-producer single-consumer ring of fixed-size slots;
  - cached head and tail indices on separate cache lines (Rigtorp-style);
  - power-of-two capacity, the consumer spinning with a pause;
  - A/B against the mutex handoff already in `src/exchange/handoff.h`, with
    p50/p99/p99.9 over interleaved arms in both orders, the prediction pushed first.
  - *2026-12-24:* built as D13 above: the existing ring, against the strategy
    inline; ring vs mutex was already measured.
- **D14, stamps (step 4):** rdtsc at UDP receive, after decode, after the book update,
  after the strategy's decision, after encode, after send. TSC calibrated against
  `steady_clock` over 1 s, and invariant TSC recorded from `/proc/cpuinfo`
  (`constant_tsc nonstop_tsc`).
  - *2026-12-24:* built as D14 above (5 windows of 200 ms).
- **D15, toy strategy (step 4):** quote one tick inside the touch on a book change for
  one stock, with a fixed size and a cancel-replace when the touch moves. Simple
  enough that its own time is small next to decode and book.
  - *2026-12-24:* built as D15 above.
- **D16, runners (step 4):** offload's x86 `ubuntu-24.04` runners, one CPU model
  per run recorded (several models over runs). The real BX day is fetched on the
  runner under D11; the Mac takes the same harness for an M4 row.
  - *2026-12-24:* built as D16 above, on `ubuntu-latest` (26.04); the fetch is D17.

## D31. The third tick-to-trade prediction: a changed ring arm (send moved to a third thread)

- **Default:** a fresh prediction, `bench/predictions/2026-12-29-itch-t2t-3.md`, scored by
  `scripts/itch_t2t_score_3.py`, new dispatches only. `itch_t2t --ring-arm ring_send`: the
  strategy thread decides and encodes, then hands the order's bytes through a second
  SpscRing to a send thread on the strategy core's SMT sibling (stamp 5b at its pop),
  which spins while orders come and parks on a futex after 50 µs with none (the strategy
  wakes it only when parked; `ParkGate` in src/itch/t2t.h). The
  inline arm is unchanged, and `--ring-arm ring` stays the default, so predictions 1 and 2
  reproduce. New per-order fields in both arms: send_queue (5b - 5) and feed_wait (stamp 1
  minus the sender's stamp before it sent the packet); per-thread switch counts. The
  primary verdict is claims 5 (the send backlog moved: send_queue p99 20 µs to 300 µs, narrowed from 5 ms by the
  prediction's addendum before the pin) and 6
  (ring_send loopback p99 at most inline's, same run) together; claim 3's band on the
  changed arm is kept, labelled as holding largely by construction, and never the primary.
  Prediction 2's claim 3 stays missed as written.
- **Alternatives:** re-running the same ring arm (the record shows a pinned busy-poll
  consumer, no back-pressure and a tail that repeats pass to pass, and a faster host still
  4 to 5x over the band: shopping); batching the strategy's sends with one sendmmsg per
  drain (a long batch send still blocks the next decision; about 0.35 for claim 3's band);
  dropping stale signals (changes the strategy's orders).
- **Why:** prediction 2's record puts the ring tail in stamps 3 to 4, behind the strategy
  thread's blocking sends, and a deterministic queue model with the recorded send costs
  gives tails of the recorded size (`bench/results/itch-t2t-queue-model-20261229.json`).
  Moving the send off the strategy thread tests that: the wait should reappear in the
  second ring (claim 5) while the order's end-to-end time stays no worse than inline's
  (claim 6). The ring_send arm uses all 4 vCPUs on the 2 x 2 runners while the send thread runs
  (the inline arm uses 2: handler and sender); any other topology voids.
- Savi:
- *2026-12-29:* rulings by the coordinator (relaying Savi's OK via Control): the send-thread
  arm, not batching; claim 7 in as secondary; the queue model before the freeze; the
  primary is claims 5 and 6, not claim 3. Then spin-then-park for the send thread, with
  one more blind dry run, after dry run 1's counters showed every thread preempted with
  all four vCPUs spinning (pure spin would very likely have voided).

## D32. Project B, held out: five unread Nasdaq days, large-tick stocks only, net of the add credit

Project B's primary claim (a fill-on-touch backtest overstates a resting order's P&L by at
least half the value of queue position, QV) was not held twice: undefined on the BX day
(D23 to D29) and of the wrong sign on the Nasdaq day (D30). D32 sets up one more test, on
days no project has read, of a narrower claim. A third null is a valid outcome and is
printed as one. Nothing is built or fetched yet.

- **OK:** Savi: "go for it" (his words as relayed by Control through the coordinator on
  2026-12-30, in reply to Control's ask). The scope and conditions are Control's
  description of that ask, not Savi's typed words: up to 5 more trading days from Nasdaq's
  public ITCH sample files (BX or Nasdaq), under the same conditions as the first two days:
  - fetched and processed on offload runners only, never on the Mac;
  - never committed, never in a log or an artifact; nothing per stock or per order leaves
    the runner (D11); the files are deleted with the runner;
  - which days are used is frozen in the prediction before any of them is fetched, and
    Control holds the list and the sizes before the first fetch (acknowledged 2026-12-30).
  Five days means five files. No sixth file is fetched or sent a request without another OK.
- **What the two seen days already say (the reason for the narrowing, and its weakness):**
  - The large-tick group was reported, not scored, on both days (D26's rule). BX, 3 stocks:
    QV at 60 s 0.1587 ticks, 95% interval [0.0912, 0.2042]. Nasdaq, 23 stocks: −0.0072,
    [−0.0290, 0.0165] (`bench/results/fill-grade-bx-20261226.json`,
    `bench/results/fill-grade-nasdaq-20261226.json`). So the group that suggested this
    claim is 3 stocks on BX, and the larger seen group, on the venue tested here, spans 0.
  - Both studies left out fees and rebates (D28). On the Nasdaq day a fill in the
    large-tick group was worth less than nothing before any rebate (regular orders: a
    half-spread of 0.5056 ticks less an adverse move of 0.8633 per fill; front orders
    0.5072 less 0.7396), and the front order filled more often (0.4683 of placements
    against 0.2842), so the two effects nearly cancel in QV.
  - Moallemi and Yuan's values include a rebate. Their text sets the liquidity premium to
    the half-spread plus a 0.3-tick Nasdaq rebate, 0.8 ticks. In their Table 3 the model's
    order value equals fill probability times (0.8 less adverse selection) to the printed
    rounding in all 9 rows. The simulation columns do in 6 of the 9 (0.60 × 0.23 = 0.138
    against the 0.14 printed for the first stock) and not in three (0.173 against 0.15,
    0.146 against 0.09, 0.101 against 0.08). The reading stands on the size of the term,
    not on an exact match: with a premium of 0.5 every product would be lower by 0.3 times
    the fill probability, 0.16 to 0.20 ticks, and negative in all 9 rows of both pairs of
    columns, where 8 of the 9 printed order values are positive (the paper as posted on
    the first author's site, read 2026-12-30). D28 did not take the rebate, so the two
    scored studies measured a rebate-free quantity.
  - With a credit of c ticks on every fill, QV net of the credit is QV plus c times the
    difference in fill rates: on the seen Nasdaq large-tick group, −0.0072 + c × 0.1841,
    which is +0.020 at c = 0.15 and +0.030 at c = 0.20. Its interval cannot be formed from
    the committed aggregates.
  - **So both the subgroup and the net measure were chosen after two seen days.** The new
    days are the test, and the prediction says this in its first paragraph.
- **Default:**
  - **The days.** Nasdaq's main exchange, five files, all scored, none used for tuning:

    | file | date | bytes | ETag | Last-Modified (GMT) |
    |---|---|---|---|---|
    | `01302020.NASDAQ_ITCH50.gz` | Thu 2020-01-30 | 5,597,158,940 | `"a80f0e8f5d7d51:0"` | Fri, 31 Jan 2020 05:18:45 |
    | `10302019.NASDAQ_ITCH50.gz` | Wed 2019-10-30 | 3,872,931,242 | `"9c7645c1a18fd51:0"` | Thu, 31 Oct 2019 04:14:57 |
    | `08302019.NASDAQ_ITCH50.gz` | Fri 2019-08-30 | 4,075,649,457 | `"5c572729b45fd51:0"` | Sat, 31 Aug 2019 04:25:46 |
    | `07302019.NASDAQ_ITCH50.gz` | Tue 2019-07-30 | 3,662,140,094 | `"4a372f9d5647d51:0"` | Wed, 31 Jul 2019 04:15:40 |
    | `03272019.NASDAQ_ITCH50.gz` | Wed 2019-03-27 | 5,510,131,732 | `"77ed56d293e5d41:0"` | Thu, 28 Mar 2019 18:26:55 |

    From `https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/`, 22,718,011,465 bytes in all. Sizes,
    ETags and dates are the directory listing's and HEAD responses' of 2026-12-30 15:04
    UTC; no file's body was requested.
  - **The rule that picked them, which reads no content:** the files in that folder named
    `MMDDYYYY.NASDAQ_ITCH50.gz` (the naming family of D30's day), less D30's day, and of
    those the five nearest to 2019-12-30 by calendar distance (31, 61, 122, 153 and 278
    days). `01302019.NASDAQ_ITCH50.gz` (334 days) is left out. Size is not used.
  - **The calendar, from the calendar alone.** None is a holiday-shortened session.
    2019-10-30 is a Federal Reserve statement day (14:00 New York time, inside the placement
    window). 2019-08-30 is the last trading day of August and the Friday before a holiday
    weekend. 2019-07-30 is the first day of a two-day Federal Reserve meeting; 2020-01-30 is
    the day after a statement. All five are days Nasdaq chose to publish, at or near a
    month's end, not a random draw. Meeting dates are the Federal Reserve Board's own
    (its historical-materials pages for 2019 and 2020, read 2026-12-30: July 30-31 and
    October 29-30, 2019; January 28-29, 2020); a statement comes on a meeting's second
    day, and the 14:00 release time is the Board's usual one, not checked per date.
    Verifier 4 did not check these dates; the prediction cites the same pages.
  - **Integrity.** Nasdaq publishes no checksum for any of them: the listed `.md5sum`
    beside each answers 404 (2026-12-30, as D30 found). The check is D30's, one step
    stricter. For each file: the HEAD size, ETag and Last-Modified equal the table's (D30
    compared the last two only between dispatches); the size on disk; every gzip member's
    CRC-32 and length, which the tool checks by reading the stream to its end; the sha256,
    logged, and equal in every dispatch that reads the file. "Verified" means undamaged
    and the file listed here, not authenticated against a hash Nasdaq published. ITCH
    messages carry no date, so each day's date rests on its file name.
  - **A void is for the rig, not for our code.** Void, and open to another dispatch: the
    runner, the download, a HEAD that differs from the table, a file that fails its size
    or CRC check on both fetches. Not a void: a handler anomaly, a placement after the
    input's end, or a failure of the tool or the reduction on a file that passed every
    integrity check. One more dispatch tells the two apart. If it repeats the same thing
    on the same sha256 (the same counts, the same message), that is a finding about the
    handler or the data: the day is not measured, the claim is undefined, the finding is
    printed, nothing is dispatched after it, and it is no reason to use a spare day. If
    two dispatches that passed size and CRC log different sha256s, or the same sha256 and
    different figures, the run is not a fixed function of the file: the scorer refuses to
    score, nothing more is dispatched, and the cause is found. If the cause is in the
    pinned code, the claim is not measured, there is no re-pin on these five days (their
    per-day aggregates are public by then), and the cause is fixed and reported in its own
    PR (the coordinator's ruling, 2026-12-30). If the cause is not in the pinned code (the
    server gave two different sound files under one name), no dispatch can say which file
    is the day, and the claim is undefined. The scorer writes either outcome only when the
    cause is given to it, and records the words.
  - **Held out.** The repository names no file but D17's and D30's as an input; D30
    mentions `01302019` as an alternative it did not fetch. The job's scored mode sends no
    request at all unless the commit it runs equals the commit the annotated tag
    `fill-grade-heldout-pin` points to on the remote; with no tag, or another commit, it
    stops first. Before the pin the only requests that name the five are HEADs (the
    listing above and the preflight's); no byte of a body is asked for. Runs before the
    pin read the synthetic day or D30's day. All five are run whatever the first ones
    show. The claim is held out only if no other work reads these days before the pin tag
    exists.
  - **The sample: each day's 50 most active large-tick stocks.** D26's ranking (E and C
    executions from 09:30 to 10:00, a best bid of $1.00 or more at every sample, state `T`)
    and D26's large-tick rule, unchanged (the venue's own spread exactly $0.01 at half or
    more of the 1,800 one-second samples of that window): rank the eligible stocks, keep
    the large-tick ones, take the first 50. Everything else is D24 to D26 and the BX
    prediction's ten choices: the seven fill rules and truth (`src/itch/fillgrade.h`'s rules
    unchanged), 1,000 seeded placement times per stock from 10:00 to 15:30 with a buy and a
    sell at each, seed 1, the 15:59 cutoff, the 60 s markout with 1 s and 10 s reported.
  - **The measure: net of Nasdaq's base credit for adding displayed liquidity.** Every
    filled order of every arm, truth included, gains c ticks, where c is the "Credit to
    other members" line of Equity 7, Section 118(a), the credit a member receives when it
    meets no volume tier: $0.0015 a share for Nasdaq-listed securities (0.15 ticks) and
    $0.0020 for NYSE-listed and for other exchanges' listings (0.20 ticks). The stock's
    listing market is the Stock Directory message's Market Category (ITCH 5.0, offset 19:
    Q, G, S Nasdaq; N NYSE; A, P, Z, V the others); any other code takes $0.0015, and the
    count that did is printed. With a per-fill credit, a rule that fills more often is
    credited more: that is the economic content of the claim, and every outcome prints
    QV net = QV gross + the credit term, each with its interval.
  - **Where the credit comes from.** Three exhibits print the three lines in full, the same
    amounts in each and none bracketed as changed: SR-NASDAQ-2018-001 (Release 34-82493),
    SR-NASDAQ-2019-036 (34-85861, filed 2019-05-01) and SR-NASDAQ-2020-041 (34-89343). Of
    the Nasdaq filings a Federal Register full-text search returns for "Nasdaq Stock
    Market" and "Section 118", published 2019-01-01 to 2020-03-31, the Exhibit 5 of
    SR-NASDAQ-2019-015, -023, -029, -045, -062, -071, -080, -084, -094 and -101 were read
    (sec.gov, 2026-12-30): none prints or brackets that line. Two gaps: SR-NASDAQ-2019-069's
    exhibit is not served (its title is a volume-calculation change for a systems issue on
    2019-08-12), and SR-NASDAQ-2019-064 is about on-close cutoff times. The list of filings
    comes from that search, not from an index of every filing. $0.00305 is the highest
    credit in the 2018, May 2019 and December 2019 exhibits' tier table for displayed
    quotes and orders other than Supplemental Orders or Designated Retail Orders, before
    the add-on credits for securities listed on other exchanges.
  - **Reported beside the primary, each with its own held or not-held line:** gross (no
    credit, the two scored studies' measure); $0.0015 on every fill (the lowest base line
    of the three); $0.00305 on every fill (the highest tier above, with no add-on).
  - **The statistic.** Over every placement on the five days: QV net is the front orders'
    mean net value minus the regular orders'; `on_touch`'s net P&L error is its mean net
    value minus the regular orders'. The interval is a bootstrap over stocks across days:
    10,000 resamples, seed 1, each drawing as many symbols as the pooled sample holds, with
    replacement, a symbol bringing its placements from every day it appears on; the 2.5%
    and 97.5% points. This is D27's bootstrap with the stock, not the stock-day, as the
    unit, so a stock's persistent effect is not counted five times.
  - **Held needs all four:**
    1. pooled QV net's 95% interval lies above 0;
    2. QV net is above 0 on each of the five days (5 of 5);
    3. the pooled 95% interval of (`on_touch`'s net error − 0.5 × QV net) lies above 0, the
       linear form of "at least half of QV"; `on_touch`'s rule is close to the front
       order's, so this adds nothing once QV is above 0, and every outcome says so;
    4. all five days give a result, each with 50 large-tick stocks.
    Fewer days or fewer stocks: undefined, which counts as not held.
  - **Why 5 of 5 for the day rule,** fixed before any calibration run. The stock bootstrap
    does not cover an effect common to every stock on a day. With five days the choice is
    a sign rule or a t interval with 4 degrees of freedom. The sign rule assumes no
    distribution for five values, one of which is a known announcement day; a better day
    can never turn held into not held, whereas one very good day widens a t interval; and
    it can be checked from five printed numbers. Its level alone is 1/32, slightly looser
    than a t interval's 2.5%, but held needs it together with the pooled interval. Both
    rules treat the five daily values as independent given the stocks, an approximation
    when the stocks largely repeat. The t interval is reported beside it.
  - **One job for the five days.** `offload -L -t 300`, the days in sequence on one runner,
    so a stock's rows can be pooled across days without leaving it. The tool's
    runner-local rows gain the symbol and the listing market; the per-day reduction leaves
    a runner-local file of per-symbol sums; the pooled step reads those. All of it sits in
    the work directory outside the upload folder and is deleted on every exit path. After
    each day its aggregate summary and counts go to the upload folder (offload uploads it
    however the job ends) and one compact line of aggregates to the log. From D30's run
    (about 4 MB/s): about 107 minutes; pessimistic 146. The estimate rests on the one
    download rate seen, D30's; the calibration run measures the rate again. The limit is
    300, under offload's command cap of 340 (`-t`'s maximum) and its workflow job's
    350-minute timeout.
  - **Attempts.** At most 3 dispatches, all at the pinned commit. Inside a job a file that
    fails its size or CRC check is fetched once more. The first dispatch that completes
    with no void reason and no finding is the result, and nothing follows it. A dispatch
    with a finding (above) is the one case in which a dispatch that has no void reason is
    followed by another: exactly one more, which counts toward the three, and which
    either repeats the finding (undefined, and nothing follows) or does not (the first
    was the rig's, and the rule goes on as for any dispatch). Where two dispatches both
    report a day, the figures the claim reads for that day must be identical or the scorer
    refuses. The outcome is a fixed function of the pinned commit and the five files, so a
    repeat after a failure lets no choice in. Three dispatches without a result: not
    measured. A listed day that fails an integrity check in every dispatch makes the claim
    undefined, as does a finding repeated in two dispatches (above); there is no spare
    day unless one is approved and written into the prediction before the pin.
  - **Departures from the earlier records, each named.**
    - A placement after the input's end, a markout with no mid, and a tool setting or
      summary that differs from the prediction were void reasons in both earlier
      predictions (D23 to D30). Here they are findings on a file that passed its checks:
      a void is for the rig, and each of these is our tool's doing on sound data, so a
      re-dispatch may not wash it out.
    - Fewer than 50 stocks chosen was a void reason in both. Here it makes the claim
      undefined: how many large-tick stocks a day has is a fact about the day, the same in
      every dispatch.
    - D29 set jobs of about 10 minutes, or a run split by stock. This is one job of about
      107 minutes under a 300-minute limit, because the pooled interval needs each stock's
      sums from all five days in one place and nothing per stock may leave the runner
      (D11). What D29's rule protected is kept another way: each day's aggregates are
      uploaded, and a line of them logged, as soon as that day is reduced.
  - **Before the pin,** each by its own dispatch and none reading a held-out day: a
    synthetic dry run; a preflight (build, the five HEADs against the table, disk, and the
    pin gate refusing); and one calibration run on D30's day, a second read of the one
    file D30's OK covers (Control, 2026-12-30). The calibration run gives the number of
    eligible large-tick stocks on that day, the seen-day value of the frozen statistic,
    and whether fetching a file as up to 4 byte ranges at once is faster (the joined file
    must have D30's recorded sha256; on any refusal or rate-limit answer the job falls
    back to one connection, logs it and does not retry in parallel). The prediction lists
    everything these runs showed and freezes the fetch method.
  - **These five days can be scored once.** After the scored job they are seen; no second
    claim on them can be called held out. A third null closes the question on this data.
- **Alternatives:**
  - gross QV as the primary, as the two scored studies had it (the seen Nasdaq large-tick
    group already spans 0 at 23 stocks; kept as a reported line with its own verdict);
  - one flat credit for every stock ($0.0015 is stricter than the rule, $0.0020 looser for
    Nasdaq-listed names; the first is a reported line);
  - BX days (9 unread files, far smaller, but the seen BX day had 3 large-tick stocks in
    its 50 and 15 stocks with under 10 fills);
  - `S101819-v50.txt.gz` (2019-10-18) in place of the March day: nearer in date, but
    another naming family, so its format is not vouched for by the seen file's name;
  - one job per day with the pooled interval formed from the per-day interval ends (needs
    no stock identity across days, but is wider than the data warrants, and these days
    can be scored only once);
  - a t interval over the five daily values as the day rule (above);
  - the 50 most active stocks with their large-tick subgroup, as before (about 23 a day on
    the seen day: too few stocks for the claim);
  - tiered credits or a full fee model (which tier a firm earns is a fact about the firm,
    not the market; the base line is the one every member gets).
- **Why:** the target is a statement about large-tick stocks net of the venue's rebate
  over days nobody has read. The seen data says the sign turns on the rebate, so leaving
  it out would spend the only unread days on a question the seen day has all but answered.
- **Limits:** one flat base credit per listing market, no tiers and no other fee;
  Nasdaq's own mid, not the NBBO; five published sample days from March 2019 to January
  2020, near month ends, one of them an announcement day; an order with no size and no
  market impact; hidden liquidity seen only as trades; a 60 s markout; stocks never named.
- **Addendum, 2026-12-31 (Verifier 4's carried item, before the prediction is pushed).**
  The departures list above leaves two out. "Any handler anomaly" and "no messages read"
  were void reasons in the Nasdaq prediction (D30 added both; the BX prediction had
  neither). Under D32 each is a finding on a file that passed its checks, for the reason
  given there: a misread book on sound data is our handler's doing, so a re-dispatch may
  not wash it out.
- Savi: signed on 2027-01-01, in chat with Control: D32 as written above, for the five listed files only. A sixth file still needs its own OK.
- **Outcome of the scored run (2027-01-01, run 53160811928 at `fill-grade-heldout-pin`,
  `d164a5d`):** NOT HELD, three of the four conditions failed. QV net 0.0069 [−0.0026,
  0.0163] ticks, above 0 on four of the five days; gross −0.0263 [−0.0367, −0.0160], above 0
  on none. Dispatch one of three, no void and no finding. The five days are now seen. A null
  here closes the question on this data. Result:
  `bench/results/fill-grade-heldout-20270101.json`.

## D33. The ITCH head-to-head: CppTrader as the named baseline, on the BX day the repo already uses

- **Default:** `bench/predictions/2026-12-31-itch-h2h.md`, scored by
  `scripts/itch_h2h_score.py`. The ITCH handler (`src/itch`, unchanged) against CppTrader
  at commit d9625c8 (MIT), on hosted Linux x86 runners. The primary claim is L3 against
  L3: CppTrader's `MarketManager`, judged against the fastest of four builds of it (its
  documented Release build and link-time optimization, each on a fresh and on a reused
  manager). Its two optimized L2 benchmark programs are secondary and are reported in
  the same README row whichever way they land. Every sentence names the arm.
- **Third-party code:** fetched, built and run on offload runners only, nine
  repositories at pinned commits with one sha256 per repository
  (`bench/h2h/cpptrader-d9625c8.sha256`). Local tests use stand-ins written here
  (`tests/itch_h2h_fake`).
- **Data:** no new day. Every claim is on the BX day of D17, under its conditions: on the
  runner only, never committed, never in a log or an artifact, deleted with the job.
  Control also allowed the Nasdaq day of D30 for one secondary claim, on the same
  conditions, after a blind memory preflight (relayed by the coordinator, 2026-12-30).
  The preflight ran once, on a runner, and did not meet its own rule (major page faults
  in two warm-up passes, and it did not finish inside its time cap), so that claim was
  dropped before the prediction was frozen and no speed on that day is claimed. What the
  preflight recorded (parity on the whole day for all four L3 builds, counts only) is in
  the prediction. The job and the scorer have no Nasdaq stage.
- **A void against a result:** a parity difference is laid at this repo's handler only
  when the repo's own reference book (the Python converter's, `itch-crosscheck`) differs
  from the handler on that day; then it is the result and is printed. Otherwise the
  dispatch is void with its counts printed. One of the handler's own timed processes
  failing is a result too. A job cut short (its time cap, a lost runner) is a void
  whatever its record holds.
- **Alternatives:** charles-cooper/itch-order-book, whose README claims about 61 ns per
  message: its LICENSE refuses use by machine-learning programs, so it is cited from its
  README only, its source unread, never built or run. A comparison against CppTrader's
  documented build alone: its library boundary and its unsized containers would then be
  part of the margin, so the claim is against the fastest fair build instead. An L2
  variant as the primary: they keep price levels only, which is less work than either
  L3 book does.
- **Why:** the README's handler figures are this repo's own (an Apple M4, and its own
  `std::map` arm). A named book that other people use, on the same file and the same
  runner, in both run orders, is the comparison a reader can check.
- Savi:
- *2026-12-30:* rulings by the coordinator and Control: MarketManager as the primary with
  the L2 variants in the same row; the default no-op market handler; the reused manager
  as the pre-sized arm, since the API has no sizing; a 2.0 threshold with the probability
  stated; the Nasdaq day allowed for the secondary claim after a blind memory preflight;
  at most 2 blind runs and 5 scored dispatches, 4 of them at most on the BX day.
- *2026-12-31:* the Nasdaq preflight failed its rule; the coordinator agreed to drop that
  claim as designed, with no third blind run and no change to the rule after the fact.
  The scored cap is the BX day's own 4.
- *2026-12-31, later:* Savi has not signed D33. Control has approved going ahead to the pin
  without that signature, on these grounds: every claim is on the BX day, which the signed
  D17 already covers, and the run can be repeated. That approval is Control's, not
  Savi's, and it covers the BX day only; any other day goes back to Control first. The
  "Savi:" line above stays empty until Savi fills it.
