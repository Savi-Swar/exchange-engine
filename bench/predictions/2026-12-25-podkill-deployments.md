# Prediction: every pod kill under 5 s on kind, cold first kills included, with per-shard Deployments at a 500m request

Written 2026-12-25, after one unscored exploration (offload 51691569304, below) and one
unscored smoke of the harness (offload 51700689304, below). The claims, bands and odds were
written while the smoke was queued, before its results were read, and were not changed
after. No run of the workflow has been made; the scorer's tests use made-up cells.
The text is frozen once pushed; the outcome goes below it, and corrections go in a dated
addendum.

## Why

The roadmap row asks that every pod kill recovers in under 5 s. The README records:

- **Cold, missed** (`bench/predictions/2026-12-21-podkill.md`, run 50772755866): with
  today's default manifest (its change arm), 6 of 240 kills took 5 s or more, at most
  6.04 s. Every one was the first kill on a node that had just come up; none of the later
  kills reached 5 s.
- **After a 30 s node warm-up, met** (`bench/predictions/2026-12-21-podkill-warm.md`, run
  50795854026): 480 of 480 under 5 s.

This run scores a deployment change, not a wait: the shards as per-shard Deployments at a
500m CPU request, a second manifest beside the default one. The default manifest, its
deploy steps and the replicated manifest do not change.

## What the exploration showed (unscored, public, seen before the bands were set)

**Offload 51691569304** on main `e89606c` (the manifests, server and Dockerfile as at this
file's base). One runner, an AMD EPYC 7763, a model none of the 2026-12-21 runs drew.
- **Setup:** 6 fresh kind clusters of 3 kills each, 2 per arm, with the kubelet's log
  verbosity at 4 and journald's rate limit off. That logging is a load the 2026-12-21
  runs did not have, and the scored run does not have.
- **Kill 0's timing:** it came 1.0 to 1.6 s after the rollout, later than here, because
  the exploration read node facts and metrics before it.

Recovery to Ready (s):

| Arm                                  | First kills  | Later kills  |
| ------------------------------------ | ------------ | ------------ |
| StatefulSet, 1 CPU request (default) | 3.382, 3.444 | 2.09 to 2.82 |
| StatefulSet, 500m request            | 2.870, 3.141 | 1.79 to 2.50 |
| Per-shard Deployments, 500m request  | 1.674, 1.675 | 1.59 to 1.66 |

Where a first kill's time went (kubelet and containerd journal, seconds after the delete):

- **Delivery is prompt.** The kubelet logged the deletion ("Pod is marked for graceful
  deletion", "Cancelling current pod sync") at -0.004 to -0.015 s on all 18 kills, inside
  the delete call.
- **The pod worker starts the stop late on a new node.** "Pod worker has observed request
  to terminate" came at 0.467, 1.691, -0.006, 0.527, 0.727 and 0.498 s on the six first
  kills, behind a pod sync already in flight, and at once on every later kill.
- **containerd's first stop is slow.** StopContainer returned 0.80 to 0.85 s after the
  process's exit event on 6 of 6 first kills, against 0.03 s on later kills. The server
  exits 0.03 s after SIGTERM.
- **The node was not short of CPU.** It was 36 to 51% busy from the delete to the stop,
  and PLEG relists took about 2 ms each.
- **The Deployment's replacement does not wait.** Its first sync began 0.007 to 0.04 s
  after the delete, its sandbox at 0.32 to 0.36 s, and it was Ready at 1.67 s while the
  old pod was still stopping (seen stopped at 2.67 and 1.77 s). A StatefulSet's
  replacement first syncs only after the old pod object is gone: 1.28 to 1.84 s on the
  first kills.

**Node CPU** (`kubectl get node`, the pods' requests, `kubectl describe node`):
- the node has 4 allocatable CPUs;
- the system pods request 950m (coredns 2 x 100m, etcd 100m, kindnet 100m, kube-apiserver
  250m, kube-controller-manager 200m, kube-scheduler 100m);
- three 1-CPU shards bring that to 3950m (98%), which leaves 50m: a fourth 1-CPU pod (a
  replacement while the old pod still counts) cannot be scheduled;
- three 500m shards bring it to 2450m, and a 500m replacement fits (2950m).

**What it cannot say.**
- It had one runner, of a model on which the default's cold first kills took 3.4 s. The
  2026-12-21 misses (5.5 to 7.3 s) were on EPYC 9V74 and 9V45 runners, and no such runner
  ran the variant.
- It had n = 2 first kills per arm, so the 500m StatefulSet's 0.4 s lead over the default
  says nothing on its own.

## The smoke (unscored, public, read after the bands were written)

**Offload 51700689304** ran this branch's cell script on main `5520348` with the branch's
patch applied. One runner, an Intel Xeon Platinum 8573C; order `ABC`, 2 kills per block, so
one block per arm. It ran to check the harness end to end, and it did:
- the label polls, containerd times and node facts were all recorded;
- the scorer built and checked its output and called the run incomplete, as it should for
  one cell.

Its figures, for disclosure (one block per arm):

| Arm    | Kill 0 (s) | Kill 1 (s) | Kill 0: old stopped (poll) | Kill 0: StopContainer return after exit |
| ------ | ---------- | ---------- | -------------------------- | --------------------------------------- |
| base   | 5.493      | 1.846      | 3.543                      | 2.567                                   |
| sts500 | 5.974      | 1.858      | 4.069                      | 2.520                                   |
| dep500 | 1.710      | 1.587      | 3.605                      | 1.994                                   |

- **The kubelet's StopContainer call** came 0.848, 1.367 and 1.438 s after the delete on the
  three first kills, and within 0.002 s on the later kills.
- **containerd's first stop** took 2.0 to 2.6 s to return after the process exited: longer
  than the exploration's 0.8 s.
- **dep500's replacement** started its sandbox at 0.324 s and was Ready at 1.710 s, while
  the old pod was seen stopped at 3.605 s.
- **Cluster start:** each block had 3 FailedScheduling events, for coredns (2) and
  local-path-provisioner (1), and none for a shard.
- **Rollout to kill 0:** 0.219 to 0.266 s.
- **Time:** the job took 230 s for the image build and three blocks.

## The variant

`k8s/exchange-deployments.yaml` defines the three shards as Deployments of one pod each:
- each has the shard index in its args and its label, and a 500m CPU request;
- each has a NodePort Service `exchange-N` on the default's NodePort;
- the pod is otherwise the default StatefulSet's, which `tools/tests/test_podkill_variant_manifest.py` pins.

A ReplicaSet makes a deleted pod's replacement as soon as the old pod is marked for
deletion. A StatefulSet waits until the old pod object is gone, and so waits for the
kubelet to stop the old container.

**What it gives up:** at most one pod per shard. The old shard process can still run,
removed from its Service, while the replacement serves. It can run from the replacement's
Ready until the old container exits, at most the kubelet's termination start plus the 5 s
grace period after the delete. That is fine for today's unreplicated shard, which
restarts with an empty book anyway. It is never for `k8s/replicated.yaml`.

## Arms

| Letter | Arm    | Manifest                                                                  |
| ------ | ------ | ------------------------------------------------------------------------- |
| A      | base   | `k8s/exchange.yaml` + `k8s/nodeports.yaml` as on main (StatefulSet, 1 CPU) |
| B      | sts500 | the same with the CPU request at 500m, the only change (the cell checks it) |
| C      | dep500 | `k8s/exchange-deployments.yaml`                                           |

- **One image:** every arm runs the image built from the dispatched commit.
- **Base as configured in the 2026-12-21 cold run:** base's manifest is byte for byte the
  cold run's change arm's (`k8s/exchange.yaml` and `k8s/nodeports.yaml` have not changed
  since `d3fd34c`).
- **Server code has changed since `d3fd34c`:** the Raft files, `--resume` and the UDP
  fan-out target. This run does not separate any effect of those changes from the
  manifest's.

## The harness: what matches the cold run and what differs

**The same as the 2026-12-21 cold run:**
- the cluster: `k8s/kind-config.yaml`, one node, the image loaded by `kind load`, and the
  kubelet at its default verbosity;
- the kill: `kubectl delete pod --wait=false` on shard 1's pod, with the 5 s grace period;
- the polling: every 20 ms, with 2 s between kills;
- the recovery definition;
- one fresh cluster per block;
- kill 0 follows `kubectl rollout status` at once. The cold design's `WARM_S` was 0;
  between the rollout and kill 0 there is only the one `kubectl get` print line, as there.

**What differs, and why it cannot change the base's figures:**

1. **The polls are by label, not by name.** Each poll is one
   `kubectl get pods -l <selector>` instead of `kubectl get pod exchange-1`. For the
   StatefulSet arms the selector `statefulset.kubernetes.io/pod-name=exchange-1` matches
   the one pod the name did, so every phase is read from the same objects.
   - A poll only reads.
   - The load is one API call per 20 ms, as before.
   - Each block records its poll round trip. A slower poll would make every phase late
     by up to one round trip in every arm alike, and the round trips are reported per
     arm.
2. **A kill ends when the replacement is Ready and the old pod is gone.** A Deployment's
   replacement can be Ready first. For a StatefulSet the old pod is always gone before
   the replacement exists, so its kills end at the same poll as before.
3. **The containerd journal and the node facts are read after a block's last kill,** not
   before kill 0.
4. **dep500's rollout is three `kubectl rollout status deployment/...` calls,** one after
   another. The StatefulSet arms make one call, as before. The scorer reports each arm's
   first-kill delay after the rollout.
5. **One image for all arms.** The cold run built its base from an older commit.
6. **8 kills per block and 9 blocks per runner** (the cold run: 30 and 4), so that each
   runner has 9 new nodes. A first kill is the same thing as before: kill 0 on a node
   that just came up.

## Design

- **Workflow:** `.github/workflows/podkill-variant.yml`, `k8s/podkill_variant_cell.sh` per
  runner.
- **Runners:** 8 hosted runners (`ubuntu-latest`, 4 vCPUs).
- **Blocks:** 9 per runner, 8 kills each (kill 0 cold, kills 1 to 7 later).
- **Order:**
  - even runners run `ABC BCA CAB`, odd runners `ACB CBA BAC`;
  - on every runner, each arm is first, middle and last in its round once, and its mean
    position among the 9 blocks is the same (4 of 0 to 8);
  - this balances the arms against anything that drifts over a runner's life (its page
    cache, its image store).
- **Totals per arm:** 24 blocks, 24 first kills (3 per runner), 168 later kills, 192 kills.
- **Time:**
  - estimate: the image build, then about 1.5 to 2 min a block (create 30 to 36 s, load
    about 10 s, rollout 5 to 8 s, 8 kills at 4 to 6 s, the journal and node reads, delete
    about 5 s), so 15 to 25 min per runner;
  - the smoke took 230 s for the image and three blocks of 2 kills;
  - each job's limit is 60 min, more than twice the estimate.
- **Dispatch:**
  - once, from main, after this file's PR merges and after a verifier has passed the
    scorer;
  - no inputs, no rerun of any job, and no second dispatch to look for slower runners.
- **Scoring:**
  - `scripts/podkill_variant_score.py build`, then `check`, in the workflow's last job;
  - it names the README branch the claims select.

## Definitions

- **Recovery:** seconds from the delete returning to the first poll that sees a pod with
  a new uid Ready (`ready`).
- **First kill:** kill 0 of a block. **Later kills:** kills 1 to 7.
- **Order:** the runner's arm sequence, `ABCBCACAB` or `ACBCBABAC`.
- **Containerd times:** per kill, from the node's containerd journal (info level, printed
  at default settings), in seconds after the delete:
  - the old container's StopContainer call, its exit event and StopContainer's return;
  - the replacement's RunPodSandbox call (**sandbox start**).
  The node is a container on the runner's kernel, so the journal and the poller read one
  clock.
- **Overlap:** how long the old pod outlived the replacement's Ready.
  - **Poll overlap:** `old_stopped` (or `gone` if the stop fell between two polls) minus
    `ready`.
  - **Journal overlap:** the old container's exit event minus `ready`.
  - Its bound: at most the kubelet's termination start plus the 5 s grace, minus `ready`.
- **Unschedulable:** a poll that sees the replacement's PodScheduled condition with reason
  `Unschedulable`, or a FailedScheduling event whose involved object is a replacement's
  uid. FailedScheduling events for other pods (the cluster's own start: every exploration
  block had 3, StatefulSet blocks too) are listed in the result and never counted.

## Claims

| #   | Claim                                                                                                                                                                                                                                       | Probability |
| --- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------- |
| 1   | **The row, with the variant.** Every one of dep500's 192 kills recovers in under 5 s, its 24 first kills included.                                                                                                                         | 0.85        |
| 2   | **Paired, cold.** dep500's median first kill is at least 0.8 s below base's in each order (12 first kills per arm per order), and below base's on each of the 8 runners (3 against 3).                                                    | 0.80        |
| 3   | **No first-kill penalty for the variant.** The median of dep500's 24 first kills is at most 0.5 s above the median of its 168 later kills, the gap rounded to the millisecond.                                                             | 0.70        |
| 4   | **Mechanism.** On every dep500 kill the sandbox start is at most 1.0 s after the delete; on every base and sts500 kill the sandbox start is at or after the old container's StopContainer returned.                                       | 0.70        |
| 5   | **The request alone.** sts500's median first kill is within 0.5 s of base's, either way, the difference rounded to the millisecond.                                                                                                       | 0.55        |
| 6   | **The overlap.** On every dep500 kill both the poll overlap and the journal overlap are under 5 s.                                                                                                                                         | 0.85        |
| 7   | **The replacement fits.** No dep500 replacement is ever Unschedulable.                                                                                                                                                                     | 0.95        |
| 8   | **The base can miss.** At least one of base's 192 kills takes 5 s or more.                                                                                                                                                                 | 0.70        |

**Where each band comes from, and the odds:**

- **Claim 1.** A variant kill is the replacement's creation (0.07 to 0.11 s in the
  exploration), its start (sandbox 0.32 to 0.36 s, running 0.59 to 0.70 s) and the 1 s
  readiness probe: 1.6 to 1.7 s there, 3.3 s inside the target. The risk is a runner
  where starting a pod is slow on a new node, and the exploration had no 9V74-class
  runner.
  - In the cold run the stage from the old pod gone to the new container running took
    up to 1.88 s on later kills.
  - Ready after running took up to 1.65 s.
  - Both together still leave the variant under 5 s.
- **Claim 2.** The exploration's gap was 1.7 s (n = 2); 0.8 s is under half of it. In
  the cold run this base configuration's first kills took 3.53 to 6.04 s.
  - The weak part is the per-runner condition on 3 against 3 kills, on a fast runner
    where base's first kills come close to dep500's.
- **Claim 3.** The exploration's gap was +0.05 s. 0.5 s allows for a slow new node delaying
  the replacement's own start, which the exploration could not see.
- **Claim 4.** The exploration's sandbox starts were 0.32 to 0.36 s. 1.0 s is about three
  times that, but 192 kills give a slow later kill many chances: the cold run's
  gone-to-running stage reached 1.88 s.
  - The StatefulSet half holds by construction unless the journal times are missing or
    wrong. It is scored so the contrast is measured, not assumed.
- **Claim 5.** The exploration found the lag in the pod worker and containerd, not in CPU
  share, so the request alone should not move a first kill. It is two-sided because the
  exploration's -0.41 s (n = 2) could be noise either way.
- **Claim 6.** The overlap is about the termination-start lag plus the old process's exit
  (0.03 s), minus the replacement's Ready.
  - In the exploration it was +0.053 and -0.918 s by the journal, +0.996 and +0.099 s by
    the polls.
  - In the cold run this configuration's old container was seen stopped up to 4.12 s
    after the delete on a slow first kill. With a replacement Ready near 1.7 s, that is about a 3 s overlap,
    under 5 s.
- **Claim 7.** 2950m of 4000m with the replacement placed.
- **Claim 8.** In the cold run, 6 of this configuration's 8 first kills took 5 s or more:
  every one on the EPYC 9V45 and 9V74 runners, none on the Xeon 6975P-C. The
  exploration's EPYC 7763 stayed at 3.4 s. Eight runners make at least one slow model
  likely, not certain.

**Rules fixed now:**

- **Incomplete run.** A missing cell, block or kill makes every claim false: a runner
  that never came, a failed job, a block whose arm or selector is not its order's, a cell
  not on the dispatched commit, a kill without a ready or delete time. The run is not
  repeated.
- **Missing journal times.** A kill without its containerd times makes claims 4 and 6
  false, not the others.
- **Missing node facts.** A dep500 block without its node facts makes claim 7 false.
- **Scored whatever is drawn:** claims 1 to 7.
- **"The variant fixes the cold miss"** is said only if claims 1 and 8 both hold
  (branch A). If base stayed under 5 s on every kill, the recorded miss was not
  reproduced on the runners drawn, and the variant's result is stated as such
  (branch B).
- **Attribution.** If claims 2 and 5 hold, the gain is put on the controller kind, not
  the request. If claim 5 misses with sts500 lower than base, part of the gain may be the
  request, and nothing is attributed to the controller kind alone.

## How the README states the result

The scorer's `readme_branch` picks one. The default row's status (missed cold, met after
a 30 s warm-up) is not changed by any branch. Whether the headline row changes is ruled
after the outcome by the coordinator with Control, so every branch writes the variant's
result as its own dated line under the default row.

- **A (claims 1 and 8 held):**
  - "2026-12-NN, per-shard Deployments at a 500m request: every pod kill recovered in
    under 5 s cold, N of N on 8 runners (at most X s; first kills on a node that had just
    come up at most Y s), where the default StatefulSet missed on the same runners
    (K kills at 5 s or more, at most Z s)."
  - In the same sentence, the trade: "two processes for one shard existed for up to W s
    (the old one removed from its Service; bounded by the kubelet's termination start plus
    the 5 s grace period): fine for today's unreplicated shard, which restarts with an
    empty book anyway, and not used for the replicated manifest; the replacement fits
    because the node's 4 CPUs hold 950m of system requests and four 500m shards, where
    three 1-CPU shards leave 50m."
  - W is the larger of the two overlap maxima.
- **B (claim 1 held, claim 8 missed):** "all N variant kills under 5 s (at most X s) on
  runners where the default StatefulSet also stayed under 5 s (at most Z s): the recorded
  cold miss was not reproduced, so the row is not called met."
- **C (claim 1 missed):** "the variant missed too: K of N kills at 5 s or more (at most
  X s)", with where those kills spent their time from the phases and containerd times.
- **Incomplete:** "the run was incomplete (what was missing): no claim held, and the row
  stays as it was."

**In every branch:**
- The pod-kill section gains one sentence on why a cold first kill is slow. On a node that
  has just come up, the kubelet's pod worker starts the stop late, behind a pod sync in
  flight, and containerd's first StopContainer returns 0.8 to 2.6 s after the process
  exits.
  - These are "from two unscored runners (offloads 51691569304 and 51700689304)".
  - This run's containerd figure is added as a description: StopContainer's return after
    the exit event, first kills against later kills, per arm.
- Claim 5's result says whether the gain is the controller kind's (the attribution rule
  above).

A proposed, unsigned DECISIONS.md entry goes in the outcome PR, not this one: what
switching the default unreplicated manifest to per-shard Deployments at 500m would gain,
what it gives up, and that it never applies to the replicated manifest.

## Limits

- **kind, not GKE.** Every node is a container on one hosted runner. A real cluster adds
  image pulls and node scheduling, and its kubelet and containerd may not share a kind
  node's first-stop delays.
- **Runner models are drawn, not chosen.** The base can only miss on runners like those
  that missed before (claim 8 and branch B).
- **A first kill is right after the rollout.** A node that has been up longer is the
  warm run's case.
- **Recovery means Ready.** The new shard starts with an empty book.
- **The overlap is the variant's cost.** It is measured here only for a shard that exits
  0.03 s after SIGTERM. A slower-stopping process would overlap longer, up to the bound.
- **Resolution.** A phase time is late by up to one poll plus one `kubectl` round trip
  (medians of 61 to 72 ms per kill in the exploration, at most 139 ms). Containerd times are to the microsecond from the
  journal, then rounded to the millisecond.
- **The server source changed since the cold run** (above).

## Addendum, 2026-12-25 (before any scored run)

Written after Verifier 1's pass on the scorer and the coordinator's and Control's rulings
on it. Nothing above changes. The bands, claims and odds stand as pushed. What follows
corrects one sentence, sets how two claims are read, and lists scorer corrections.

### Provenance of the bands; claims 5 and 8 secondary

- **What the record shows.** The smoke (offload 51700689304) ran from 01:19:13Z to
  01:23:26Z. This file was first committed at 01:27:44Z (`d4ee1f0`) and first pushed at
  01:35:02Z. No record shows that the bands predate the smoke.
- **Correction.** The sentence near the top ("written while the smoke was queued, before
  its results were read") is withdrawn.
- **What the smoke showed.** Two claims' events:
  - claim 8's event: base's first kill took 5.493 s;
  - a sts500-minus-base first-kill difference of 0.481 s, inside claim 5's band.
  Claims 5 and 8 are therefore read as set with that one unscored cell possibly seen.
- **What follows.** Claims 5 and 8 are secondary in this attempt.
  - Both are still scored and reported with their bands and odds as pushed.
  - Neither is a headline, and neither is counted among the claims held.
  - The primary claims are 1, 2, 3, 4, 6 and 7. The one scored dispatch stands.
- **Claim 8's one remaining use** is as a brake on the README wording, branch A against
  branch B:
  - Its event (a base kill of 5 s or more) and its threshold (the row's 5 s) were fixed
    before the smoke, by the coordinator's ruling that reached this lane at 00:21Z on
    2026-12-25, before the smoke was dispatched.
  - Only its stated odds may have been shaped by the smoke. The 0.70 is not evidence of
    anything and is not scored as a forecast.
  - "Where the default missed on the same runners" is stated as a count of the scored
    run's own base kills, and nothing else.
- **Attribution (claims 2 and 5).** The attribution sentence is not made in this attempt.
  - All three arms' first-kill figures and the sts500-minus-base difference are reported
    as description.
  - Putting the gain on the controller kind, rather than the request, would need its own
    prediction.
  - The "Attribution" rule above and the claim-5 sentence under "In every branch" are not
    used.

### Scorer corrections, made before any scored run (commits after `7c4bb6a`)

Where the frozen text and the scorer disagreed, the text wins at its strictest reading.

1. **Missing containerd times (claims 4 and 6).** The text says "a kill without its
   containerd times makes claims 4 and 6 false". The scorer had required only the times
   each claim reads. It now requires all four times (StopContainer call, exit event,
   StopContainer return, sandbox start) on every kill of every arm.
   - One kill missing one time makes both claims false.
   - In the data so far, every kill had its times: all 6 in the smoke, at default
     verbosity, and the stop return on all 18 in the exploration.
2. **Claim 2's gap is not rounded.** The text rounds only claims 3 and 5. The scorer had
   rounded claim 2's order gap to the millisecond.
   - It now compares the unrounded gap, exactly, in whole microseconds.
   - Floating-point subtraction would put an exact 0.800 s gap at 0.79999... s.
3. **A failed cluster read is missing data (claim 7).**
   - `node_facts()` used to turn a failed `kubectl` call into empty facts, which claim 7
     took as present: no events, so the claim held.
   - The harness now records each call's exit code (`read_rcs`).
   - The scorer treats a dep500 block's node facts as missing if any of the three calls
     did not return 0, if the node has no allocatable CPU, or if no pod requests were
     read. That block makes claim 7 false.
4. **Secondary claims in the output.** The scorer emits `primary` and `secondary` lists and
   `primary_held`, the count of primary claims held, and ignores claims 5 and 8 in that
   count. `attribution` says the sentence is not made. Claim 8 still switches branch A
   against B.
5. **Empty `--commit`.** `build` refuses an empty `--commit`, since every cell is checked
   against it.

Tests were added for each correction, and for three cases the first tests missed:
- claim 4's "at or after" holds when the sandbox start equals the old StopContainer return;
- a cell that ran the other parity's order, with labels matching that order, makes the run
  incomplete;
- claim 3's later median leaves out the first kill.

### Three more harness differences from the 2026-12-21 cold run

These add to the list under "The harness: what matches the cold run and what differs".

- **kind and its node image are the runner's own, not pinned.**
  - The cold run's runners had kind v0.33.0, as today's do.
  - Each cell records its kind version.
  - The outcome states the version drawn, and says so if it differs from the cold run's.
- **The image tag differs.** The base arm is applied with image tag `dev`, as
  `k8s/exchange.yaml` has it. The cold run's change arm was applied with tag `change`. So
  "byte for byte the cold run's change arm's" is true of the manifest file, not of the
  object applied.
- **One apply, not two.** Each StatefulSet arm makes one `kubectl apply` of
  `k8s/exchange.yaml` and `k8s/nodeports.yaml` together. The cold run made two.

### How the README wording above is read

- **Branch B states the overlap too.** Any line that reports the variant's recovery
  figures states the overlap trade and its bound: up to W s, with the bound the kubelet's
  termination start plus the 5 s grace, minus the replacement's Ready. This holds in
  branch B as in branch A.
- **Branch A's scope comes before its figure:** "With per-shard Deployments at a 500m
  request (a second, non-default manifest), every pod kill recovered in under 5 s cold:
  N of N ...".
- **A kill that never recovers.** A kill with no new Ready pod within 120 s ends its block
  with no result. That cell then writes no `cell.json`, so the run scores incomplete, not
  branch C. If it happens, the outcome says so in words.
