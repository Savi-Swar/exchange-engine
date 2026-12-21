# Local Kubernetes run (kind)

```bash
docker build -t exchange-engine:dev .
kind create cluster --name exchange --config k8s/kind-config.yaml
kind load docker-image exchange-engine:dev --name exchange
kubectl apply -f k8s/exchange.yaml -f k8s/nodeports.yaml
kubectl rollout status statefulset/exchange --timeout=120s
# 3 shards reachable from the host:
./build/src/server/loadgen --targets 127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053 \
    --input bench/flow_600k_24sym.bin --rate 150000 --warmup 30000
# pod-kill recovery check
k8s/podkill.sh exchange-1 10 bench/results/podkill-$(date -u +%Y%m%dT%H%M%SZ).json
kind delete cluster --name exchange
```

Pod ordinal is the shard index; the headless service gives each pod a stable
name (`exchange-N.exchange`). Logs are on an `emptyDir`, so a restarted pod
starts with an empty book: persistence and replication are later milestones.

## Replicated shard across three zones (kind)

`replicated.yaml` runs shard 0 as three Raft replicas, one per zone:
a topology spread constraint on `topology.kubernetes.io/zone` (maxSkew 1,
DoNotSchedule), required anti-affinity per node, a PodDisruptionBudget of one,
and a PersistentVolumeClaim per replica so Raft's term, vote and log survive a
pod restart. `kind-zones.yaml` gives kind three workers labelled zone-a/b/c.

```bash
docker build -t exchange-engine:dev .
kind create cluster --name zones --config k8s/kind-zones.yaml
kind load docker-image exchange-engine:dev --name zones
kubectl apply -f k8s/replicated.yaml
kubectl rollout status statefulset/shard0 --timeout=180s
# one replica per zone:
kubectl get pods -l app=shard0 -o wide
kubectl get nodes -L topology.kubernetes.io/zone
# lose a zone: cordon and delete its replica; the other two keep a quorum and
# the replacement pod waits (cordoned node; its volume lives there) until the zone is back.
kubectl cordon zones-worker && kubectl delete pod -l app=shard0 --field-selector spec.nodeName=zones-worker
kubectl uncordon zones-worker
kind delete cluster --name zones
```

kind puts every "zone" on this Mac, so this checks placement and zone-loss
handling, not cross-zone latency. The manifests are schema-checked with
`kubeconform -strict`. The live run is recorded on kind on one 4-vCPU GitHub
Actions runner, not GKE (`.github/workflows/kind.yml`, label `kind`; run
48079425233): one replica per zone; 5 zone losses of the leader's zone with a
client submitting (`exchange_sdk.zoneloss`): the survivors elected a leader in
5 of 5, the replacement stayed Pending in 5 of 5 (cordoned node, and the
replica's local-path volume is pinned to it) and was Ready a median 1.6 s after
the uncordon; the client's longest stretch without a success was 61 to 90 ms in
three cycles, 1.9 s and 8.1 s in two, with 1 failed call of 13,352. The replica
replaced last had not caught up (commit index 0) when the run ended. Pod kill
on the 3-shard cluster: 30 kills, median 2.74 s, max 7.11 s (target 5 s missed
once). Numbers in `bench/results/podkill-kind-48079425233.json` and
`bench/results/zoneloss-kind-48079425233.json`.
The scored rerun with the shard's prompt stop and a 1 s readiness probe
(`bench/results/podkill-score-50772755866.json`, 240 kills per arm on fresh
clusters): change median 1.96 s against base 2.89 s; the target is still missed,
by first kills on a fresh node only (change at most 6.04 s, base 7.33 s; later
kills at most 4.27 s). `k8s/podkill_phases.py` and `.github/workflows/podkill.yml`.
After a 30 s node warm-up (`gh workflow run podkill.yml -f warm_s=30`;
`bench/results/podkill-warm-score-50795854026.json`): every kill under 5 s, 480 of 480
(change at most 4.14 s, base 4.28 s); cold first kills were 3.53 to 7.33 s.
