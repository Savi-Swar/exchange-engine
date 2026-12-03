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
kubectl delete pod exchange-1 && kubectl rollout status statefulset/exchange
kind delete cluster --name exchange
```

Pod ordinal is the shard index; the headless service gives each pod a stable
name (`exchange-N.exchange`). Logs are on an `emptyDir`, so a restarted pod
starts with an empty book: persistence and replication are later milestones.
