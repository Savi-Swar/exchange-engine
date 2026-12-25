#!/usr/bin/env bash
# One runner of the pod-kill variant run (bench/predictions/2026-12-25-podkill-deployments.md).
#
#   k8s/podkill_variant_cell.sh ORDER KILLS OUTDIR
#   k8s/podkill_variant_cell.sh ABCBCACAB 8 out/
#
# Builds one image from the checkout; every arm runs it. Then, per letter of ORDER, one
# block: a fresh kind cluster (k8s/kind-config.yaml, kubelet at its default verbosity), that
# arm's manifest, KILLS kills of shard 1 by k8s/podkill_phases.py --selector (one
# `kubectl get pods -l` per poll, every 20 ms), the node's containerd times and CPU facts,
# and the cluster deleted. The first kill follows `kubectl rollout status` at once, as in
# the 2026-12-21 cold run (k8s/podkill_cell.sh with WARM_S 0). Arms:
#   A base    k8s/exchange.yaml + k8s/nodeports.yaml as they are: the StatefulSet, 1 CPU request
#   B sts500  the same StatefulSet with its CPU request at 500m (the only change; checked below)
#   C dep500  k8s/exchange-deployments.yaml: per-shard Deployments at 500m
# Writes OUTDIR/block-<i>-<arm>.json and OUTDIR/cell.json (runner facts, image id, blocks).
set -euo pipefail
order=$1 kills=$2 out=$3
mkdir -p "$out"
docker build -q --build-arg JOBS="$(nproc)" -t exchange-engine:dev . >/dev/null
req1='requests: {cpu: "1", memory: 512Mi}'
req500='requests: {cpu: 500m, memory: 512Mi}'
manifest() {  # arm -> its manifest on stdout
  case "$1" in
    base) cat k8s/exchange.yaml; echo ---; cat k8s/nodeports.yaml ;;
    sts500) sed "s#$req1#$req500#" k8s/exchange.yaml; echo ---; cat k8s/nodeports.yaml ;;
    dep500) cat k8s/exchange-deployments.yaml ;;
  esac
}
# sts500 differs from base by the one request line, or the run stops here
[ "$(diff <(manifest base) <(manifest sts500) | grep -c '^[<>]')" = 2 ]
grep -q "$req500" <<<"$(manifest sts500)"
blocks=()
for ((i = 0; i < ${#order}; i++)); do
  case "${order:$i:1}" in
    A) arm=base sel=statefulset.kubernetes.io/pod-name=exchange-1 ;;
    B) arm=sts500 sel=statefulset.kubernetes.io/pod-name=exchange-1 ;;
    C) arm=dep500 sel=app=exchange,shard=1 ;;
    *) echo "bad order $order" >&2; exit 2 ;;
  esac
  kind create cluster --name pk --config k8s/kind-config.yaml --wait 120s >/dev/null 2>&1
  kind load docker-image exchange-engine:dev --name pk >/dev/null 2>&1
  manifest "$arm" | kubectl apply -f - >/dev/null
  if [ "$arm" = dep500 ]; then
    for n in 0 1 2; do kubectl rollout status "deployment/exchange-s$n" --timeout=180s >/dev/null; done
    obj=deployment/exchange-s1
  else
    kubectl rollout status statefulset/exchange --timeout=180s >/dev/null
    obj=statefulset/exchange
  fi
  rolled=$(date +%s.%N)  # recorded in the block: kill 0's delete_unix_s minus this
  kubectl get "$obj" -o jsonpath='{.spec.template.spec.containers[0].image} probe {.spec.template.spec.containers[0].readinessProbe.periodSeconds}s cpu {.spec.template.spec.containers[0].resources.requests.cpu}{"\n"}'
  f="block-$i-$arm.json"
  python3 k8s/podkill_phases.py --selector "$sel" --kills "$kills" --label "$arm" \
    --rollout-unix-s "$rolled" --journal-node pk-control-plane --node-facts --out "$out/$f"
  blocks+=("$f")
  kind delete cluster --name pk >/dev/null 2>&1
done
python3 - "$out/cell.json" "$(git rev-parse HEAD)" "$order" "$kills" "${blocks[@]}" <<'PY'
import json, os, platform, subprocess, sys
p, commit, order, kills, *blocks = sys.argv[1:]
def sh(*c):
    r = subprocess.run(c, capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else None
model = next((l.split(":", 1)[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name")), None)
json.dump({
    "cell": int(os.environ.get("CELL", "0")),
    "order": order,
    "kills": int(kills),
    "commit": commit,
    "blocks": blocks,
    "cpu_model": model,
    "nproc": os.cpu_count(),
    "platform": platform.platform(),
    "runner_image_version": os.environ.get("ImageVersion"),
    "kind_version": sh("kind", "version"),
    "kubectl_version": sh("kubectl", "version", "--client", "-o", "json"),
    "image": sh("docker", "image", "inspect", "-f", "{{.Id}}", "exchange-engine:dev"),
}, open(p, "w"), indent=1)
PY
