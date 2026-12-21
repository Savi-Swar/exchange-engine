#!/usr/bin/env bash
# One runner of the scored pod-kill run (bench/predictions/2026-12-21-podkill.md).
#
#   k8s/podkill_cell.sh BASE_SHA ORDER KILLS OUTDIR [WARM_S]
#   k8s/podkill_cell.sh 0123abc ABBA 30 out/
#   k8s/podkill_cell.sh 0123abc ABBA 30 out/ 30    # the warm-node run (2026-12-21-podkill-warm.md)
#
# Builds two images on this runner: `base` from BASE_SHA (server and k8s/exchange.yaml
# as they were) and `change` from the checkout (this commit). Then, per letter of ORDER
# (A = base, B = change), one block: a fresh kind cluster, that arm's image and
# manifest, KILLS kills of exchange-1 by k8s/podkill_phases.py, and the cluster deleted.
# A fresh cluster per block keeps each block's first kill a first kill on a new node
# (the slow one in every run so far). WARM_S (default 0) waits that many seconds after
# the rollout before the first kill: on a node that just came up the kubelet starts
# stopping the old container 1.6 to 1.7 s late (offload 50755030183), and not after 30 s.
# Writes OUTDIR/block-<i>-<arm>.json and OUTDIR/cell.json (runner facts, image ids, the
# blocks' file names, warm_s).
set -euo pipefail
base_sha=$1 order=$2 kills=$3 out=$4 warm=${5:-0}
mkdir -p "$out"
here=$(pwd)
git worktree add -q --detach /tmp/podkill-base "$base_sha"
docker build -q --build-arg JOBS="$(nproc)" -t exchange-engine:base /tmp/podkill-base >/dev/null
docker build -q --build-arg JOBS="$(nproc)" -t exchange-engine:change . >/dev/null
manifest() {  # arm -> the arm's StatefulSet with its image tag
  local src=k8s/exchange.yaml
  [ "$1" = base ] && src=/tmp/podkill-base/k8s/exchange.yaml
  sed "s#image: exchange-engine:dev#image: exchange-engine:$1#" "$src"
}
blocks=()
for ((i = 0; i < ${#order}; i++)); do
  case "${order:$i:1}" in A) arm=base ;; B) arm=change ;; *) echo "bad order $order" >&2; exit 2 ;; esac
  kind create cluster --name pk --config k8s/kind-config.yaml --wait 120s >/dev/null 2>&1
  kind load docker-image "exchange-engine:$arm" --name pk >/dev/null 2>&1
  grep -q "image: exchange-engine:$arm" <<<"$(manifest "$arm")"  # no pipe: grep -q would SIGPIPE sed
  manifest "$arm" | kubectl apply -f - >/dev/null
  kubectl apply -f k8s/nodeports.yaml >/dev/null
  kubectl rollout status statefulset/exchange --timeout=180s >/dev/null
  rolled=$(date +%s.%N)  # recorded in the block: kill 0's delete_unix_s minus this is the wait
  sleep "$warm"
  kubectl get statefulset exchange -o jsonpath='{.spec.template.spec.containers[0].image} probe {.spec.template.spec.containers[0].readinessProbe.periodSeconds}s{"\n"}'
  f="block-$i-$arm.json"
  python3 k8s/podkill_phases.py --pod exchange-1 --kills "$kills" --label "$arm" \
    --rollout-unix-s "$rolled" --out "$out/$f"
  blocks+=("$f")
  kind delete cluster --name pk >/dev/null 2>&1
done
python3 - "$out/cell.json" "$base_sha" "$(git rev-parse HEAD)" "$order" "$warm" "${blocks[@]}" <<'EOF'
import json, os, platform, subprocess, sys
p, base, change, order, warm, *blocks = sys.argv[1:]
def sh(*c):
    r = subprocess.run(c, capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else None
model = next((l.split(":", 1)[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name")), None)
json.dump({
    "cell": int(os.environ.get("CELL", "0")),
    "order": order,
    "warm_s": int(warm),
    "base_commit": base,
    "change_commit": change,
    "blocks": blocks,
    "cpu_model": model,
    "nproc": os.cpu_count(),
    "platform": platform.platform(),
    "runner_image_version": os.environ.get("ImageVersion"),
    "kind_version": sh("kind", "version"),
    "kubectl_version": sh("kubectl", "version", "--client", "-o", "json"),
    "images": {a: sh("docker", "image", "inspect", "-f", "{{.Id}}", f"exchange-engine:{a}") for a in ("base", "change")},
}, open(p, "w"), indent=1)
EOF
cd "$here"
git worktree remove --force /tmp/podkill-base
