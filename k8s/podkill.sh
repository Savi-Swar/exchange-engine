#!/usr/bin/env bash
# Measures pod-kill recovery correctly: time from `kubectl delete pod` until a
# pod with a NEW uid is Ready. (`kubectl wait --for=condition=ready` alone can
# return at once because the old, terminating pod still reports Ready.)
#
#   k8s/podkill.sh [pod] [kills] [out.json]
#   k8s/podkill.sh exchange-1 10 bench/results/podkill-$(date -u +%Y%m%dT%H%M%SZ).json
#
# Writes one JSON like the other harnesses: every kill's seconds, their median
# and max, the cluster's node and Kubernetes versions, and the load average.
set -euo pipefail
pod=${1:-exchange-1}
kills=${2:-1}
out=${3:-}
now() { python3 -c 'import time; print(time.time())'; }
load() { python3 -c 'import os; print(round(os.getloadavg()[0], 2))'; }
load_before=$(load)
times=()
for ((k = 0; k < kills; k++)); do
  old=$(kubectl get pod "$pod" -o jsonpath='{.metadata.uid}')
  start=$(now)
  kubectl delete pod "$pod" --wait=false >/dev/null
  while :; do
    uid=$(kubectl get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
    ready=$(kubectl get pod "$pod" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)
    if [[ -n "$uid" && "$uid" != "$old" && "$ready" == "True" ]]; then break; fi
    sleep 0.05
  done
  end=$(now)
  t=$(python3 -c "print(round($end - $start, 3))")
  times+=("$t")
  echo "$pod replaced and Ready in $t s"
  sleep 2  # let the replacement settle before the next kill
done
load_after=$(load)
if [[ -n "$out" ]]; then
  nodes=$(kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}={.status.nodeInfo.kubeletVersion},{end}')
  ctx=$(kubectl config current-context)
  python3 - "$out" "$pod" "$ctx" "$nodes" "$load_before" "$load_after" "${times[@]}" <<'PY'
import datetime as dt, json, platform, statistics, sys
out, pod, ctx, nodes, lb, la, *ts = sys.argv[1:]
ts = [float(t) for t in ts]
json.dump({
    "utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
    "platform": platform.platform(),
    "context": ctx,
    "nodes": [n for n in nodes.split(",") if n],
    "pod": pod,
    "kills": len(ts),
    "seconds": ts,
    "median_s": round(statistics.median(ts), 3),
    "max_s": max(ts),
    "load_avg_1m_before": float(lb),
    "load_avg_1m_after": float(la),
}, open(out, "w"), indent=1)
print(f"wrote {out}")
PY
fi
