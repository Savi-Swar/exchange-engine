#!/usr/bin/env bash
# Measures pod-kill recovery correctly: time from `kubectl delete pod` until a
# pod with a NEW uid is Ready. (`kubectl wait --for=condition=ready` alone can
# return at once because the old, terminating pod still reports Ready.)
set -euo pipefail
pod=${1:-exchange-1}
old=$(kubectl get pod "$pod" -o jsonpath='{.metadata.uid}')
start=$(python3 -c 'import time; print(time.time())')
kubectl delete pod "$pod" --wait=false >/dev/null
while :; do
  uid=$(kubectl get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
  ready=$(kubectl get pod "$pod" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)
  if [[ -n "$uid" && "$uid" != "$old" && "$ready" == "True" ]]; then break; fi
  sleep 0.05
done
end=$(python3 -c 'import time; print(time.time())')
python3 -c "print(f'{\"$pod\"} replaced and Ready in {$end - $start:.2f} s')"
