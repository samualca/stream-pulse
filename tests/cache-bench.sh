#!/usr/bin/env bash
# Matched read workload, balanced order. Supply an existing stream with at least 51 events and pause its writer.
set -euo pipefail
stream=${1:-steady0}
ctx=${MINIKUBE_PROFILE:-minikube}
k=(kubectl --context "$ctx" -n pulse)
target=$("${k[@]}" get pods -l app=pulse-api --sort-by=.metadata.creationTimestamp -o jsonpath='{.items[0].status.podIP}')
echo "target=$target:8080 stream=$stream"
for mode in on off; do
  "${k[@]}" exec pulse-bench -- wget -qO- "http://$target:8080/analyze?stream=$stream&cache=$mode" | shasum -a 256
done
for mode in off on on off; do
  echo "cache=$mode"
  "${k[@]}" exec pulse-bench -- wrk -t2 -c8 -d15s --latency "http://$target:8080/analyze?stream=$stream&cache=$mode"
done
