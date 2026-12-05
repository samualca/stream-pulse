#!/usr/bin/env bash
# The benchmark pod must exist and the named stream must stay unchanged throughout this measurement.
set -euo pipefail
cd "$(dirname "$0")/.."
stream=${1:-steady0}
ctx=${MINIKUBE_PROFILE:-minikube}
k=(kubectl --context "$ctx" -n pulse)
node=$("${k[@]}" get pod pulse-bench -o jsonpath='{.spec.nodeName}')
arch=$("${k[@]}" get node "$node" -o jsonpath='{.status.nodeInfo.architecture}')
target=$("${k[@]}" get pods -l app=pulse-api --sort-by=.metadata.creationTimestamp -o jsonpath='{.items[0].status.podIP}')
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -trimpath -o "$tmp/cacheprobe" ./tests/cacheprobe
"${k[@]}" cp "$tmp/cacheprobe" pulse-bench:/tmp/cacheprobe
"${k[@]}" exec pulse-bench -- /tmp/cacheprobe -url "http://$target:8080/analyze?stream=$stream" -rate 500 -seconds 60
