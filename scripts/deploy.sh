#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
profile=${MINIKUBE_PROFILE:-minikube}
k=(kubectl --context "$profile")
h=(helm --kube-context "$profile")
minikube -p "$profile" status >/dev/null
minikube -p "$profile" addons enable ingress
minikube -p "$profile" addons enable metrics-server
docker build -t streampulse:1 .
minikube -p "$profile" image load streampulse:1
for ns in pulse monitoring; do
  "${k[@]}" create namespace "$ns" --dry-run=client -o yaml | "${k[@]}" apply -f -
done
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update
if ! "${k[@]}" -n monitoring get service obs-grafana >/dev/null 2>&1; then
  helm repo add grafana https://grafana.github.io/helm-charts --force-update
  "${h[@]}" upgrade --install pulse-grafana grafana/grafana --namespace monitoring \
    --set fullnameOverride=obs-grafana --set sidecar.dashboards.enabled=true \
    --set sidecar.datasources.enabled=true --wait
fi
if ! "${k[@]}" -n monitoring get svc obs-kube-state-metrics >/dev/null 2>&1; then
  "${h[@]}" upgrade --install pulse-ksm prometheus-community/kube-state-metrics --namespace monitoring \
    --set fullnameOverride=obs-kube-state-metrics --wait
fi
"${h[@]}" upgrade --install pulse-redis oci://registry-1.docker.io/bitnamicharts/redis \
  --version 22.0.7 -n pulse -f k8s/redis-values.yaml --wait
"${h[@]}" upgrade --install pulse-mon prometheus-community/prometheus --version 27.20.0 \
  -n pulse -f monitoring/prometheus-values.yaml --wait
"${k[@]}" -n ingress-nginx rollout status deploy/ingress-nginx-controller --timeout=5m
"${k[@]}" apply -f k8s/app.yaml
"${k[@]}" apply -f monitoring/datasource.yaml
"${k[@]}" -n monitoring create configmap pulse-dashboards --from-file=monitoring/pulse-traffic.json \
  --from-file=monitoring/pulse-analysis.json --dry-run=client -o yaml | \
  kubectl label --local -f - grafana_dashboard=1 -o yaml | "${k[@]}" apply -f -
"${k[@]}" -n pulse rollout status deploy/pulse-api --timeout=5m
