#!/usr/bin/env bash
set -euo pipefail

#MISE description="Provision the KRaft destination and its declarative topics"

source .config/mise/lib/lab-helpers.sh
check_cluster

lab_heading "Setting up Strimzi and the KRaft cluster"
helm upgrade --repo https://strimzi.io/charts/ strimzi strimzi-kafka-operator \
  --version "$STRIMZI_CHART_VERSION" \
  --namespace modern \
  --create-namespace \
  --install \
  --wait \
  --timeout 5m \
  --values - <<'YAML'
fullReconciliationIntervalMs: 10000
YAML

kubectl apply -n modern -f k8s/modern/cluster.yaml
kubectl wait -n modern kafka/modern-kafka \
  --for=condition=Ready \
  --timeout=12m

# The Topic Operator reconciles the destination topics from these manifests.
kubectl apply -n modern -f k8s/modern/topics.yaml
kubectl wait -n modern kafkatopic/points-earned kafkatopic/page-views \
  --for=condition=Ready \
  --timeout=3m
