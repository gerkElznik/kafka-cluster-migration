#!/usr/bin/env bash
set -euo pipefail

#MISE description="Check node readiness, zones and local registry"
#MISE depends=["check:k8s-cluster"]

source .config/mise/lib/lab-helpers.sh

kubectl wait --for=condition=Ready nodes --all --timeout=120s
kubectl get nodes -L topology.kubernetes.io/zone

kubectl get nodes -o json | jq -e '
  [.items[].metadata.labels["topology.kubernetes.io/zone"] // empty]
  | sort == ["lab-a", "lab-b", "lab-c"]
' >/dev/null || fail "Expected one worker per zone"

curl -fsS "http://$REGISTRY/v2/" >/dev/null
lab_pass "The kind nodes and local registry are ready."
