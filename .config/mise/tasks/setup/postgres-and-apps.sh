#!/usr/bin/env bash
set -euo pipefail

#MISE description="Install PostgreSQL and build the Go workloads at zero replicas"

source .config/mise/lib/lab-helpers.sh
check_cluster
local_docker

lab_heading "Setting up PostgreSQL and the application workloads"
# Tag the binary by content so documentation edits never restart a workload.
mkdir -p .lab/build
CGO_ENABLED=0 GOOS=linux go build \
  -buildvcs=false \
  -trimpath \
  -o .lab/build/lab \
  ./cmd/lab

tag=$(shasum -a 256 .lab/build/lab | cut -c1-12)
image="$REGISTRY/workloads:$tag"
docker build -q -f images/apps/Dockerfile -t "$image" .lab/build
docker push -q "$image"

kubectl apply -f - <<'YAML'
apiVersion: v1
kind: Namespace
metadata:
  name: lab
YAML

# Check all four applications before changing any of them.
kubectl get deployments -n lab -o json | jq -e --arg image "$image" '
  all(.items[] | select(.metadata.name | test("^(points-earned|page-views)-(producer|consumer)$"));
    .spec.replicas == 0 or .spec.template.spec.containers[0].image == $image
  )
' >/dev/null || fail "Stop the workloads before changing their image"

kubectl apply -n lab -f k8s/apps/postgres.yaml
kubectl rollout status -n lab statefulset/postgres --timeout=4m
kubectl exec -n lab -i postgres-0 -- psql -U postgres -v ON_ERROR_STOP=1 < sql/schema.sql

# Repeated setup must preserve the selected Kafka cluster and the replica count.
install_app() {
  local stream=$1 role=$2 name="$1-$2" current

  current=$(kubectl get deployment -n lab "$name" \
    --ignore-not-found \
    -o jsonpath='{.spec.template.spec.containers[0].image}')

  if [[ -z $current ]]; then
    NAME="$name" STREAM="$stream" ROLE="$role" IMAGE="$image" REPLICAS=0 \
      render_manifest k8s/apps/workload.yaml | kubectl apply -n lab -f -
  elif [[ $current != "$image" ]]; then
    kubectl set image -n lab "deployment/$name" "lab=$image"
  fi
}

install_app points-earned producer
install_app points-earned consumer
install_app page-views producer
install_app page-views consumer

# The verifier reads individual partitions without joining an application group.
NAME=kafka-migration-verifier STREAM=none ROLE=idle IMAGE="$image" REPLICAS=1 \
  render_manifest k8s/apps/workload.yaml | kubectl apply -n lab -f -

kubectl rollout status -n lab deployment/kafka-migration-verifier --timeout=2m
