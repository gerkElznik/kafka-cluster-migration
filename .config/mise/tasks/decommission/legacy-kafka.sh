#!/usr/bin/env bash
set -euo pipefail

#MISE description="Retire legacy Kafka and ZooKeeper while retaining every volume"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/legacy-retirement.sh

check_cluster
lock_transition
load_acceptance

[[ -n $accepted ]] || fail "Run mise run mirrormaker2:stop successfully before retiring legacy"
mirrors_stopped

if [[ $(legacy_state) == retired ]]; then
  verify_retired
  lab_note "Legacy already retired"
  exit 0
fi

# Confirm every workload will restart on modern before retiring legacy.
lab_note "Retiring legacy Kafka and ZooKeeper while keeping their volumes"
check_direct
for stream in points-earned page-views; do
  kubectl get deployment -n lab "$stream-producer" "$stream-consumer" -o json | jq -e '
    (.items | length) == 2 and all(.items[];
      any(.spec.template.spec.containers[0].env[]; .name == "CLUSTER" and .value == "modern-kafka")
    )
  ' >/dev/null || fail "Both $stream deployments must use CLUSTER=modern-kafka"
done

kubectl label namespace legacy migration-state=retiring --overwrite
mise run setup:kafbat-ui

# Stop the Connect workers before shutting down their brokers.
for name in points-earned-forward points-earned-reverse page-views-forward page-views-reverse; do
  kubectl patch kafkamirrormaker2 -n modern "$name" \
    --type=merge \
    --patch '{"spec":{"replicas":0}}'
done

kubectl wait -n modern pod -l strimzi.io/kind=KafkaMirrorMaker2 \
  --for=delete \
  --timeout=3m
check_direct

# Shut down Kafka first. Keep all six claims so the source data remains available.
for component in kafka zk; do
  kubectl scale -n legacy "statefulset/$component" --replicas=0
  kubectl wait -n legacy pod -l "name=$component" --for=delete --timeout=10m
done

verify_retired
check_direct
kubectl label namespace legacy migration-state=retired --overwrite

lab_success "Kafka and ZooKeeper offline. All twelve KRaft partitions are still delivering."
