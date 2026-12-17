#!/usr/bin/env bash
set -euo pipefail

#MISE description="Close the rollback window after a live audit of both logs and PostgreSQL"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/legacy-retirement.sh

check_cluster
lock_transition
load_acceptance

if [[ -n $accepted ]]; then
  mirrors_stopped
  lab_note "Rollback window already closed"
  exit 0
fi

lab_note "🔒 Closing the rollback window for both topics"
check_direct
mise run verify:handoff-timing

# The closing marker lets an interrupted shutdown resume after the live audit.
closing=$(kubectl get configmap -n lab closing --ignore-not-found -o name)
if [[ -z $closing ]]; then
  for stream in points-earned page-views; do
    select_stream "$stream"
    mirror_ready "$flow"
    inspect ready
  done

  kubectl exec -n lab deployment/kafka-migration-verifier -- /lab audit live
  check_direct
  kubectl create configmap -n lab closing --from-literal="uid=$postgres_uid"
fi

audited_uid=$(kubectl get configmap -n lab closing -o jsonpath='{.data.uid}')
[[ $audited_uid == "$postgres_uid" ]] || fail "Unknown audit"

for name in points-earned-reverse page-views-reverse; do
  set_state "$name" checkpointConnector stopped
  set_state "$name" sourceConnector stopped
done

mirrors_stopped
check_direct
kubectl create configmap -n lab accepted --from-literal="uid=$postgres_uid"

lab_success "Mirroring stopped. Both applications are processing new records on KRaft."
