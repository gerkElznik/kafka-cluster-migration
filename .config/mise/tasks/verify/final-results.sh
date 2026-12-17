#!/usr/bin/env bash
set -euo pipefail

#MISE description="Reconcile every scheduled ID with committed KRaft records and SQL effects"
#MISE depends=["check:k8s-cluster"]

source .config/mise/lib/lab-helpers.sh

lab_heading "Checking committed Kafka records and PostgreSQL results"
[[ $(sql "SELECT bool_and(clean AND writer = 'modern') FROM streams") == t ]] ||
  fail "Stop both publishers on KRaft first"

# Wait for every key's last sequence to reach PostgreSQL.
deadline=$((SECONDS + 45))
until [[ $(sql "
  SELECT bool_and(sent = (SELECT sum(sequence) FROM heads h WHERE h.topic = s.topic))
  FROM streams s
") == t ]]; do
  ((SECONDS < deadline)) || fail "Readers have not drained"
  sleep 1
done

kubectl exec -n lab deployment/kafka-migration-verifier -- /lab audit final
lab_pass "Both topics match the scheduled events and expected SQL results."
mise run verify:handoff-timing
