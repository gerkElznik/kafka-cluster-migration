#!/usr/bin/env bash
set -euo pipefail

#MISE description="Crash one reader immediately after committing a single effect"
#USAGE arg "<topic>" help="points-earned or page-views"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/application-migration.sh

check_cluster
lock_transition

select_stream "${usage_topic:?}"
require_live

pod=$(kubectl get pods -n lab -l "app=$topic-consumer" -o jsonpath='{.items[0].metadata.name}')
restart_count() {
  kubectl get pod -n lab "$pod" -o jsonpath='{.status.containerStatuses[0].restartCount}'
}

# Ask one reader to exit between its SQL commit and its Kafka offset commit.
before=$(restart_count)
began=$(sql "SELECT clock_timestamp()")
kubectl exec -n lab "$pod" -- /lab signal crash

until [[ $(restart_count) -gt $before ]]; do
  ((SECONDS < 45)) || fail "Reader did not restart"
  sleep 1
done

# Identify the exact record from the previous container's log.
record=$(kubectl logs -n lab "$pod" --previous | awk '/intentional crash after SQL commit/ {print $NF}')
[[ $record =~ ^(points-earned|page-views)/([0-5])/([0-9]+)$ ]] || fail "Unexpected termination"
part=${BASH_REMATCH[2]}
offset=${BASH_REMATCH[3]}

case "$topic" in
  points-earned) expected=1 ;;
  page-views) expected=2 ;;
esac

while true; do
  result=$(sql "
    SELECT number, count(*), count(*) FILTER (WHERE effect)
    FROM receipts
    WHERE topic = '$topic' AND cluster = '$writer'
      AND part = $part AND kafka_offset = $offset
      AND applied_at >= '$began'
    GROUP BY number
  ")
  [[ $result == *"|2|$expected" ]] && break
  ((SECONDS < 70)) || fail "Expected two deliveries and $expected effects, got $result"
  sleep 1
done

echo "$writer/$record event ${result%%|*} deliveries=2 effects=$expected"
