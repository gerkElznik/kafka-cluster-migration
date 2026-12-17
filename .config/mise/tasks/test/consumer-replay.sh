#!/usr/bin/env bash
set -euo pipefail

#MISE description="Crash one reader immediately after committing a single effect"
#USAGE arg "<topic>" help="points-earned or page-views"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/drill-output.sh
source .config/mise/lib/application-migration.sh

check_cluster
lock_transition

select_stream "${usage_topic:?}"
drill_heading "🔄 Consumer replay ($topic)"
require_live

pod=$(kubectl get pods -n lab -l "app=$topic-consumer" -o jsonpath='{.items[0].metadata.name}')
restart_count() {
  kubectl get pod -n lab "$pod" -o jsonpath='{.status.containerStatuses[0].restartCount}'
}

drill_note "Crashing one reader after the SQL commit and before the Kafka offset commit."
before=$(restart_count)
began=$(sql "SELECT clock_timestamp()")
kubectl exec -n lab "$pod" -- /lab signal crash

until [[ $(restart_count) -gt $before ]]; do
  ((SECONDS < 45)) || drill_fail "Reader did not restart"
  sleep 1
done

# Identify the exact record from the previous container's log.
record=$(kubectl logs -n lab "$pod" --previous | awk '/intentional crash after SQL commit/ {print $NF}')
[[ $record =~ ^(points-earned|page-views)/([0-5])/([0-9]+)$ ]] || drill_fail "Unexpected termination"
part=${BASH_REMATCH[2]}
offset=${BASH_REMATCH[3]}

echo
case "$topic" in
  points-earned)
    expected=1
    effect_label=times_credited
    outcome="Points were credited only once."
    drill_heading "Idempotent consumer"
    echo "The primary key on credits.event_id allows only one credit per event."
    echo "  ON CONFLICT DO NOTHING"
    echo "  applied := FOUND;"
    echo "PostgreSQL sets FOUND to true for a new credit and false for a skipped replay."
    ;;
  page-views)
    expected=2
    effect_label=times_counted
    outcome="The page view was counted twice."
    drill_heading "Non-idempotent consumer"
    echo "The primary key on views.session_id keeps one counter per session."
    echo "  ON CONFLICT (session_id) DO UPDATE SET hits = views.hits+1"
    echo "Every delivery adds a hit, even a replay. The demo leaves applied set to true."
    ;;
esac
echo "apply_batch saves applied as receipts.effect. FILTER counts only true values."

query="SELECT number AS event_id,
       count(*) AS deliveries,
       string_agg(effect::text, ' -> ' ORDER BY applied_at) AS effect_by_delivery,
       count(*) FILTER (WHERE effect) AS $effect_label
FROM receipts
WHERE topic = '$topic' AND cluster = '$writer'
  AND part = $part AND kafka_offset = $offset
  AND applied_at >= '$began'
GROUP BY number;"
printf '\n%s\n\n' "$query"

while true; do
  result=$(sql "$query")
  IFS='|' read -r event_id deliveries effect_by_delivery effects <<<"$result"
  [[ $deliveries == 2 && $effects == "$expected" ]] && break
  ((SECONDS < 70)) || drill_fail "Expected two deliveries and $expected effects, got $result"
  sleep 1
done

printf '%-12s  %-10s  %-18s  %s\n' event_id deliveries effect_by_delivery "$effect_label" \
  "$event_id" "$deliveries" "$effect_by_delivery" "$effects"
echo
echo "Event $event_id on $writer, partition $part, offset $offset"
drill_pass "The same event was delivered twice. $outcome"
