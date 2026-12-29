#!/usr/bin/env bash
set -euo pipefail

#MISE description="Remove retired mirrors, migration topics and legacy Kafka and ZooKeeper volumes"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/legacy-retirement.sh

check_cluster
lock_transition
lab_heading "Checking migration acceptance, legacy retirement and stopped mirrors"
load_acceptance
[[ -n $accepted ]] || fail "Missing migration acceptance for this lab"
[[ $(kubectl get configmap -n lab closing -o jsonpath='{.data.uid}') == "$accepted" ]] ||
  fail "Could not confirm that rollback is closed for this lab"
[[ $(legacy_state) == retired ]] || fail "Retire legacy Kafka before removing the mirrors"
check_legacy_storage
mirrors_stopped

selector='strimzi.io/kind=KafkaMirrorMaker2'
kubectl get pods -n modern -l "$selector" -o json | jq -e '.items | length == 0' >/dev/null ||
  fail "MirrorMaker 2 workers are still present"

mise run verify:modern-kafka >/dev/null || fail "Both application topics must be healthy before cleanup"

lab_heading "Removing the four retired mirrors and their Strimzi resources"
kubectl delete kafkamirrormaker2 -n modern --ignore-not-found --cascade=foreground --timeout=2m \
  points-earned-forward points-earned-reverse page-views-forward page-views-reverse
kubectl wait -n modern --for=delete --timeout=2m -l "$selector" \
  strimzipodset,service,configmap,networkpolicy,serviceaccount,poddisruptionbudget,pod

# kafka-topics treats --topic as a regex. Match only these literal names.
topics=(
  points-earned-forward-config
  points-earned-forward-offsets
  points-earned-forward-status
  legacy-kafka-points-earned.checkpoints.internal
  mm2-offset-syncs.legacy-kafka-points-earned.internal
  page-views-forward-config
  page-views-forward-offsets
  page-views-forward-status
  legacy-kafka-page-views.checkpoints.internal
  mm2-offset-syncs.legacy-kafka-page-views.internal
)
pattern=$(IFS='|'; echo "${topics[*]}")
pattern="^(${pattern//./[.]})$"
broker=$(kubectl get pod -n modern -l pool=broker -o jsonpath='{.items[0].metadata.name}')
migration_topics() {
  kubectl exec -n modern "$broker" -c kafka -- /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server modern-kafka-kafka-bootstrap:9092 --topic "$pattern" "$@"
}

remaining=$(migration_topics --list)
if [[ -n $remaining ]]; then
  lab_note "Deleting these migration topics on modern-kafka"
  printf '%s\n' "$remaining"
  migration_topics --delete --if-exists
  deadline=$((SECONDS + 60))
  while true; do
    remaining=$(migration_topics --list)
    [[ -z $remaining ]] && break
    ((SECONDS < deadline)) || fail "Migration topics still present: $remaining"
    sleep 1
  done
fi

mise run verify:modern-kafka
remove_legacy_storage
lab_pass "Retired mirrors, migration topics and legacy volumes removed."
