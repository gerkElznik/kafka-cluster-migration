# shellcheck shell=bash
source .config/mise/lib/application-migration.sh

# Read these markers under the transition lock. Acceptance belongs to one volume.
load_acceptance() {
  postgres_uid=$(kubectl get pvc -n lab data-postgres-0 -o jsonpath='{.metadata.uid}')
  [[ -n $postgres_uid ]] || fail "No PostgreSQL volume"

  accepted=$(kubectl get configmap -n lab accepted --ignore-not-found -o jsonpath='{.data.uid}')
  if [[ -n $accepted && $accepted != "$postgres_uid" ]]; then
    fail "Different lab run"
  fi
}

legacy_claims=(datadir-kafka-{0..2} datadir-zk-{0..2})

legacy_storage() {
  kubectl get pvc,pv -n legacy -o json | jq -c --args '
    def legacy: .namespace == "legacy" and (.name as $name | $ARGS.positional | index($name) != null);
    {
      claims: [.items[] | select(.kind == "PersistentVolumeClaim" and (.metadata | legacy))],
      volumes: [.items[] | select(.kind == "PersistentVolume" and (.spec.claimRef | legacy))]
    }
  ' "${legacy_claims[@]}"
}

verify_legacy_offline() {
  kubectl get statefulset -n legacy kafka zk -o json | jq -e '
    (.items | length) == 2 and
    all(.items[]; .spec.replicas == 0 and (.status.replicas // 0) == 0)' >/dev/null ||
    fail "Legacy Kafka and ZooKeeper must both be stopped"
}

verify_retired() {
  local storage
  verify_legacy_offline
  storage=$(kubectl get namespace legacy -o jsonpath='{.metadata.labels.migration-storage}')
  if [[ $storage == removed ]]; then
    legacy_storage | jq -e '.claims == [] and .volumes == []' >/dev/null ||
      fail "Legacy storage still exists after cleanup"
  else
    legacy_storage | jq -e '(.claims | length) == 6 and all(.claims[]; .status.phase == "Bound")' >/dev/null ||
      fail "Expected all six legacy claims to be bound"
  fi
}

check_legacy_storage() {
  verify_legacy_offline
  kubectl get pods -n legacy -o json | jq -e --args '
    all(.items[].spec.volumes[]?.persistentVolumeClaim.claimName // empty;
        . as $name | $ARGS.positional | index($name) == null)
  ' "${legacy_claims[@]}" >/dev/null || fail "A pod still uses legacy storage"

  # A retry may find only some claims, or volumes still being reclaimed.
  legacy_storage | jq -e '
    .volumes as $volumes |
    all($volumes[]; .spec.persistentVolumeReclaimPolicy == "Delete") and
    all(.claims[]; . as $claim |
      .status.phase == "Bound" and .spec.storageClassName == "fast" and
      .metadata.labels.name == (.metadata.name | split("-")[1]) and
      any($volumes[]; .metadata.name == $claim.spec.volumeName and
          .spec.claimRef.uid == $claim.metadata.uid))
  ' >/dev/null || fail "Unexpected legacy claim, volume binding or reclaim policy"
}

remove_legacy_storage() {
  if [[ $(kubectl get namespace legacy -o jsonpath='{.metadata.labels.migration-storage}') == removed ]]; then
    verify_retired
    return
  fi
  check_legacy_storage
  lab_note "Permanently deleting the retired Kafka and ZooKeeper data"
  kubectl delete pvc -n legacy "${legacy_claims[@]}" --ignore-not-found --timeout=2m

  local deadline=$((SECONDS + 120)) storage
  while true; do
    storage=$(legacy_storage)
    jq -e '.claims == [] and .volumes == []' <<<"$storage" >/dev/null && break
    ((SECONDS < deadline)) || fail "Legacy storage is still being reclaimed. Check the persistent volumes."
    sleep 1
  done
  kubectl label namespace legacy migration-storage=removed --overwrite
}

check_direct() {
  local stream since
  for stream in points-earned page-views; do
    select_stream "$stream"
    [[ $writer == modern-kafka ]] || fail "$stream is still on legacy-kafka"
    require_live
    inspect direct
  done

  # Every partition must produce a fresh result after this check.
  since=$(sql "SELECT clock_timestamp()")
  await_sql "12 = (
    SELECT count(DISTINCT (topic, part))
    FROM receipts
    WHERE cluster = 'modern-kafka' AND fresh AND applied_at > '$since'
  )"
}

mirrors_stopped() {
  local state
  state=$(legacy_state)
  kubectl get kafkamirrormaker2 -n modern -o json | jq -e --arg state "$state" '
    def stopped:
      if .spec.replicas == 0 then .status.replicas == 0
      else
        (.status.connectors | length) == 2 and
        all(.status.connectors[]; .connector.state == "STOPPED" and (.tasks | length) == 0)
      end;

    [
      "page-views-forward", "page-views-reverse",
      "points-earned-forward", "points-earned-reverse"
    ] as $expected |
    ([.items[].metadata.name] | sort) as $found |
    # After retirement, cleanup may already have removed some or all mirrors.
    (if $state == "retired" then
       ($found - $expected | length) == 0 and all(.items[]; .spec.replicas == 0)
     else $found == $expected end) and
    all(.items[];
      .spec.mirrors[0].sourceConnector.state == "stopped" and
      .spec.mirrors[0].checkpointConnector.state == "stopped" and
      .metadata.generation == .status.observedGeneration and stopped
    )
  ' >/dev/null || fail "Unexpected mirrors or MirrorMaker 2 has not fully stopped"
}
