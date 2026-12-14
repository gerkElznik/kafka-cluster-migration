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

check_direct() {
  local stream since
  for stream in points-earned page-views; do
    select_stream "$stream"
    [[ $writer == modern ]] || fail "$stream is still on legacy"
    require_live
    inspect direct
  done

  # Every partition must produce a fresh result after this check.
  since=$(sql "SELECT clock_timestamp()")
  await_sql "12 = (
    SELECT count(DISTINCT (topic, part))
    FROM receipts
    WHERE cluster = 'modern' AND fresh AND applied_at > '$since'
  )"
}

mirrors_stopped() {
  kubectl get kafkamirrormaker2 -n modern -o json | jq -e '
    def stopped:
      if .spec.replicas == 0 then .status.replicas == 0
      else
        (.status.connectors | length) == 2 and
        all(.status.connectors[]; .connector.state == "STOPPED" and (.tasks | length) == 0)
      end;

    ([.items[].metadata.name] | sort) == [
      "page-views-forward", "page-views-reverse",
      "points-earned-forward", "points-earned-reverse"
    ] and
    all(.items[];
      .spec.mirrors[0].sourceConnector.state == "stopped" and
      .spec.mirrors[0].checkpointConnector.state == "stopped" and
      .metadata.generation == .status.observedGeneration and stopped
    )
  ' >/dev/null || fail "Expected all eight connectors to be stopped"
}
