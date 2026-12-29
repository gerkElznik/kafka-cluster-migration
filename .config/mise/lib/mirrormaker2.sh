# shellcheck shell=bash
# Each topic and direction gets independent offsets and checkpoints.
render_mirror() {
  local stream=$1 direction=$2 state=$3
  local legacy=bootstrap.legacy.svc:9092
  local modern=modern-kafka-kafka-bootstrap.modern.svc:9092
  local source target source_address target_address

  case "$direction" in
    forward)
      source="legacy-kafka"
      target="modern-kafka"
      source_address=$legacy
      target_address=$modern
      ;;
    reverse)
      source="modern-kafka"
      target="legacy-kafka"
      source_address=$modern
      target_address=$legacy
      ;;
    *) fail "Unknown mirror direction: $direction" ;;
  esac

  FLOW="$stream-$direction" STREAM="$stream" DIRECTION="$direction" \
    SOURCE_ALIAS="$source-$stream" SOURCE_BOOTSTRAP="$source_address" \
    TARGET_ALIAS="$target-$stream" TARGET_BOOTSTRAP="$target_address" \
    CONNECTOR_STATE="$state" render_manifest k8s/kafka-mirrormaker2-replication.yaml
}

# Repeated setup must not reset a running, paused or stopped connector.
create_mirror_if_missing() {
  local name="$1-$2" existing
  existing=$(kubectl get kafkamirrormaker2 -n modern "$name" --ignore-not-found -o name)
  if [[ -z $existing ]]; then
    render_mirror "$1" "$2" "$3" | kubectl apply -n modern -f -
  fi
}

# Only exact topic and group filters can protect the other stream from a loop.
safe_direction() {
  jq -e --arg topic "$1" --arg wanted "$2" '
    def stopped:
      .status.observedGeneration == .metadata.generation and
      .spec.mirrors[0].sourceConnector.state == "stopped" and
      .spec.mirrors[0].checkpointConnector.state == "stopped" and
      (.status.connectors | length) == 2 and
      all(.status.connectors[]; .connector.state == "STOPPED");

    all(.items[];
      .metadata.labels.stream as $stream |
      ($stream == "points-earned" or $stream == "page-views") and
      (.spec.mirrors | length) == 1 and
      .spec.mirrors[0].topicsPattern == ("^" + $stream + "$") and
      .spec.mirrors[0].groupsPattern == ("^" + $stream + "-readers$") and
      ($stream != $topic or .metadata.name == $wanted or stopped)
    )
  ' >/dev/null
}

mirror_ready() {
  local name=$1 deadline

  kubectl wait -n modern "kafkamirrormaker2/$name" \
    --for=condition=Ready \
    --timeout=5m || return 1

  kubectl get kafkamirrormaker2 -n modern "$name" -o json | jq -e '
    .spec.mirrors[0]
    | .sourceConnector.state == "running" and .checkpointConnector.state == "running"
  ' >/dev/null || return 1

  # Connect sometimes assigns tasks one reconciliation after the worker is Ready.
  deadline=$((SECONDS + 35))
  until kubectl get kafkamirrormaker2 -n modern "$name" -o json | jq -e '
    .status.observedGeneration == .metadata.generation and
    (.status.connectors | length) == 2 and
    all(.status.connectors[];
      .connector.state == "RUNNING" and
      (.tasks | length) == (if .name | endswith("MirrorSourceConnector") then 3 else 1 end) and
      all(.tasks[]; .state == "RUNNING")
    )
  ' >/dev/null; do
    if ((SECONDS >= deadline)); then
      lab_note "$name needs three replication tasks and one checkpoint task" >&2
      return 1
    fi
    sleep 1
  done
}

set_state() {
  local name=$1 connector=$2 state=$3 class
  local deadline=$((SECONDS + 25))

  case "$connector" in
    sourceConnector) class=MirrorSourceConnector ;;
    checkpointConnector) class=MirrorCheckpointConnector ;;
    *) fail "Unknown connector: $connector" ;;
  esac

  kubectl patch -n modern "kafkamirrormaker2/$name" \
    --type=json \
    --patch-file=/dev/stdin <<YAML
- op: add
  path: /spec/mirrors/0/$connector/state
  value: $state
YAML

  until kubectl get kafkamirrormaker2 -n modern "$name" -o json |
    jq -e --arg class "$class" --arg state "$state" '
      .status.observedGeneration == .metadata.generation and
      any(.status.connectors[]?;
        (.name | endswith($class)) and .connector.state == ($state | ascii_upcase)
      )
    ' >/dev/null; do
    ((SECONDS < deadline)) || fail "$name $class has not reached $state"
    sleep .35
  done
}
