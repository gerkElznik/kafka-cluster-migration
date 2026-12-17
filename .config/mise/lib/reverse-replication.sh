# shellcheck shell=bash
source .config/mise/lib/application-migration.sh

# Connect stores the last record read. Each saved log end is the next offset.
initialize_offsets() {
  local ends=$1 connector key offsets deadline
  connector="$writer-$topic->$dest-$topic.MirrorSourceConnector"
  key="${connector/->/--}.json"

  offsets=$(jq -ce --arg topic "$topic" --arg alias "$writer-$topic" '
    select(length == 6 and all(.[]; . > 0))
    | {offsets: [to_entries[] | {
        partition: {cluster: $alias, topic: $topic, partition: .key},
        offset: {offset: (.value - 1)}
      }]}
  ' <<<"$ends")

  kubectl apply -n modern -f - <<YAML
apiVersion: v1
kind: ConfigMap
metadata:
  name: $flow-start
data:
  $key: |-
    $offsets
YAML

  # Ask Strimzi to load the offsets while both connectors are stopped.
  kubectl patch -n modern "kafkamirrormaker2/$flow" \
    --type=json \
    --patch-file=/dev/stdin <<YAML
- op: add
  path: /spec/mirrors/0/sourceConnector/alterOffsets
  value:
    fromConfigMap:
      name: $flow-start
- op: add
  path: /metadata/annotations/strimzi.io~1mirrormaker-connector
  value: $connector
- op: add
  path: /metadata/annotations/strimzi.io~1connector-offsets
  value: alter
YAML

  deadline=$((SECONDS + 45))
  until kubectl get kafkamirrormaker2 -n modern "$flow" -o json | jq -e '
    .metadata.annotations["strimzi.io/connector-offsets"] == null and
    .status.observedGeneration == .metadata.generation and
    any(.status.conditions[]?; .type == "Ready" and .status == "True")
  ' >/dev/null; do
    ((SECONDS < deadline)) || fail "Could not initialize $flow. Check the resource conditions."
    sleep .5
  done

  # Read every offset back from Connect before allowing the first write.
  kubectl exec -n modern "$flow-mirrormaker2-0" -- \
    curl -fsS "http://localhost:8083/connectors/${connector/->/-%3E}/offsets" |
    jq -e --argjson expected "$offsets" '
      (.offsets | sort_by(.partition.partition)) == $expected.offsets
    ' >/dev/null || fail "Connector offsets do not match the saved boundary"
}

enable_return_path() {
  local boundary ends mirror

  require_open
  check_direction
  lab_heading "🪞 Starting $topic replication ($writer → $dest)"

  boundary=$(kubectl get configmap -n lab "$topic-boundary" -o json)
  [[ $(jq -r '.data.origin' <<<"$boundary") == "$writer" ]] || fail "Missing boundary for $writer"
  ends=$(jq -er '.data.positions' <<<"$boundary")

  create_mirror_if_missing "$topic" "$direction" stopped
  kubectl wait -n modern "kafkamirrormaker2/$flow" --for=condition=Ready --timeout=4m

  mirror=$(kubectl get kafkamirrormaker2 -n modern "$flow" -o json)
  if jq -e '.spec.mirrors[0].sourceConnector.state == "running"' <<<"$mirror" >/dev/null; then
    mirror_ready "$flow"
    lab_success "$flow is already running."
    return
  fi

  jq -e '
    .status.observedGeneration == .metadata.generation and
    (.status.connectors | length) == 2 and
    all(.status.connectors[]; .connector.state == "STOPPED")
  ' <<<"$mirror" >/dev/null || fail "Connectors must be stopped"

  initialize_offsets "$ends"
  check_direction
  set_state "$flow" sourceConnector running
  set_state "$flow" checkpointConnector running
  mirror_ready "$flow"
  lab_success "✅ $flow is running from the saved offsets."
}
