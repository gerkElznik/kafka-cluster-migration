# shellcheck shell=bash
source .config/mise/lib/mirrormaker2.sh

# A rollback follows the same steps with the source and destination swapped.
select_stream() {
  topic=$1
  case "$topic" in
    points-earned|page-views) ;;
    *) fail "Unknown topic: $topic" ;;
  esac

  writer=$(sql "SELECT writer FROM streams WHERE topic = '$topic'")
  case "$writer" in
    legacy)
      dest=modern
      direction=forward
      ;;
    modern)
      dest=legacy
      direction=reverse
      ;;
    *) fail "No known writer for $topic" ;;
  esac

  flow="$topic-$direction"
  producer="deployment/$topic-producer"
  consumer="deployment/$topic-consumer"
}

inspect() {
  kubectl exec -n lab deployment/kafka-migration-verifier -- \
    /lab inspect "$1" "$topic" "$writer" "$dest"
}

signal_writer() {
  kubectl exec -n lab "$producer" -- /lab signal "$1"
}

await_sql() {
  local condition=$1 deadline=$((SECONDS + 15))

  until [[ $(sql "SELECT ($condition) FROM streams WHERE topic = '$topic'") == t ]]; do
    ((SECONDS < deadline)) || fail "Writer condition not met: $condition"
    sleep .3
  done
}

require_live() {
  local active measured

  active=$(sql "
    SELECT NOT clean AND NOT paused AND last_ack > now() - interval '3 seconds'
    FROM streams
    WHERE topic = '$topic'
  ")
  [[ $active == t ]] || fail "Expected live $topic publisher"

  measured=$(sql "
    SELECT coalesce(sum(last_id - first_id + 1) / 2, 0)::int
    FROM batches
    WHERE topic = '$topic' AND writer = '$writer'
      AND acknowledged > now() - interval '2 seconds'
  ")
  echo "$topic publisher $measured/s (minimum 4500/s over two seconds)"
  ((measured >= 4500)) || fail "Wait for steady publication"

  kubectl get pods -n lab -l "app=$topic-consumer" -o json | jq -e '
    [.items[].spec.nodeName] | group_by(.) | map(length) == [2, 2, 2]
  ' >/dev/null || fail "Expected two $topic readers on each of three workers"
}

check_direction() {
  kubectl get kafkamirrormaker2 -n modern -o json | safe_direction "$topic" "$flow" ||
    fail "Opposing flow or unverified connector filters for $topic"
}

begin_phase() {
  phase_id=$(sql "
    INSERT INTO handoffs (stream, destination, phase)
    VALUES ('$topic', '$dest', '$1')
    RETURNING id
  ")
}

end_phase() {
  sql "UPDATE handoffs SET finished = clock_timestamp() WHERE id = $phase_id"
}

resume_original() {
  sql "UPDATE handoffs SET phase = 'refused', finished = clock_timestamp() WHERE id = $phase_id"

  kubectl scale -n lab "$consumer" --replicas=6
  if [[ $1 == stopped ]]; then
    set_state "$flow" checkpointConnector running
  fi

  inspect ready
  fail "No safe checkpoint. The original group resumed. Recheck the mirror before retrying."
}

move_readers() {
  local before began retry=false

  require_open
  check_direction
  require_live
  mirror_ready "$flow"
  inspect ready

  # A retry can widen the replay window. Only loyalty credits can absorb replays.
  if [[ $topic == points-earned && $(sql "
    SELECT phase FROM handoffs WHERE stream = '$topic' ORDER BY id DESC LIMIT 1
  ") == refused ]]; then
    retry=true
    set_state "$flow" checkpointConnector paused
    before=$(sql "SELECT sent FROM streams WHERE topic = '$topic'")
    await_sql "sent >= $before + 10000"
  fi

  begin_phase readers
  began=$SECONDS
  kubectl scale -n lab "$consumer" --replicas=0
  kubectl wait -n lab pod -l "app=$topic-consumer" --for=delete --timeout=25s

  # Check the translated offsets both before and after freezing checkpoints.
  if [[ $retry == true ]]; then
    set_state "$flow" checkpointConnector running
  fi
  inspect handoff || resume_original running
  set_state "$flow" checkpointConnector stopped
  inspect handoff || resume_original stopped

  kubectl set env -n lab "$consumer" CLUSTER="$dest" RESUME=true
  kubectl scale -n lab "$consumer" --replicas=6
  inspect active
  end_phase
  echo "$topic readers now on $dest. Handoff took $((SECONDS - began)) seconds."
}

move_writer() {
  local began ends

  require_open
  check_direction
  kubectl get kafkamirrormaker2 -n modern "$flow" -o json | jq -e '
    .metadata.generation == .status.observedGeneration and
    any(.status.connectors[];
      (.name | endswith("MirrorCheckpointConnector")) and .connector.state == "STOPPED"
    ) and
    any(.status.connectors[];
      (.name | endswith("MirrorSourceConnector")) and .connector.state == "RUNNING" and
      (.tasks | length) == 3 and all(.tasks[]; .state == "RUNNING")
    )
  ' >/dev/null || fail "Expected a stopped checkpoint connector and three active replication tasks"

  require_live
  inspect active
  begin_phase writer
  began=$SECONDS

  # Drain outstanding writes, then stop replication at a verified log boundary.
  signal_writer pause
  await_sql paused
  inspect tail
  set_state "$flow" sourceConnector stopped
  ends=$(inspect tail)

  # The return path starts at the first record written directly to the destination.
  kubectl apply -n lab -f - <<YAML
apiVersion: v1
kind: ConfigMap
metadata:
  name: $topic-boundary
data:
  origin: $dest
  positions: '$ends'
YAML

  signal_writer "$dest"
  await_sql "writer = '$dest' AND NOT paused"
  await_sql "sent >= (extract(epoch FROM now()) * 1000000 - started) / 200 - 1000"
  end_phase
  echo "$topic writer now on $dest. Handoff took $((SECONDS - began)) seconds."
}
