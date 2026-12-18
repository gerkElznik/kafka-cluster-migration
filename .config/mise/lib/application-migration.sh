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
  local line
  local -a check=(kubectl exec -n lab deployment/kafka-migration-verifier --
    /lab inspect "$1" "$topic" "$writer" "$dest")

  case "$1" in
    ready)
      "${check[@]}" | while IFS= read -r line; do
        case "$line" in
          "Gap by partition"*) lab_heading "$line" ;;
          "PASS  "*) lab_success "✅ $line" ;;
          *) printf '%s\n' "$line" ;;
        esac
      done
      ;;
    # The verifier can report the same mismatch every 400 ms.
    handoff) "${check[@]}" 2>&1 | uniq >&2 ;;
    *) "${check[@]}" ;;
  esac
}

await_sql() {
  local condition=$1 deadline=$((SECONDS + 15))

  until [[ $(sql "SELECT ($condition) FROM streams WHERE topic = '$topic'") == t ]]; do
    ((SECONDS < deadline)) || fail "${2:-Writer condition not met: $condition}"
    sleep .3
  done
}

require_live() {
  local active measured

  active=$(sql "
    SELECT NOT clean AND last_ack > now() - interval '3 seconds'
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
  local checkpoint_state=$1 task=$2
  lab_note "⚠️  Could not verify a safe checkpoint on $dest. Restoring readers on $writer." >&2
  sql "UPDATE handoffs SET phase = 'refused', finished = clock_timestamp() WHERE id = $phase_id"

  kubectl scale -n lab "$consumer" --replicas=6
  if [[ $checkpoint_state == stopped ]]; then
    set_state "$flow" checkpointConnector running
  fi

  inspect ready || fail "Could not confirm recovery on $writer. Run 'mise run apps:status' before retrying."
  {
    lab_note "Handoff stopped. All six $topic readers resumed on $writer."
    echo "The checkpoint can lag behind the final commit. Check replication first."
    lab_heading "  mise run verify:replication $topic"
    echo "If it passes, retry the handoff."
    lab_heading "  mise run $task $topic"
  } >&2
  exit 1
}

move_readers() {
  local task=$1 before began stop_step=''

  require_open
  check_direction
  lab_heading "🔄 Moving consumer group ${topic}-readers from $writer to $dest"
  echo "All six readers keep the same topic and group ID."
  echo "The producer stays on $writer. MirrorMaker 2 copies $topic to $dest."
  echo "Offsets can differ between clusters. For each partition, a checkpoint maps"
  echo "the group's committed offset on $writer to where it can resume on $dest."
  require_live
  mirror_ready "$flow"
  inspect ready

  # Give the final translation room to advance. Only loyalty can absorb replays.
  if [[ $topic == points-earned ]]; then
    lab_note "1. Pausing checkpoint updates until Kafka acknowledges 10,000 more events"
    echo "   This takes about 2 seconds. Readers and data replication keep running."
    trap 'set_state "$flow" checkpointConnector running; unlock_transition' EXIT
    set_state "$flow" checkpointConnector paused
    before=$(sql "SELECT sent FROM streams WHERE topic = '$topic'")
    await_sql "sent >= $before + 10000"
    stop_step='2. '
  fi

  begin_phase readers
  began=$SECONDS
  lab_heading "${stop_step}Stopping all six consumers on $writer to capture their final offsets"
  kubectl scale -n lab "$consumer" --replicas=0
  kubectl wait -n lab pod -l "app=$topic-consumer" --for=delete --timeout=25s

  if [[ $topic == points-earned ]]; then
    lab_heading "3. Resuming checkpoint updates so MirrorMaker 2 can translate those offsets"
    set_state "$flow" checkpointConnector running
    trap unlock_transition EXIT
  fi

  # Check the translated offsets both before and after freezing checkpoints.
  lab_heading "Checking for an exact checkpoint match on all six partitions"
  inspect handoff || resume_original running "$task"
  set_state "$flow" checkpointConnector stopped
  inspect handoff || resume_original stopped "$task"

  lab_heading "Switching $consumer to CLUSTER=$dest, RESUME=true"
  kubectl set env -n lab "$consumer" CLUSTER="$dest" RESUME=true
  kubectl scale -n lab "$consumer" --replicas=6
  inspect active
  end_phase
  lab_success "✅ All six $topic readers are on $dest. Handoff took $((SECONDS - began)) seconds."
}

move_writer() {
  local began last_sent ends

  require_open
  check_direction
  lab_heading "🔄 Moving the $topic producer ($writer → $dest)"
  echo "Publishing pauses briefly while this producer restarts. The readers stay on $dest."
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

  lab_heading "Stopping $producer on $writer and waiting for pending writes"
  kubectl scale -n lab "$producer" --replicas=0
  wait_for_producer_stop "$topic"
  last_sent=$(sql "SELECT sent FROM streams WHERE topic = '$topic'")

  lab_heading "Checking that the final event IDs match on all six partitions"
  inspect tail >/dev/null
  lab_heading "Stopping $flow and rechecking the final event IDs"
  set_state "$flow" sourceConnector stopped
  ends=$(inspect tail)

  # The return path starts at the first record written directly to the destination.
  echo "Saving $dest log end offsets for replication back to $writer (P0–P5) $ends"
  kubectl apply -n lab -f - <<YAML
apiVersion: v1
kind: ConfigMap
metadata:
  name: $topic-boundary
data:
  origin: $dest
  positions: '$ends'
YAML

  lab_heading "Restarting $producer with CLUSTER=$dest at event $((last_sent + 1))"
  kubectl set env -n lab "$producer" CLUSTER="$dest"
  start_producer "$topic"
  await_sql "writer = '$dest' AND NOT clean AND sent > $last_sent" \
    "No new $topic writes confirmed on $dest. Check the producer logs before retrying."
  end_phase
  lab_success "✅ New $topic writes confirmed on $dest. Handoff took $((SECONDS - began)) seconds."
}
