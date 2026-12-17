#!/usr/bin/env bash
set -euo pipefail

#MISE description="Pause the points-earned mirror and prove the readiness gate fails closed"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/drill-output.sh
source .config/mise/lib/application-migration.sh

check_cluster
lock_transition

select_stream points-earned
drill_heading "⏸️  Stalled replication ($topic)"
require_live
mirror_ready "$flow"
inspect ready

resume_replication() {
  drill_note "Patching $flow to resume replication so $dest can catch up."
  set_state "$flow" sourceConnector running
}

# Resume the connector on exit even if the lag check fails.
trap 'resume_replication; unlock_transition' EXIT
drill_note "Patching $flow to pause its MirrorMaker 2 source connector."
echo "Writes continue on $writer, so $dest falls behind."
set_state "$flow" sourceConnector paused
before=$(sql "SELECT sent FROM streams WHERE topic = '$topic'")
await_sql "sent > $before + 15000"

if mirror_ready "$flow" >/dev/null; then
  drill_fail "Paused connector passed readiness"
fi
if output=$(inspect lag 2>&1) || ! grep -q 'replication pending' <<<"$output"; then
  drill_fail "Expected measured lag, got $output"
fi
drill_note "The paused connector failed the readiness check as expected."
echo "Migration would stop here, leaving ${topic}-readers on $writer."
head -1 <<<"$output"

resume_replication
trap unlock_transition EXIT
mirror_ready "$flow"
inspect ready
drill_pass "The readiness check caught the stall and passed after recovery."
