#!/usr/bin/env bash
set -euo pipefail

#MISE description="Pause the points-earned mirror and prove the readiness gate fails closed"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/application-migration.sh

check_cluster
lock_transition

select_stream points-earned
require_live
mirror_ready "$flow"
inspect ready

# Resume the connector on exit even if the lag check fails.
trap 'set_state "$flow" sourceConnector running; unlock_transition' EXIT
set_state "$flow" sourceConnector paused
before=$(sql "SELECT sent FROM streams WHERE topic = '$topic'")
await_sql "sent > $before + 15000"

if mirror_ready "$flow"; then
  fail "Paused connector passed readiness"
fi
if output=$(inspect lag 2>&1) || ! grep -q 'replication pending' <<<"$output"; then
  fail "Expected measured lag, got $output"
fi
echo "Move refused. $(head -1 <<<"$output")"

set_state "$flow" sourceConnector running
trap unlock_transition EXIT
mirror_ready "$flow"
inspect ready
