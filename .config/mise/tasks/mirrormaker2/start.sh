#!/usr/bin/env bash
set -euo pipefail

#MISE description="Mirror the two legacy topics with independent checkpoints"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/mirrormaker2.sh

check_cluster
lock_transition
require_open

lab_heading "🪞 Starting replication for both topics (legacy-kafka → modern-kafka)"
for topic in points-earned page-views; do
  kubectl get kafkamirrormaker2 -n modern -o json |
    safe_direction "$topic" "$topic-forward" || fail "Conflicting flow for $topic"

  create_mirror_if_missing "$topic" forward running
done

# Prewarm the return path. Both connectors stay stopped until handoff.
create_mirror_if_missing points-earned reverse stopped
create_mirror_if_missing page-views reverse stopped

mirror_ready points-earned-forward
mirror_ready page-views-forward

kubectl wait -n modern \
  kafkamirrormaker2/points-earned-reverse \
  kafkamirrormaker2/page-views-reverse \
  --for=condition=Ready \
  --timeout=5m

mise run setup:kafbat-ui
