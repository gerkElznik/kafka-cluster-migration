#!/usr/bin/env bash
set -euo pipefail

#MISE description="Continuously generate 5,000 events per second per topic"

source .config/mise/lib/lab-helpers.sh
check_cluster
lock_transition

lab_heading "Starting both producers at 5,000 events/s each"
for topic in points-earned page-views; do
  start_producer "$topic"
done
