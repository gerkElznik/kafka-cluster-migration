#!/usr/bin/env bash
set -euo pipefail

#MISE description="Finish in-flight writes and stop new input"

source .config/mise/lib/lab-helpers.sh
check_cluster
lock_transition

lab_heading "Stopping both producers and checking pending writes"
kubectl scale -n lab \
  deployment/points-earned-producer \
  deployment/page-views-producer \
  --replicas=0

for topic in points-earned page-views; do
  wait_for_producer_stop "$topic"
done
