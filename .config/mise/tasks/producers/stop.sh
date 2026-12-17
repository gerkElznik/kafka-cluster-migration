#!/usr/bin/env bash
set -euo pipefail

#MISE description="Finish in-flight writes and stop new input"

source .config/mise/lib/lab-helpers.sh
check_cluster

lab_heading "Stopping both producers and checking pending writes"
kubectl scale -n lab \
  deployment/points-earned-producer \
  deployment/page-views-producer \
  --replicas=0

# A clean shutdown accounts for every outstanding send.
for topic in points-earned page-views; do
  kubectl wait -n lab pod -l "app=$topic-producer" --for=delete --timeout=1m
  [[ $(sql "SELECT clean FROM streams WHERE topic = '$topic'") == t ]] ||
    fail "Unresolved $topic sends"
done
