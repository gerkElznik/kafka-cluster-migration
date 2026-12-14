#!/usr/bin/env bash
set -euo pipefail

#MISE description="Continuously generate 5,000 events per second per topic"

source .config/mise/lib/lab-helpers.sh
check_cluster

for topic in points-earned page-views; do
  kubectl scale -n lab "deployment/$topic-producer" --replicas=1
  kubectl rollout status -n lab "deployment/$topic-producer" --timeout=2m
done
