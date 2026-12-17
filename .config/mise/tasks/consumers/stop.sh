#!/usr/bin/env bash
set -euo pipefail

#MISE description="Gracefully stop both groups"

source .config/mise/lib/lab-helpers.sh
check_cluster

lab_heading "Stopping both consumer groups"
for topic in points-earned page-views; do
  kubectl scale -n lab "deployment/$topic-consumer" --replicas=0
  kubectl wait -n lab pod -l "app=$topic-consumer" --for=delete --timeout=1m
done
