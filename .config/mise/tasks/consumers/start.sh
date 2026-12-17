#!/usr/bin/env bash
set -euo pipefail

#MISE description="Start one reader per partition"

source .config/mise/lib/lab-helpers.sh
check_cluster

lab_heading "Starting six readers per topic"
kubectl scale -n lab \
  deployment/points-earned-consumer \
  deployment/page-views-consumer \
  --replicas=6

kubectl rollout status -n lab deployment/points-earned-consumer --timeout=2m
kubectl rollout status -n lab deployment/page-views-consumer --timeout=2m
