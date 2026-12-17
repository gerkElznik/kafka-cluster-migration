#!/usr/bin/env bash
set -euo pipefail

#MISE description="Show publisher progress and SQL deliveries"
#MISE depends=["check:k8s-cluster"]

source .config/mise/lib/lab-helpers.sh

lab_heading "📊 Publisher and reader activity over the last second"
kubectl exec -n lab -i postgres-0 -- psql -U postgres -P pager=off < sql/status.sql
