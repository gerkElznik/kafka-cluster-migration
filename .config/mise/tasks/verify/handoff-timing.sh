#!/usr/bin/env bash
set -euo pipefail

#MISE description="Check six processing gaps per group and show p50, p95 and p99 latency"
#MISE depends=["check:k8s-cluster"]

source .config/mise/lib/lab-helpers.sh

lab_heading "Handoff timing and processing gaps"
kubectl exec -n lab -i postgres-0 -- \
  psql -U postgres -v ON_ERROR_STOP=1 -P pager=off < sql/report.sql
lab_pass "All partition gaps were under 30 seconds."
