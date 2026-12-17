#!/usr/bin/env bash
set -euo pipefail

#MISE description="Check PostgreSQL 18, its persistent data directory and the application schema"
#MISE depends=["check:k8s-cluster"]

source .config/mise/lib/lab-helpers.sh

kubectl rollout status -n lab statefulset/postgres --timeout=2m
kubectl rollout status -n lab deployment/kafka-migration-verifier --timeout=2m

version=$(sql "SHOW server_version")
directory=$(sql "SHOW data_directory")
echo "PostgreSQL $version uses $directory"
[[ $version == 18.* ]] || fail "Expected PostgreSQL 18"
[[ $directory == /var/lib/postgresql/18/docker ]] || fail "Unexpected PostgreSQL data directory"

kubectl get pod -n lab postgres-0 -o json | jq -e '
  any(.spec.volumes[];
    .name == "data" and .persistentVolumeClaim.claimName == "data-postgres-0"
  ) and
  any(.spec.containers[].volumeMounts[];
    .name == "data" and .mountPath == "/var/lib/postgresql"
  )
' >/dev/null || fail "Expected the PostgreSQL volume at /var/lib/postgresql"

schema_ready=$(sql "
  SELECT count(*) = 2
     AND to_regprocedure('apply_batch(text,text,bigint[],bigint[],integer[],bigint[])') IS NOT NULL
  FROM streams
  WHERE topic IN ('points-earned', 'page-views')
")
[[ $schema_ready == t ]] || fail "Missing workload schema"
lab_pass "The database, workload schema and verifier are ready."
