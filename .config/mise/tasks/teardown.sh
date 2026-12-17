#!/usr/bin/env bash
set -euo pipefail

#MISE description="Delete this lab, its local registry and all its data"

source .config/mise/lib/lab-helpers.sh
local_docker

lab_line 31 "⚠️  Removing the $LAB_CLUSTER cluster, its data and the local registry"
clusters=$(kind get clusters)
if grep -Fxq "$LAB_CLUSTER" <<<"$clusters"; then
  check_cluster
  kind delete cluster \
    --name "$LAB_CLUSTER" \
    --kubeconfig "$KUBECONFIG"
fi

if docker container inspect "$registry_name" >/dev/null 2>&1; then
  check_registry_owner
  docker rm -fv "$registry_name"
fi
