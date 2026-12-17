#!/usr/bin/env bash
set -euo pipefail

#MISE description="Create the local registry and three-zone kind cluster"

source .config/mise/lib/lab-helpers.sh
local_docker

lab_heading "Setting up the $LAB_CLUSTER kind cluster and local registry"
# Reuse only the kind cluster created by this checkout.
mkdir -p .kube
clusters=$(kind get clusters)
if grep -Fxq "$LAB_CLUSTER" <<<"$clusters"; then
  check_cluster
else
  kind create cluster \
    --name "$LAB_CLUSTER" \
    --image "$NODE_IMAGE" \
    --config k8s/kind.yaml \
    --kubeconfig "$KUBECONFIG"

  kubectl get namespace kube-system -o jsonpath='{.metadata.uid}' > .kube/uid
fi

# Publish images on loopback. The kind nodes reach the registry over Docker.
if docker container inspect "$registry_name" >/dev/null 2>&1; then
  check_registry_owner
  docker start "$registry_name" >/dev/null
else
  docker run --detach \
    --name "$registry_name" \
    --label "lab=$LAB_CLUSTER" \
    --network kind \
    --publish "127.0.0.1:${REGISTRY#*:}:5000" \
    "$REGISTRY_IMAGE"
fi

# Docker can expose the port before the registry is ready to handle requests.
curl -fsS "http://$REGISTRY/v2/" \
  --retry 10 \
  --retry-all-errors \
  --retry-delay 1 \
  --output /dev/null

# Map the host image address to the registry inside each node.
dir="/etc/containerd/certs.d/$REGISTRY"
for node in $(kind get nodes --name "$LAB_CLUSTER"); do
  docker exec "$node" mkdir -p "$dir"
  docker exec -i "$node" cp /dev/stdin "$dir/hosts.toml" <<EOF
[host."http://$registry_name:5000"]
EOF
done

mise run verify:k8s-cluster

echo
lab_heading "$(printf 'k9s --context %q --kubeconfig %q' "kind-$LAB_CLUSTER" "$KUBECONFIG")"
