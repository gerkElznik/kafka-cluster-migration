# shellcheck shell=bash
# Source this from every task that talks to Kubernetes.
set -euo pipefail

cd "${MISE_PROJECT_ROOT:?Run this task through mise}"
source .config/mise/lib/lab-output.sh
export KUBECONFIG="$PWD/.kube/config"

# Helm must use the same cluster we check below.
unset HELM_KUBEAPISERVER HELM_KUBETOKEN HELM_KUBECONTEXT HELM_KUBECAFILE
unset HELM_KUBEASUSER HELM_KUBEASGROUPS HELM_KUBEINSECURE_SKIP_TLS_VERIFY HELM_KUBETLS_SERVER_NAME

registry_name="$LAB_CLUSTER-registry"

local_docker() {
  local endpoint
  endpoint=${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}
  [[ "$endpoint" == unix://* ]] || fail "Use a local Docker socket."
  docker info >/dev/null
}

check_registry_owner() {
  local owner
  owner=$(docker inspect -f '{{index .Config.Labels "lab"}}' "$registry_name")
  [[ "$owner" == "$LAB_CLUSTER" ]] || fail "Registry $registry_name belongs to another project"
}

check_cluster() {
  local endpoint
  [[ -s "$KUBECONFIG" && "$(kubectl config current-context)" == "kind-$LAB_CLUSTER" ]] ||
    fail "Expected kind-$LAB_CLUSTER in $KUBECONFIG. Run mise run setup:k8s-cluster."

  endpoint=$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}')
  [[ "$endpoint" =~ ^https://127\.0\.0\.1:[0-9]+$ ]] || fail "Unexpected Kubernetes endpoint"

  [[ "$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')" == "$(cat .kube/uid)" ]] ||
    fail "Cluster identity changed. Check the local environment."
}

# Fail on unset or empty placeholders before sending YAML to Kubernetes.
render_manifest() {
  TEMPLATE="$1" yq -n 'load_str(strenv(TEMPLATE)) | envsubst(nu, ne)'
}

legacy_cli() {
  kubectl exec -n kafka kafka-0 -- \
    env JMX_PORT= KAFKA_HEAP_OPTS=-Xmx128M LOG_DIR=/tmp "$@"
}

sql() {
  kubectl exec -n lab postgres-0 -- psql -U postgres -Atq -v ON_ERROR_STOP=1 -c "$1"
}

start_producer() {
  local deployment="deployment/$1-producer"
  kubectl scale -n lab "$deployment" --replicas=1
  kubectl rollout status -n lab "$deployment" --timeout=2m
}

wait_for_producer_stop() {
  local topic=$1
  kubectl wait -n lab pod -l "app=$topic-producer" --for=delete --timeout=1m
  [[ $(sql "SELECT clean FROM streams WHERE topic = '$topic'") == t ]] ||
    fail "Could not confirm all $topic writes. Check the Kafka log before restarting."
}

legacy_state() {
  kubectl get namespace kafka --ignore-not-found -o jsonpath='{.metadata.labels.migration-state}'
}

verify_retired() {
  kubectl get statefulset -n kafka kafka zk -o json | jq -e '
    (.items | length) == 2 and
    all(.items[]; .spec.replicas == 0 and (.status.replicas // 0) == 0)' >/dev/null

  kubectl get pvc -n kafka -o json | jq -e '
    ([.items[] | select(.status.phase == "Bound")] | length) == 6' >/dev/null
}

require_open() {
  local marker
  marker=$(kubectl get configmap -n lab closing --ignore-not-found -o name)
  [[ -z $marker ]] || fail "Rollback window closed"
}

# The API server grants a single operator the right to change the topology.
lock_transition() {
  kubectl create configmap -n lab transition-lock --from-literal="task=$0" >/dev/null ||
    fail "Another change is in progress. Inspect the transition-lock ConfigMap."
  trap unlock_transition EXIT
}

unlock_transition() {
  kubectl delete configmap -n lab transition-lock >/dev/null
}
