#!/usr/bin/env bash
set -euo pipefail

#MISE description="Build Kafka 2.8.2 and start the ZooKeeper servers and brokers"

source .config/mise/lib/lab-helpers.sh
check_cluster

state=$(legacy_state)
if [[ -n $state ]]; then
  lab_note "Legacy is $state. Skipping source provisioning."
  exit 0
fi

lab_heading "Setting up ZooKeeper and legacy Kafka"
local_docker
image="$REGISTRY/legacy-kafka:2.8.2"
docker build -q -t "$image" images/legacy
docker push -q "$image"

kubectl apply -f - <<'YAML'
apiVersion: v1
kind: Namespace
metadata:
  name: legacy
YAML

kubectl apply -f k8s/legacy/storageclass.yaml

# Kafka registers its brokers with ZooKeeper at startup.
kubectl apply -n legacy -f k8s/legacy/zookeeper.yaml
kubectl rollout status -n legacy statefulset/zk --timeout=5m

kubectl apply -n legacy -f k8s/legacy/kafka.yaml
kubectl rollout status -n legacy statefulset/kafka --timeout=15m

# On the source cluster, an operator creates each topic with the Kafka CLI.
for topic in points-earned page-views; do
  legacy_cli kafka-topics.sh \
    --bootstrap-server bootstrap:9092 \
    --create \
    --if-not-exists \
    --topic "$topic" \
    --partitions 6 \
    --replication-factor 3
done
