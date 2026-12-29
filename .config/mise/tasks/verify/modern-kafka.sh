#!/usr/bin/env bash
set -euo pipefail

#MISE description="Check broker and controller spread and topic reconciliation"
#MISE depends=["check:k8s-cluster"]

source .config/mise/lib/lab-helpers.sh

# Each zone gets one broker and one controller.
for pool in broker controller; do
  kubectl get pods -n modern -l "pool=$pool" -o json | jq -e '
    ([.items[].spec.nodeName] | unique | length) == 3 and
    all(.items[]; any(.status.conditions[]; .type == "Ready" and .status == "True"))
  ' >/dev/null || fail "Expected three ready $pool pods on separate workers"
done

kubectl get kafkatopic -n modern points-earned page-views -o json | jq -e '
  all(.items[];
    .spec.partitions == 6 and
    .spec.replicas == 3 and
    .status.observedGeneration == .metadata.generation and
    any(.status.conditions[]; .type == "Ready" and .status == "True")
  )
' >/dev/null || fail "Strimzi has not reconciled both topics"

# Compare the declared topics with what Kafka actually serves.
broker=$(kubectl get pod -n modern -l pool=broker -o jsonpath='{.items[0].metadata.name}')
kubectl exec -n modern "$broker" -c kafka -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server modern-kafka-kafka-bootstrap:9092 \
  --describe \
  --topic 'points-earned|page-views' |
  awk '
    /PartitionCount: 6/ && /ReplicationFactor: 3/ && /min.insync.replicas=2/ &&
    /cleanup.policy=delete/ && /retention.ms=604800000/ && /unclean.leader.election.enable=false/ {
      print
      topics++
    }
    /Isr: *[0-9]+,[0-9]+,[0-9]+/ { healthy++ }
    END { exit topics != 2 || healthy != 12 }
  '
lab_pass "Both KRaft topics are ready with three in-sync replicas per partition."
