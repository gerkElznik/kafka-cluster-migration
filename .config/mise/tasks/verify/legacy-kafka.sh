#!/usr/bin/env bash
set -euo pipefail

#MISE description="Verify broker registration and all twelve replicated partitions"
#MISE depends=["check:k8s-cluster"]

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/legacy-retirement.sh

if [[ $(legacy_state) == retired ]]; then
  verify_retired
  lab_pass "Legacy Kafka and ZooKeeper are retired."
  exit 0
fi

# ZooKeeper may list the brokers in any order.
ids=$(legacy_cli zookeeper-shell.sh zk-0.zk:2181 ls /brokers/ids | grep '^\[10')
jq -e 'sort == [100, 101, 102]' <<<"$ids" >/dev/null ||
  fail "Unexpected broker IDs: $ids"

for topic in points-earned page-views; do
  legacy_cli kafka-topics.sh \
    --bootstrap-server bootstrap:9092 \
    --describe \
    --topic "$topic" |
    awk '
      /Isr:/ { print }
      /Isr: *[0-9]+,[0-9]+,[0-9]+/ { healthy++ }
      END { exit healthy != 6 }
    '
done
lab_pass "All 12 legacy partitions have three in-sync replicas."
