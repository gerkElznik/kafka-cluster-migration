#!/usr/bin/env bash
set -euo pipefail

#MISE description="Show both clusters and each active Connect API in Kafbat"

source .config/mise/lib/lab-helpers.sh
check_cluster

lab_heading "Configuring Kafbat UI"
kubectl apply -n modern -f k8s/modern/kafbat-connect.yaml

# Each Connect endpoint belongs to the cluster receiving the mirrored records.
connect_endpoints() {
  jq -c --arg direction "$1" '
    [ .items[]
      | select(.metadata.labels.direction == $direction and .status.url)
      | {name: .metadata.name, address: .status.url}
    ]
  ' <<<"$mirrors"
}

# When legacy retires, only modern remains and all mirror workers go offline.
state=$(legacy_state)
legacy_cluster=''
forward_endpoints='[]'

if [[ -z $state ]]; then
  mirrors=$(kubectl get kafkamirrormaker2 -n modern -o json)
  forward_endpoints=$(connect_endpoints forward)
  reverse_endpoints=$(connect_endpoints reverse)

  legacy_cluster=$(cat <<YAML
      - name: legacy-kafka
        bootstrapServers: bootstrap.legacy.svc:9092
        readOnly: true
        kafkaConnect: $reverse_endpoints
YAML
  )
fi

helm upgrade --repo https://ui.charts.kafbat.io kafbat kafka-ui \
  --version "$KAFBAT_CHART_VERSION" \
  --namespace lab \
  --install \
  --wait \
  --timeout 4m \
  --values - <<YAML
fullnameOverride: kafbat
image:
  # The demo uses main for the latest Kafbat build. Pin a release in production.
  tag: main
  pullPolicy: Always
yamlApplicationConfig:
  kafka:
    clusters:
$legacy_cluster
      - name: modern-kafka
        bootstrapServers: modern-kafka-kafka-bootstrap.modern.svc:9092
        readOnly: true
        kafkaConnect: $forward_endpoints
YAML
