#!/usr/bin/env bash
set -euo pipefail

#MISE description="Browse Kafbat at http://127.0.0.1:8080"
#MISE depends=["check:k8s-cluster"]

source .config/mise/lib/lab-helpers.sh

lab_heading "Kafbat UI  http://127.0.0.1:8080"
kubectl port-forward -n lab --address 127.0.0.1 svc/kafbat 8080:80
