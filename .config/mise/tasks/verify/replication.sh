#!/usr/bin/env bash
set -euo pipefail

#MISE description="Check both clusters, the data path and the translated group positions"
#USAGE arg "<topic>" help="points-earned or page-views"
#MISE depends=["check:k8s-cluster"]

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/application-migration.sh

select_stream "${usage_topic:?}"
require_live
check_direction
mirror_ready "$flow"
inspect ready
