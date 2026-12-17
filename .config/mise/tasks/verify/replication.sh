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
mirror_ready "$flow" >/dev/null || fail "$flow needs both replication and checkpoint connectors running"
lab_heading "MirrorMaker 2 ($writer → $dest) running 3 replication tasks and 1 checkpoint task"
inspect ready
