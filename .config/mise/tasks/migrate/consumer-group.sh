#!/usr/bin/env bash
set -euo pipefail

#MISE description="Move the group using verified MirrorMaker checkpoints"
#USAGE arg "<topic>" help="points-earned or page-views"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/application-migration.sh

check_cluster
lock_transition

select_stream "${usage_topic:?}"
move_readers migrate:consumer-group
