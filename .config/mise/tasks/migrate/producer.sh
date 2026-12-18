#!/usr/bin/env bash
set -euo pipefail

#MISE description="Stop the producer, verify replication and restart it on the destination"
#USAGE arg "<topic>" help="points-earned or page-views"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/application-migration.sh

check_cluster
lock_transition

select_stream "${usage_topic:?}"
move_writer
