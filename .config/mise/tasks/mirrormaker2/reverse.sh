#!/usr/bin/env bash
set -euo pipefail

#MISE description="Start the return path after the last mirrored record"
#USAGE arg "<topic>" help="points-earned or page-views"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/reverse-replication.sh

check_cluster
lock_transition

select_stream "${usage_topic:?}"
enable_return_path
