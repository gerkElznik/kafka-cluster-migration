#!/usr/bin/env bash
set -euo pipefail

#MISE description="Move one application to KRaft with a verified rollback path"
#USAGE arg "<topic>" help="points-earned or page-views"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/reverse-replication.sh

check_cluster
lock_transition

select_stream "${usage_topic:?}"
[[ "$writer" == legacy-kafka ]] || fail "Already on KRaft"

move_readers migrate:application
move_writer

# The new writer now feeds the return path.
select_stream "$topic"
enable_return_path
inspect ready
