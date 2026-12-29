#!/usr/bin/env bash
set -euo pipefail

#MISE description="Return a migrated stream to legacy and restore forward replication"
#USAGE arg "<topic>" help="points-earned or page-views"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/reverse-replication.sh

check_cluster
lock_transition

select_stream "${usage_topic:?}"
[[ "$writer" == modern-kafka ]] || fail "Already on legacy-kafka"

move_readers rollback:application
move_writer

# The new writer now feeds the return path.
select_stream "$topic"
enable_return_path
inspect ready
