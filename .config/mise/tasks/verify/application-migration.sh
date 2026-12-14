#!/usr/bin/env bash
set -euo pipefail

#MISE description="Verify the active writer, readers and reverse mirror"
#USAGE arg "<topic>" help="points-earned or page-views"

mise run verify:replication "${usage_topic:?}"
mise run apps:status
