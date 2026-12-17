#!/usr/bin/env bash
set -euo pipefail

#MISE description="Prove that an overlapping mirror would be refused before deployment"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/drill-output.sh
source .config/mise/lib/mirrormaker2.sh

drill_heading "🔁 Replication loop simulation"
cat <<'TEXT'
Both clusters use the same topic name. If forward and reverse replication
ran at the same time, the same records could circulate indefinitely.

  legacy/points-earned
           ↓
  modern/points-earned
           ↓
  legacy/points-earned
           ↓
          ...

The migration scripts use safe_direction() in mirrormaker2.sh.
  - Each mirror must match only its assigned topic and consumer group.
  - Only one direction may run per topic.
  - Before switching, the replication and checkpoint connectors must both
    be set to stopped, and Strimzi must confirm both have stopped.

TEXT

# Exercise the real validator with a forward mirror without deploying it.
fixture=$(render_mirror points-earned forward running | yq -o=json '{"items": [.]}')
safe_direction points-earned points-earned-forward <<<"$fixture"

if safe_direction points-earned points-earned-reverse <<<"$fixture"; then
  drill_fail "safe_direction() allowed both directions for points-earned."
fi

drill_pass "safe_direction() blocked the reverse mirror during forward replication."
