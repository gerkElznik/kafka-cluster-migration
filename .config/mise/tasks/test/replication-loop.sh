#!/usr/bin/env bash
set -euo pipefail

#MISE description="Prove that an overlapping mirror would be refused before deployment"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/mirrormaker2.sh

# Exercise the real validator with a forward mirror without deploying it.
fixture=$(render_mirror points-earned forward running | yq -o=json '{"items": [.]}')
safe_direction points-earned points-earned-forward <<<"$fixture"

if safe_direction points-earned points-earned-reverse <<<"$fixture"; then
  fail "Validator accepted a loop"
fi

echo "Blocked: legacy/points-earned -> modern/points-earned -> legacy/points-earned"
