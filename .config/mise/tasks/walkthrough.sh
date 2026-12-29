#!/usr/bin/env bash
set -euo pipefail

#MISE description="Print the Kafka migration walkthrough without changing the lab"

title='' step='' caution='' danger='' reset=''
if [[ -t 1 && -z ${NO_COLOR:-} && ${TERM:-} != dumb ]]; then
  title=$'\033[1;35m'
  step=$'\033[1;36m'
  caution=$'\033[1;33m'
  danger=$'\033[1;31m'
  reset=$'\033[0m'
fi

cat <<GUIDE
${title}Kafka migration walkthrough${reset}

Run one command at a time. Stop at a failed check and inspect the lab.
Skip step 1 if the lab is already set up.

${step}1. 🧱 Provision kind, ZooKeeper and Kafka, PostgreSQL, Strimzi and Kafbat${reset}
   mise run setup:k8s-cluster
   mise run setup:legacy-kafka
   mise run verify:legacy-kafka
   mise run setup:postgres-and-apps
   mise run verify:postgres-and-apps
   mise run setup:modern-kafka
   mise run verify:modern-kafka
   mise run setup:kafbat-ui
   mise run verify

${step}2. 🚀 Start both applications on legacy-kafka${reset}
   Start the Kafbat port forward in a second terminal.
   mise run kafbat-ui:port-forward

   Open http://127.0.0.1:8080 in a browser, then continue in the first terminal.
   mise run consumers:start
   mise run producers:start
   mise run apps:status

   Each producer generates 5,000 events/s. Stop them between exercises
   with mise run producers:stop and restart them before continuing.

${step}3. 🪞 Mirror both topics to KRaft and check the live traffic${reset}
   mise run mirrormaker2:start
   mise run verify:replication points-earned
   mise run verify:replication page-views

   If the port forward stops, restart it and refresh Kafbat.

${caution}4. 🧪 Optional failure drills before migration${reset}
   mise run test:replication-loop
   mise run test:stalled-replication
   mise run test:out-of-order-event
   mise run test:consumer-replay points-earned
   mise run test:consumer-replay page-views

${step}5. 🎯 Move points-earned while page-views stays on legacy-kafka${reset}
   Only the points-earned producer restarts. It continues with the next event ID.
   mise run verify:replication points-earned
   mise run migrate:consumer-group points-earned
   mise run apps:status
   mise run migrate:producer points-earned
   mise run mirrormaker2:reverse points-earned
   mise run verify:application-migration points-earned
   mise run verify:replication page-views

${step}6. 🔄 Roll back points-earned, move it again, then move page-views${reset}
   mise run rollback:application points-earned
   mise run verify:replication points-earned
   mise run migrate:application points-earned
   mise run verify:application-migration points-earned
   mise run migrate:application page-views
   mise run verify:application-migration page-views
   mise run verify:handoff-timing

${caution}7. 🔒 Optional retirement while both applications are live${reset}
   Skip this step to keep rollback available. Closing the window disables rollback.
   mise run mirrormaker2:stop
   mise run decommission:legacy-kafka

${step}8. ✅ Stop input, verify all records and stop the readers${reset}
   mise run producers:stop
   mise run verify:final-results
   mise run consumers:stop

${danger}9. 🧹 Optional cleanup after legacy retirement and successful verification${reset}
   Permanently delete the six legacy volumes, four mirrors and ten migration topics.
   Keep both modern application topics and PostgreSQL.
   mise run cleanup:mirrormaker2

${danger}10. Optional teardown deletes the cluster, registry and all lab data${reset}
   mise run teardown
GUIDE
