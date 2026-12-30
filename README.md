# Kafka cluster migration

Migrate two Go applications from Kafka 2.8.2 with ZooKeeper to Kafka 4.4.0
with KRaft.  First move the consumer group and producer for `points-earned`,
then roll them back while `page-views` keeps running.  After migrating both
applications, compare the committed Kafka records with the credits and
page views in PostgreSQL.

[Follow the migration in Kafbat](docs/walkthrough.md) for screenshots,
the final PostgreSQL results and a video of six consumers
joining `points-earned-readers` on `modern-kafka`.

Both Kafka clusters run in a single Kubernetes cluster.

| Kafka cluster | Kubernetes namespace | Components |
| --- | --- | --- |
| `legacy-kafka` | `legacy` | Three Kafka 2.8.2 brokers and three ZooKeeper 3.9.4 servers |
| `modern-kafka` | `modern` | Three Kafka 4.4.0 brokers and three dedicated KRaft controllers managed by Strimzi 1.4.0 |

The `lab` namespace hosts the producers, consumers, PostgreSQL 18,
the migration verifier and Kafbat UI.

## Start the lab

Use Docker with a local socket and [mise](https://mise.jdx.dev/).  Before trusting
the checkout, review the [mise configuration](.config/mise/config.toml) for the
tools, chart versions and task order.  Each [setup task](.config/mise/tasks/setup)
shows the commands for one stage of the walkthrough.

Run these commands from the repository root.  `mise run walkthrough` prints
the individual steps without contacting Kubernetes.  `mise run setup` runs
the provisioning tasks together.

```sh
mise trust
mise install
mise run walkthrough
mise run setup
mise run verify
```

[kind](k8s/kind.yaml) creates a Kubernetes control plane and three worker
nodes.  Each worker has a different zone label to simulate production
placement.  All three share one Docker host.  The local image registry
listens on `127.0.0.1:5012`.  Use `mise exec -- kubectl get nodes` to
query the Kubernetes cluster using this checkout's `.kube/config`.

For sizing, the [sample run](docs/walkthrough.md#resource-usage) peaked at
about 12.4 CPU cores and 18.3 GiB of memory across the lab containers.

Each Kafka broker requests 20 GiB of storage and PostgreSQL requests 50 GiB.
The [local storage provisioner](k8s/legacy/storageclass.yaml) uses the
Docker host's disk.  PostgreSQL keeps one row per delivery in `receipts`,
so disk usage grows as long as the applications run.

## How the Kafka clusters are configured

On **`legacy-kafka`**, separate StatefulSets run the [Kafka brokers](k8s/legacy/kafka.yaml)
and [ZooKeeper servers](k8s/legacy/zookeeper.yaml).  The brokers use
[Java 11](images/legacy/Dockerfile) and advertise their pod IPs, so Kafka
clients run inside the Kubernetes cluster.  The [setup task](.config/mise/tasks/setup/legacy-kafka.sh)
uses `kafka-topics.sh` to create `points-earned` and `page-views` with
six partitions and three replicas per partition.

On **`modern-kafka`**, Strimzi's Cluster Operator deploys one broker and one
KRaft controller per worker using two [`KafkaNodePool` resources](k8s/modern/cluster.yaml).
The Topic Operator creates the same two topics from the
[`KafkaTopic` manifests](k8s/modern/topics.yaml).  They specify six partitions,
three replicas per partition, `min.insync.replicas=2` and seven days of retention.
Inspect the topic configuration and status with
`mise exec -- kubectl -n modern get kafkatopic -o yaml`.

Keep this lab local.  Kafka uses plaintext listeners and PostgreSQL uses
`trust` authentication.  The older brokers also allow unclean leader
elections and can acknowledge writes with only one replica in sync.

### How Strimzi decides when to restart the next broker

On `legacy-kafka`, the [StatefulSet controller](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/#rolling-updates) waits
for the replacement broker pod to stay `Ready` for 10 seconds
(`minReadySeconds`).  The [readiness probe](k8s/legacy/kafka.yaml#L174-L178)
tests TCP port 9092.  A broker can pass that check while its replicas
are still catching up.

On `modern-kafka`, Strimzi's Cluster Operator [checks each affected partition's in-sync replica set (ISR)](https://github.com/strimzi/strimzi-kafka-operator/blob/9c7d2e6703837265b3c155097cacc31c9989a22f/cluster-operator/src/main/java/io/strimzi/operator/cluster/operator/resource/KafkaAvailability.java#L99-L153)
against the topic's `min.insync.replicas` setting before restarting a
broker during a rolling update.  Both
[application topics](k8s/modern/topics.yaml) have three replicas per
partition and `min.insync.replicas=2`.

Suppose a partition still has only two replicas in sync after the first
broker restarts.  Taking either of those two brokers offline would leave
one in-sync replica.  Kafka would reject writes to that partition from
the [demo producers](cmd/lab/producer.go#L36-L40), which use `acks=all`.
Strimzi defers that restart until the third replica rejoins the ISR.

## Start the producers and consumers on `legacy-kafka`

In a second terminal, run `mise run kafbat-ui:port-forward` and open
[Kafbat](http://127.0.0.1:8080) in a browser before starting traffic.

```sh
mise run consumers:start
mise run producers:start
mise run apps:status
```

Each application publishes 5,000 JSON events per second to a topic of
the same name using 4,096 keys.  Each consumer group has six consumers,
one per partition.  Together the producers generate six million events in ten
minutes.  Leave both applications running during migration.  Between
exercises, pause traffic with `mise run producers:stop` and resume it
with `mise run producers:start`.

Each [consumer](cmd/lab/consumer.go) commits a [PostgreSQL transaction](sql/schema.sql)
before committing its partition offset to Kafka for the consumer group.
If the consumer crashes between those commits, the next consumer assigned
to that partition can process the same record again.

| Kafka topic | Consumer group ID | Kafka producer | What happens on a second delivery? |
| --- | --- | --- | --- |
| `points-earned` | `points-earned-readers` | Transactional | The primary key is `credits.event_id`.  `ON CONFLICT DO NOTHING` skips the duplicate credit without raising an error. |
| `page-views` | `page-views-readers` | Producer idempotence disabled | The primary key is `views.session_id`.  Two deliveries of one page view add two hits to the same session. |

In [`apps:status`](sql/status.sql), `sent_s` counts events Kafka acknowledged
in the last second.  `fresh_s` counts deliveries that advanced the sequence
number for a key in PostgreSQL.  Repeat deliveries don't count toward
`fresh_s`.  `unapplied` estimates how many acknowledged events the consumers
still need to process.

The [PostgreSQL StatefulSet](k8s/apps/postgres.yaml) creates a Kubernetes
PersistentVolumeClaim (PVC) named `data-postgres-0` in the `lab` namespace.
The `postgres-0` pod mounts the volume at `/var/lib/postgresql`.
Run `mise run verify:postgres-and-apps` to check the mount and schema.
To inspect the tables, run
`mise exec -- kubectl -n lab exec -it postgres-0 -- psql -U postgres`.

## Replicate both topics with MirrorMaker 2

```sh
mise run mirrormaker2:start
mise run verify:replication points-earned
mise run verify:replication page-views
```

The [start task](.config/mise/tasks/mirrormaker2/start.sh) creates four
`KafkaMirrorMaker2` resources in the `modern` namespace.  Each topic has
a forward mirror and a reverse mirror.  Initially, only the forward
connectors run.

* The **source connector** copies committed records from `legacy-kafka` to
  the same topic on `modern-kafka`.  The [connector configuration](k8s/kafka-mirrormaker2-replication.yaml)
  requires exactly-once replication and disables copying topic settings
  and access control lists.
* The **checkpoint connector** translates the consumer group's committed
  offset on each source partition to a position on the corresponding
  destination partition.  It also writes the translated offsets to
  `modern-kafka` while the consumer group there is idle.

In Kafbat, open **modern-kafka → Kafka Connect**.  The [Kafbat setup task](.config/mise/tasks/setup/kafbat-ui.sh)
lists each Kafka Connect endpoint under the Kafka cluster receiving the records.
If the port forward stops when Kafbat restarts, run `mise run kafbat-ui:port-forward`
again.  Kafbat is read-only in this lab.  Strimzi manages the connectors.

The `kafka-migration-verifier` Deployment runs [replication checks](cmd/lab/inspect.go)
without joining either consumer group.  On each of the six
partitions it checks for three in-sync replicas on both Kafka clusters.
During `verify:replication`, the last committed event IDs on corresponding
partitions can differ by up to 10,000.  The check allows up to 5,000 offsets
of consumer lag.  On each Kafka cluster, the consumer group's committed
offset must be within 5,000 offsets of the corresponding checkpoint value.

## Rehearse failures and verify the results

These tests are optional.  Run them before the first migration while both
applications use `legacy-kafka` and both forward mirrors are running.
Let each test finish before starting the next.

```sh
mise run test:replication-loop
mise run test:stalled-replication
mise run test:out-of-order-event
mise run test:consumer-replay points-earned
mise run test:consumer-replay page-views
```

* The loop test verifies that the scripts reject simultaneous replication
  in both directions for one topic.  The lab preserves topic names with
  [`IdentityReplicationPolicy`](https://kafka.apache.org/44/javadoc/org/apache/kafka/connect/mirror/IdentityReplicationPolicy.html),
  which prevents MirrorMaker 2 from detecting cycles.
* The stall test pauses the `points-earned` source connector, checks that
  the migration would stop as the two Kafka logs diverge, then resumes
  replication and waits for the checks to pass.
* The ordering test checks that PostgreSQL rejects an older event for a
  session that has already recorded a newer page view.
* Each replay test stops a consumer after PostgreSQL commits an update
  but before the consumer commits its Kafka offset.  Look for two rows
  in `receipts` with the same Kafka cluster, topic, partition and offset.
  Expect one credit for `points-earned` and two increments for `page-views`.

On each start the `points-earned` producer also aborts its first Kafka
transaction and retries the same event IDs.  The consumers and MirrorMaker 2
use `read_committed` isolation, so they skip the aborted records.

## Move the consumer group and producer for `points-earned`

```sh
mise run verify:replication points-earned
mise run migrate:consumer-group points-earned
mise run apps:status
mise run migrate:producer points-earned
```

The [migration tasks](.config/mise/lib/application-migration.sh) require
the producer to average at least 4,500 acknowledged events per second
over the preceding two seconds.  The `page-views` producer and consumers
stay on `legacy-kafka` throughout this move.

1. **Move the consumer group.**  The task stops all six consumers in
   `points-earned-readers` on `legacy-kafka`.  For every partition, the
   checkpoint's source offset must match the consumer group's final
   committed offset on `legacy-kafka`.  The translated offset must match
   the offset stored for `points-earned-readers` on `modern-kafka`.
   The verifier reads ahead and compares the next events with the per-key sequence numbers
   in PostgreSQL.  The task repeats the checks after stopping the checkpoint
   connector, then starts the six consumers on `modern-kafka`.
2. **Check the application.**  In `apps:status`, the `points-earned` row
   should show the producer writing to `legacy-kafka` (`writer`) and the
   consumers reading from `modern-kafka` (`reader`).  MirrorMaker 2 is
   still copying records between the Kafka clusters.
3. **Move the producer.**  The task scales the `points-earned-producer` Deployment
   to zero and waits for pending writes to finish.  The last committed event ID
   must match on each corresponding partition before and after the source
   connector stops.  The task saves the six log end offsets on `modern-kafka`
   for rollback, sets `CLUSTER=modern-kafka` and restarts the producer.

For `points-earned`, the script [pauses checkpoint updates](FAQ.md#how-are-checkpoints-used-to-move-a-consumer-group-between-clusters)
before stopping the consumers.  Replication continues while the consumers
advance the committed offset for each partition at least 8,000 positions
past its last checkpoint.  This helps MirrorMaker 2 translate the final
committed offsets to newer positions on the destination Kafka cluster,
but can increase replays.
The script skips this pause for `page-views` because a replay can inflate
the count.

## Reverse replication and roll back `points-earned`

```sh
mise run mirrormaker2:reverse points-earned
mise run verify:application-migration points-earned
mise run verify:replication page-views
```

The [reverse replication task](.config/mise/lib/reverse-replication.sh)
starts copying records back to `legacy-kafka` at the first direct write
to each partition on `modern-kafka`.  Kafka Connect stores the last offset
read, so the script sets each connector offset to one less than the saved
log end offset and reads it back before starting replication.

At this point, `points-earned` replicates to `legacy-kafka` and `page-views`
replicates to `modern-kafka`.  To roll back, move the `points-earned`
consumers and producer back to `legacy-kafka` and verify that forward
replication has resumed.

```sh
mise run rollback:application points-earned
mise run verify:replication points-earned
```

## Migrate both applications to `modern-kafka`

The [`migrate:application` task](.config/mise/tasks/migrate/application.sh)
moves the consumer group, switches the producer and starts reverse
replication for one topic.  Verify each application before continuing.

```sh
mise run migrate:application points-earned
mise run verify:application-migration points-earned
mise run migrate:application page-views
mise run verify:application-migration page-views
mise run verify:handoff-timing
```

The [timing report](sql/report.sql) shows both topics for each move of a
consumer group or producer.  `gap_seconds` gives the longest gap between new PostgreSQL
results for each partition, in order from 0 to 5.  Replayed events don't
count as progress.  The check fails if any partition goes 30 seconds
without a new result or if measurements are missing.

`latency_ms` reports p50, p95 and p99 from the scheduled event time to
the PostgreSQL batch timestamp.  `max_ack_ms` measures the longest wait
from the first scheduled event in a batch to the recorded Kafka acknowledgment.
The report includes one second before each move and two seconds after it,
extended to 15 seconds after a refused move.

## Close the rollback window

**Optional.**  Skip both commands to keep reverse replication and rollback
available.  Otherwise, leave both applications running on `modern-kafka`
while you run these tasks, one at a time.

```sh
mise run mirrormaker2:stop
mise run decommission:legacy-kafka
```

[`mirrormaker2:stop`](.config/mise/tasks/mirrormaker2/stop.sh) reads the
last acknowledged event ID for each topic.  It checks that every event
through that ID appears once in each Kafka cluster's committed records
and that PostgreSQL recorded the expected updates.  After the audit, the
task creates the `closing` ConfigMap in `lab` to block rollback, stops the
reverse connectors and verifies that both applications are still processing
new events.  It records success in the `accepted` ConfigMap.

[`decommission:legacy-kafka`](.config/mise/tasks/decommission/legacy-kafka.sh)
checks that `accepted` contains the UID of the `data-postgres-0` PVC.
It removes `legacy-kafka` and the Kafka Connect endpoints from Kafbat,
stops the MirrorMaker 2 workers, then scales the `kafka` and `zk`
StatefulSets in `legacy` to zero, in that order.

After shutdown, the task [checks the six PersistentVolumeClaims (PVCs)](.config/mise/lib/legacy-retirement.sh)
in `legacy`.  All six must still be `Bound` to their PersistentVolumes.

| StatefulSet | PVC names | Storage per PVC |
| --- | --- | ---: |
| `kafka` | `datadir-kafka-0` through `datadir-kafka-2` | 20 GiB |
| `zk` | `datadir-zk-0` through `datadir-zk-2` | 1 GiB |

The task then waits for the consumers to record at least one new event in
PostgreSQL from **each of the 12 application partitions** on `modern-kafka`,
six for `points-earned` and six for `page-views`.  It counts only rows in
`receipts` with `fresh = true` and a timestamp after the check began.

Once both checks pass, the task labels the `legacy` namespace
`migration-state=retired`.  On subsequent runs of `mise run setup`, the
[legacy setup task](.config/mise/tasks/setup/legacy-kafka.sh) sees that
label and leaves the Kafka brokers and ZooKeeper servers stopped.

Run `mise exec -- kubectl -n legacy get statefulset,pvc` to see both
StatefulSets at `0/0` ready replicas and all six PVCs still `Bound`.

## Verify the final results

```sh
mise run producers:stop
mise run verify:final-results
mise run consumers:stop
```

Keep the consumers running until verification passes.  The
[verification task](.config/mise/tasks/verify/final-results.sh) waits for
the consumers to process the last event for each key.  The [verifier](cmd/lab/audit.go)
then reads the committed records on `modern-kafka` up to the end of each
partition.  It checks each event's ID, key, sequence number, payload and
scheduled timestamp.  A missing or duplicate event fails the audit.

The verifier counts repeat deliveries separately.  It expects one row in
`credits` per distinct `points-earned` event.  For each session, `views.hits`
must equal the number of `page-views` deliveries, including replays.

To resume traffic on the configured Kafka clusters, run
`mise run consumers:start` followed by `mise run producers:start`.

## Clean up the lab

* **Delete the old Kafka and ZooKeeper data.**  After decommissioning and
  successful final verification, `mise run cleanup:mirrormaker2` removes
  the four `KafkaMirrorMaker2` resources and
  [ten internal migration topics](FAQ.md#what-does-cleanupmirrormaker2-delete).
  It checks both application topics on `modern-kafka`, then deletes the six
  PVCs in `legacy`.  The [`fast` StorageClass](k8s/legacy/storageclass.yaml)
  uses the `Delete` reclaim policy, so the provisioner **permanently deletes
  the underlying volumes and their data**.  The volumes for `modern-kafka`
  and PostgreSQL remain intact.
* **Delete the entire lab.**  `mise run teardown` deletes the local Kubernetes
  cluster, its volumes and the local image registry.  This also removes
  the data on `modern-kafka` and in PostgreSQL.

## If a migration stops

* If the final checkpoint checks fail, the task records a refused move in
  the PostgreSQL `handoffs` table and restarts the consumers on the source
  Kafka cluster.  Confirm that all six consumers have rejoined their
  consumer group.  Rerun `mise run verify:replication points-earned` or
  the corresponding check for `page-views` before retrying the migration.
* If a producer exits without confirming its last write, the lab blocks
  restart.  Check the committed records against the last acknowledged ID
  in PostgreSQL.  Once the producer has written to the new Kafka cluster,
  verify reverse replication before switching back.
* If a task is interrupted, inspect the `transition-lock` ConfigMap in
  `lab`, the `handoffs` table, the application Deployments and the
  MirrorMaker 2 connector states.  Keep the lab intact while investigating.

## Limits

The [demo producer](cmd/lab/producer.go) stops generating events during
its restart and resumes at the next event ID.  For a service accepting
live requests, check whether clients retain and retry unacknowledged
requests.  Return success only after Kafka or another durable store has
acknowledged the write.

MirrorMaker 2 copies records asynchronously.  A failure of the source
Kafka cluster can lose an acknowledged record before it reaches the other
Kafka cluster.  All timing measurements use PostgreSQL batch timestamps
on one Docker host.
