# Kafka migration FAQ

## Why can Kafbat show more messages on legacy-kafka after the producer moves to modern-kafka?

For `points-earned`, [Kafbat][kafbat] sums `end offset − start offset` across
all six partitions. This includes committed events, aborted writes and
transaction markers.

[MirrorMaker 2](k8s/kafka-mirrormaker2-replication.yaml) reads committed events
and groups them into its own transactions on the destination. `legacy-kafka` can
therefore have more transaction markers than `modern-kafka` even when both Kafka clusters
contain identical committed events.

## Does `read_uncommitted` change how Kafka stores transaction markers?

No. Kafka writes markers even when no consumers are running. Both
[isolation levels][isolation] hide these markers from applications.
For transactional writes, `read_committed` returns only committed events.
`read_uncommitted` also exposes events from open or aborted transactions.

The [`points-earned` producer](cmd/lab/producer.go) deliberately aborts its first
transaction on startup and retries the same event IDs. Consider two events
in one partition.

| Offset | Partition record | `read_committed` | `read_uncommitted` |
| ---: | --- | --- | --- |
| 100 | Event A | Skipped | Delivered |
| 101 | Event B | Skipped | Delivered |
| 102 | Abort marker | Hidden | Hidden |
| 103 | Event A, retried | Delivered | Delivered |
| 104 | Event B, retried | Delivered | Delivered |
| 105 | Commit marker | Hidden | Hidden |

These six offsets represent two distinct events. The demo's readers and
mirrors use `read_committed`, so they receive only the two successful retries.

## Why does Kafka need partition markers as well as internal topics?

| Log | What it records | How Kafka uses it |
| --- | --- | --- |
| `points-earned` | Events and transaction markers | The broker can identify aborted writes using local partition data. |
| `__transaction_state` | Transaction status and participating partitions | The coordinator can finish a commit or abort after a failure. |
| `__consumer_offsets` | Each group's committed position per topic and partition | Consumers can resume after a restart or reassignment. |

The [transaction coordinator][transactions] tracks the outcome of the whole
transaction. Kafka also records that outcome alongside the events in each
affected partition. A single transaction spanning all six partitions of
`points-earned` therefore adds six markers.

## Does committing a consumer offset add a marker to `points-earned`?

No. A producer commit makes the transaction's events visible to
`read_committed` consumers. A [consumer offset commit][offsets] saves the
group's next position in `__consumer_offsets`. After processing offset 104,
`points-earned-readers` can commit 105. On restart, the consumer automatically
skips the marker at 105.

The [demo consumer](cmd/lab/consumer.go) commits the credit in PostgreSQL
before it commits the Kafka offset. The `mise run test:consumer-replay points-earned`
drill crashes a reader between those commits. Kafka delivers the record again.
The primary key on `credits.event_id` catches the duplicate and
[`ON CONFLICT DO NOTHING`](sql/schema.sql) skips the insert without an error.

## How are checkpoints used to move a consumer group between clusters?

The same event can have different offsets on `legacy-kafka` and `modern-kafka`. For each
partition, Apache Kafka's [MirrorMaker 2][checkpoints] records a **checkpoint**
in an internal topic. It pairs the group's committed offset on the source
with the offset where the group can resume on the destination.

The [demo configuration](k8s/kafka-mirrormaker2-replication.yaml) also enables
MirrorMaker 2 to write translated offsets to the destination's `__consumer_offsets`
while the group has no active readers there.

| Checkpoint connector setting | Kafka default | Demo |
| --- | ---: | ---: |
| `emit.checkpoints.interval.seconds` | 60 | 1 |
| `sync.group.offsets.enabled` | `false` | `true` |
| `sync.group.offsets.interval.seconds` | 60 | 1 |

[Strimzi][connector-state] controls the checkpoint connector's state. The
[migration script](.config/mise/lib/application-migration.sh) chooses when to
pause, resume and stop it.

For `points-earned`, the script pauses checkpoint updates while readers and
replication keep running. Once each reader has committed at least 8,000 offsets
past its checkpoint, the script stops the readers and resumes updates.

MirrorMaker 2 [skips a checkpoint][checkpoint-filter] if the source offset
advances but the translated destination offset stays the same or moves
backward. Waiting for progress on every partition makes this less likely.
`points-earned` ignores duplicate credits. `page-views` counts every delivery,
so the script skips the pause for that topic.

For both topics, the script checks all six partitions before and after
stopping the checkpoint connector. Each cluster's committed group offset
must match its side of the checkpoint. If either check fails, the script
restarts the readers on the source.

## Which ConfigMaps does the demo create, and which does Strimzi manage?

The **migration tasks** create the following ConfigMaps (`namespace/name`).

| ConfigMap | Purpose |
| --- | --- |
| `lab/<topic>-boundary` | Saves the destination cluster and the next offset in each partition just before the producer switches clusters. |
| `modern/<topic>-<direction>-start` | Supplies the starting offsets for the return mirror. The direction is `reverse` after migration and `forward` after rollback. |
| `lab/transition-lock` | Prevents concurrent changes. If a task is interrupted, check that it has stopped before clearing its lock. |
| `lab/closing` | Blocks rollback after the live audit and lets an interrupted mirror shutdown resume. |
| `lab/accepted` | Confirms that mirroring stopped and both applications still process new events on `modern-kafka`. Required to retire legacy. |

Both `closing` and `accepted` store the PostgreSQL volume claim's unique ID
so a new lab cannot reuse an earlier run's audit.

The boundary records the **next offset to read**. Kafka Connect stores the
**last offset read**. If `lab/points-earned-boundary` saves `500` for a partition
on `modern-kafka`, the [return path script](.config/mise/lib/reverse-replication.sh)
writes `499` to `modern/points-earned-reverse-start`. [Strimzi applies the offsets][connector-offsets]
while the connector is stopped. The script verifies all six offsets before
starting the mirror. Replication begins at `500` on that partition, skipping
the history already copied from `legacy-kafka`.

These offsets determine what MirrorMaker 2 copies. Checkpoints determine where
application readers resume. Editing either ConfigMap can cause duplicates or gaps.

**Strimzi** generates these ConfigMaps from the Kafka and MirrorMaker 2 resources.

| ConfigMap | Purpose |
| --- | --- |
| `modern/modern-kafka-brokers-*`, `modern/modern-kafka-controllers-*` | Configures each Kafka broker and controller. |
| `modern/modern-kafka-entity-topic-operator-config` | Configures Topic Operator logging. |
| `modern/*-mirrormaker2-config` | Configures each MirrorMaker 2 worker and its logging. |

Change the Strimzi resources directly. The operator can overwrite manual edits
to the ConfigMaps it generates.

## What does `cleanup:mirrormaker2` delete?

Run `mise run cleanup:mirrormaker2` only after legacy retirement and successful
final verification. It removes the four retired `KafkaMirrorMaker2` resources.
Kubernetes removes their dependent resources, including the StrimziPodSets.
The task also deletes ten Kafka topics on `modern-kafka`, five each for `points-earned`
and `page-views`.

| Topic | What it stored |
| --- | --- |
| `<topic>-forward-config` | Connector and task configurations |
| `<topic>-forward-offsets` | Where the forward connectors could resume copying |
| `<topic>-forward-status` | Connector and task status |
| `mm2-offset-syncs.legacy-kafka-<topic>.internal` | Offset mappings between `legacy-kafka` and `modern-kafka` |
| `legacy-kafka-<topic>.checkpoints.internal` | Translated consumer group positions |

These topics belong exclusively to the demo's retired mirrors. Deleting them
discards the state needed to resume replication. The task keeps both application
topics and Kafka's `__consumer_offsets` and `__transaction_state` topics.

**Cleanup permanently deletes the legacy data.** Decommissioning leaves three
Kafka and three ZooKeeper volume claims in the `legacy` namespace. Cleanup
deletes those claims and waits for the [storage provisioner](k8s/legacy/storageclass.yaml)
to remove their volumes. Modern Kafka and PostgreSQL retain their data.

## How can replication be verified when offsets differ?

For a live check, `mise run verify:replication points-earned` compares the
latest event IDs on each partition and checks reader lag and offset translation.

To verify the full history, compare committed events on both clusters through
the same acknowledged event ID. Check every expected ID for gaps and duplicates,
then compare keys, payloads and order within each partition. Equal totals alone
can hide a missing event paired with a duplicate.

[kafbat]: https://github.com/kafbat/kafka-ui/blob/8682d6d/api/src/main/java/io/kafbat/ui/model/InternalTopic.java#L215-L228
[isolation]: https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html
[transactions]: https://cwiki.apache.org/confluence/spaces/KAFKA/pages/66854913/KIP-98%2B-%2BExactly%2BOnce%2BDelivery%2Band%2BTransactional%2BMessaging
[offsets]: https://kafka.apache.org/40/implementation/distribution/
[checkpoints]: https://kafka.apache.org/44/configuration/mirrormaker-configs/
[connector-state]: https://github.com/strimzi/strimzi-kafka-operator/blob/main/documentation/modules/configuring/proc-manual-stop-pause-mirrormaker2-connector.adoc
[checkpoint-filter]: https://github.com/apache/kafka/blob/4.4.0/connect/mirror/src/main/java/org/apache/kafka/connect/mirror/MirrorCheckpointTask.java#L193-L219
[connector-offsets]: https://strimzi.io/blog/2024/11/04/managing-connector-offsets/#managing-offsets-for-mirrormaker
