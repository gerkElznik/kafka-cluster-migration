# Kafka migration FAQ

## Why can Kafbat show more messages on legacy after the producer moves to modern?

For `points-earned`, [Kafbat][kafbat] sums `end offset − start offset` across
all six partitions. This includes committed events, aborted writes and
transaction markers.

[MirrorMaker 2](k8s/kafka-mirrormaker2-replication.yaml) reads committed events
and groups them into its own transactions on the destination. Legacy can
therefore have more transaction markers than modern even when both clusters
contain identical committed events.

## Does `read_uncommitted` change how Kafka stores transaction markers?

No. Kafka writes markers even when no consumers are running. Both
[isolation levels][isolation] hide these markers from applications.
For transactional writes, `read_committed` returns only committed events.
`read_uncommitted` also exposes events from open or aborted transactions.

The [loyalty producer](cmd/lab/producer.go) deliberately aborts its first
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
drill crashes a reader between those commits. Kafka delivers the record again,
and the [primary key on `credits.event_id`](sql/schema.sql) prevents a second credit.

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
