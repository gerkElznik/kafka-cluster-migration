# Following the migration in Kafbat

Use `mise run walkthrough` for the [commands](../README.md#start-the-lab).
In a second terminal, run `mise run kafbat-ui:port-forward` and open
[Kafbat UI](http://127.0.0.1:8080).  Restart the port forward if the Kafbat
pod changes when MirrorMaker 2 starts.

## Before migration

Under **legacy-kafka → Topics**, check the two application topics.  Each has
six partitions, a replication factor of three and no out-of-sync replicas.
The [message totals can differ between the two Kafka clusters](../FAQ.md#why-can-kafbat-show-more-messages-on-legacy-kafka-after-the-producer-moves-to-modern-kafka)
even when all committed events made it across.

![The page-views and points-earned topics on legacy-kafka, each with six partitions and three replicas](media/kafbat/legacy-topics.png)

## Forward replication

After `mise run mirrormaker2:start`, open **modern-kafka → Kafka Connect**.
Each row represents one Kafka Connect worker with three tasks copying
records and one translating consumer group offsets.  Check progress with
`mise run verify:replication points-earned` and `mise run verify:replication page-views`.

![Both forward mirrors have four running tasks apiece on the Kafka Connect page](media/kafbat/forward-replication.png)

## Move one consumer group

Run `mise run migrate:consumer-group points-earned` and open
**modern-kafka → Consumers**.  All six members of `points-earned-readers`
have moved.  The six members of `page-views-readers` still run on
`legacy-kafka`.  The empty group on `modern-kafka` has offsets because
[MirrorMaker 2 syncs them](../FAQ.md#how-are-checkpoints-used-to-move-a-consumer-group-between-clusters)
while the group is idle.

![On modern-kafka, points-earned-readers has six active members and page-views-readers has none](media/kafbat/first-consumer-group.png)

## Reverse one topic

After moving the producer, run `mise run mirrormaker2:reverse points-earned`.
Open **legacy-kafka → Kafka Connect**.  Only `points-earned-reverse` has
running tasks.  New writes to `points-earned` now travel back to `legacy-kafka`
so the application can roll back.  Replication for `page-views` still runs
in the original direction.

![Four tasks on points-earned-reverse and no running tasks on page-views-reverse](media/kafbat/reverse-replication.png)

## Roll back and move again

[Watch the consumer group rejoin modern-kafka after rollback (MP4, 11 seconds)](media/kafbat/points-earned-handoff.mp4).
The clip shows Kafbat sampled once a second.  Watch **State** and **Members**
as the group goes from `EMPTY` to `PREPARING_REBALANCE` to `STABLE`.
The lag display refreshes separately.

[![Six members joining points-earned-readers during the rebalance](media/kafbat/points-earned-rebalance.png)](media/kafbat/points-earned-handoff.mp4)

After `mise run migrate:application page-views`, both groups have six
members on `modern-kafka`.

![Both groups are stable on modern-kafka with six members each](media/kafbat/both-consumer-groups.png)

## What reached PostgreSQL?

`mise run verify:final-results` found every scheduled event exactly once in
the committed records on `modern-kafka`.  The SQL receipts include the
[deliberate consumer crashes](../README.md#rehearse-failures-and-verify-the-results).

| Topic | Distinct events | Deliveries | Repeat deliveries | PostgreSQL result |
| --- | ---: | ---: | ---: | ---: |
| `points-earned` | 3,460,979 | 3,476,768 | 15,789 | 3,460,979 credits |
| `page-views` | 3,495,813 | 3,496,498 | 685 | 3,496,498 views |

The [SQL function](../sql/schema.sql) skips duplicate credits.  The view
counter increments on every delivery, including the 685 repeats.

### Processing gaps

For each phase, `mise run verify:handoff-timing` [measures](../sql/report.sql)
the longest interval between fresh PostgreSQL results on each partition.
Each cell below shows the largest of those six intervals in seconds.
The last column covers the other topic across both phases.

| Operation | Consumer move | Producer move | Other topic |
| --- | ---: | ---: | ---: |
| Move `points-earned` to `modern-kafka` | 9.746 | 2.553 | 0.057 |
| Roll back `points-earned` to `legacy-kafka` | 5.715 | 4.154 | 0.042 |
| Move `points-earned` to `modern-kafka` again | 11.129 | 3.419 | 0.037 |
| Move `page-views` to `modern-kafka` | 9.888 | 2.283 | 0.087 |

The demo producer stops scheduling events while it restarts.  A live
service that needs to accept requests throughout the switch needs a way
to retain those requests until it can publish them.

### Resource usage

Docker had 16 CPUs and about 60 GiB available.  Samples of the four kind
nodes and registry taken roughly every eight seconds during the walkthrough
peaked at 12.44 CPU cores and 18.25 GiB of memory.  Allow headroom for
startup and longer runs.  These figures describe [this run](https://github.com/gerkElznik/kafka-cluster-migration/tree/e9b3bc8c1daf60e7314327322511e0fa7612e0c0).
