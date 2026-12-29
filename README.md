# Kafka cluster migration

Move two live workloads from ZooKeeper-backed Kafka 2.8.2 to a separate
Strimzi-managed Kafka 4.4.0 cluster. Practice rollback with one topic while
the other keeps serving traffic. Then check the logs and PostgreSQL for
missing events, replays and gaps of 30 seconds or more.

[Follow the migration in Kafbat](docs/walkthrough.md) for screenshots, an
11-second clip of a consumer group joining the new Kafka cluster and the
final PostgreSQL results.

| Kafka cluster in Kafbat and the applications | Kubernetes namespace | Metadata management |
| --- | --- | --- |
| `legacy-kafka` | `legacy` | Kafka 2.8.2 with three ZooKeeper servers |
| `modern-kafka` | `modern` | Kafka 4.4.0 with three KRaft controllers managed by Strimzi |

The `lab` namespace hosts the clients, PostgreSQL, the verifier and Kafbat.

## Start the lab

Use Docker with a local socket and [mise](https://mise.jdx.dev/). Before trusting
the checkout, review the [mise configuration](.config/mise/config.toml) for the
tools, chart versions and task order. Each [setup task](.config/mise/tasks/setup)
shows the commands for one stage of the walkthrough.

`mise run walkthrough` prints the step-by-step commands for the whole
exercise without contacting the cluster. For a fresh checkout, run
`mise trust` and `mise install` first. The shorter setup below runs the
provisioning steps together.

```sh
mise trust
mise install
mise run setup
mise run verify
```

One kind Kubernetes cluster uses three workers labeled as separate zones to
simulate production placement. All three share one Docker host.
The Docker registry binds to loopback on port 5012. Run
`mise exec -- kubectl get nodes` to use this checkout’s kubeconfig.

For sizing, the [sample run](docs/walkthrough.md#resource-usage) peaked at
about 12.4 CPU cores and 18.3 GiB of memory across the lab containers.

Check available Docker disk space before a long run.
Kafka requests 20 GiB per broker and PostgreSQL requests 50 GiB. The local
provisioner shares the host disk. The lab keeps every SQL receipt.

When finished, `mise run teardown` deletes the kind cluster, volumes and registry.

## The source

Three Kafka 2.8.2 brokers on Java 11 use ZooKeeper 3.9.4. Inspect the 93 overrides
in [the StatefulSet](k8s/legacy/kafka.yaml). Clients must run inside kind because
the brokers advertise pod IPs. These legacy settings allow unclean elections and
writes with one in-sync replica. Keep this plaintext lab local.

The lab reduces the broker StatefulSet's `minReadySeconds` from 180 to 10 seconds,
retains 180 seconds for shutdown and requests 20 GiB per broker for sustained runs.
The local registry preserves the original image pull policy.
The [legacy Kafka task](.config/mise/tasks/setup/legacy-kafka.sh) uses Kafka's
CLI to create `points-earned` and `page-views` with six partitions each.

## Run both streams

In a second terminal, run `mise run kafbat-ui:port-forward` and open
[Kafbat](http://127.0.0.1:8080) in a browser before starting traffic.

```sh
mise run consumers:start
mise run producers:start
mise run apps:status
mise run producers:stop
mise run consumers:stop
```

Each producer schedules 5,000 JSON events per second across 4,096 keys. Each
group has six members. Leave the consumers running until the SQL receipts
catch up. Start and stop preserve the sequence within the life of this lab.
Stop producers when idle. Ten minutes generates six million events.

* `points-earned` uses a transactional producer and a unique credit per event.
* `page-views` disables producer idempotence and increments a counter per delivery.
  Its sequence is for ordering and verification. A replay can increment twice.

Readers apply [a SQL batch](sql/schema.sql) in PostgreSQL 18 before committing Kafka offsets.
The [PostgreSQL StatefulSet](k8s/apps/postgres.yaml) mounts the claim at
`/var/lib/postgresql` so the image can use its versioned data directory.
Run `mise run verify:postgres-and-apps` to check the live database and schema.
The database trusts connections inside this disposable lab. Inspect it with
`mise exec -- kubectl -n lab exec -it postgres-0 -- psql -U postgres`.

The `kafka-migration-verifier` deployment runs checks on demand inside kind.
It reads committed Kafka records, group offsets and MirrorMaker checkpoints
and compares them with PostgreSQL. It stays idle between checks and never
joins an application consumer group.

## The destination

Strimzi 1.4.0 manages Kafka 4.4.0 in the `modern` namespace. Each zone hosts
a dedicated controller and broker. Compare the legacy topic creation command
with the two [KafkaTopic resources](k8s/modern/topics.yaml). These files specify
replication, minimum ISR, retention and partition counts. The Topic Operator
reconciles them. Inspect the observed generation and conditions with
`mise exec -- kubectl -n modern get kafkatopic -o yaml`.

## Mirror and inspect

Start the consumers and producers first. Once the streams have history, run
`mise run mirrormaker2:start`. If the port forward stops, restart it and refresh Kafbat.
Inspect topics, groups and Connect tasks. The [Kafbat setup task](.config/mise/tasks/setup/kafbat-ui.sh)
includes the Helm values and attaches each Connect endpoint to its destination
cluster. Kafbat is read-only. Strimzi owns the connectors.

Each topic has two MirrorMaker 2 instances. For example, `points-earned-forward`
copies data from `legacy-kafka` to `modern-kafka` and `points-earned-reverse` handles the return
path. Only one direction runs at a time. The [template](k8s/kafka-mirrormaker2-replication.yaml)
preserves topic names and reads committed events. The source connector
requires exactly-once replication to prevent duplicate records during
connector recovery. Config and ACL copying are disabled. The source remains
authoritative until the writer moves.

The same event can have different offsets on the two clusters. For each
partition, a MirrorMaker 2 **checkpoint** maps the consumer group's committed
offset on the source to the offset where it can resume on the destination.
Short checkpoint intervals and a mapping for each record trade throughput
for precision. Readers may still replay some events.

## Move one stream

Leave the workload running. Replace `points-earned` with `page-views` to move
the other stream.

```sh
mise run verify:replication points-earned
mise run migrate:consumer-group points-earned
mise run migrate:producer points-earned
```

1. Check six healthy partitions, recent data on both sides and a checkpoint
   for every partition. The destination group must be idle.
2. Drain the legacy readers. The migration verifier compares the last group commits
   with MM2's upstream positions and the destination commits with its downstream
   positions. It previews the next records without joining the group. Only then
   does the destination group take over. Watch for replay.
3. Scale the producer to zero and let it finish pending writes. Check that the
   last event ID matches on each partition, stop the mirror and check again.
   Save the destination offsets for rollback, change the Deployment's `CLUSTER`
   from `legacy-kafka` to `modern-kafka` and scale back to one. Confirm new writes on `modern-kafka`.

Only the selected producer stops generating events. On restart it reads the
last acknowledged ID from PostgreSQL and resumes with the next ID.

An application that needs to keep accepting input can buffer it, drain pending
writes, verify replication and switch Kafka clients in place before publishing
the buffered events.

For `points-earned`, checkpoint updates pause until each reader has committed
at least 8,000 offsets past its checkpoint (about ten seconds). Replication
continues. This helps MirrorMaker 2 translate each reader's final offset to
a newer destination position. Duplicate credits are suppressed on replay.
`page-views` counts replays, so it keeps the normal checkpoint schedule
and rejects stale sequences.

A blocked move requires investigation. Inspect `mise run apps:status`, the group in
Kafbat and the affected task logs. Do not force an offset reset or resume an
old publisher after direct writes begin. The sample stops on an ambiguous send.

## Reverse replication and rollback

Forward replication is sufficient when the migration is considered irreversible
once producers switch to the destination. This migration maintains a rollback
window by replicating new writes back to the original cluster until the
destination has been validated and the legacy cluster can be retired.

Use `mise run test:replication-loop` to see the configuration that the validator
refuses. With identical names, [MM2 cannot detect cycles](https://kafka.apache.org/44/javadoc/org/apache/kafka/connect/mirror/IdentityReplicationPolicy.html).
Only one direction per topic may run. Opposite directions on different topics
are fine.

After the individual consumer and producer moves, run
`mise run mirrormaker2:reverse points-earned` and `mise run verify:application-migration points-earned`.
The return connector starts stopped. We set its **connector offsets** to the
last positions before direct writes and read them back before starting it.
This avoids mirroring old history back to its origin. The application group
continues to use checkpoint translation.

```sh
mise run rollback:application points-earned
mise run migrate:application points-earned
mise run migrate:application page-views
```

The rollback really moves the group and publisher back, then restores forward
replication for new data. The two convenience commands perform the same gated
steps as the individual tasks. Run only one transition at a time. If a
transition fails, inspect both sides before retrying. A direct write to the
destination makes switching back without a verified return path unsafe.

## Rehearse failures and verify the results

With both streams running on `legacy-kafka` and both forward mirrors caught up, try
these before the first move. Allow the groups to recover between drills.

```sh
mise run test:stalled-replication
mise run test:out-of-order-event
mise run test:consumer-replay points-earned
mise run test:consumer-replay page-views
```

The stalled-mirror drill pauses the `points-earned` connector, measures the diverging
tails and checks the refusal before resuming. The order test runs a stale
write inside a rolled-back transaction. The replay test crashes one pod
between a single SQL commit and its offset commit. Check the **same Kafka
offset** twice in the receipts. Expect one credit or two view increments.
Each start of the loyalty producer also aborts its first Kafka batch and retries
the scheduled IDs. All readers and mirrors use read-committed isolation.

`mise run apps:status` samples the last second. `sent_s` counts acknowledged
messages, `fresh_s` counts new results and `unapplied` estimates outstanding
events. A handoff requires at least 4,500 acknowledgments/second over two
seconds. We allow a difference of 10,000 in the latest event numbers per
partition and 5,000 local offsets for live progress checks. The final
checkpoint and frozen tail checks require equality.

After the moves, use `mise run verify:handoff-timing`. Each row reports a handoff
and a stream, including the unaffected stream. The six gaps are in partition
order. Latencies are p50, p95 and p99 milliseconds from scheduled input to
the SQL batch timestamp. The largest acknowledgment delay includes sender
backpressure. The query covers a second before each operation through two
seconds after it. Missing samples or a gap of 30 seconds fail the check.
Run the drills outside those intervals.

After stopping producers, leave readers up for `mise run verify:final-results`.
The migration verifier reads the destination through fixed offsets without joining
either group. It validates keys, sequences, payloads, scheduled timestamps
and every expected ID. Unexpected Kafka copies fail this rehearsal. SQL
replays are counted separately. The business tables must agree with
the protected credits and the full count of delivered views.

The migration tasks share a lock in the lab namespace. If an operator is
interrupted, inspect the lock, handoffs table, live deployments and connector
states before recovery. An incomplete measurement stays visible. Keep the
cluster and SQL evidence intact when a check fails.

If a final checkpoint fails before the destination readers start, the task
records a refused handoff and restarts the original group. Check that all
six original members have recovered, then rerun `verify:replication` with
the topic name before retrying. The refused attempt stays in the timing report.

## Close the rollback window

These are explicit steps. Leave both applications running on KRaft.

```sh
mise run mirrormaker2:stop
mise run decommission:legacy-kafka
mise run producers:stop
mise run verify:final-results
mise run consumers:stop
```

The first task captures an acknowledged prefix per topic and checks that
both Kafka logs and SQL contain every expected ID through it. It then
stops replication. Once this starts, rollback is disabled.

The second task requires that acceptance record for this lab. It removes
obsolete Kafbat connections, scales the mirror workers down and stops Kafka
before ZooKeeper. It retains six legacy claims and checks for fresh effects
on all twelve destination partitions. Repeated setup preserves retirement.

After retirement and successful verification, the optional
`mise run cleanup:mirrormaker2` removes the four mirrors and their
[ten migration topics](FAQ.md#what-does-cleanupmirrormaker2-delete).
It checks both application topics, then **permanently deletes the six legacy
Kafka and ZooKeeper volumes**. Modern Kafka and PostgreSQL keep their volumes.

To keep both clusters for inspection, skip the first two commands. After
stopping the applications, `consumers:start` followed by `producers:start`
resumes on the current serving clusters. A fresh walkthrough starts with
a new lab. Teardown permanently removes the old one.

## Limits

Real callers need buffering or retries during the restart. If a producer
dies with an unknown send outcome, the lab blocks the restart. Check the
committed records before retrying.

The timing checks use SQL batch timestamps on this one host. The demonstration
cannot establish durability under loss of the source cluster, the shared disk
or PostgreSQL.
