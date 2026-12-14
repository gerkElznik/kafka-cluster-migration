# Kafka cluster migration

Move two live workloads from ZooKeeper-backed Kafka 2.8.2 to a separate
Strimzi-managed Kafka 4.4.0 cluster. Practice rollback with one topic while
the other keeps serving traffic. Then check the logs and PostgreSQL for
missing events, replays and gaps of 30 seconds or more.

## Start the lab

Use Docker with a local socket and [mise](https://mise.jdx.dev/). Before trusting
the checkout, review the [mise configuration](.config/mise/config.toml) for the
tools and task order. Each [setup task](.config/mise/tasks/setup)
shows the commands for one stage of the walkthrough.

```sh
mise trust
mise install
mise run setup
mise run verify
```

One kind cluster hosts three workers labelled as separate zones. They share one
Docker host. The Docker registry binds to loopback on port 5012. Run
`mise exec -- kubectl get nodes` to use this checkout’s kubeconfig.

Check available Docker disk space before a long run.

**Cleanup** — `mise run teardown` deletes the project cluster, volumes and registry.

## Limits

The schedule simulates retryable input. A real caller must keep requests
until acknowledgment. If a producer dies with an unknown send outcome,
the lab refuses to guess. Reconcile against the committed records before
any retry. The timing checks use SQL batch timestamps on this one host.
The demonstration cannot establish durability under loss of the source
cluster, the shared disk or PostgreSQL.
