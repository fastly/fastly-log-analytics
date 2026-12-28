# fastly-log-analytics ClickHouse (Helm chart)

Deploys ClickHouse for the High-Scale edition on Kubernetes, either as a single node (`shards: 1`, `replicas: 1`) or a replicated cluster with ClickHouse Keeper (`keeper.enabled=true`).

## Install

Create a Secret named `clickhouse-auth` in the release namespace with
`CLICKHOUSE_DB`, `CLICKHOUSE_USER` (both `fla` by default) and
`CLICKHOUSE_PASSWORD`. Supply the same password to the application chart.
`auth.existingSecret` keeps it out of Helm values and shell history.

```sh
helm install clickhouse ./deploy/chart/clickhouse \
  --set auth.existingSecret=clickhouse-auth
```

For a release named `clickhouse`, set `config.clickhouseHost=clickhouse-svc`
and `config.clickhouseUrl=http://clickhouse-svc:8123` on the
[application chart](../fastly-log-analytics/README.md) in the same namespace.
The application user has `auth.accessManagement=false` by default. For the
[analyst console](../../../docs/runbooks/high-scale-analyst-console.md), enable
`provisioner.enabled` and add `CLICKHOUSE_PROVISIONER_PASSWORD` to the Secret.

More than one shard or replica requires Keeper. For a new HA install, use
the following command **instead** and set `config.highScaleProfile=portable-production`
on the application chart before it creates tables. This profile preserves the
`Replicated*MergeTree` engines; it does not convert existing local tables.
Keeper defaults to three members.

```sh
helm install clickhouse ./deploy/chart/clickhouse \
  --set auth.existingSecret=clickhouse-auth \
  --set replicas=2 \
  --set keeper.enabled=true
```

## CPU priority for pages

By default every ClickHouse query has an equal claim on the CPU, so a heavy
background rollup can slow down the page someone is waiting for. Turn on
workloads to put pages first:

```sh
helm upgrade clickhouse ./deploy/chart/clickhouse \
  --reset-then-reuse-values \
  --set workloads.enabled=true
```

The application already labels each query `fla_page`, `fla_ingest` or
`fla_background`, so there is nothing to change on its side. When the CPU is
busy, a page gets eight times the share of ingest, unlabeled queries or a
background job. Background jobs (rollups, reapers, backfills, warming caches)
are also capped at half the cores via `max_cpu_share = 0.5` (a CPU-time limit,
not a thread-slot limit, so an I/O-waiting background query does not block other
background queries and 1-core pods do not truncate the cap to zero), so expect
sustained background work to take longer.

Keep `max_concurrent_threads_ratio_to_cores` on `all` and leave ClickHouse's
default `cpu_slot_preemption = 1` enabled; without a thread limit covering both
`MASTER THREAD` and `WORKER THREAD`, or with preemption turned off, `weight = 8`
does not favor pages. ClickHouse 26.9.1 does not support `cpu_slot_parking`, so a query blocked on
remote I/O holds a CPU slot until it returns: avoid queries that call back into
the same ClickHouse server, which can deadlock when all slots are occupied. On
ClickHouse 26.9.1.1629 under sustained concurrent worker + background merge load,
`max_concurrent_threads_ratio_to_cores = 1.5` can also stall the `cpu`
`inflight_limit` semaphore (`system.scheduler` `dequeued_requests` stops
advancing while `inflight_requests` stays full and queries time out); leave
`workloads.enabled: false` until upgraded or validated under your workload.

Because ClickHouse's `merge_workload` and `mutation_workload` both default to
`default`, background merges and mutations also share the `all` slot pool and
run at `weight = 1` under contention rather than outside the workload tree.
Keep the `default` workload; without it, unlabeled queries, merges and mutations
run with no limit.

The weights are in `workloads.definitions`. ClickHouse reads them at startup:
turning `workloads.enabled` on or off restarts the pods for you, but after
editing the definitions you need to restart them yourself.

If this chart doesn't run your ClickHouse, run the same statements as SQL on
each server. You need a version with CPU scheduling, such as the one this chart
installs. The application works without them too: a server with no workloads
ignores the label, and if a server refuses it, the application stops sending it
until the next restart. So if your server sets `throw_on_unknown_workload`,
create the workloads before you start the application.
