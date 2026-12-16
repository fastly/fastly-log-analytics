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
