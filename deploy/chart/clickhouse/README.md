# fastly-log-analytics ClickHouse (Helm chart)

Deploys ClickHouse for the High-Scale edition on Kubernetes, either as a single node (`shards: 1`, `replicas: 1`) or a replicated cluster with ClickHouse Keeper (`keeper.enabled=true`).

## Install

```sh
helm install clickhouse ./deploy/chart/clickhouse \
  --set auth.password=<STRONG_PASSWORD>
```

Defaults match `deploy/chart/fastly-log-analytics` (`auth.username: fla`, `auth.database: fla`). If your release is named `clickhouse`, the backend connects to `clickhouse-svc` (`--set config.clickhouseHost=clickhouse-svc` on the main chart).

For multi-replica HA deployments, enable Keeper and set `config.highScaleProfile=portable-production` on the `fastly-log-analytics` chart so ClickHouse preserves `Replicated*MergeTree` tables:

```sh
helm install clickhouse ./deploy/chart/clickhouse \
  --set auth.password=<STRONG_PASSWORD> \
  --set replicas=2 \
  --set keeper.enabled=true
```
