# fastly-log-analytics (Helm chart)

## Architecture

Optional admin client-mTLS is configured through `adminGateway.enabled`,
`adminGateway.existingSecret`, `adminGateway.host` and the required
`adminGateway.image` (built from `deploy/admin-gateway/Dockerfile`, used by
the public header-sanitizing proxy); its separate companion
release and certificate lifecycle are documented in
[admin-gateway/README.md](../admin-gateway/README.md).
The public Ingress uses a credential-stripping proxy when this option is on.

The chart deploys the unified Fastly Log Analytics stack on Kubernetes:
- **Backend** (`replicas: 1`) — FastAPI serving tier reading analytical queries from ClickHouse and operational metadata from PostgreSQL 16.
- **Worker** (`workers.replicaCount`, default `1`) — Stateless ingest worker (`python -m backend.high_scale.worker`) configured with the lightweight pod profile (`1 vCPU / 2 GiB`, `HIGH_SCALE_WORKER_THREADS=1`, `HIGH_SCALE_MAX_BATCH_BYTES=6291456`, `HIGH_SCALE_MAX_BATCH_OBJECTS=10`).
- **Frontend** (`replicaCount`, default `1`) — Next.js App Router dashboard.

## Prerequisites

Build and push the backend and frontend container images (and `deploy/admin-gateway/Dockerfile` when `adminGateway.enabled=true`) to a registry your cluster can pull from:

```sh
docker build -f backend/Dockerfile -t <registry>/fastly-log-analytics-backend:3.0.0-beta1 .
docker build -f frontend/Dockerfile -t <registry>/fastly-log-analytics-frontend:3.0.0-beta1 .
```

The chart uses a ReadWriteOnce StorageClass
(`persistence.storageClassName`, default empty, i.e. the cluster default).
Rendering requires either a pre-created Secret name or
`secrets.cursorSecret`; this example selects the production-style
pre-created Secret:

```sh
helm template fla ./deploy/chart/fastly-log-analytics \
  --set image.repository=<registry>/fastly-log-analytics \
  --set secrets.existingSecret=fla-connections
```

At runtime, the deployment requires **PostgreSQL 16**
(`secrets.metadataDsn` or `secrets.existingSecret`, per
[ADR-22](../../../docs/adr/22-postgres-only-metadata.md)), **ClickHouse**
(`config.clickhouseHost` / `config.clickhousePort` — or `clickhouse-svc` when using `deploy/chart/clickhouse`), and a stable
`HIGH_SCALE_CURSOR_SECRET` (`secrets.cursorSecret` or the same key in
`secrets.existingSecret`).

```sh
helm install fla ./deploy/chart/fastly-log-analytics \
  --set image.repository=<registry>/fastly-log-analytics \
  --set config.clickhouseHost=clickhouse-svc \
  --set secrets.existingSecret=fla-connections
```

For production, pre-create `fla-connections`. Keep each value in a
root/operator-readable file containing only that value; this keeps passwords
and keys out of shell history, process arguments, and Helm release values:

```sh
install -d -m 0700 /secure/path/fla-secret-values
# Populate these files through your secret manager, not with command-line literals:
#   METADATA_DSN
#   CLICKHOUSE_PASSWORD
#   HIGH_SCALE_CURSOR_SECRET
# VALKEY_URL is required only when using the optional Redis/Valkey backplane (KEDA scales workers directly on METADATA_DSN).

kubectl create secret generic fla-connections \
  --from-file=METADATA_DSN=/secure/path/fla-secret-values/METADATA_DSN \
  --from-file=CLICKHOUSE_PASSWORD=/secure/path/fla-secret-values/CLICKHOUSE_PASSWORD \
  --from-file=HIGH_SCALE_CURSOR_SECRET=/secure/path/fla-secret-values/HIGH_SCALE_CURSOR_SECRET
```

Add `--from-file=VALKEY_URL=...` when needed. A Secrets Store CSI
driver or external-secrets controller may create the same Kubernetes Secret
instead. The required keys are `METADATA_DSN` and
`HIGH_SCALE_CURSOR_SECRET`; add `CLICKHOUSE_PASSWORD` and
`VALKEY_URL` when those connections require them. A Secret that still uses the
pre-rename `CELERY_BROKER_URL` key keeps working for now; rename the key to
`VALKEY_URL`.

`secrets.metadataDsn`, `secrets.clickhousePassword`,
`secrets.valkeyUrl` (formerly `secrets.celeryBrokerUrl`, still honoured), and
`secrets.cursorSecret` are convenience values
for a test cluster. They land in the Helm release manifest, readable to anyone
with Helm access, so prefer `secrets.existingSecret` for production.

Run `scripts/setup_pg_schema.py` against the metadata database before first boot.

## Persistence

`persistence.enabled: false` swaps the PVC for an `emptyDir`, so `/app/data`
is lost when the pod is replaced. All service configuration (including FOS
credentials) lives in PostgreSQL (`service_configs` table). Use `emptyDir`
only for a throwaway install; it is not a substitute for PostgreSQL,
ClickHouse, or FOS cold-start recovery (`scripts/restore_from_fos.py`).

## Admin access

The GCE/Compose deploy classifies admin vs. analyst by loopback: Caddy talks
to uvicorn over `127.0.0.1`, so only that peer (or an SSH tunnel terminating
there) is trusted (see `backend/utils/remote_access.py`). Nothing in a k8s
cluster ever arrives over real loopback, so this chart needs the same
guarantee re-established two different ways depending on how you connect:

- **`kubectl port-forward svc/<release>-backend <port>:8000` direct to the
  backend** — no config needed. `kubectl port-forward` tunnels into the
  target pod's own network namespace, so the connection looks like
  `127.0.0.1` to the app: genuine loopback, admin by default. Use this for
  `/docs`, `/api/admin/*`, or any direct API call.
- **`kubectl port-forward svc/<release>-frontend <port>:3000` to browse the
  UI** — the browser's hop to the frontend is loopback-equivalent the same
  way, but the frontend's own SSR then calls the backend over the *real*
  in-cluster pod network (frontend pod -> backend Service), which is not
  loopback. Without `config.localAdminCidrs` set to the cluster's actual pod
  CIDRs, that hop
  is classified remote/analyst — PII-masked, blocked from admin endpoints —
  even though nothing is publicly exposed. Collect every CIDR used by frontend
  pods, not only the first node:

  ```sh
  kubectl get nodes -o json |
    jq -r '.items[].spec | (.podCIDRs // ([.podCIDR] | map(select(. != null))))[]' |
    sort -u | paste -sd, -
  ```

  The chart has no default node selector, so this collects every node that a
  frontend pod could use. If scheduling is constrained, filter the node list
  to every eligible node instead. Set the resulting comma-separated list as
  `config.localAdminCidrs` and the UI gets full admin access through the same
  port-forward.

`config.localAdminCidrs` is refused outright if it's wider than a `/16` or
not a private range (see the guard in `remote_access.py`) — every listed CIDR
must pass that check. If a cluster assigns a broader range, do not trust the
whole range; use a narrower isolated range for the relevant pods or
port-forward directly to the backend instead.
