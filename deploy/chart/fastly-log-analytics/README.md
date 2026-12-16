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
- **Worker** (`workers.replicaCount`, default `1`) — Stateless ingest worker (`python -m backend.high_scale.worker`). Each pod requests 500m CPU / 1 GiB and is limited to 1 CPU / 2 GiB. Defaults: `HIGH_SCALE_WORKER_THREADS=1`, `HIGH_SCALE_MAX_BATCH_BYTES=6291456`, `HIGH_SCALE_MAX_BATCH_OBJECTS=10`.
- **Frontend** (`replicaCount`, default `1`) — Next.js App Router dashboard.

## Prerequisites

Set `REGISTRY` to a registry path your cluster can pull from. Build and push the backend and frontend images (and the image from `deploy/admin-gateway/Dockerfile` when `adminGateway.enabled=true`):

```sh
docker build -f backend/Dockerfile -t "$REGISTRY/fastly-log-analytics-backend:3.0.0-rc2" .
docker build -f frontend/Dockerfile -t "$REGISTRY/fastly-log-analytics-frontend:3.0.0-rc2" .
```

The chart uses a ReadWriteOnce StorageClass
(`persistence.storageClassName`, default empty, i.e. the cluster default).
Rendering requires either a pre-created Secret name or both
`secrets.metadataDsn` and `secrets.cursorSecret`; this example selects the
production-style pre-created Secret:

```sh
helm template fla ./deploy/chart/fastly-log-analytics \
  --set-string image.repository="$REGISTRY/fastly-log-analytics" \
  --set secrets.existingSecret=fla-connections
```

At runtime, the deployment requires **PostgreSQL 16**
(`secrets.metadataDsn` or `secrets.existingSecret`, per
[ADR-22](../../../docs/adr/22-postgres-only-metadata.md)), **ClickHouse**
(`config.clickhouseHost` / `config.clickhousePort` and matching `config.clickhouseUrl`), and a stable
`HIGH_SCALE_CURSOR_SECRET` (`secrets.cursorSecret` or the same key in
`secrets.existingSecret`).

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
instead. The required keys are `METADATA_DSN`, `HIGH_SCALE_CURSOR_SECRET`
and, for `clickhouse-svc`, `CLICKHOUSE_PASSWORD`. Kubernetes treats the password
key as optional, but the app allows an empty password only with
`CLICKHOUSE_SECURE=false` and `CLICKHOUSE_HOST` set to `localhost`, `clickhouse`
or a loopback IP. The chart sets `FLA_PRODUCTION=1`, so the public local-development
secret defaults are rejected. Add `VALKEY_URL` only with
`config.sseBackplane=valkey`.

`secrets.metadataDsn`, `secrets.clickhousePassword`,
`secrets.valkeyUrl`, and
`secrets.cursorSecret` are convenience values
for a test cluster. They land in the Helm release manifest, readable to anyone
with Helm access, so prefer `secrets.existingSecret` for production.

The backend ensures the PostgreSQL schema on startup. To create it in advance,
set `METADATA_DSN` in the environment and run `uv run python -m scripts.setup_pg_schema`.

For a single-node [ClickHouse release](../clickhouse/README.md) named `clickhouse`
in the same namespace:

```sh
helm install fla ./deploy/chart/fastly-log-analytics \
  --set-string image.repository="$REGISTRY/fastly-log-analytics" \
  --set config.clickhouseHost=clickhouse-svc \
  --set config.clickhouseUrl=http://clickhouse-svc:8123 \
  --set secrets.existingSecret=fla-connections
```

For replicated ClickHouse with Keeper, also set `config.highScaleProfile=portable-production`
before the first schema install. The default `local` profile creates non-replicated tables.

## Ingress and NetworkPolicy

`ingress.enabled` and `networkPolicy.enabled` are both on by default. The
policies admit pods in the release namespace plus every peer in
`networkPolicy.ingressFrom` to the backend and frontend ports. The Ingress
controller runs in its own namespace, so its namespace must be in
`networkPolicy.ingressFrom`, or every request through the Ingress times out
or returns 502.

The default admits the namespace named `ingress-nginx`. If your controller
runs in another namespace, put its name in a values file and pass it with
`-f`:

```yaml
networkPolicy:
  ingressFrom:
    - namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: ingress-nginx
```

Find the namespace with `kubectl get pods -A -l app.kubernetes.io/component=controller`.
Never use an empty `namespaceSelector: {}`: it admits every namespace in the
cluster. With `adminGateway.enabled=true` the Ingress targets the public
gateway pod instead, and the backend and frontend admit only same-namespace
pods.

## Public gateway client IP

With `adminGateway.enabled=true`, the public gateway decides which client IP
the backend sees, and that IP drives invite allowlists and login lockouts.

- `publicGateway.trustedProxies` lists the peers whose `X-Forwarded-For`
  entries the gateway reads; it defaults to the RFC 1918 ranges. The gateway
  runs Caddy's `trusted_proxies_strict`, which walks `X-Forwarded-For` right
  to left and stops at the first untrusted address, so an entry the client
  wrote is never used. Narrow the list to your ingress controller's pod range
  and add any L7 load balancer ranges in front of it. `0.0.0.0/0` and `::/0`
  fail the render.
- `Fastly-Client-IP` is trusted only from Fastly's edge ranges. Every Fastly
  customer service shares those ranges, so set
  `publicGateway.originVerify.existingSecret` (key
  `publicGateway.originVerify.secretKey`, default `origin-verify`) and have
  your Fastly service set the same value in the `X-FLA-Origin-Verify` request
  header (**Content → Headers**, type *Request*, action *Set*, destination
  `http.X-FLA-Origin-Verify`). The gateway then trusts `Fastly-Client-IP` only
  on requests carrying that value, strips the header before proxying and
  redacts it from logs. Restart the public gateway after rotating the value.
- The gateway image (`deploy/admin-gateway/Dockerfile`) has no
  `caddy-ratelimit` plugin, so it does not rate-limit `/api/share/login` the
  way the Compose `Caddyfile` does. The backend's per-IP and per-email login
  lockouts throttle passcode guessing instead.

## Persistence

`persistence.enabled: false` swaps the PVC for an `emptyDir`, so files in
`/app/configs` and `/app/data` are lost when the pod is replaced. Service
configuration (including FOS credentials) lives in PostgreSQL
(`service_configs` table). Use `emptyDir`
only for a throwaway install; it is not a substitute for PostgreSQL,
ClickHouse, or FOS cold-start recovery (`scripts/restore_from_fos.py`).

## Admin access

With `adminGateway.enabled=true`, use the companion gateway. Required mode
disables implicit admin access even on loopback. Otherwise, the backend checks
both the peer and the client address, and treats requests marked as public or
analyst traffic as remote (see `backend/utils/remote_access.py`). For the `fla`
release above, without a name override:

- **`kubectl port-forward svc/fla-fastly-log-analytics-backend 8000:8000` direct to the
  backend** — no config needed. `kubectl port-forward` tunnels into the
  target pod's own network namespace, so the connection looks like
  `127.0.0.1` to the app: genuine loopback, admin by default. Use this for
  `/docs`, `/api/admin/*`, or any direct API call.
- **`kubectl port-forward svc/fla-fastly-log-analytics-frontend 3000:3000` to browse the
  UI** — the browser's hop to the frontend is loopback-equivalent the same
  way, but the frontend's own SSR then calls the backend over the *real*
  in-cluster pod network (frontend pod -> backend Service), which is not
  loopback. Without `config.localAdminCidrs` covering the frontend pods, that hop
  is classified remote/analyst — PII-masked, blocked from admin endpoints —
  even on a private cluster. To inventory candidate pod ranges:

  ```sh
  kubectl get nodes -o json |
    jq -r '.items[].spec | (.podCIDRs // ([.podCIDR] | map(select(. != null))))[]' |
    sort -u | paste -sd, -
  ```

  Do not paste the cluster-wide list into the chart. Set `config.localAdminCidrs`
  only to comma-separated, isolated ranges reserved for trusted frontend pods.
  Never include public ingress peers or unrelated workloads. If the frontend
  shares a range with untrusted pods, use the mTLS gateway or port-forward
  directly to the backend instead.

Helm passes `config.localAdminCidrs` to the backend as `LOCAL_ADMIN_CIDRS`.
The backend logs and ignores each invalid, non-private or link-local entry,
and each range larger than 65,536 addresses (IPv4 `/16` or IPv6 `/112`).
Valid entries still apply; an invalid entry does not stop the deployment.
