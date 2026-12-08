# Optional private deployment telemetry

This extends the existing application SDK → Prometheus/Tempo path for **Docker
Compose** (`docker-compose.multipod.yml` + `docker-compose.observability.yml`)
and Kubernetes via Helm (`global.privateObservability.enabled=true`). It adds
no Collector or public telemetry endpoint, and production Compose keeps the
disabled exporter default unless opted in.

## Configure an opt-in (multipod Docker Compose)

Keep these settings in the operator-owned, untracked `.env`, mode `0600`:

```dotenv
OTEL_EXPORTER=otlp
OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=http://prometheus:9090/api/v1/otlp/v1/metrics
OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://tempo:4318/v1/traces
```

Both **full signal paths** are required by the existing Python exporters.
The public overlays only pass settings through; they never enable export by
default or invent a destination for an unset endpoint.

Start the multipod stack with the observability sidecar overlay:

```sh
docker compose -f docker-compose.multipod.yml -f docker-compose.observability.yml config --quiet
docker compose -f docker-compose.multipod.yml -f docker-compose.observability.yml up -d
```

Activation/recreation requires a deployment so backend and worker containers
receive the updated `OTEL_*` environment variables alongside Prometheus, Tempo,
and Grafana.

### Metrics UI

Prometheus (`127.0.0.1:9090`), Tempo (`127.0.0.1:4318`), and Grafana
(`127.0.0.1:3000`) bind loopback only in `docker-compose.observability.yml`. On
Kubernetes, reach `prometheus` via `kubectl port-forward --address=127.0.0.1`.
Do not expose receiver ports publicly or to analysts.

## Private listeners and resource envelope

| Component | Port / Purpose | Storage |
|---|---|---|
| Prometheus | `9090`, query API and OTLP metrics (`observability/prometheus.yml`) | `prometheus-data` |
| Tempo | `4318` (OTLP HTTP), `3200` (internal HTTP query API) ([tempo.yml](../../deploy/chart/fastly-log-analytics/files/observability/tempo.yml)) | `tempo-data` |
| Grafana | `3000`, pre-provisioned dashboards | ephemeral unless mounted |

These internal APIs have no application RBAC of their own: loopback and
host/cluster administration are the access boundary. Monitor disk usage for
the Prometheus/Tempo volumes and avoid enabling on undersized hosts.

## Verify actual delivery

The backend runtime image includes the public helper. Run **both** commands
inside that container so they use its real deployed SDK/environment and the
private service query origins:

```sh
PROBE_ID="$(python3 -c 'from uuid import uuid4; print(uuid4())')"
docker compose exec -T backend python -m scripts.dev.verify_observability emit \
  --probe-id "$PROBE_ID" --output "/tmp/$PROBE_ID-receipt.json"
docker compose exec -T backend python -m scripts.dev.verify_observability verify \
  --receipt "/tmp/$PROBE_ID-receipt.json" \
  --prometheus-url http://prometheus:9090 --tempo-url http://tempo:3200 \
  --output "/tmp/$PROBE_ID-verified.json" --timeout-seconds 90
```

Use the same Compose selection/project as the deployment. Files must not already
exist. The helper creates receipt/result files mode `0600`; copy them only into
an owner-only evidence directory, keep them untracked, and remove container
copies when finished. It refuses stale receipts and propagates verification
failure. A process exit or healthy receiver alone is **not** delivery evidence.

The diagnostic emits one `app.observability.probe` span with an exact UUID
`fla.probe.id` and one fixed counter. Verification requires the exact trace/span,
probe nonce and SDK resource identity plus a fresh
`app_observability_probe_total=1` series with the standard OTLP aliases
`job=fastly-log-analytics` and `instance=<service.instance.id>`. It does not add a
new per-probe metric label. No analytics query or application/edge call is needed.
Query clients validate TLS for HTTPS, ignore ambient proxy settings, refuse
redirects, and do not write URLs or credentials into evidence.

Run the same commands in each backend and High-Scale worker container. They
prove **container SDK pipeline delivery**, not instrumentation in
already-running worker processes.

To prove normal HTTP telemetry from the running API instance, send one
`/api/health` request with a chosen incoming `traceparent`, record a
receipt containing exactly `trace_id`, `started_at`, and `path`, then call
`verify-request`. Verification requires the corresponding fresh SERVER span and a
fresh HTTP-duration count for the **same running application instance**, not the
extra diagnostic SDK process:

```sh
python -m scripts.dev.verify_observability verify-request \
  --receipt <owner-only-request-receipt.json> \
  --prometheus-url http://prometheus:9090 --tempo-url http://tempo:3200 \
  --output <new-owner-only-result.json> --timeout-seconds 90
```

Run verification in the backend container (`http://prometheus:9090` and
`http://tempo:3200` resolve in both Docker Compose and Kubernetes), copying in
the receipt securely. Normal HTTP proof covers that request, not all endpoints,
worker instrumentation, historical completeness, page performance or off-host
durability.

## Disable or troubleshoot

On failure, inspect receiver and backend exporter logs before emitting another
fresh probe; expired or previously used receipts are not reusable. Check both
explicit OTLP endpoints, listener conflicts, storage permissions/free space and
receiver resource pressure. Do not substitute a health check for the delivery
test or enable console export.

To disable, restore the previous private exporter settings (normally `none`),
drop `-f docker-compose.observability.yml` (or set
`global.privateObservability.enabled=false` on Helm), and reconcile the affected
services through your normal deployment procedure. Stop/remove only the optional
receiver containers; retain their named volumes unless deletion is explicitly
intended. Do not use `down -v` against the application's Compose project.

## Existing High-Scale Helm receivers

The legacy `observability.enabled` bundle remains unchanged: Grafana, exporters,
ephemeral receiver storage and its existing configuration. Leave it off for the
minimal option. Instead select `global.privateObservability.enabled=true` in the
existing chart. The two options are mutually exclusive. This reuses the same
receiver templates/images and adds no Collector, new Kubernetes platform,
Grafana dependency, exporter or public telemetry ingress.

The minimal option configures the backend and enabled executable High-Scale
subchart workloads with explicit direct-OTLP signal paths. It rejects
conflicting explicit exporter/endpoints. Receiver pods use the existing default
500m CPU / 512 MiB limits, a 384 MiB heap target, non-root/read-only containers,
24-hour retention, and separate ReadWriteOnce PVCs (Prometheus `6Gi`, Tempo
`6Gi` by default). Storage sizes/class are operator values under
`global.privateObservability`; a working default or explicit StorageClass is
required. Prometheus retains at most 512 MB of TSDB blocks; PVC capacity still
needs head/WAL overhead. PVCs are not off-host durability guarantees.

Services remain ClusterIP. NetworkPolicies admit receiver/query traffic only
from namespace pods and deny receiver egress. The High-Scale subchart adds only
receiver destinations to its existing egress policy; it does not relax other
workload boundaries. Enforcement requires the cluster's NetworkPolicy-capable
CNI. Existing operator policies must permit application delivery; failed
delivery is not bypassed by weakening network controls.

Chart SDK configuration and successful child-process probes cannot manufacture
missing worker entrypoints or prove running-worker instrumentation.
