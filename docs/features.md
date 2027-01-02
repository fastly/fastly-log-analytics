# Features

Detailed reference for every feature in the app. The [README](../README.md) has the short list; this page has the why and how. Per-page behavior specifications live in [docs/pages/](pages/README.md).

## Ingestion & Storage

### Two editions: High-Scale and Cloud
- **High-Scale edition (Kubernetes / Docker):** Logs are ingested by stateless workers (`python -m backend.high_scale.worker`), archived as checksum-verified Parquet batches in Fastly Object Storage (`s3://{bucket}/high-scale/archive/`, `HIGH_SCALE_ARCHIVE_PREFIX`), and served from **ClickHouse** MergeTree tables and projections (`request_facts`, `rum_vitals_facts`, `rum_error_facts`, `performance_minute_dimensions` with mergeable latency sketches) coordinated by **PostgreSQL 16** (`METADATA_DSN`). Multiple readers and workers operate concurrently without locking each other out, scaling from a single-worker laptop Docker Compose stack (~2–4 GiB RAM) up to multi-pod Kubernetes clusters. With 42 ingest workers and one ClickHouse pod it handles up to 80,000 requests per second.
- **Cloud edition (`compute/cloud/`):** Runs 100% on Fastly infrastructure with no ClickHouse or PostgreSQL. A Fastly VCL front service (`fla-front`) terminates HTTPS, caches static assets and signed FOS Parquet objects, and drives a 30 s per-POP health-check heartbeat (`/_tick`, `/_flush`, shield-cached with Compute sleep TTL up to 60 s when idle); stateless Rust/Wasm Compute services (`fla` shell + `fla-worker`) convert raw logs into Parquet windows and v3 rollup summaries/bundles on the service's `log_period` cadence; the browser executes analytics via a JS rollup engine and **DuckDB-WASM**. It handles up to 1,000 requests per second for one service. See [docs/ARCHITECTURE.md](ARCHITECTURE.md).

### Crash-safe batched ingestion
Raw `.gz` / `.zst` log files are discovered, claimed under fenced owner epochs in PostgreSQL (`high_scale_source_objects`, `high_scale_publication_manifests`), decoded in memory, written as merged canonical Parquet archives to FOS, and published into ClickHouse through a strict `pending` → `visible` publication gate (`high_scale_batch_publications`). Readers query only `visible` batches, so an interrupted worker or row-count mismatch never exposes partial or duplicate data. After a restart or worker failover, workers re-claim sources whose `lease_until` has expired on their next claim; the ledger sweeps (`ledger_sweep`, `ledger_rum_sweep`) only count expired claims (read-only) and enqueue keys discovery missed.

### Schema evolution
JSON log fields are mapped to typed schema columns and custom field maps. Missing fields and invalid values need to be handled by the relevant reader; a schema column alone does not establish that historical records contain usable values. In High-Scale, invalid or corrupt log lines can be captured in `quarantine_evidence` and surfaced in the admin UI; an excessive dead-letter ratio can fail a batch. See [analytics objects and processing](ARCHITECTURE.md#analytics-objects-and-processing) for the distinction between current extension points and the desired coverage contract.

### Automated retention & archive maintenance
Expired ClickHouse partitions are pruned natively by MergeTree TTLs and expired FOS archive batches are swept by the stateless worker (`HighScaleArchiveExpirer`), while operational metadata tables (`cron_runs`, `usage_log`, `ingested_files`, `slow_queries`) are pruned daily (`metadata_cleanup`).

### Log cleanup (optional)
After raw log objects are archived to FOS Parquet and published to ClickHouse, the original `.gz` / `.zst` raw log files can be removed from the bucket automatically to keep storage costs down.

### Multi-source support
In the High-Scale edition, every Fastly service / bucket combination gets its own row in PostgreSQL's `service_configs` table and isolated tenant scope in ClickHouse and PostgreSQL. The Cloud edition stores its single monitored service's configuration and state in Fastly Config Store and KV Store (with secrets in Secret Store). Switch between services in High-Scale from the navigation bar to analyze them side by side.

## Provisioning

### Automated provisioning
A guided wizard (`mode → token → service → [features → ] storage → [ngwaf → fields → ] execute`, plus **View & Export Terraform**) or the `python -m backend.provision.cli` CLI creates an opaque FOS bucket (`fla-<24hex>`), a read-write access key scoped to it (used by ingest and CDN fronting), Fastly Delivery CDN fronting for FOS (a dedicated per-service CDN proxy on High-Scale, or FOS backend/dictionary wiring on the shared `fla-front` VCL service on Cloud), and a native Fastly Object Storage logging endpoint on your target VCL service in one flow. Newly provisioned buckets, CDN proxy prefixes, session scorer domains, and Cloud internal Compute/Worker domains default to independent 96-bit CSPRNG opaque names (`fla-<24hex>`, persisted before creation with up to 5 `409`/`403` collision retries), while existing legacy installs and explicit operator-supplied public domains remain untouched. When **"My Fastly Service is Managed by Terraform"** is selected, provisioning sets up the opaque bucket, scoped keys, CDN fronting (per-service CDN proxy on High-Scale; `fla-front` wiring on Cloud), and RUM assets without modifying your VCL service via API and exports a `service_only` `.tf.json` + `.vcl` bundle. Fastly mints the logging endpoint's own write key. Adding that endpoint needs a token whose user is an Engineer with all-services access, or Superuser; provisioning checks the role first and stops before it changes anything. Services provisioned before the native endpoint keep their S3-compatible endpoint; reconcile updates it in place and never converts it. Provisioning failures auto-rollback to leave your Fastly account in a clean state.

### Log sampling
Optionally log only a random percentage (1–100%) of requests to manage storage costs on high-traffic services. Sampling is implemented via Fastly [logging conditions](https://www.fastly.com/documentation/guides/full-site-delivery/conditions/using-conditions/), which the app creates and manages automatically.

### Teardown
A single command (or button in the UI) removes what provisioning created: the logging endpoint and RUM components on the VCL service (native or S3-compatible), the session scorer, the CDN service, the FOS access keys, the service's `service_configs` row, and its scheduled jobs. Optionally it also deletes the FOS bucket, or only this service's files in it. The service's ClickHouse rows and other PostgreSQL records (such as `cron_runs`, `ingested_files`, and audit logs) are not deleted; teardown only clears its in-process ingest dedup cache. The access key Fastly minted for a native logging endpoint isn't removed; delete it under Object Storage access keys in the Fastly UI if you want it gone.

## Log Field Configuration

### Built-in field groups
The **Fields** button on each service card opens a configurator with core HTTP fields (always on) plus thirteen optional groups (A through M): Request Identity, Cache Deep-Dive, Infrastructure, Geolocation (basic + precision), Network Quality (core + deep), TLS Fingerprinting, Proxy & Anonymization, WAF / NGWAF, QUIC / HTTP3, Origin Metrics, and Image Optimizer Metrics. Each group toggles a curated set of fields used by analytics on the Insights and dedicated analysis pages. Enabling fields does not establish historical coverage or provide every possible aggregation.

### Edge Data Capture VCL snippets
For high-fidelity metrics (TTFB / TTLB, network quality, edge timings) the tool generates VCL capture snippets that read the right variables at the network edge before shielding or backend fetches can mask the data. The **Logging Settings** modal can deploy the updated format and VCL snippets to your Fastly service when you change field selections.

### Custom log fields
Admins can define arbitrary additional VCL fields appended to the log format. Each custom field has a name, a VCL log expression (e.g. `%{req.http.X-My-Header}V`), optional per-hook VCL snippets, and a column data type. Custom fields appear in the dashboard, raw logs viewer, and filter panel alongside built-in fields.

### Log format size guard
Fastly enforces a practical limit (`FASTLY_LOG_FORMAT_SAFE_MAX`, default 12,000 characters, against Fastly's ~16 KiB hard limit) on log format strings. The configurator warns if your selection approaches the cap and estimates the per-line byte cost before deploying.

## Analytics

### Interactive dashboards
Traffic-over-time with click-and-drag time range selection (1h / 24h / 7d / 30d quick presets), a global request map, top-N aggregations with per-card magnifying-glass search popups (label-aware matching across ASN orgs, Country names, PoP locations, and virtual security cards with active filter pinning across both editions), **BubbleUp Compare** period-over-period shift ranking ([docs/pages/dashboard.md](pages/dashboard.md)), and a paginated raw-logs/SQL/Pipe explorer with Drain-3 URL pattern clustering ([`/query`](pages/query.md)).

### Insights
Automated anomaly detection that compares a recent window against a longer baseline. 51 insights are organized into five tabbed categories — Security & Threat Detection, Origin Health & Stability, Edge & Delivery Performance, Network Path, and Traffic & Volumetrics — with per-tab severity badges and a full severity breakdown in each panel; only the active tab computes, so cards load when you open them. Coverage spans error spikes, credential enumeration, content-discovery (404) scanning, session harvesting, low-and-slow probing, regional traffic surges, new IPs / geographies / ASNs, WAF signal changes, cache efficiency collapses and hit-ratio cliffs, latency regressions (regional and per-PoP), HTTP/3 fallback, per-ASN network degradation, method and referer drift, and more. Insights whose required fields are disabled (for example `edge_sid` from Edge Session Scoring for session harvesting) stay dormant until enabled and history accrues.

### Free-form SQL console
A read-only ClickHouse SQL pad (`/query`) scoped to least-privilege `fla_cv_*` console views, useful for ad-hoc questions that don't fit the canned dashboards. See [docs/runbooks/high-scale-analyst-console.md](runbooks/high-scale-analyst-console.md).

### Saved views
Pin filter sets + time ranges as saved views from the filter bar. Restore them in one click from any analytics page.

### Alerts
Threshold-based alerts that fire webhooks when a metric crosses an operator/threshold over a time window. Supports both absolute thresholds and comparison-period evaluation. Per-alert status code filters narrow scope to specific response classes.

## Cost & Usage Visibility

### Usage & Cost page
Live breakdown of storage usage (raw logs vs. FOS Archive Parquet), a bar chart of Fastly Object Storage Class A / Class B operations, period totals with estimated cost, and an interactive cost estimator. The estimator pre-fills from your active service's traffic stats and the observed average log-line size from your ingested data.

Requires a `FASTLY_API_KEY` with the [Billing permission](https://www.fastly.com/documentation/guides/account-info/user-and-account-management/about-user-roles-and-permissions/#account-management-roles).

### Log-line accounting
A dedicated admin panel reconciles Fastly's authoritative entity-level Platform Metrics request counter against ingested rows, bucket-by-bucket. Surfaces per-bucket gaps, a worst-bucket callout, and a sustained-loss alert (≥2 consecutive completed hourly or daily buckets with ≥5% one-sided gap) so pipeline loss is visible immediately rather than hidden in aggregate totals.

### FOS usage logging
Every FOS Class A / Class B operation and CDN download is recorded with its process context (cron job name or API route) for cost analysis. The `/admin/usage-log` page surfaces a filterable, exportable timeline with cost attribution by job / route.

## Cost Optimization (Built-In)

The app is designed to minimize Fastly Object Storage operation costs:

- **CDN-fronted reads.** With `cdn_url` configured (provisioned automatically by the High-Scale wizard/CLI, including in Terraform-managed mode), FOS reads go through a Fastly Delivery service that fronts the FOS bucket. Edge caching means repeated downloads cost **zero Class B operations** at the storage layer. The provisioning wizard generates the CDN VCL that handles AWS4 signing and shared-secret authentication automatically. On Cloud Serverless, `fla-front` fronts FOS directly via signed `/api/file` and `/fos/...` edge caching.
- **Lazy listing.** The UI relies on PostgreSQL metadata for status updates; FOS `LIST` (Class A) only fires when polling for new raw logs. Ingestion uses S3 pagination markers (`StartAfter`) and fenced cursors to scan only *new* files instead of iterating the bucket.
- **Page-batched archiving.** Multi-file ingestion merges pages of raw log objects into single archive Parquet files and batches bulk deletions to minimize API round-trips.
- **Dashboards never hit the cloud.** All analytics queries serve from ClickHouse and PostgreSQL 16 operational metadata (`METADATA_DSN`). The only cloud reads are the ingest cycle and the on-demand Fastly Stats reconciliation in the log-accounting panel (rate-limited to ≤1 call/minute per open admin tab).

## Collaboration

### Live shared instance (admin-as-server)
Admin opens **Share Dashboard**, picks how analysts will reach the host, then mints per-analyst invites (name, email, scoped services, optional IP allowlist, optional expiry). Each invite authenticates with either a local passcode or — when an OIDC provider is configured — single sign-on (Google first; any OpenID Connect provider by discovery). OAuth logins converge on the same analyst session as passcode logins, so RBAC, IP masking, TOS gating, revocation, and audit apply unchanged; a per-provider `auto_provision` flag can additionally create invites just-in-time for verified logins from a trusted, org-restricted IdP. SSO is default-off and inert until a provider registry is configured. Invites are single-seat by default — a new login boots any existing session on the same invite. An optional per-invite **Allow shared logins** toggle lets several people be logged in under one invite at once (still bounded by the global session cap), at the cost of per-person audit attribution; it can be set at creation or edited later. Analysts log into the public URL, accept a TOS, and reach a read-only dashboard served from the admin's machine. No FOS credentials are issued; sessions exist only while sharing is active. Heartbeat polling surfaces a "Connection interrupted" overlay if the listener drops; admin can revoke a single invite or hit **Sever All Access** to evict everyone in one click. The invitations table shows who is actually using the shared dashboard at a glance — last login, an online-now presence dot, the invite's auth method, and a Shared badge for multi-seat invites — and all three admin tables (invitations, sessions, audit log) sort by any column.

Sharing runs in direct mode against a public HTTPS endpoint you control (no third-party relay). Two connectivity options:

1. **Your own hostname** — requires a publicly resolvable hostname pointing at the admin's machine, a TLS cert (Caddy / Cloudflare / Let's Encrypt), and the forward port reachable from the internet.
2. **Your public IP** — no DNS required. Still needs HTTPS because analyst session cookies are issued with `secure=true`. Public CAs do not issue certs for raw IPs, so plan on a self-signed cert (analysts must trust the browser warning) or a reverse proxy that terminates TLS for a hostname.

See [SECURITY.md](../SECURITY.md#live-dashboard-sharing--trust-model) for the trust model and per-mode caveats. Best for short-lived collaboration where provisioning a second instance is overkill.

## Operational

### Log Management view
Dedicated page for managing the ingestion pipeline, reviewing discovery / archive / publication history, and updating log settings (including automated log format alignment when you change field selections).

### Cron run history
Every scheduled job (`log_discovery`, `full_sync`, `gap_heal`, `ledger_sweep`, `dr_state_sync`, etc.) writes a row to `cron_runs` with start/end timestamps, status, and counters. Surfaced under the **Cron Runs** tab on the Log Management page.

### Automated scheduling & worker ingestion
Discovery, ledger sweeps, and metadata maintenance run in the background via an in-process APScheduler alongside the stateless ingest worker (`python -m backend.high_scale.worker`, which also sweeps expired archive objects continuously). No crontab setup required. Jobs are added and removed per service automatically when you provision or tear down.

### Health probe
`GET /api/health` is a cheap liveness check. `GET /api/health?deep=1` checks ClickHouse connectivity and per-service ingest state (`ingested_files` / `cron_runs` for `log_discovery` / `ledger_sweep`), returning `503` when ClickHouse is unreachable or a service is in an error state (stale ingest marks `status: "stale"` without returning `503`). Safe to wire into a load balancer.

### NGWAF integration
If a Next-Gen WAF workspace is linked during provisioning, the app syncs verified-bot signal data from the Fastly NGWAF API into PostgreSQL (`ngwaf_bots` table) and enriches matching log rows for analysis.

### Control Room
Real-time operational dashboard at `/control-room` across both **High-Scale** and **Cloud Serverless** (the Admin tab is hidden from analysts). Six tabs: Summary, CDN & Caching, Security, Performance, Network, and Admin. Live 1-second metrics come from `rt.fastly.com` (via FastAPI SSE on High-Scale; via Compute `/api/realtime/tick` 1s polls on Cloud). Recent 4xx/5xx error inspection and dimension correlation query ClickHouse on High-Scale (SSE `error-stream`) and DuckDB-WASM over the newest ingested Parquet window on Cloud (refreshing automatically on catalog commits). On Cloud, unbridged mutation routes return `501 cloud_endpoint_unsupported` (High-Scale mutation stubs were removed). See [docs/pages/control-room.md](pages/control-room.md).

### Token-only credential rotation, DR, and MCP
- **Provisioner-owned opaque buckets:** Both editions generate independent 96-bit CSPRNG `fla-<24hex>` bucket names (with up to 5 `409`/`403` collision retries) rather than accepting arbitrary existing buckets. High-Scale persists service configuration in PostgreSQL `service_configs`; Cloud persists configuration in Fastly Config Store and KV Store.
- **Terraform-managed VCL mode:** Both editions support **"My Fastly Service is Managed by Terraform"** in the wizard (provisioning storage, scoped keys, CDN proxy on High-Scale, and RUM assets while skipping VCL mutations) and **View & Export Terraform** / **View Terraform** (`service_only` bundle).
- **Token-only credential rotation & DR:** High-Scale supports Fastly API token-only FOS key rotation (**Rotate Key** in `/admin`, `PATCH /api/services/{service_id}/credentials`). Cold-start recovery (**Restore from FOS** / `scripts/restore_from_fos.py` on High-Scale; **Recover from FOS** / `provision.py recover --mode fos` on Cloud) likewise uses only a Fastly API token to mint fresh bucket-scoped keys.
- **Read-only MCP server (`POST /api/mcp`):** Exposes JSON-RPC `initialize`, `tools/list`, and `tools/call` in both editions (`backend/mcp/server.py` behind `backend/routers/mcp.py` on High-Scale; `compute/cloud/src/mcp.rs` on Cloud). Both offer `fla_health_summary`, `fla_insights_list`, `fla_log_accounting`, and `fla_storage_billing` (all but `fla_insights_list` are admin-only); High-Scale adds `fla_bubbleup_diff`, `fla_query_sql`, `fla_rum_request_pivot`, and `fla_result_browse`. Cloud's health summary returns a sanitized 23-field service summary without credential references, and results are IP-masked for masked analyst sessions.

## Session Scoring

### What it does
Real-time edge scoring of every request as it transits Fastly. A two-layer scorer (L1 cookie+timing heuristics, L2 Laplace-smoothed transition probabilities between URL paths) produces a 0–100 score per request along with a reason code. Scores are logged alongside every line and land in ClickHouse as ordinary columns, queryable from the dashboard, raw logs viewer, and SQL pad.

### Custom log fields
Enabling scoring on a service appends nine system-managed custom fields to the log format (re-asserted on every log-field write):

- `edge_score` — final 0–100 score for the request
- `edge_score_l1` / `edge_score_l2` — L1 (cookie integrity + inter-request timing) and L2 (how unlikely the transition to the current path is) contributions
- `edge_score_reason` — short reason code explaining the score
- `edge_cookie_compliance` — whether the request presented a valid, untampered session cookie
- `edge_sid` — rotating AES-encrypted session identifier carried in a first-party cookie (30 min idle expiry, hard cap)
- `edge_score_rtt_us` / `edge_score_exec_us` — scorer round-trip and execution time in microseconds
- `edge_matrix_version` — version of the L2 matrix used

### VCL pattern
Scoring is wired into the request lifecycle through six VCL snippets that share state via a single restart. The order is `recv → pass → fetch → deliver → miss → enforce`, with the `enforce` snippet only firing on `req.restarts == 1` after the scorer has annotated the request. `recv` also unsets client-supplied `X-Edge-*` headers to prevent score injection from the wire.

### Admin UI
The `/admin/session-scoring` page is the operator console:

- **Status** — per-service enable/disable, current threshold, enforcement state
- **Threshold slider** — preview the score distribution at a candidate threshold, then commit; toggles live enforcement
- **L2 enforcement** — explicit opt-in; L2 is always computed and logged, and contributes to the enforced score only after an operator enables it
- **Evaluation** — ROC / PR curves and per-reason AUC against the labeled set
- **Top-flagged and labels** — review the highest-scoring requests and assign ground-truth labels for evaluation, not training
- **Matrix versions** — list past L2 transition matrices and restore any of them
- **Exclude regex / enforce status code** — scope what the scorer ignores and which status code enforcement returns
- **Audit log** — review scoring changes per service, including threshold changes, key rotations and matrix restores. High-Scale does not audit label writes. Cloud records `label_created` on POST, not edits or deletions via PATCH or DELETE.
- **Retrain, key rotation** — rebuild the L2 matrix from recent request traffic and evaluate it against labeled sessions when enough labels exist; rotate the AES sid key

### Key endpoints
All under `/api/services/{service_id}/scoring/`: `enable`, `disable`, `status`, `health`, `config`, `labels`, `top-flagged`, `score-distribution`, `compliance-breakdown`, `latency-timeseries`, `threshold`, `threshold-preview`, `enforce-threshold`, `enforce-status-code`, `l2-enforce`, `exclude-regex`, `retrain`, `analytics`, `curves`, `evaluation`, `evaluation/per-reason`, `audit`, `rotate-key`, `matrix-versions`, `matrix-versions/{version}/restore`, `sessions/{sid}/events`.

### DDoS gate
The Compute scorer is bypassed when `fastly.ddos_detected` fires. Volumetric defense is Fastly's job; rate limiting is explicitly out of scope for session scoring. The score column on requests served during a DDoS event will be absent rather than synthesized.

### Operations
See [session_scoring_runbook.md](session_scoring_runbook.md) for enable/disable procedures, threshold tuning, key rotation, matrix restore, and incident response.

## Real User Monitoring (RUM)

### Architecture & Self-Hosting (Full Parity Across Both Editions)
Real User Monitoring (RUM) captures fine-grained, client-side metrics and Core Web Vitals (`LCP`, `CLS`, `INP`, `FCP`, `TTFB`), JS runtime exceptions, Worst Performing Pages, and browser/OS/device/connection environments across both **High-Scale** and **Cloud Serverless**. To satisfy data privacy constraints and eliminate third-party CDN script dependencies, both editions self-host the **Grafana Faro Web SDK** directly from FOS:
* **Faro SDK Provisioning:** **High-Scale** (`backend/core/faro_versions.py`, `backend/provision/rum_assets.py`) fetches stable `@grafana/faro-web-sdk` versions from the npm registry, verifies tarball integrity (SRI/shasum), and uploads `rum/faro-web-sdk-v{version}.iife.js` to FOS (configurable/upgradeable via `/admin/rum` or `POST .../rum/upgrade`). **Cloud Serverless** (`compute/cloud/src/logging/rum.rs`) self-hosts vendored, SHA-256-verified Faro Web SDK bundles compiled into Compute (`2.17.0` default, `2.13.0` and `2.10.0` selectable) and uploads them to FOS during reconcile.
* **Dynamic Tracker & SDK Delivery (`/js/rum.js`, `/js/faro-sdk.js`):** Serves the configured Faro wrapper (capture toggles, session/error/resource sampling rates) and cached versioned Faro SDK bundle from FOS.
* **Session Scoring Correlation (`rum_cid`):** When edge session scoring is active, `vcl_deliver` (priority 101) sets a `rum_cid` cookie from `req.http.x-edge-score:sid`, and the tracker attaches it to beacons so RUM sessions correlate directly with edge `edge_sid`.
* **Client TTLB vs Edge Matching (`rid`):** Enabling RUM automatically claims the `rid` log field, emits `Server-Timing: rid;desc=<x-req-id>` (plus `Timing-Allow-Origin` scoped to the service's own hostnames), and powers **Slowest URLs (Client TTLB vs Edge)**, **Slowest Networks (Client TTLB vs Edge)**, and on-demand **Matching Edge Request Log** lookups (`GET .../rum/request-log`).
* **Drift Detection, Log Period & Retention:** `/admin/rum` surfaces `vcl_drift` with a one-click **Re-apply** action, configurable `rum_log_period` and `rum_retention_days`, and extended filter columns (`browser`, `os`, `device`, `country`, `pathname`, `city`, `region`, `pop`, `tls` in the UI filter bar plus extended engine/API columns).

### Beacon Ingestion & Processing
* **Server-Side / Edge Receiver (`/rum-beacon`):** Fastly VCL validates and extracts client-side JSON beacons (navigation timings, web vitals, errors, resource timings, browser/device info) and streams them via Fastly Object Storage logging to `raw/rum/`.
* **Ingestion & Storage:** **High-Scale** discovers `raw/rum/` objects via `rum_discovery`, claims them with `HighScaleWorkerLoop` (which also re-claims expired leases), archives to FOS Parquet, and publishes to ClickHouse (`rum_vitals_facts`, `rum_error_facts`), with `ledger_rum_sweep` surfacing expired claims and enqueuing missed keys. **Cloud Serverless** converts `raw/rum/` via Compute `/_tick` `rum_ingest` (with `rum_grace_s = 12` and zero 120 s settle holdback) into `client_vitals` and `client_errors` Parquet + `rum_summary_bundle`, queried in-browser via JS rollups and DuckDB-WASM. See [docs/pages/rum.md](pages/rum.md) and [docs/pages/admin/rum.md](pages/admin/rum.md).

## Assets Shield (Static Asset Delivery Analytics)

### Integrated Caching Dashboards
Assets Shield aggregates and visualizes CDN performance, cache efficiency, and payload delivery statistics across all static files (images, scripts, stylesheets, fonts, documents, etc.) — available both on its dedicated [`/assets-shield`](pages/assets-shield.md) route and as a built-in tab within the Service Summary executive view (`/fastly-value`).
* **Granular Cache Status Mapping:** Plots hit/miss/revalidation/bypass ratios across all custom Fastly cache statuses (HIT, MISS, HIT-STALE, REVALIDATED, PASS, BYPASS), color-coded to provide a fast breakdown of edge routing.
* **Distinct Documents Category:** Categorizes and filters PDFs, office file formats, and compressed zip/tar archives separately from traditional media to track corporate asset usage.
* **Preserving Context Links:** Every table row (e.g. specific asset URLs, file types, user-agents) is equipped with interactive filter links. Clicking a link opens a pre-filtered dashboard or query editor in a new window, preserving the operator's active analytics session.

## Remote Frontend Deployment (Sharing Domain)

### Enterprise-Grade Edge Proxy
Live Shared Instance (remote sharing) utilizes a highly secure, high-performance edge-proxy architecture to connect analysts with the local running server, completely replacing the obsolete SSH-reverse-tunnel relays.
* **One-Click Wizard:** Nested in the `/admin/share` control panel, an interactive `DeployRemoteFrontendDialog` allows operators to register and configure a dedicated Fastly service acting as a secure HTTPS reverse proxy.
* **Auto-Provisioning Origin Mapping:** Provisions custom or Fastly SSL hostnames, auto-configuring backend server records to map an operator-provided origin host, port, and TLS configuration.
* **Interactive Selective Teardown:** A dedicated teardown wizard form guides the operator through teardown options. It permits selective teardown of request logging snippet components, RUM snippet components, or complete service teardown with safe, dependency-ordered resource dereferencing.
