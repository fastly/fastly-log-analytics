# System Architecture Reference
*Under the Hood of the Fastly Log Analytics High-Scale and Cloud editions*

This document provides a technical overview of both **Fastly Log Analytics** deployment editions — the **High-Scale edition** (Kubernetes / Docker) and the **Cloud edition** (serverless) — including how data flows through each edition, storage authority, query execution, scheduling, security isolation, and resource naming.

Two acronyms recur throughout: **FOS** = Fastly Object Storage (the S3-compatible bucket where raw logs and Parquet datasets land), and **NGWAF** = Fastly's Next-Gen WAF.

Architectural decisions are recorded under [`docs/adr/`](adr/) — see the [ADR index](adr/README.md) for the full list.

---

## Editions at a Glance

| Dimension | Cloud edition (`compute/cloud/`) | High-Scale edition (Kubernetes / Docker) |
|---|---|---|
| **Compute / Serving Plane** | Fastly VCL Front (`flp-front`) + stateless Rust/Wasm Fastly Compute Shell (`flp`) & Worker (`flp-worker`) | Caddy / Ingress + Next.js Frontend + FastAPI Backend + horizontally scaled Python ingest workers |
| **Storage Authority** | Fastly Object Storage (FOS): immutable Parquet windows (`processed/request/`, `processed/rum/`, `processed/ops/`) + v3 rollup summaries & hour/day bundles; Fastly KV / Config / Secret Stores for state & secrets | Fastly Object Storage (FOS): checksum-verified canonical Archive Parquet (`high-scale/archive/`, configurable via `HIGH_SCALE_ARCHIVE_PREFIX`); **ClickHouse** for analytical serving; **PostgreSQL 16** for operational metadata & ingest control plane |
| **Query Engine** | Browser **JS rollup engine** (`frontend/lib/cloud-engine/`) over v3 summaries for unfiltered views + in-browser **DuckDB-WASM** over edge-cached Parquet for filtered queries & `/query` SQL | Server-side **ClickHouse** MergeTree tables, minute projections (`performance_minute_dimensions`, etc.), and least-privilege `fla_cv_*` SQL console views |
| **Ingest Pipeline** | Coordinator on `flp` dispatches shard workers on `flp-worker` (`/_internal/ingest`) to convert raw `.zst`/`.gz` logs into Parquet windows + v3 summaries; `/_internal/stage` folds hour/day bundles, compacts, and sweeps retention | Stateless Python workers (`python -m backend.high_scale.worker`) with PostgreSQL fenced cursors: Arrow decode → FOS Archive Parquet → ClickHouse `pending` → `visible` atomic publication gate |
| **Scheduler / Heartbeat** | Autonomous VCL health checks (`flp_clock` → `/_tick`, `flp_flush` → `/_flush`) probing every **30 s** per POP (half shortest log period, clamped 1–30 s), shield-cached with Compute sleep TTL (up to 60 s idle); ingest cadence follows service `log_period` (≥ 60 s) with immediate self-continuation on backlog | In-process **APScheduler** jobs (`log_discovery`, `metadata_cleanup`, `ledger_sweep`, `gap_heal`, etc.) alongside continuous worker polling and archive-expiration loops |
| **Auth & Sharing** | WebAuthn passkeys for both admins and invited analysts (`analyst` / `analyst_masked` one-time registration links), signed HMAC CDN cookies (`__Host-flp_cdn`) for edge-verified Parquet & admin-shell caching | Admin gateway / local auth, live direct-mode HTTPS `public_endpoint` sharing with passcode or OAuth/OIDC invites, `RemoteAccessMiddleware` isolation, IP allowlists & PII masking |
| **Target Scale** | Zero-origin serverless analytics (1 monitored service per install; bounded by 32 backend calls / execution) | Single-host laptop Docker Compose (~2–4 GiB RAM, measured at ~2,175 RPS/worker) up to multi-pod Kubernetes; 1,000,000 RPS bursts have been measured on the documented benchmark topology, while larger capacity figures remain modelled qualification goals |

## Analytics objects and processing

The following is a conceptual map, not a claim that the app has a unified
object registry or a general extension API today.

| Concept | Meaning |
|---|---|
| Source | A producer and scope of data, such as a service's request logs or RUM beacons. A storage object can contain many events. |
| Event and field | An event is an observed request, vital, error, or other record. Its fields describe it, including event time and optional attributes. A custom log field is a configured way to capture an additional value; a derived field need not be logged. |
| Dimension | An attribute used to group or filter events, such as country or status. Its normalization, missing values and cardinality affect results and cost. |
| Metric | A measurement or calculation over events, such as request count, error rate or latency percentile. It has a unit, population, aggregation and sampling semantics; it is not necessarily a stored field. |
| Widget, page and view | A widget presents a query or metric; a page composes widgets and interactions; a saved view records a selection such as filters and time range. These are not the underlying events. |
| Insight and alert | An insight evaluates a detection against data and, where applicable, a baseline; an alert evaluates a condition and can notify. Both depend on available inputs and time coverage. |
| User and policy | An administrator or analyst acts within an access scope. Policies determine which services, operations and sensitive values that person can access; a UI control alone is not an authorization boundary. |

These concepts are related but not interchangeable. An event can have many
fields; a field can support a dimension or contribute to a metric; several
metrics and dimensions can feed a widget, insight or alert. Not every field is
present in every event, and not every combination is supported by a given
query or precomputed summary.

In the current code, the [field catalog](../backend/core/catalog.py) maps
selected fields to High-Scale dimensions, while
[dashboard card definitions](../frontend/hooks/useDashboardCardDefinitions.ts)
combine catalog metadata, field settings and capability prerequisites. The
High-Scale [product roles](../backend/core/product_role.py) include admin,
analyst and masked analyst; its
[request context](../backend/core/request_context.py) enforces analyst service
access. These are separate mechanisms, not a single general-purpose object
contract.

### Ingest, compaction and rollups

**Ingestion** discovers and reads source data, parses and validates it, maps
fields to the serving representation and publishes usable records. It handles
identity, retries and invalid input; it is more than creating a file.
High-Scale workers write canonical Archive Parquet and publish verified
ClickHouse batches behind a visibility gate. Cloud workers produce Parquet
windows and summaries, with a coordinator managing the ingest plan and commit.
See the [High-Scale pipeline](#stateless-ingest-pipeline--atomic-publication-guarantees)
and [Cloud ingest worker](cloud/crons/ingest-worker.md).
In High-Scale's deferred-archive path, the
[coordinator](../backend/high_scale/ingest_controller/coordinator.py) derives
a publication identity from the service, domain, schema and transform versions,
and source keys and checksums, and checks the owner epoch before publishing.

**Compaction** reorganizes retained data into fewer or better-sized objects for
efficient storage and reads; it is not inherently an aggregation. For example,
Cloud request and RUM compaction combines eligible Parquet windows, and readers
prefer a valid compact over the windows it covers. **Rollups** instead summarize
events by chosen time buckets, dimensions and measures. They can discard
detail, cap top values or use sketches; a rollup can answer only questions its
stored shape and statistics support. Bundling summaries and compacting event
files are different operations even when both reduce object counts.

Today Cloud writes per-window summaries and folds them into larger bundles;
its browser uses summaries for supported queries and DuckDB-WASM over Parquet
for others. High-Scale serves ClickHouse facts and selected projections and
rollups. For example, its [Insights hourly rollup](runbooks/high-scale-insights-rollup.md)
supports specific count-only detections and checks coverage before using
eligible baseline hours; other portions read facts. These are examples of
edition-specific behavior, not a promise that every query has a fallback.
Cloud also tracks source-field coverage for some consumers, including filtered
dashboard queries and Insights. A missing historical marker is unknown, not
proof that a field was empty. Coverage handling is not yet universal across
pages; see the [contributor field-change guidance](../CONTRIBUTING.md#adding-log-fields-and-insights).
The Cloud [summary producer](../compute/cloud/src/ingest/summary.rs) defines
the supported summary groups and their limits;
[compaction](../compute/cloud/src/ingest/compaction.rs) handles event files
separately.

### Desired extensibility contract

This section describes a **target**, not a currently implemented plugin system,
schema or API. The goal is to make adding and changing the concepts above and
their processing actions predictable across both editions, without prescribing
a registry, plugin framework, storage engine or execution architecture.
Current extension points are partial: the
[field catalog and generated artifacts](../AGENTS.md#1-adding-a-new-log-field-default-on-or-default_off-opt-in),
dimension breakdown specifications, route catalog and insight definitions each
cover different surfaces. Adding a field or an entry to one of them does not
automatically implement all the others.

The central goal is **one authoritative definition per concept where
practical**. From it, compatible collection, schemas, aggregation recipes,
rollup planning, consumers and permissions should be derived or validated
automatically across editions, minimizing manual edits and drift. Derivation
must respect declared dependencies, supported query shapes, resource bounds
and coverage evidence. It must not infer arbitrary dimension/metric
cross-products or claim that historical values were captured.
Shared definitions or templates are distinct from per-install or per-service
settings and from runtime state and results. A service-specific custom field,
for example, needs a scoped definition and settings; its values and coverage
are runtime data, not a global definition.

An extension should describe, as applicable:

- **Identity and meaning:** stable identity, owner, version, scope, type, unit,
  event time, event and metric grain, null/invalid behavior, sensitivity and
  valid relationships or joins to other objects. Metric definitions identify
  the population, filters, aggregation, sampling weights and whether the
  result is exact or approximate. Version semantic changes so retained history
  is not silently combined under a new meaning; declare compatible historical
  versions or require migration,
  recomputation from available inputs, or an explicit unavailable result.
- **Inputs and outputs:** required and optional sources, events, fields,
  dimensions and capabilities; produced data or effects; ordering and
  dependencies; schema and compatibility requirements. A widget or detection
  declares what it needs rather than assuming a field exists everywhere.
- **Aggregation recipes:** declare grain, grouping dimensions, bucket
  boundaries and timezone, eligible filters and time ranges, and how partial
  buckets are handled. Store or derive mergeable state suitable for the
  measure: for example, merge a ratio's numerator and denominator rather than
  averaging ratios. A zero denominator yields an undefined result, not zero;
  expose it as null or an equivalent explicit state, distinct from missing
  coverage. Reject or explicitly reconcile joins and calculations that would
  introduce fanout or mix incompatible populations, sampling weights or
  coverage. Declare sketch algorithm, parameters, version and error or
  truncation semantics; do not merge incompatible states or represent an
  estimate as exact.
- **Processing actions:** ingest, validate, transform, enrich, compact,
  aggregate, serve, evaluate and notify are distinct actions. Each declares
  its input/output semantics, execution scope, resource and cardinality
  bounds, failure behavior, observability and permissions. Mutating actions
  need explicit authorization, safe retries or idempotency, and a defined
  publication boundary. Define source identity and visibility across retries,
  replacements and late arrivals; ensure readers do not count both originals
  and their compacted replacements or mix overlapping published generations.
  Bind each advertised input revision to the bytes read and to cached or
  derived results reused for it. A replaceable object key and size alone do
  not prove byte identity; if that binding cannot be verified, do not certify
  coverage from that input.
  Declare how late events revise or invalidate published results and caches,
  the accepted lateness or retention bounds, and how events beyond those
  bounds are reported. An estimated watermark is not proof of finality:
  label results provisional unless finality is established by a valid source
  guarantee or an explicit policy, and expose any policy-limited completeness.
- **Coverage and history:** identify the service/source, event-time interval,
  input identities and versions, field, schema, transform and metric versions,
  sampling, freshness and completeness of the available inputs and derived
  results. Preserve this provenance through processing and serving. Distinguish
  complete, partial, unavailable and unknown coverage from a valid zero.
  Preserve the distinction between captured empty values, uncaptured fields
  and unknown capture when it affects a result. An empty aggregate alone
  cannot prove capture; if the necessary evidence was lost, coverage remains
  unknown rather than becoming a valid zero. Late data, invalid records,
  retention, retries, schema changes and unfinished backfills can affect
  coverage. Surface gaps and approximation to consumers;
  use a semantically valid bounded fallback when available, otherwise report
  unsupported or unavailable rather than a misleading answer. Capture proof
  is separate from evidence that every contributor computed a supported,
  semantically compatible recipe for the declared population, including
  genuine zero contributions. Bind that evidence to recipe and contributor
  identities. Preserve or explicitly invalidate derivation
  evidence through compaction, partial/resume, publication and serving.
  Current catalog membership, coarse format versions or source markers alone
  cannot certify already-compacted legacy data; absent a tested compatibility
  proof or bounded recomputation, its derivation coverage remains unknown.
- **Lifecycle and safety:** define validation, provenance, migration,
  deprecation, retention and, where feasible, replay/backfill from retained
  inputs. Historical recovery cannot recreate values never captured or already
  expired. Derivation must not implicitly grant access: missing policy fails
  closed. Enforce service isolation, least privilege and sensitive-field
  handling at every read and action, including exports, caches and derived
  results; authorize cache hits and scope or invalidate caches when
  authorization changes. Aggregates can reveal sensitive information even
  without raw fields. Define deletion propagation and the limits of removing
  individual contributions from non-invertible aggregates, sketches, backups
  and already exported data;
  do not promise deletion where it cannot be verified. Bound work and reject
  unsafe expressions or unbounded operations; never expose credentials in
  outputs or diagnostics.
- **Both editions:** state which actions and query shapes each edition
  supports, their limits, and any differences in exactness, freshness or
  history. Equivalent supported requests should have equivalent semantics;
  unsupported combinations must be explicit, not silently approximated.
  Verify with shared fixtures that compare exact results exactly and
  approximate results against their declared error or bounds, plus
  edition-specific tests for missing fields, partial windows, sampling,
  retries, late arrivals, authorization and resource limits. Acceptance
  fixtures must exercise mixed old/new producers and compactors in both
  directions, including previously compacted inputs and partial/resume, and
  distinguish valid zero from missing or unsupported derivation evidence.

Enabling a log field makes future capture possible; it does not prove that the
producer emitted usable values, establish past coverage, or create every
possible aggregation. For example, country and status fields alone do not
make a country-by-status error-rate rollup: that query needs compatible
grouping and numerator/denominator statistics, or an available bounded scan
of suitable retained events. A top-K list, percentile or distinct-count
estimate cannot generally be reconstructed exactly from unrelated totals.
Historical results require evidence of the relevant inputs and processing
coverage for the requested interval.

For contributors, the target workflow is to define or update the concept and
its processing dependencies once, declare supported edition-specific
capabilities and bounds, then generate or validate compatible downstream
artifacts. Contract validation should catch missing or incompatible producers,
schemas, recipes, consumers and permissions, and exercise both editions,
including unavailable or partial history and bounded failure. A representative
end-to-end fixture should extend a service-specific dimension into a metric and
widget, validate collection through serving in both editions, and verify that
missing history or policy fails closed rather than returning a fabricated
result. Where automation does not exist today, implement and test the affected
paths explicitly using the
[current field and Insights workflow](../CONTRIBUTING.md#adding-log-fields-and-insights).

Further reading: [dbt metrics and grain](https://docs.getdbt.com/docs/build/metrics-overview),
[BigQuery mergeable sketches](https://docs.cloud.google.com/bigquery/docs/sketches),
[Iceberg reliable publication](https://iceberg.apache.org/docs/1.11.0/reliability/),
and [Beam event-time watermarks](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/transforms/windowing/AfterWatermark.html).
These describe other systems and inform the target; they do not imply their
implementations or guarantees are present here.

---

## 1. High-Scale edition architecture (Kubernetes / Docker)

The High-Scale edition uses a unified ClickHouse + PostgreSQL 16 + FOS Archive architecture across every container topology — from a 1-worker laptop Docker Compose setup (~2–4 GiB RAM with `HIGH_SCALE_WORKER_THREADS=1`, `HIGH_SCALE_MAX_BATCH_BYTES=6291456`, `HIGH_SCALE_MAX_BATCH_OBJECTS=10`) up to multi-node Kubernetes clusters. The documented benchmark topology absorbed measured bursts up to 1,000,000 RPS; this is not a general capacity guarantee.

| Layer | Location / Connection | Purpose |
|---|---|---|
| **Raw Logs** | `s3://{bucket}/{prefix}/raw/request/**/*.{zst,gz}` and `.../raw/rum/**/*.{zst,gz}` | Immutable zstd-compressed (and gzipped) request and RUM JSON logs streamed directly from Fastly logging endpoints. v3 services use these roots exclusively; v2 services must be torn down and reprovisioned. |
| **Canonical Archive Storage** | `s3://{bucket}/high-scale/archive/{service_id}/...` (`HIGH_SCALE_ARCHIVE_PREFIX`) | Merged, checksum-verified Parquet archive batches written by the stateless ingest worker (`python -m backend.high_scale.worker`). Serves as the durable off-box source of truth for replay and recovery. |
| **ClickHouse Analytical Store** | `CLICKHOUSE_HOST` / `PORT` / `USER` / `PASSWORD` / `DATABASE` / `SECURE` (default `clickhouse:8123` / `127.0.0.1:8123`, database `fla`) | Primary analytical serving store (`request_facts`, `rum_vitals_facts`, `rum_error_facts`, minute projections including `performance_minute_dimensions` with mergeable latency sketches, and least-privilege `fla_cv_*` SQL console views). Queries read only published (`visible`) batches. |
| **Admin State** | `s3://{bucket}/{prefix}/meta/admin_state.json` | Replicated metadata: `log_format_history`, `audit_logs`, `views`, `custom_fields` (not alerts — alerts are per-instance). Scoring matrix and history live beside it under `meta/`. |
| **Metadata & Control Plane** | PostgreSQL 16 (`METADATA_DSN`, mandatory — see [ADR-22](adr/22-postgres-only-metadata.md)) | Stores operational state (`service_configs`, `alerts`, `views`, `audit_logs`, `cron_runs`, `sources`, `ingested_files`, `asn_names`, `slow_queries`, `usage_log`, `usage_log_hourly_summary`, `remote_invites`, `remote_sessions`, `remote_share_audit_logs`, `share_settings`, `share_tos_versions`, `ngwaf_bots`, `rdns`, `quarantine_evidence`) and ingest control-plane tables (`high_scale_source_objects`, `high_scale_source_cursors`, `high_scale_partition_cursors`, `high_scale_archive_manifests`, `high_scale_batch_claims`, `high_scale_publication_manifests`, etc.). Schema lives in [`backend/core/metadata/pg_schema.py`](../backend/core/metadata/pg_schema.py) and [`backend/high_scale/postgres_control/`](../backend/high_scale/postgres_control/). |
| **Service Configs** | PostgreSQL 16 `service_configs` | Per-service credentials, settings, `log_fields`, and deployed snapshots. |

### Module layout & shared helpers

The full backend package map and cross-cutting shared helpers (`cron_run`, `draft_version`, `mutate_config` / `cid_salt`, `escape_sql_literal`, `retry_call`, `BoundedTTLCache`, `date_utils`, `make_error` / `sse_response` / `WireSafeModel`) are cataloged in [AGENTS.md](../AGENTS.md#package-map) and [AGENTS.md §Shared Helpers](../AGENTS.md#shared-helpers).

### Analytical Serving Plane & Local Storage Billing
All dashboard, domain analytics, session scoring, RUM, insights, alerts, and SQL console queries execute against ClickHouse via [`backend/high_scale/`](../backend/high_scale/) and [`backend/core/clickhouse/`](../backend/core/clickhouse/). Pure-Python response shaping, response caching (`BoundedTTLCache`), filter normalization, bot classification, and insight definitions live in [`backend/repositories/`](../backend/repositories/). Analysts using the SQL Console (`/query`) execute read-only ClickHouse queries strictly scoped to least-privilege `fla_cv_*` views (plus `slo_burn_5m`/`slo_burn_hourly`, and server-scoped `archive_logs` for unmasked sessions; see [docs/runbooks/high-scale-analyst-console.md](runbooks/high-scale-analyst-console.md)).

- **Mergeable latency sketches (`performance_minute_dimensions`):** Unfiltered `/performance` URL and ASN percentile rankings read `performance_minute_dimensions`, which stores compact mergeable weighted latency sketches (`latency_sk_v Array(Float64)`, `latency_sk_w Array(UInt32)` in [`backend/high_scale/sql/performance_schema.sql`](../backend/high_scale/sql/performance_schema.sql)) evaluated with `quantilesExactWeightedArray(0.5, 0.95, 0.99)` (falling back to legacy request-weighted averages only when sketch arrays are empty).
- **Authoritative service-local storage billing:** `/api/usage/current-storage` integrates `StorageBillingInterval` records over the selected `[start, end)` range from PostgreSQL (`high_scale_source_objects`, `high_scale_archive_manifests`, and local cloud-copy deletion records) — covering live owned objects plus deleted objects still inside Fastly Object Storage's 30-day minimum billing window — producing `total_billed_gb_hours` independently of account-wide Fastly Platform metrics (see [docs/pages/usage-and-cost.md](pages/usage-and-cost.md)).

### Health probe
`GET /api/health` is cheap liveness. `GET /api/health?deep=1` checks ClickHouse (`ch_client.health()`) and per-service ingest freshness (`ingested_files` and `cron_runs` for `log_discovery` / `ledger_sweep`, without calling FOS). It returns `503` when ClickHouse is unreachable or a service is in an error/non-ok state; services whose last ingest exceeds `stale_minutes` (adaptively widened from the service's own history) are reported as `status='stale'` without failing `503`. Deep health requires authentication when `ADMIN_GATEWAY_REQUIRED=1`.

### Stateless Ingest Pipeline & Atomic Publication Guarantees

Ingestion across all High-Scale environments is driven by the stateless worker (`python -m backend.high_scale.worker`) coordinated by PostgreSQL 16 and serving through ClickHouse (see [ADR-16](adr/16-ingest-ledger.md), [ADR-21](adr/21-high-scale-serving-architecture.md), and the [capacity & recovery runbook](runbooks/high-scale-capacity-and-recovery.md)):

```mermaid
graph TD
    A[Fastly Object Storage] -->|Compressed Raw Logs| W[Stateless Ingest Worker]
    W -->|Concurrent Arrow Decode| M[In-Memory Record Batches]
    M -->|1. Write & Verify Parquet Artifact| FOS["FOS Archive Storage (Authority)"]
    M -->|2. Register batch manifest| PG[(PostgreSQL Control Plane)]
    M -->|3. Bulk INSERT pending rows| CH[(ClickHouse Cluster)]
    M -->|4. Publish gate: pending -> visible| CH
    W -->|5. Acknowledge batch sources| PG
    CH -->|Low-Latency Analytics| S[FastAPI Serving Tier]
```

1. **FOS Archive as Canonical Authority:** FOS archive Parquet (`s3://{bucket}/high-scale/archive/`, configurable via `HIGH_SCALE_ARCHIVE_PREFIX`) is the durable source of truth. All ClickHouse tables and projections can be reconstructed 100% from the archive manifests without retaining or re-fetching raw `.gz` / `.zst` logs.
2. **Batched Page Pipeline:** Ingestion processes bounded batches of objects (`HIGH_SCALE_MAX_BATCH_OBJECTS`, default 10 on lightweight workers, configurable up to 50–100; bounded by `HIGH_SCALE_MAX_BATCH_BYTES`, default 6 MiB) concurrently in Arrow memory, writing a single merged Parquet archive to FOS per batch. This amortizes the per-object PUT and checksum-verification overhead across the entire batch while keeping worker RSS under 2 GiB.
3. **Fenced Cursors:** Per-service, per-domain discovery cursors live in PostgreSQL (`high_scale_source_cursors`, `high_scale_partition_cursors`) under an owner epoch, so worker replicas cannot advance a cursor they no longer own.
4. **Order of Operations & Publication Gate:** Execution strictly enforces: Archive Write → Checksum Verify → Manifest Commit → Bulk ClickHouse INSERT (`pending`) → Count Check & Visibility Gate (`visible`) → PostgreSQL Batch Acknowledge. Readers query only `visible` rows; row-count mismatches or uncommitted writes are never exposed.
5. **Decoupled Batch Deletion & Discovery Throttling:** Source deletions are queued and processed asynchronously using a verified manifest cache (`batch_{manifest_id}`), guaranteeing retention cleanup without stalling the ingest tick. Worker replicas coordinate shared FOS `ListObjectsV2` polling via PostgreSQL `try_acquire_discovery_slot` (`HIGH_SCALE_DISCOVERY_INTERVAL_SECONDS`, default `2.0 s`, bypassed when a pagination continuation token is active), wrap ingest/flush/cleanup phases in explicit `process_context_scope` tags (`worker:ingest:<domain>`, `worker:archive_flush:<domain>`, `worker:publication_retry`, `worker:deletion_sweep`, `worker:publication_reaper`, `worker:system_cleanup`), and rely on insert-driven PostgreSQL autovacuum on `usage_log` (`autovacuum_vacuum_insert_threshold = 5000`, `autovacuum_vacuum_insert_scale_factor = 0.0`).
6. **RUM Dual-Domain Shared Object Handling:** Because `raw/rum/` objects can contain both Web Vitals (`rum_vitals`) and JS Errors (`rum_errors`), the claiming worker decodes both domains from the payload, publishes any sibling-domain rows under `build_batch_id_from_manifest_id(f"{manifest_id}:{sibling}")`, and verifies both before acknowledging the source ([AGENTS.md Trap #48](../AGENTS.md#48-a-shared-rawrum-object-belongs-to-one-domain-but-carries-both)).

RUM receipt identity is preserved as the string `req_id` in normalized events, canonical archives, and both `rum_vitals_facts` and `rum_error_facts`. It retains an explicit `req_id`, otherwise the logged `fastly_req_id` (already extracted from beacon query `req`), with query `req` as a fallback. One beacon can expand into several child rows with the same receipt identity; `req_id` is not a unique row key and does not replace `client_id` or the nullable UUID `request_event_id`. Legacy rows without it remain empty, including archive replay. The existing ClickHouse schema installer adds the column idempotently to both fact tables without backfilling identity; run schema installation before deploying the updated writer.

---

## 2. Cloud edition architecture (`compute/cloud/`)

The Cloud edition runs 100% on Fastly infrastructure with zero origin servers, no ClickHouse, and no PostgreSQL. A Fastly VCL front service terminates HTTPS and caches static assets and Parquet objects, two stateless Rust/Wasm Fastly Compute services (`flp` shell + `flp-worker`) handle control-plane APIs and background ingestion, Fastly Object Storage + Fastly Stores hold all data and state, and the user's browser executes analytics via a JS rollup engine and **DuckDB-WASM**.

```mermaid
graph TB
    Browser["Browser (Next.js Static Export + JS Rollup Engine + DuckDB-WASM)"]
    Front["Fastly VCL Front (flp-front)<br/>HTTPS · Edge Cache · HMAC /fos/ Proxy · Header Stripping"]
    HC["VCL Health Checks (every 30 s / POP)<br/>flp_clock -> /_tick · flp_flush -> /_flush<br/>Shielded at IAD · Sleep TTL up to 60 s"]
    Shell["Fastly Compute Shell (flp)<br/>UI / API / Admin / Auth / Sharing / Coordinator"]
    Worker["Fastly Compute Worker (flp-worker)<br/>/_internal/ingest · /_internal/stage"]
    Stores["Fastly Stores<br/>KV · Config · Secret · Core Cache"]
    FOS["Fastly Object Storage (FOS)<br/>raw/ -> processed/{request,rum,ops}/*.parquet<br/>processed/summary/ & summary_bundle/ (v3)"]

    Browser -->|HTTPS| Front
    Front -->|Static Assets & Signed Parquet Cache Hit| Browser
    Front -->|API / Auth / Uncached HTML| Shell
    Front -->|AWS4-Signed Parquet Fetch| FOS
    HC -->|GET /_tick & /_flush| Front
    Front -->|Shielded Clock Wake| Shell
    Shell -->|Peer-Key Fan-Out & Maintenance| Worker
    Shell <-->|State / Secrets / Schedule Lock| Stores
    Worker <-->|Watermarks / Inventory / Outbox| Stores
    Worker -->|Read Raw Logs · Write Parquet & v3 Summaries| FOS
```

### Fastly VCL Front (`compute/cloud/vcl/front/main.vcl`)
The front VCL delivery service is the sole public HTTPS entrypoint:
- **TLS, HTTP/3 & Rate Limiting:** Enforces HTTPS on all public paths, advertises HTTP/3 (`h3.alt_svc()`), emits `103 Early Hints` on top-level document navigations, and enforces edge rate limits (`auth_fail_rc`/`auth_fail_pb` penalty box and `auth_challenge_rc`) on auth, API, and Parquet paths.
- **Edge Caching:**
  - Immutable frontend bundles (`/_next/static/*`, versioned `/duckdb/<ver>/duckdb-*`): cached 1 year (`immutable`, `Surrogate-Key: flp-static`).
  - Geo & map assets (`/geo/asn-names.tsv`, `/geo/*`, `/duckdb/*`, `/maplibre-gl-*`): cached 24 h (`86400s`, `must-revalidate`, `Surrogate-Key: flp-static`).
  - Public HTML/RSC route shells: cached 60 s (`flp-html`), keyed by build SHA (`flp_build_hash`). Admin shells (`/admin`, `/logs`, `/provision`, `/log-fields`, `/services`) are cached 60 s only when an edge-verified admin HMAC cookie (`__Host-flp_cdn` / `flp_cdn`) validates (`x-flp-shell: admin`, `Vary: Cookie`).
  - **Signed Parquet delivery (`/api/file`, `/fos/...`):** Browser requests carrying a valid HMAC CDN cookie are authorized at the edge, rewritten to `/fos/{sid}/{key}`, AWS4-signed in `vcl_miss`/`vcl_pass` (`flp_fos_sign`), and cached for 24 h with 20 MiB segmented caching so repeat browser reads incur zero FOS Class B operations.
- **Inbound & Outbound Security Header Stripping:** At the true edge (`fastly.ff.visits_this_service == 0`), `vcl_recv` strips client-forged internal headers (`x-flp-front-key`, `x-flp-front-rl`, `x-flp-clock-secret`, `x-flp-worker-key`, `x-flp-tick`, `x-flp-tick-pass`, `x-flp-auth-fail`, `x-flp-api-file`, `x-flp-fos-service`, `x-flp-fos-bucket`, `x-flp-fos-region`, `x-flp-shell`, and non-clock `x-flp-continue`). `vcl_deliver` strips `Surrogate-Key`, all `x-flp-*` internal response headers (`x-flp-fos-bucket`, `x-flp-fos-region`, `x-flp-fos-service`, `x-flp-tick-ttl`, `x-flp-auth-fail`, `x-flp-worker-key`, `x-flp-clock-secret`, `x-flp-shell`, `x-flp-front-key`, `x-flp-front-rl`), `x-compress-hint`, and upstream S3 headers (`x-amz-id-2`, `x-amz-request-id`, `server`).

### Rust Fastly Compute Shell (`flp`) & Worker (`flp-worker`)
Cloud splits request serving and heavy background execution across two Rust/Wasm Compute services under [`compute/cloud/`](../compute/cloud/):
- **Shell (`flp`):** Stateless request router serving the frozen Next.js static export, `/api/*` control-plane/admin/usage/provisioning routes, WebAuthn passkey & analyst invite/OIDC authentication, signed CDN cookies, and the `/_tick` + `/_flush` coordinator. Each execution operates within Fastly's 32-backend-call budget, 64 Core Cache operation budget (`CACHE_OP_BUDGET`), and 40 s wall-time guard (under a 55 s Core Cache lease).
- **Worker (`flp-worker`):** Internal-only Compute service authenticated via mutual peer key (`x-flp-worker-key`; rejects `/_tick` with 403):
  - `/_internal/ingest`: Shard-parallel raw `.zst`/`.gz` download, JSON-to-Arrow/Parquet window conversion, and v3 rollup summary emission (with peer relay fan-out for high shard counts).
  - `/_internal/stage`: Round-robin maintenance stages (`retention_sweep`, `log_compact`, `delete_history`, `storage_reconcile` writing `ops:storage_inventory` snapshots, `summary_bundle` folding closed hours/days and rolling open-hour snapshots, `delete_data`) plus standalone `request_compact` / `rum_compact` passes.

### Health-Check Heartbeat & Clock Cadence
Compute only runs when a request arrives, so the front VCL service supplies its own heartbeat via two health checks attached to dummy backends (`flp_clock` → `GET /_tick` and `flp_flush` → `GET /_flush`; see [docs/cloud/crons/clock.md](cloud/crons/clock.md) and [docs/cloud/crons/README.md](cloud/crons/README.md)):
- **30 s per-POP heartbeat on Cloud:** Initial bootstrap (`compute/cloud/infra/provision.py`) creates both health checks at 1,000 ms, and the first reconcile (and every reconcile or log-settings save thereafter) sets `check_interval` on both checks to `clock_interval_ms` (`compute/cloud/src/admin/reconcile.rs`): half the shortest configured request/RUM log period, clamped to `1–30 s`. Because Cloud enforces a minimum `log_period` of 60 s, **every saved Cloud install probes every 30 s per POP** (~305K front requests/day across ~53 POPs, rather than ~9.1M/day at 1 s).
- **IAD Shield Caching & Sleep TTL:** Both clock routes shield at `iad-va-us`. Compute responds `200` immediately before running work (`Shell::clock_ack`) and sets `x-flp-tick-ttl` via `schedule::next_ttl_s`:
  - While idle with nothing due, Compute returns a **sleep TTL up to 60 s** (`REFRESH_S`), so the shield absorbs probes without invoking Compute every second.
  - While a lease is held or work is due, Compute returns the `1 s` minimum TTL floor.
- **Ingest Cadence Follows `log_period`:** Ingest does **not** run every second. The Core Cache dispatcher (`flp-sched-v1`) triggers both request ingest (`INGEST_GRACE_S = 12` s) and RUM ingest (`rum_grace_s = 12` s, zero 120 s holdback) once per configured `log_period` (`MIN_PERIOD_S = 5` s internal floor; UI/wizard `>= 60` s) as soon as a window settles. Maintenance runs every 120 s (`MAINT_CATCHUP_S = 2` s while `summary_bundle` is catching up), and compaction runs every 30 s (`COMPACT_CATCHUP_S = 2` s while behind).
- **Immediate Continuation on Backlog:** If a turn hits its call/wall budget with work remaining (`more_pending`), `Shell::continue_clock` calls `/_tick` (or `/_flush`) directly through the front with `x-flp-continue` and the CDN key (bypassing the shield cache, up to `MAX_CLOCK_CONTINUATIONS = 20`) so backlogs drain continuously without waiting for the next health-check probe.

### FOS Storage, Fastly Stores & Browser Query Engine
- **Fastly Object Storage (FOS):**
  - Raw logs (`raw/request/`, `raw/rum/`) are converted into immutable Parquet windows under `processed/{request,rum,ops}/`.
  - Alongside each request window, the worker writes a **v3 rollup summary** (`processed/summary/`), which `summary_bundle` folds into hour bundles (`hour_bundle=`), day bundles (`day_bundle=`), and rolling open-hour snapshots (`open_bundle=`) under `processed/summary_bundle/` ([`compute/cloud/src/ingest/summary.rs`](../compute/cloud/src/ingest/summary.rs), [`bundle.rs`](../compute/cloud/src/ingest/bundle.rs)).
  - v3 summaries carry additive, mergeable groups: `time_series`, `overview`, `all_fields` (+ `field_totals` and `all_fields_ip` HLL sketches), `sessions`, `dims`, `series5`, `series1`, `bins`, `assets`, `transport`, `origin`, `urls` (per-URL/ASN elapsed histograms + exact `urls/ttl_bucket` counts), `quality`, `filtered_rollups`, `sample` (uniform 300-row scatter sample), `header_ip`, `bot_ua`, `tls_fp`, `value`, and `proxy`.
- **Fastly Stores:**
  - **KV Store:** Durable control plane (`cron:state`, service configs, `ingest:watermark`, `ingest:compact_state`, `ops:storage_inventory` snapshots for service-local `StorageBillingInterval` cost accounting, `ops:ingest_files`, `logq_*` telemetry outbox, auth/share sessions & invites).
  - **Config Store:** Non-secret install wiring (`front_service_id`, store IDs, internal Compute/Worker hostnames).
  - **Secret Store:** Fastly API tokens, FOS access/secret keys, CDN/front/worker peer keys, and session signing secrets.
  - **Core Cache:** Ephemeral shield-local schedule lock (`flp-sched-v1`, `flp-flush-sched-v1`) and short-lived status caches.
- **Browser Engine (`frontend/lib/cloud-engine/`):**
  - Unfiltered analytics pages merge compact v3 rollup summaries and hour/day bundles in JavaScript (`performance-rollup.ts`, etc.) with zero raw Parquet reads.
  - Filtered queries, drill-downs, and the `/query` SQL console execute in-browser **DuckDB-WASM** directly against edge-cached Parquet windows (256-file / 64 MiB compressed scan limit; 256 MB DuckDB query memory budget; half-open `[start, end)` time windows).

---

## 3. Security & Opaque Resource Naming

To prevent external enumeration or correlation of customer Fastly service IDs and install names via DNS or S3 bucket namespaces, both editions enforce **opaque resource naming** for newly provisioned system-generated resources:

- **96-bit CSPRNG Opaque Labels (`fla-<24hex>`):** Newly provisioned **FOS buckets**, **CDN proxy `.global.ssl.fastly.net` subdomain prefixes**, **session scorer `.edgecompute.app` domains**, **Terraform defaults**, and **Cloud internal Compute (`flp`) & Worker (`flp-worker`) `.edgecompute.app` domains** default to independent 96-bit CSPRNG labels (`fla-<24 lowercase hex chars>`, generated via [`backend/provision/opaque_names.py`](../backend/provision/opaque_names.py) on High-Scale and `compute/cloud/infra/provision.py` / `compute/cloud/src/admin/{fos,scoring}.rs` on Cloud).
- **Persist-Before-Create & Collision Retry:** Generated names are persisted to local config / inventory / KV *before* issuing the remote Fastly or FOS creation call, and retried up to 5 times with a fresh CSPRNG label on HTTP `409` (or S3 `BucketAlreadyExists`/`403`) collisions.
- **Terraform-Managed VCL Mode:** In both editions, selecting **"My Fastly Service is Managed by Terraform"** provisions the opaque FOS bucket, scoped keys, CDN proxy (High-Scale), and RUM assets without modifying the customer VCL service via API, exporting a `service_only` Terraform bundle (`versions.tf.json`, `logging_service.tf.json`, `log_format.vcl` / `rum_format.vcl`, `capture_snippets/*.vcl`) via **View & Export Terraform** (and `/admin` **View Terraform**).
- **Token-Only Credential Rotation & DR:** High-Scale supports Fastly API token-only FOS key rotation (`PATCH /api/services/{service_id}/credentials`) and cold-start DR (`scripts/restore_from_fos.py` / `/api/high-scale/restore-from-fos`), and Cloud supports token-only cold-start DR (`provision.py recover --mode fos` / `POST /api/admin/provision/recover`), minting fresh bucket-scoped keys without manual FOS key entry.
- **Backward Compatibility & Explicit Operator Domains:** Existing legacy installs keep their previously persisted bucket and domain names unchanged across reconciles and deploys. Explicit operator- or user-supplied public front domains and share domains are always preserved as specified.
- **Public Proxy Header Stripping:** Both the High-Scale SSR proxy (`frontend/lib/apiSsrProxy.ts`) and the Cloud VCL front (`compute/cloud/vcl/front/main.vcl`) strip internal routing, surrogate-key, and upstream storage headers before responses leave the edge.

---

## 4. VCL Log Format & Custom Fields

Generated by `generate_log_format()` in [`backend/core/vcl_generator.py`](../backend/core/vcl_generator.py) from the registry in [`backend/core/catalog.py`](../backend/core/catalog.py) (`LOG_FIELD_CATALOG`, groups; presets in `presets.py`). Output is a single-line JSON VCL string. For the full catalog of field groups (`A`–`M` plus always-on Core HTTP), see [docs/features.md](features.md#log-field-configuration). A `METRICS` pseudo-group holds chart-metric-only synthetic fields ([AGENTS.md Trap #40](../AGENTS.md#40-metrics-group-catalog-fields-have-no-real-column)).

- `format_hash` — SHA-256 of the generated format; detects drift between deployed VCL and local config.
- `FASTLY_LOG_FORMAT_SAFE_MAX` (default 12,000 chars, env-overridable; Fastly's own limit is ~16 KiB) is enforced before deployment.
- `default_off` fields (when present in the catalog) are excluded from `resolve_enabled_fields` even when their group is enabled; they need explicit per-field opt-in.
- `generate_capture_vcl()` in [`backend/provision/fastly_api.py`](../backend/provision/fastly_api.py) injects per-hook code (`recv`, `miss`, `pass`, `fetch`, `error`, `deliver`) populating log variables. The captured `ip` prefers a non-empty operator-set `req.http.Fastly-Client-IP` and falls back to `client.ip`; a priority `-100` recv snippet scrubs a client-forged `Fastly-Client-IP` at the true edge. Edge-hop detection is `fastly.ff.visits_this_service == 0`, a per-hop value a client cannot forge.
- `log_format_history` records format changes with before/after group lists, added/removed fields, and actor.
- **Custom fields:** Admins define VCL fields appended to the log format (High-Scale: PostgreSQL `service_configs.config_json` → `log_fields.custom_fields[]`; Cloud: Fastly Stores; API `/api/services/{service_id}/custom-fields` in [`backend/routers/services/custom_fields.py`](../backend/routers/services/custom_fields.py)). Each custom expression is validated using the [`falco`](https://github.com/ysugimoto/falco) VCL linter when installed, falling back to regex checks otherwise.

---

## 5. Live Dashboard Sharing Architecture

The **Share Dashboard** feature allows administrators to invite read-only analysts to collaborate on log views over an HTTPS `public_endpoint` (direct hostname or direct IP on High-Scale, or the Cloud front HTTPS domain on Cloud) without copying log files or exposing storage credentials.

For the full admin and analyst specifications, endpoints, OAuth/OIDC login flow, `RemoteAccessMiddleware` isolation, and idle-timeout activity model, see:
- [docs/pages/admin/share.md](pages/admin/share.md) — Admin sharing control plane, invite/session management, OAuth/OIDC provider configuration, and security isolation layers.
- [docs/pages/share-login.md](pages/share-login.md) — Analyst authentication, claim links, and Terms of Service flow.
- [SECURITY.md](../SECURITY.md) — Role-based access control and PII masking policies.
