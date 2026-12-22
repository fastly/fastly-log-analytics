# Fastly Log Analytics

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
![Version: 3.0.0-rc2](https://img.shields.io/badge/version-3.0.0--rc2-blue.svg)

A self-hosted log analytics workbench for searching, filtering, and visualizing request-level Fastly logs streamed to [Fastly Object Storage](https://www.fastly.com/documentation/guides/platform/object-storage/working-with-object-storage/) — running either **100% serverless on Fastly Compute + DuckDB-WASM** (zero origin servers) or **High-Scale on ClickHouse + PostgreSQL 16 + stateless ingest workers**.

Fastly's [historical stats](https://www.fastly.com/documentation/reference/api/metrics-stats/historical-stats/) give you aggregates. When you need to drill into individual requests — by IP, URL, status, WAF signal, or any field you log — Fastly's [real-time log streaming](https://www.fastly.com/documentation/guides/integrations/streaming-logs/about-fastlys-realtime-log-streaming-features/) makes the raw data available, but you still need somewhere to put it and something to query it with. This project fills that gap using only Fastly products (or self-hosted ClickHouse + PostgreSQL when you need high-RPS ingestion and multi-service scale), with no third-party logging vendor required.

> **Coming from v2 or an earlier 3.0.0 pre-release (`3.0.0-beta4`, `3.0.0-rc1`)?** There is no upgrade path. Tear down your services on the old install, install this release fresh, and re-provision (see [docs/MIGRATION_v3.0.0_GUIDE.md](docs/MIGRATION_v3.0.0_GUIDE.md)). This is a release candidate (`3.0.0-rc2`).

### 📺 Watch the install walkthrough

A short video walks through installation and provisioning end to end:

[![Watch the Fastly Log Analytics install walkthrough](https://img.youtube.com/vi/7-3XWzesuAY/maxresdefault.jpg)](https://youtu.be/7-3XWzesuAY)

---

## Before You Start

You'll need:

- A **Fastly account** with permission to create [services](https://www.fastly.com/documentation/guides/getting-started/services/about-services/) and Object Storage buckets, and an API token whose user is an **Engineer with all-services access, or Superuser** (Fastly requires that role to add the native Object Storage logging endpoint)
- **Object Storage enabled** on the account — it's a separately activated product, not on by default
- At least one **VCL service** to stream logs from
- **High-Scale edition runtime:** **Docker** (recommended) — or Python 3.12+, Node.js 26+, **ClickHouse**, and a **PostgreSQL 16** server for a manual install
- **Cloud edition deploy:** `uv` (`Python 3.12+`), Node.js 26+, Fastly CLI (`>= 18.0.0`, the version CI builds with), [`falco`](https://github.com/ysugimoto/falco), a C compiler (`clang` on Linux), and **Rust 1.96.0** (pinned in `compute/rust-toolchain.toml`) with `wasm32-wasip1` (`rustup target add wasm32-wasip1`)
- *Optional:* a Fastly API token with the **Billing** permission to power the [Usage & Cost page](docs/pages/usage-and-cost.md)
- *Optional (High-Scale edition):* [`falco`](https://github.com/ysugimoto/falco) to validate VCL during provisioning (High-Scale degrades gracefully without it)
- *Optional:* **Rust 1.96.0** with `wasm32-wasip1` — also used if you rebuild the [Session Scoring](docs/session_scoring_runbook.md) Compute Wasm scorer from source

---

## Server Specifications

Fastly Log Analytics ships in **two editions** — the **Cloud edition** (`compute/cloud/`, zero origin servers, running 100% on Fastly Compute, VCL, FOS, and browser DuckDB-WASM) and the **High-Scale edition** (**ClickHouse + PostgreSQL 16 + stateless ingest worker + Fastly Object Storage**), which scales from a laptop Docker Compose stack up to multi-node Kubernetes clusters. See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full dual-edition architecture reference.

For **High-Scale edition** deployments:

- **Laptop / Local Evaluation (Docker Compose):**
  - Runs comfortably in **~2–4 GiB RAM** with a single stateless worker configured with lightweight defaults (`HIGH_SCALE_WORKER_THREADS=1`, `HIGH_SCALE_MAX_BATCH_BYTES=6291456`, `HIGH_SCALE_MAX_BATCH_OBJECTS=10`, `2G` worker memory ceiling, `2G`–`4G` ClickHouse memory limit).
- **Shared Server / Production VM:**
  - **RAM:** 16 GB recommended
  - **CPU:** 4 vCPUs recommended (2 vCPUs minimum)
  - **Disk:** 40 GB minimum — the Next.js build needs ~1 GB and ClickHouse tables grow with retained log volume while durable canonical Parquet archives live in Fastly Object Storage
  - **Swap:** 4 GB minimum, 8 GB preferred
  - **Open file descriptors:** set the host (and Docker) `nofile` limit to at least 65536. The production overlay (`docker-compose.prod.yml`) sets this automatically.

---

## Architecture & Throughput Sizing

Choose between the **Cloud edition** (zero origin servers) and the **High-Scale edition** (Docker Compose or Kubernetes):

| Deployment Topology | Throughput and constraints | Analytical & Control Plane | Ingest Topology | Best For |
|---|---|---|---|---|
| **Cloud edition** | **Serverless zero-origin analytics (1 monitored service per install)** *(32 backend calls per execution; 50 ms documented Fastly vCPU allowance with per-path runtime stops of 40 ms compaction / 320–600 ms bundles / 800 ms ingest; see [measured capacity](#measured-capacity))* | Fastly Compute (`fla` + `fla-worker` Rust/Wasm) + VCL (`fla-front`) + Fastly Object Storage (FOS Parquet) + Browser DuckDB-Wasm (`frontend/lib/cloud-engine/`) — no ClickHouse or PostgreSQL 16 required | Autonomous VCL `/_tick` probe waking Fastly Compute coordinator + worker fan-out writing immutable FOS Parquet windows & rollups | Zero-infrastructure serverless analytics running 100% on Fastly Compute, FOS, and Browser DuckDB-Wasm ([architecture](docs/ARCHITECTURE.md#2-cloud-edition-architecture-computecloud) · [deployment](docs/deploy/README.md#cloud-serverless-fastly-compute--fastly-object-storage)) |
| **Single-Host Docker Compose** | Not benchmarked in the RC2 ladder | ClickHouse + PostgreSQL 16 + FOS Archive Parquet | 1 stateless worker (`HIGH_SCALE_WORKER_THREADS=1`, `HIGH_SCALE_MAX_BATCH_BYTES=6291456`, `HIGH_SCALE_MAX_BATCH_OBJECTS=10`) | Local development on laptops (~2–4 GiB RAM), single-VM production deployments, and moderate services |
| **Multi-Pod Kubernetes (Helm)** | 973 live RPS clean pass (`p=10s`); 100,000 target rows/s seeded pass (`12,000,000 / 12,000,000` rows, ~19.7k rows/s uploader-limited write rate); see [measured capacity](#measured-capacity) | ClickHouse + PostgreSQL 16 + FOS Archive Parquet | Horizontally scaled stateless workers (`python -m backend.high_scale.worker`) with fenced partition cursors | Kubernetes clusters, multi-container deployments, and high-volume enterprise services |

> [!NOTE]
> **Requests per second at your VCL service:**
> Only live RPS measures requests through VCL. Direct storage writes exercise ingestion and queries, not edge delivery. You can reduce ingest volume with Fastly VCL log conditions:
> - **Sampling:** Stream 1-in-10 (`randombool(1, 10)`) or 1-in-50 requests for statistical sampling of high-volume traffic.
> - **Conditional Logging:** Log only requests meeting specific criteria (e.g., HTTP errors `resp.status >= 400`, backend origin fetches, requests with origin latency above a threshold, or security/WAF events).
>
> As performance optimizations continue to evolve, these throughput guidelines will be updated with each release.

### Measured capacity

**Latest RC2 measurements:**

- **High-Scale (Kubernetes, 12 workers, single 8-vCPU / 16 GiB ClickHouse pod, 8 GiB / 6-thread backend):**
  - **Live:** **973 RPS** clean pass (`p=10s`, 0 missing, 0 duplicates). Earlier hybrid run passed at **245 live RPS + 9,749 synthetic rows/s**.
  - **Seeded (`p=10s`):** **100,000 target rows/s PASS** (`12,000,000 / 12,000,000` matched, 0 missing, 0 duplicates, drain `2.51s`, lag `121.2s`, `100/100` under-load pages `≤ 13.97s`, `/insights` cold run `2.16s`, `/query` cold 1h `1.98s`).
  - **Seeded (`p=60s`):** **100,000 target rows/s PASS** (`12,000,000 / 12,000,000` matched, 0 missing, 0 duplicates, `100/100` under-load pages `≤ 10.69s`).
  - During both 12M-row seeded runs, the load-generator FOS uploader sustained `~19.7k rows/s` (`~608s` write window); higher sustained rates require a cloud-side or in-cluster generator.
- **Cloud (Compute, `ingest_fanout=8`, `ingest_relay=4`, `DEFAULT_SEGMENT_BYTES=6 MiB`):**
  - **Live:** **2,500 target RPS** (`285,127 / 285,127` matched, lag `259.7s`, `summary_bundle` peak `588 ms / 72 MiB`); clean pass at **252 live RPS**; **498 live RPS** passed with warning.
  - **Seeded (`p=60s`, 6,000 target rows/s × 120s = 720,000 rows):** **5,888 rows/s sustained**, keeping pace with the uploader (`720,000 / 720,000` matched, 0 missing, 0 duplicates, lag `77.2s`; the last rows were in within `10 s` of the last file, `raw_waiting=0`, `max_vcpu 96 ms / 39 MiB`, `summary_bundle max 669 ms / 80 MiB`).

**Earlier RC2 measurements (`8b3fa623e`):** At 498 live RPS for 10 minutes, Cloud matched all 296,611 requests and 10,726 RUM beacons. Ingest lag reached 385 seconds, and the warm six-hour Insights view failed its readiness check. Don't size for continuous 500 RPS on that result. At 973 live RPS, High-Scale completed all 200 page checks, but one request never reached raw storage. The next live stage hit transport errors before reaching 2,500 RPS.

With 12 workers, High-Scale also passed a 10-minute test at **245 live RPS plus 9,749 synthetic request rows/s**. Page p95 was 5.37 seconds. At the 15,000 combined target, all request IDs matched but the browser completed only 132 of 200 checks. These are short tests, not sustained capacity ratings. See the [RC2 measurements and resource limits](docs/runbooks/high-scale-capacity-and-recovery.md#rc2-measurements).

#### Earlier synthetic benchmarks

Tested on a Kubernetes deployment running a single ClickHouse replica (6 vCPU / 8 GB RAM), PostgreSQL 16 metadata and control plane, one backend API replica, and stateless ingest workers (`python -m backend.high_scale.worker`) with all background crons enabled. Using a synthetic traffic generator and step-up harness, we stepped load from 500 RPS to 1,000,000 RPS across 34 stages without clearing data between stages, growing the live `request_facts` table to **101.1 million rows**. Every stage ingested **100% of expected rows** with zero data loss.

#### 6 worker pods (`500` → `30,000` RPS across `10 s`, `60 s`, and `300 s` periods)

The earlier six-pod test averaged about 2,175 rows/s per worker. When input exceeds the drain rate, raw objects accumulate in Fastly Object Storage and dashboard freshness falls behind.

| Log rate | `10 s` period (`lag_p50` / `lag_p95`) | `60 s` period (`lag_p50` / `lag_p95`) | `300 s` period (`lag_p50` / `lag_p95`) | Warm page load p50 (Dash / Origin / Perf / Net / Sec) | Cold 24 h page load p50 (Dash / Origin / Perf) |
|---|---|---|---|---|---|
| 500–2,000 RPS | 3.8–4.5 s / 4.9–6.4 s ✅ | 7.5–19.1 s / 18.2–20.9 s ✅ | 18.2–22.0 s / 58.9–67.0 s ✅ | 9–35 ms | 560–870 ms / 240–350 ms / 610–935 ms |
| 5,000 RPS | 5.3 s / 9.9 s ✅ | 18.2 s / 24.8 s ✅ | 23.8 s / 92.2 s ✅ | 9–29 ms | 560–675 ms / 225–265 ms / 705–720 ms |
| 10,000 RPS | 8.5 s / 20.9 s ✅ | 21.0 s / 75.7 s ✅ | 29.6 s / 186.3 s ✅ | 10–70 ms | 645–1,115 ms / 225–335 ms / 750–1,045 ms |
| 15,000 RPS | 14.7 s / 27.9 s ✅ | 27.6 s / 75.7 s ✅ | 89.9 s / 343.7 s ✅ | 10–935 ms | 1,255–1,815 ms / 330–355 ms / 850–1,455 ms |
| 20,000 RPS | 20.5 s / 46.8 s ✅ | 55.3 s / 102.4 s ✅ | 114.2 s / 402.6 s ✅ | 10–1,125 ms | 1,230–3,480 ms / 320–620 ms / 1,085–2,545 ms |
| 25,000 RPS | 29.8 s / 65.0 s (drains backlog) | 62.2 s / 125.7 s ✅ | 222.2 s / 505.6 s ✅ | 11–2,635 ms | 855–5,320 ms / 275–580 ms / 900–1,985 ms |
| 30,000 RPS | 40.8 s / 78.2 s (drains backlog) | 83.7 s / 149.1 s ✅ | 277.2 s / 615.0 s (drains backlog) | 11–1,755 ms | 1,220–6,980 ms / 355–600 ms / 1,385–2,235 ms |

#### 12 worker pods / 24 worker threads (`50,000` → `1,000,000` RPS bursts, up to `101.1M` rows)

With 12 pods (`HIGH_SCALE_WORKER_THREADS=2`, 24 concurrent worker threads), peak drain rates reached 28,249 rows/s. The target column describes burst input, not the rate at which users could query fresh data:

| Period | Target RPS | Rows Ingested | Peak Window Ingest Rate | `lag_p50` / `lag_p95` | `lag_ok` | Notes |
|---|---|---|---|---|---|---|
| `10 s` | 50,000 RPS | 1,000,000 / 1,000,000 | 9,804 rows/s | 10.3 s / 21.6 s | ✅ | 1M rows drained in 25 s |
| `10 s` | 100,000 RPS | 2,000,000 / 2,000,000 | 13,158 rows/s | 21.1 s / 38.2 s | ✅ | 2M rows drained in 50 s; full Dashboard 1.07 s, Origin 0.73 s |
| `10 s` | 250,000 RPS | 2,500,000 / 2,500,000 | 17,361 rows/s | 26.2 s / 48.3 s | ✅ | 2.5M rows drained in 50 s |
| `10 s` | 500,000 RPS | 5,000,000 / 5,000,000 | **28,249 rows/s** | 13.0 s / 20.1 s | ✅ | 5M rows drained in 65 s; cold Dashboard 1.32 s, Origin 0.27 s |
| `10 s` | **1,000,000 RPS** | **10,000,000 / 10,000,000** | 13,175 rows/s | 117.6 s / 256.4 s | Drains in ~6 m | 10M rows in 10 s; Dashboard 1.48 s warm / 3.03 s cold, Origin 0.28 s warm / 0.36 s cold |
| `60 s` | 50,000 RPS | 3,000,000 / 3,000,000 | 18,868 rows/s | 27.1 s / 62.7 s | ✅ | 3M rows drained in 60 s |
| `60 s` | 100,000 RPS | 6,000,000 / 6,000,000 | **27,523 rows/s** | 30.2 s / 138.3 s | ✅ | 6M rows drained in 85 s; full Dashboard 2.23 s, Origin 0.40 s |

#### Page load latencies at `102.5M` rows in ClickHouse

Measured against the **102,484,916-row** ClickHouse dataset on a single 6 vCPU / 8 GB ClickHouse replica:

- **Warm (30 s response cache hit):** **13–21 ms** for Dashboard (`57 ms` SSR HTML), Origin, Performance, Security (`42 ms` full waterfall), and Sessions (`62 ms`); **25 ms** (`170 ms` full 5-endpoint waterfall) for Network.
- **Cold (uncached arbitrary 24 h window across 102.5M rows):** **219–407 ms** for Origin, **261–449 ms** for Dashboard, **490–491 ms** for Performance, **882–1,052 ms** for Sessions, **1,603–1,617 ms** for Security, and **2,178–2,358 ms** for Network (all 6 full-page waterfalls complete in **under 2.4 seconds**).
- **Scaling out:** Don't extrapolate linearly from worker count. Check ClickHouse headroom, query latency and the total PostgreSQL connection budget across replicas. For example, 12 workers with `METADATA_PG_POOL_MAX=4` can use 48 connections before accounting for the backend and other clients.

### Storage sizing

ClickHouse stores compressed MergeTree parts on disk for low-latency serving while Fastly Object Storage holds the canonical Archive Parquet batches (`s3://{bucket}/high-scale/archive/`, configurable via `HIGH_SCALE_ARCHIVE_PREFIX`), and PostgreSQL 16 holds operational metadata and ingest control state. On synthetic traffic, compressed storage is roughly 40 bytes/row; **plan for 50–150 bytes/row** on real traffic (long URLs, user agents, and high IP cardinality compress less).

| Log rate (100% logged) | Rows/day | Compressed storage per day | 7 days retained |
|---|---|---|---|
| 500 RPS | 43M | 2–6 GB | 15–45 GB |
| 1,000 RPS | 86M | 4–13 GB | 30–90 GB |
| 2,000 RPS | 173M | 9–26 GB | 60–180 GB |
| 5,000 RPS | 432M | 22–65 GB | 150–450 GB |
| 10,000 RPS | 864M | 43–130 GB | 300–900 GB |

Allow ~20% headroom on the ClickHouse data volume for background MergeTree merges. Put the ClickHouse data volume on its own disk where possible so large merges cannot starve PostgreSQL or the OS.

---

## Quick Start

> 📺 Prefer to watch? See the [video walkthrough](https://youtu.be/7-3XWzesuAY).

```bash
docker compose up --build
```

> Requires Docker Compose v2 (the `docker compose` subcommand). The standalone `docker-compose` v1 binary reached end-of-life in 2023 and isn't shipped with current Docker installs.

This local stack starts PostgreSQL 16, ClickHouse, the stateless ingest worker (`python -m backend.high_scale.worker`), the FastAPI backend, the Next.js frontend, and Caddy. Production single-host deployments use `docker-compose.yml` plus the `docker-compose.prod.yml` overlay rather than a plain `docker compose up` (see [docs/deploy/](docs/deploy/README.md)); Kubernetes deployments use the Helm chart in [`deploy/chart/`](deploy/chart/).

Open **http://localhost** and follow the provisioning wizard. The wizard creates an opaque (`fla-<24hex>`) Object Storage bucket, scoped access keys, a CDN-fronting service, and the logging endpoint on the VCL service you select (or, in **"My Fastly Service is Managed by Terraform"** mode, provisions storage, keys, CDN proxy, and RUM assets without modifying your VCL service and exports the `service_only` Terraform bundle).

> The stack is fronted by Caddy on port **80** (a single ingress, mirroring production). A friendlier alias **http://fastly.localhost** works with no setup — browsers resolve `*.localhost` to `127.0.0.1`. For a custom name like **http://fastly.analytics**, add `127.0.0.1 fastly.analytics` to your hosts file.

For manual install (no Docker), see [Manual Installation](#manual-installation). The non-Docker [`run.sh`](run.sh) path serves the app directly on **http://localhost:3000**.

### Cloud edition (`compute/cloud`)

To deploy the zero-origin Fastly Compute + FOS edition instead of High-Scale:

1. Bootstrap the Compute services, stores, and front VCL service (see [`compute/cloud/infra/README.md`](compute/cloud/infra/README.md)):
   ```bash
   mkdir -p compute/cloud/pkg
   uv run compute/cloud/infra/provision.py bootstrap \
     --name <install> \
     --inventory compute/cloud/pkg/<install>-resources.local.json \
     --no-erl \
     --apply
   ```
   *(Replace `--no-erl` with `--erl-service-id <existing-vcl-service-id>` if your Fastly account has Edge Rate Limiting enabled.)*
2. Build and deploy the Compute packages and front VCL from the repository root:
   ```bash
   make cloud-build
   make cloud-deploy NAME=<install>
   ```

See [docs/deploy/README.md](docs/deploy/README.md#cloud-serverless-fastly-compute--fastly-object-storage) for Cloud architecture, cost, and cron references.

---

## How It Works

Run the provisioning wizard to set up a Fastly Object Storage bucket, deploy a CDN-fronting service for cheap log reads, and attach a structured JSON logging endpoint to a VCL service:

- **High-Scale edition (Docker Compose / Kubernetes):** Stateless Python ingest workers (`backend.high_scale.worker`) continuously discover new `.zst` log files from the bucket, publish verified batches into ClickHouse first (`HIGH_SCALE_DEFER_ARCHIVE_FLUSH=1` by default), and flush durable canonical Archive Parquet batches to FOS asynchronously before deleting raw logs (synchronous archive-first is optional via `HIGH_SCALE_DEFER_ARCHIVE_FLUSH=0`), with PostgreSQL 16 managing metadata and control state ([architecture](docs/ARCHITECTURE.md), [crons](docs/cron/README.md)).
- **Cloud edition (`compute/cloud/`):** Autonomous VCL `/_tick` and `/_flush` probes wake Fastly Compute coordinators (`fla` + `fla-worker`), converting raw logs directly into immutable Parquet windows and v3 summary bundles in FOS while your browser runs SQL queries and all 51 anomaly detectors locally in DuckDB-WASM ([architecture](docs/ARCHITECTURE.md#2-cloud-edition-architecture-computecloud), [cloud crons](docs/cloud/crons/README.md)).

![Provisioning Process](docs/assets/provisioning.png)

![Ingestion and query paths for the High-Scale and Cloud editions](docs/assets/etl.svg)

Once ingestion is active, you can collaborate with teammates by sharing the live dashboard:

![Collaboration flows for the High-Scale and Cloud editions](docs/assets/sharing.svg)

---

### Sharing & Access Control

- **High-Scale edition (Remote Live Share):** Run the app behind an HTTPS domain or IP, mint per-analyst passcode or OAuth/OIDC invites with optional IP allowlists and client-IP masking, require Terms of Service acceptance, and revoke or **Sever All Access** anytime from [`/admin/share`](docs/pages/admin/share.md).
- **Cloud edition (WebAuthn Passkeys):** Invite teammates under [`/admin/share`](docs/pages/admin/share.md) (`Users & Passkey Invitations`) using one-time registration links and `admin`, `analyst`, or `analyst_masked` passkey roles — analysts query permitted FOS Parquet locally in DuckDB-WASM without holding raw FOS credentials, and `analyst_masked` enforces client and stable-session identifier redaction ([login & passkey flow](docs/pages/share-login.md)).

---

## Features

- **Dual analytical engines** — the **High-Scale edition** pairs ClickHouse MergeTree tables & projections with FOS Archive Parquet and PostgreSQL 16; the **Cloud edition** runs on Fastly Compute (`fla` + `fla-worker`), FOS Parquet + v3 summary bundles, and browser DuckDB-WASM (zero origin servers)
- **Automated provisioning** — wizard (`mode → token → service → [features → ] storage → [ngwaf → fields → ] execute`, plus **View & Export Terraform**) creates an opaque `fla-<24hex>` FOS bucket (retrying up to 5 times on `409`/`403` collisions), scoped access keys, CDN-fronting service, and logging endpoint — or provisions storage/keys/RUM assets without mutating your VCL service when **"My Fastly Service is Managed by Terraform"** is selected
- **CDN-accelerated reads** — every FOS read goes through a Fastly service to cut egress and maximize edge caching
- **Crash-safe ingestion & maintenance** — fenced batch claims and `pending` → `visible` ClickHouse publication on High-Scale (`log_discovery`, `full_sync`, `gap_heal`, `HighScaleWorker`); sharded Compute worker fan-out, KV watermarks, and automated request/RUM compaction + `summary_bundle` on Cloud
- **Retention and storage cleanup** — configurable request, RUM, and operational retention (`HighScaleArchiveExpirer` + ClickHouse `TTL`s + [`metadata_cleanup`](docs/cron/jobs/metadata-cleanup.md) on High-Scale; [`retention_sweep`](docs/cloud/crons/retention-sweep.md) and [`log_compact`](docs/cloud/crons/log-compact.md) on Cloud)
- **Schema evolution** — new and missing JSON fields handled gracefully; corrupt lines isolated and surfaced cleanly
- **Log sampling** — optionally log a random percentage of requests to control cost on high-traffic services
- **Multi-source support** — analyze logs from multiple services in one High-Scale install (the Cloud edition scopes one monitored service per install)
- **Interactive dashboards** — traffic over time, global request map, top-N aggregations with magnifying-glass field search (enriching ASN org, Country, and PoP labels and supporting virtual security dimensions across both editions), **BubbleUp Compare** period diffs ([`/dashboard`](docs/pages/dashboard.md)), Pipe transforms and Drain-3 URL patterns in [`/query`](docs/pages/query.md), and read-only JSON-RPC MCP access (`POST /api/mcp` with redacted credentials)
- **Insights (51/51 in both editions)** — automated anomaly detection across 51 detectors in five tabs (traffic, security, network, edge, origin) with severity indicators, Tier-1 v3 rollup acceleration, and bounded window-only scan budgets on Cloud ([`/insights`](docs/pages/insights.md))
- **Usage & Cost** — live storage breakdown, FOS/Compute/KV/CDN usage, period totals, and an edition-specific interactive cost estimator ([`/usage`](docs/pages/usage-and-cost.md))
- **Browser Cache** *(Cloud edition)* — inspect and clear local OPFS and Cache Storage buckets (`fla-parquet-opfs-v1`, `fla-parquet-v1`, rollup caches) cleanly on [`/cache`](docs/pages/browser-cache.md)
- **Log field configuration** — built-in field groups (HTTP, network, geo, TLS, NGWAF) plus custom VCL expressions
- **Alerts** *(High-Scale only)* — threshold and z-score rules with Slack, PagerDuty, and webhook delivery ([`/alerts`](docs/pages/alerts.md))
- **Sharing & Passkeys** — one shared role model (`admin`, `analyst`, `analyst_masked`) with direct-mode analyst passcode / OAuth SSO invites, IP allowlisting, identifier masking, and optional Remote Frontend proxy deployment on High-Scale; WebAuthn Passkeys on Cloud ([`/admin/share`](docs/pages/admin/share.md))
- **Control room** — 1-second real-time operations console from `rt.fastly.com` across six tabs plus PoP heatmap, recent 4xx/5xx errors, and WAF signal correlation (ClickHouse SSE stream on High-Scale; DuckDB-WASM over newest ingested Parquet on Cloud refreshing on ~60s catalog commits — [`/control-room`](docs/pages/control-room.md))
- **Service summary & Assets Shield** — executive value dashboard ([`/fastly-value`](docs/pages/fastly-value.md)) plus static asset cache/compression/TTL diagnostics on both the standalone [`/assets-shield`](docs/pages/assets-shield.md) page and the Assets & Shield tab under Service Summary
- **Streaming analytics** — CMCD (Common Media Client Data v1/v2) fleet QoE ([`/streaming`](docs/pages/streaming.md)) and per-session drill-down ([`/sessions/stream`](docs/pages/sessions-stream.md)), powered by `cmcd_summary` bundles on Cloud
- **Ingest error quarantine** — corrupt or unparseable log lines/containers isolated and inspectable in the admin UI (per-item download & SHA-256 on High-Scale; container records & purge on Cloud)
- **Session scoring (Cookie v3)** — edge-computed `0`–`100` risk score combining sliding 20-entry dwell/replay L1 signals and a Laplace-smoothed L2 route-transition matrix (`FSM1`), with browser DuckDB retraining on Cloud and threshold enforcement/matrix restore in both editions ([`/admin/session-scoring`](docs/pages/admin/session-scoring.md), [runbook](docs/session_scoring_runbook.md))
- **Real User Monitoring (RUM)** — full parity across both editions: Core Web Vitals (`LCP`, `CLS`, `INP`, `FCP`, `TTFB`), JS errors, Worst Performing Pages, environments, `rum_cid` session scoring correlation, Client TTLB vs Edge `rid` matching, VCL drift detection & Re-apply, configurable RUM log period & retention, and extended filter columns (`request_ingest` + `rum_ingest` with self-hosted vendored Grafana Faro SDK `2.10.0`/`2.13.0`/`2.17.0` on Cloud; ClickHouse `rum_vitals_facts`/`rum_error_facts` with configurable npm-fetched Faro SDK versions on High-Scale — [`/rum`](docs/pages/rum.md), [`/admin/rum`](docs/pages/admin/rum.md))
- **Remote Frontend Deployment** *(High-Scale only)* — one-click public Fastly reverse proxy deployment in front of a self-hosted High-Scale VM ([`/admin/share`](docs/pages/admin/share.md))

Documentation index: [Page Specs](docs/pages/README.md) · [High-Scale Crons](docs/cron/README.md) · [Cloud Crons](docs/cloud/crons/README.md) · [Feature Reference](docs/features.md).

---

## Manual Installation

If you'd rather not use Docker:

```bash
# Recommended: install uv if you don't have it
curl -LsSf https://astral.sh/uv/install.sh | sh

# PostgreSQL 16 and ClickHouse must be running. Configure connection settings
# in your environment or .env (see .env.example):
#   export METADATA_DSN=postgresql://USER:PASS@127.0.0.1:5432/fla
#   export CLICKHOUSE_HOST=127.0.0.1 CLICKHOUSE_PORT=8123 CLICKHOUSE_DATABASE=fla CLICKHOUSE_USER=fla CLICKHOUSE_PASSWORD=fla_local_dev CLICKHOUSE_SECURE=false
#   export HIGH_SCALE_CURSOR_SECRET=replace-with-a-long-random-secret

# Backend dependencies
uv sync

# Frontend dependencies
cd frontend && npm ci && cd ..

# Start the app (production mode)
./run.sh

# ...or development mode with hot reload
./run.sh --dev

# In a separate terminal, run the stateless ingest worker. --env-file loads the
# same .env that ./run.sh sources; drop it if you exported the settings instead.
uv run --env-file .env python -m backend.high_scale.worker
```

Then open **http://localhost:3000**.

### CLI provisioning (alternative to the wizard)

If you have a [Fastly API token](https://www.fastly.com/documentation/guides/account-info/user-and-account-management/using-api-tokens/) whose user is an **Engineer with all-services access, or Superuser** (provisioning creates services, Object Storage keys and the native Object Storage logging endpoint; Fastly allows all three for those roles, and provisioning checks the token's role before it changes anything), you can provision from the command line (with `METADATA_DSN`, `CLICKHOUSE_HOST`/`CLICKHOUSE_DATABASE`/`CLICKHOUSE_USER`/`CLICKHOUSE_PASSWORD`, and `HIGH_SCALE_CURSOR_SECRET` exported in your shell, or via `docker compose exec backend`):

```bash
# Guided
uv run python -m backend.provision.cli provision

# Non-interactive (with --yes the CLI reads the token from FASTLY_API_KEY)
export FASTLY_API_KEY="<YOUR_TOKEN>"
uv run python -m backend.provision.cli provision --service-id <ID> --yes

# Teardown (also reads FASTLY_API_KEY; include --remove-data with --yes to also remove local data and metadata rows)
uv run python -m backend.provision.cli teardown --service-id <ID> --remove-data --yes
```

Common flags: `--region us-east-1`, `--sample-rate 100`, `--period "1 minute"`, `--cdn-prefix <subdomain>`, `--remove-data` (on teardown), `-y` / `--yes` (accept defaults). Provisioning auto-generates an opaque `fla-<24hex>` FOS bucket name and auto-rolls back on failure to leave your Fastly account clean.

### Opaque buckets, Terraform mode, and credential rotation

- **Provisioner-owned opaque buckets:** Both editions automatically generate independent 96-bit CSPRNG bucket names (`fla-<24hex>`, retrying up to 5 times on `409` or `403` collisions) and opaque `.global.ssl.fastly.net` / `.edgecompute.app` domains rather than accepting arbitrary existing buckets.
- **Terraform-managed VCL services:** Selecting **"My Fastly Service is Managed by Terraform"** in the wizard provisions the opaque FOS bucket, scoped access keys, CDN fronting (a per-service Fastly Delivery proxy on High-Scale; FOS backend/dictionary wiring on the shared `fla-front` VCL service on Cloud), and RUM assets without modifying your VCL service via API, and lets you preview or download the `service_only` `.tf.json` + `.vcl` bundle via **View & Export Terraform** (or **View Terraform** per service in `/admin`).
- **Token-only credential rotation & DR:** High-Scale supports one-click Fastly API token-only FOS key rotation (**Rotate Key** in `/admin`, `PATCH /api/services/{service_id}/credentials`). Cold-start disaster recovery (**Restore from FOS** / `scripts/restore_from_fos.py` on High-Scale; **Recover from FOS** / `provision.py recover --mode fos` on Cloud) likewise mints fresh bucket-scoped keys using only your Fastly API token.
- **Configuration persistence:** High-Scale stores service settings in PostgreSQL's `service_configs` table; the Cloud edition stores service configuration and state in Fastly Config Store and KV Store (with secrets in Secret Store).

---

## Configuration

All app-level configuration is via environment variables. Copy [.env.example](.env.example) to `.env` and uncomment any value you want to override. The app starts with sensible defaults if you skip this entirely.

In the High-Scale edition, per-service configuration (credentials, log field selection, custom fields, sync intervals) lives in PostgreSQL's `service_configs` table and is managed through the UI or provisioning CLI. The Cloud edition stores configuration in Fastly Stores.

The **Fields** button on each service card opens the log field configurator — pick which JSON fields to log and the app generates the matching VCL log format (and any required Edge Data Capture snippets). See [docs/features.md](docs/features.md#log-field-configuration) for the field-group reference.

### CDN fronting

Both editions front your FOS bucket with a Fastly Delivery (VCL) service handling AWS4 SigV4 origin signing, origin shielding, edge caching (zero Class B egress on repeat reads), and authenticated access:

- **High-Scale:** The provisioning wizard and CLI automatically create and configure a dedicated per-service Fastly Delivery CDN proxy service using shared-secret authentication (including when **"My Fastly Service is Managed by Terraform"** is selected; only mutations to your target VCL logging service are deferred to the exported `service_only` Terraform bundle).
- **Cloud:** The install's shared `fla-front` Fastly VCL service (`compute/cloud/vcl/front/main.vcl`) fronts both the app and the FOS bucket directly, signing S3 requests at the shield hop (`fla_fos_sign`) and gating Parquet and summary reads behind signed HMAC CDN cookies (`__Host-fla_cdn`) and front auth.

---

## Development

```bash
make install         # uv sync + frontend npm ci
make fast-ci         # smoke gate (~1-2m): linters + typechecks + focused unit/contract tests
make ci              # full gate: lint + format + typecheck + tests (back + front) + security scans
make dev             # backend + frontend with hot reload (./run.sh --dev)
make test            # backend pytest only
make test-frontend   # frontend vitest only
make typecheck       # mypy backend/
make lint-fix        # ruff check --fix
make format          # ruff format
```

Pre-commit hooks:

```bash
make install-hooks   # runs uv run pre-commit install once
```

After this, every `git commit` runs ruff (lint + format), mypy, and standard file checks.

The Next.js frontend uses typed API clients generated from the High-Scale FastAPI schema and the checked-in Cloud Compute contract. `run.sh` and production builds regenerate the High-Scale types on startup. Regenerate either surface manually when its contract changes:

```bash
cd frontend && npm run gen:types
cd frontend && npm run gen:cloud-types
```

`make openapi-drift` regenerates both clients and fails if either tracked output has changed.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the system design, and [AGENTS.md](AGENTS.md) for the deeper contributor notes: canonical patterns and the list of known traps.

---

## Troubleshooting

### Port already in use (3000 / 8000)
The frontend listens on **3000** and the backend on **8000** by default. If another process holds one, find it with `lsof -i :3000` or `lsof -i :8000`, then either stop it or run on different ports: set `FRONTEND_PORT` / `BACKEND_PORT` (and `API_PROXY_URL` to match the backend) in `.env`, or pass `--frontend-port` / `--backend-port` to `run.sh`. Note that `run.sh` rejects explicit `BACKEND_PORT=8000` or `FRONTEND_PORT=3001` overrides (reserved for SSH tunnels), so pick another port such as `BACKEND_PORT=8001` or `FRONTEND_PORT=3002`.

### Browser: `ERR_ALPN_NEGOTIATION_FAILED`
Usually a protocol mismatch from a security setting forcing HTTPS on a port that only speaks HTTP. Hit `http://localhost:3000` (not `127.0.0.1`), and make sure the frontend is going through the Next.js proxy rather than calling the backend port directly.

### Next.js startup crash on hardened macOS (`uv_interface_addresses returned Unknown system error 1`)
The `dev` script in `frontend/package.json` binds with `-H 127.0.0.1` to bypass network interface enumeration. Don't drop that flag in any custom dev setup.

### Dashboard shows "No data" but the header has a row count
- Check the time range overlaps with your log data.
- Check the browser console for failed `POST`s (often the ALPN issue above).
- A newly provisioned service can take a minute or two for the first ingestion batch to land. Check the **Data Management** (`/logs`) page (or **ClickHouse Admin** `/admin/clickhouse` on High-Scale) for ingest status.

---

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## Security

See [SECURITY.md](SECURITY.md). Vulnerability reports should go through [Fastly's security issue reporting process](https://www.fastly.com/security/report-security-issue) — please don't file public GitHub issues for security problems.

## License

[Apache License 2.0](LICENSE). Copyright 2026 Fastly, Inc.
