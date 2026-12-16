# Moving to v3.0.0 from v2 or a 3.0.0 pre-release (tear down and reinstall)

## Overview

v3.0.0 replaces the v2 High-Scale storage and metadata stack with **ClickHouse** for analytical serving, **Fastly Object Storage (FOS) Archive Parquet** as the durable source of truth, a stateless ingest worker (`python -m backend.high_scale.worker`), and **PostgreSQL 16** (`METADATA_DSN`) for operational metadata and the ingest control plane. The separate Cloud edition uses Fastly Compute, Fastly Stores, FOS, and browser analytics. The High-Scale design is recorded in [ADR-21](adr/21-high-scale-serving-architecture.md) and [ADR-22](adr/22-postgres-only-metadata.md).

**There is no upgrade path, from v2 or from an earlier 3.0.0 pre-release (`3.0.0-beta4`, `3.0.0-rc1`).** Tear down each service on the old install, install this release fresh, and provision again. v3 doesn't read v2's Iceberg tables, local caches or per-service SQLite files, and a release doesn't migrate a pre-release's PostgreSQL or ClickHouse data. Data from the old install is discarded; logging resumes from the moment you provision.

---

## One High-Scale stack everywhere

Whether you run on a laptop, a single production Linux VM with Docker Compose, or a multi-node Kubernetes cluster via Helm, v3 runs the same stack:

| Topology | How it runs | What you do |
|---|---|---|
| **Laptop / Single-Host Docker Compose** | `docker compose up --build` (or with `-f docker-compose.prod.yml` in production) runs `postgres` (PostgreSQL 16), `clickhouse` (2–4 GiB limit), `worker` (`python -m backend.high_scale.worker`, 2 GiB limit, `HIGH_SCALE_WORKER_THREADS=1`, `HIGH_SCALE_MAX_BATCH_BYTES=6291456`, `HIGH_SCALE_MAX_BATCH_OBJECTS=10`), `backend`, `frontend`, and `caddy`. | Tear down the old install, install this release fresh, provision. |
| **Kubernetes (Helm)** | `deploy/chart/fastly-log-analytics` + ClickHouse + PostgreSQL 16 with horizontally scaled stateless `worker` pods. | Tear down the old install, deploy this release's Helm chart with `METADATA_DSN` and ClickHouse configured, provision. |

---

## Before you move

### 1. Decide whether you need the old history

A fresh install starts empty. If you need the old data, export what you need while the old install is still running (the Query page, or an extract from your own tooling). There's no import path for it.

### 2. Note your settings

Write down each service's settings (log-field choices, sampling, schedules, retention) if you want to reproduce them. On v2 that means backing up the `configs/` directory. You re-enter the settings in the Provision Wizard on the new install.

### 3. Tear down each service on the old install

Use the Teardown action in the admin UI or the CLI (`uv run python -m backend.provision.cli teardown --service-id <ID> --remove-data --yes`). Teardown removes the Fastly logging endpoint and generated VCL from your service, the analytics-owned CDN service, the FOS access keys, and the FOS bucket and its data (unless you pass `--no-remove-bucket`).

On `3.0.0-rc1`, pass `--remove-data` with `--yes` to remove local databases and caches. The metadata cleanup clears the service's deduplication cache but **does not purge PostgreSQL metadata rows**. You still need a fresh database in step 4.

### 4. Remove the old stack

v3.0.0 requires a fresh schema. Verify your backups before removing any data.

**Local Compose:** Run `docker compose down -v` to remove the containers and named volumes (`backend-data`, `postgres-data`, `clickhouse-data`).

**Production Compose:** Run `docker compose -f docker-compose.yml -f docker-compose.prod.yml down -v` to stop the stack. **`-v` leaves the host bind mounts intact.** PostgreSQL ignores a new `POSTGRES_PASSWORD` if its data directory already contains a database.

On the host, remove the old `/mnt/app-data/data`, `/mnt/app-data/postgres`, and `/mnt/app-data/clickhouse` directories. Keep a separate copy of `/mnt/app-data/configs` for reference, then start with an empty `configs` directory. Before restarting, recreate `/mnt/app-data/data` and `/mnt/app-data/configs` with owner `1000:1000`. Re-enter your settings in the Provision Wizard rather than restoring old configs.

**Helm:** Uninstall the release and delete its PersistentVolumeClaims and any external PostgreSQL database and ClickHouse tables it used.

### 5. Cloud installs from a pre-release

Run Teardown in `/admin` so the logging endpoint and VCL come off your monitored service, then deploy this release as a new Cloud install (see [`compute/cloud/README.md`](../compute/cloud/README.md)).

### 6. What doesn't carry forward from v2

- **The analyst "independent instance" (Path A) is removed in v3.** Use live shared-instance access (remote sharing) instead.
- **SQLite metadata and file-backed local engines are gone from the High-Scale edition.** High-Scale uses PostgreSQL 16 (`METADATA_DSN`) and ClickHouse (`CLICKHOUSE_HOST`/`PORT`/`DATABASE`/`USER`/`PASSWORD`/`SECURE`); the Cloud edition uses Fastly Stores, FOS, and browser analytics.

---

## Docker Compose & Manual Deployment

Start from a fresh checkout of this release's tag. Choose one setup below and check for `"status": "ok"` in the health response.

### Local Docker Compose

Run `docker compose up --build`. In another terminal, check health through Caddy:

```bash
curl -fsS 'http://localhost/api/health?deep=1'
```

### Production Docker Compose

Set `POSTGRES_PASSWORD`, `CLICKHOUSE_PASSWORD`, and `HIGH_SCALE_CURSOR_SECRET` in the host environment or `.env` (use a unique `CLICKHOUSE_PASSWORD` — with `FLA_PRODUCTION=1`, the backend refuses the local-dev default `fla_local_dev` at startup). The production overlay builds `METADATA_DSN` from `POSTGRES_PASSWORD`; setting `METADATA_DSN` alone won't work. On the VM, run:

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
curl -fsS 'http://127.0.0.1:8000/api/health?deep=1&stale_minutes=180'
```

### Manual installation

Start PostgreSQL 16 and ClickHouse and install the [backend and frontend dependencies](../README.md#manual-installation). Export the same connection settings and cursor secret in both the app and worker terminals:

```bash
export METADATA_DSN=postgresql://USER:PASS@HOST:5432/fla
export CLICKHOUSE_HOST=HOST
export CLICKHOUSE_PORT=8123
export CLICKHOUSE_USER=fla
export CLICKHOUSE_PASSWORD='<strong-clickhouse-password>'
export CLICKHOUSE_DATABASE=fla
export CLICKHOUSE_SECURE=false
export HIGH_SCALE_CURSOR_SECRET=replace-with-a-long-random-secret
```

Run `./run.sh` in one terminal and `uv run python -m backend.high_scale.worker` in the other. Check the backend directly on its default port, 8000:

```bash
curl -fsS 'http://127.0.0.1:8000/api/health?deep=1'
```

### Provision services

On startup the PostgreSQL metadata and control-plane schemas apply automatically via `pg_schema.py` and `postgres_control` upon connecting to `METADATA_DSN`, and ClickHouse tables/views bootstrap automatically. `scripts/setup_pg_schema.py` also remains available for provisioning a database ahead of a deploy.

Provision each service again from the Provision Wizard (`mode → token → service → [features → ] storage → [ngwaf → fields → ] execute`, plus **View & Export Terraform**) or `uv run python -m backend.provision.cli provision`.

---

## Sizing note

`METADATA_PG_POOL_MAX` (default 64 on the API backend, 8 on stateless workers) bounds per-process PostgreSQL connections because one connection is held per thread for that thread's lifetime. Keep total connections across backend and worker replicas below your PostgreSQL server's `max_connections`.

## Kubernetes

See [the chart README](../deploy/chart/fastly-log-analytics/README.md) for the Helm value set. The worker deployment defaults to the lightweight pod profile (`1 vCPU / 2 GiB`, `HIGH_SCALE_WORKER_THREADS=1`, `HIGH_SCALE_MAX_BATCH_BYTES=6291456`, `HIGH_SCALE_MAX_BATCH_OBJECTS=10`) and scales horizontally with replica count.

---

## Troubleshooting

**Postgres metadata queries fail with `relation "cron_runs" does not exist`.** The schema was not created. Run `scripts/setup_pg_schema.py` with `METADATA_DSN` set.

**Going back to the old version.** This release's data isn't readable by v2 or a pre-release. Tear the service down here, install the old release, and provision the service again there.

---

## What changed from v2 that you may notice

- **A cron job was renamed**: `sync_{id}` → `log_discovery_{id}`. Cron history starts empty on a fresh install.
- **Committed data lives in FOS Archive Parquet and ClickHouse.** Canonical archive batches are stored under `s3://{bucket}/high-scale/archive/` (`HIGH_SCALE_ARCHIVE_PREFIX`) with ClickHouse (`request_facts`, `rum_vitals_facts`, `rum_error_facts`) as the analytical serving store. FOS no longer holds an Iceberg table.
