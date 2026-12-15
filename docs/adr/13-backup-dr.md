# ADR-13 — Backup, Disaster Recovery, and Data Replay

**Status:** Accepted
**Decided by:** Engineering retrospective; restated for v3.0.0 ([ADR-21](21-high-scale-serving-architecture.md), [ADR-22](22-postgres-only-metadata.md))

## 1. Context

Every v3 install keeps its state in a few places with very different durability:

| Edition | State | Where | Durability |
|---|---|---|---|
| High-Scale | Raw logs and the verified Parquet batch archive (`high-scale/archive/`) | Fastly Object Storage (FOS) | Durable (object storage) |
| High-Scale | Non-secret control-plane snapshot (`meta/dr_state.json`) | FOS, written by the `dr_state_sync_{id}` job | Durable, refreshed every few minutes |
| High-Scale | Service configs, views, alerts, scoring labels, audit logs, usage log, cron history, ingest control plane | PostgreSQL 16 (`METADATA_DSN`) | As durable as your Postgres backups |
| High-Scale | Serving tables (`request_facts`, `rum_*_facts`, `cmcd_projection_facts`, minute projections) | ClickHouse | Rebuildable from the FOS archive |
| Cloud | Processed Parquet (`processed/*`) and `meta/cloud_dr_state.json` | FOS | Durable |
| Cloud | Users, passkeys, service config, views, watermarks | Fastly KV, Secret and Config Stores | Fastly-managed |

The question this ADR answers isn't "how do we back up everything?" but "what is the source of truth, and which recovery steps are written down?"

## 2. Decision

### 2.1 FOS is the source of truth

The FOS bucket holds the data that can't be regenerated. Everything else is either a serving copy rebuilt from FOS, or operational state you back up with your normal database tooling.

- **ClickHouse isn't backed up.** Its serving tables are rebuilt from the committed FOS archive.
- **PostgreSQL is backed up by the operator** (`pg_dump`, or your managed database's snapshots). The parts needed to bring a service back (service config, views, alerts, scoring labels and the most recent 1,000 audit log entries) are also mirrored to FOS in `meta/dr_state.json`, with every secret-bearing field removed.
- **Secrets never go to FOS.** Recovery mints a fresh bucket-scoped FOS key from a Fastly API key instead of restoring the old one.
- **The FOS bucket has no second copy.** We rely on the object storage SLA. A cross-region copy would be a separate decision with its own cost.

### 2.2 Recovery paths

The procedures live in [docs/disaster-recovery.md](../disaster-recovery.md). In short:

- **High-Scale cold start:** stand up a fresh install with empty Postgres and ClickHouse, then run `scripts/restore_from_fos.py` (or **Restore from FOS** in `/admin`, or `POST /api/high-scale/restore-from-fos`). It mints a fresh FOS key, restores the service config and metadata from `meta/dr_state.json`, registers the committed archive manifests so normal ingest doesn't ingest those objects twice, and rebuilds the ClickHouse serving tables from the archive.
- **Cloud:** `provision.py recover --mode relink` when the stores survived, or a fresh install plus `provision.py recover --mode fos` when only the FOS bucket did.

### 2.3 What a cold start loses

Restoring from FOS alone (no Postgres backup) brings back the service, its views, alerts, scoring labels, recent audit logs and all archived log data. The usage log and cron history start fresh. Restore Postgres from your own backup if you need them.

## 3. Out of scope

- **Multi-region failover.**
- **Encryption at rest and in transit.** See [SECURITY.md](../../SECURITY.md).
- **Schema evolution.** See [ADR-10](10-schema-evolution.md).
- **Secret rotation.** See [ADR-11](11-secret-rotation.md).

## 4. Verification

This ADR holds as long as an operator can recover a lost install by following [docs/disaster-recovery.md](../disaster-recovery.md) without reading code. A new failure mode that needs an improvised recovery gets a procedure in that runbook.
