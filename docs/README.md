# Documentation Index

Reference documentation for **Fastly Log Analytics** (High-Scale Kubernetes/Compose and Cloud Compute editions).

## Core Architecture & Features

- [Architecture Overview](ARCHITECTURE.md) — High-Scale (ClickHouse + PostgreSQL 16 + FOS Archive) and Cloud (Fastly Compute + DuckDB-WASM) designs
- [Features Reference](features.md) — Ingestion, provisioning, log-field catalog, analytics pages, Insights, session scoring, RUM, and sharing
- [v3.0.0 Migration Guide](MIGRATION_v3.0.0_GUIDE.md) — Clean-install cutover notes and v3 breaking changes
- [Fastly API Client](fastly-api-client.md) — Centralized retry, redaction, and PSR boundaries
- [Architecture Decision Records (ADRs)](adr/README.md) — Accepted architectural decisions and v3 amendments

## Deployment & Operations

- [Deployment Guides](deploy/README.md) — AWS EC2, Azure VM, GCE, generic Linux, admin mTLS gateway, and observability stack
- [Disaster Recovery Runbook](disaster-recovery.md) — Cloud Mode A (re-link) and Mode B (FOS rebuild), plus links to High-Scale cold-start recovery
- [Session Scoring Runbook](session_scoring_runbook.md) — Edge L1/L2 enablement, key rotation, matrix rollback, and enforcement controls
- [High-Scale Runbooks](runbooks/high-scale-capacity-and-recovery.md) — [Capacity & Recovery](runbooks/high-scale-capacity-and-recovery.md), [Reader Parity & Backfill](runbooks/high-scale-reader-parity-backfill.md), [Insights Rollup](runbooks/high-scale-insights-rollup.md), and [Analyst SQL Console](runbooks/high-scale-analyst-console.md)

## Pages & Background Jobs

- [Page Specifications](pages/README.md) — UI widgets, API contracts, role boundaries, and data sources per route
- [High-Scale Cron Jobs](cron/README.md) — APScheduler jobs and stateless worker coordination
- [Cloud Compute Cron Jobs](cloud/crons/README.md) — Clock ticks, shard ingest, maintenance stages, and cost/retention internals
