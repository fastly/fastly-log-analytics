# Architecture Decision Records

Each ADR captures one significant design decision — the context, the choice, and its consequences. They explain *why* the system is shaped the way it is, and are the place to look before changing a load-bearing invariant.

| # | Title | Status | Topic |
|---|---|---|---|
| [ADR-02](02-request-lifecycle.md) | Request Lifecycle | Accepted | How an API request flows through RequestContext |
| [ADR-03](03-tenancy.md) | Tenancy | Accepted | Per-service isolation (config, metadata, ClickHouse partition/service_id fence) |
| [ADR-04](04-middleware-order.md) | Middleware Order | Accepted | The required ordering of FastAPI middleware asserted at boot |
| [ADR-05](05-frontend-rendering-boundary.md) | Frontend Rendering Boundary | Accepted | Server vs. client rendering split in the Next.js app |
| [ADR-07](07-feature-budgets.md) | Per-Feature Performance & Cost Budgets | Accepted | The p95 / storage / scale budget every new endpoint declares |
| [ADR-08](08-observability.md) | Observability Strategy | Accepted (storage amended by ADR-22) | Logs, metrics, and traces; structlog + OpenTelemetry + Postgres usage_log |
| [ADR-09](09-error-handling.md) | Error Handling, Retry, and Idempotency | Accepted | Failure semantics across the ingest and API paths |
| [ADR-10](10-schema-evolution.md) | Schema Evolution Contract | Accepted | How new/missing/changed log fields are absorbed without breaking Rust Scorer |
| [ADR-11](11-secret-rotation.md) | Secret Rotation Policy | Accepted | Rotating credentials and keys (FOS keys, scoring AES key, etc.) |
| [ADR-12](12-api-versioning.md) | API Versioning Doctrine | Accepted | Flat `/api/*` surface, no URL versioning, breaking change rules |
| [ADR-13](13-backup-dr.md) | Backup, Disaster Recovery, and Data Replay | Accepted | Recovering state and replaying data; FOS is source of truth |
| [ADR-21](21-high-scale-serving-architecture.md) | Unified ClickHouse Serving, Ownership, and Recovery Gate | Accepted | Unified ClickHouse serving engine + PostgreSQL 16 control plane + FOS batch archive |
| [ADR-22](22-postgres-only-metadata.md) | PostgreSQL-Only Unified Metadata Store | Accepted | Mandatory PostgreSQL 16 across all deployments; eliminates SQLite and dual-mode rewriting |
| [ADR-23](23-nextjs-ssr-hydration-and-edge-caching.md) | Next.js SSR Hydration and Edge Caching Invariants | Accepted | Per-request force-dynamic RSC prefetching, private/no-cache HTML headers, proxy.ts Caddy/CSP gate, Zustand/URL hydration ordering, and multiplexed admin SSE |
| [ADR-24](24-postgres-thread-affinity-pool-and-dialect-shim.md) | PostgreSQL Thread-Affinity Pool, Dialect Shim, and Cron Lease Acquisition | Accepted | pg_pool autocommit=True statement semantics, WeakSet/finalizer worker-thread pool return, per-call _service_id stamping, and atomic cron lease acquisition |
| [ADR-25](25-edge-session-scorer-security-invariants.md) | Edge Session Scorer Security and Latency Invariants | Accepted | VCL-to-Compute auth, explicit L2 enforcement opt-in + 3-day fade-in, AEAD-cookie prev_route trust boundary, lock-free replay ring, and URL normalization parity |
| [ADR-26](26-rum-provisioning-activation-and-drift-ordering.md) | RUM Provisioning Post-Activation Upload and Drift Fingerprint Ordering | Accepted | Uploading rum-tracker.js to FOS only after Fastly VCL activation succeeds and refreshing rum_vcl_fingerprint post-activation |
| [ADR-27](27-cloud-kv-cas-monotonic-commit-protocol.md) | Cloud KV CAS Monotonic Multi-Key Commit Protocol | Accepted | Zero-partial-write multi-key KV upsert protocol under Fastly Compute's 32-backend-request execution ceiling |
| [ADR-28](28-live-share-session-resync-and-cookie-samesite.md) | Live-Share Session Permission Re-Sync, Cookie SameSite, and Telemetry Gating | Accepted | Per-request invite permission re-sync on session validation, SameSite=Lax OAuth callback vs Strict passcode cookies, and DEBUG_RESPONSES serializer gating |

ADRs record decisions; for a map of the current tree see [ARCHITECTURE.md](../ARCHITECTURE.md).

Status values: **Accepted** decisions describe current behavior; an amendment note names the ADR that changed part of it.

For the broader system overview see [../ARCHITECTURE.md](../ARCHITECTURE.md); for implementation patterns and known traps see [../../AGENTS.md](../../AGENTS.md).
