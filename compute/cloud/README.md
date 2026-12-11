# Fastly Log Analytics — Cloud Edition (`compute/cloud/`)

Serverless Fastly Compute implementation of Fastly Log Analytics: two Rust/Wasm services (`flp` shell + `flp-worker` ingest/maintenance worker), a Fastly VCL front service (`vcl/front/`), and the browser-side Next.js static export + DuckDB-WASM analytical engine (`../../frontend/lib/cloud-engine/`).

## Layout

- [`src/`](src/) — Compute HTTP router (`shell.rs`), WebAuthn Passkey auth (`auth/`), admin & provision APIs (`admin/`), streaming ingest & Parquet/summary/bloom builders (`ingest/`), VCL/logging/`rum-tracker.js` generators (`logging/`), plus MCP (`mcp.rs`), realtime (`realtime.rs`), telemetry (`telemetry.rs`), saved views (`views.rs`), and catalog metadata (`catalog.rs`)
- [`vcl/`](vcl/) — Front VCL router (`vcl/front/main.vcl`, `falco` tests) and generated log-capture templates
- [`infra/`](infra/) — Customer provisioning, store setup, VCL upload, and FOS disaster-recovery CLI ([`infra/README.md`](infra/README.md))
- [`tools/`](tools/) — Frozen-source static-export release packaging and E2E build helpers
- [`tests/`](tests/) — Native Rust integration, ingest convergence, auth, and WireMock-style parity suites
- [`Makefile`](Makefile) & [`fastly.toml`](fastly.toml) — Crate build/test/lint targets and Fastly Compute manifest

## Quick Commands

Run from the repository root (see [Infrastructure & Provisioning Guide](infra/README.md) and root [`Makefile`](../../Makefile)):

```sh
make cloud-lint     # cargo fmt + clippy (including wasm32-wasip1 check)
make cloud-test     # Rust workspace + infras + browser engine tests
make cloud-build    # Frozen-source frontend export + Compute package build
make cloud-deploy   # Verify provenance, deploy Compute + front VCL, purge HTML
```

## Summary partial replay identity

Request-summary maintenance binds durable partial names to the existing request
schema identity, ordered categorical-count and IP-sketch field selections, count
and sketch limits, summary version, effective virtual CSV sources and enum
decoding maps, and capture-marker field/slot interpretations. The producer and
descriptor share the CSV and enum resolvers, including their legacy fallbacks;
presentation metadata and shadowed fallback values do not change the identity.
These inputs come from the existing producer/catalog; there is no second field
registry.
The descriptor is hashed once per process and joins the existing partial layout
and source-name fingerprint. Fixed processing changes still require a
`PARTIAL_VERSION` bump.

The maintenance consumer does not resume a partial from a different or unknown
catalog plan, including the older layout-only identity. It re-folds retained
source summaries through the existing per-execution I/O/CPU/memory bounds.
This intentionally repeats an invalidated partial's already-folded prefix once;
compatible replay retains its existing request count. Final summary rows,
metadata, keys and analytical reader behavior are unchanged.

This is a replay-safety precursor to the
[processing contract](../../docs/ARCHITECTURE.md#analytics-objects-and-processing),
not per-recipe derivation evidence. It does not certify legacy summaries,
reconstruct missing counts, bind replaced source contents beyond existing source
identities, or enable a new Insight. Persisted derivation/population certificates,
serving gates, publication-plan compatibility and safe legacy-history migration
remain separate work. High-Scale behavior is unchanged.

## Request capture markers

The `_fla_source_fields_v1` capture marker accepts at most 32 bitmap bytes
(64 hexadecimal characters) and a 3,200-character custom-field suffix. Shorter
legacy bitmaps remain valid. Oversized or malformed markers mean unknown
capture, not zero observations, in request queries and newly produced summaries.
These checks do not retroactively revalidate existing summaries or partials.
