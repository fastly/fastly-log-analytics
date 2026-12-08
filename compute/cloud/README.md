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
