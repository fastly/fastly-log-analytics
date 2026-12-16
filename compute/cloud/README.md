# Fastly Log Analytics — Cloud Edition (`compute/cloud/`)

Serverless Fastly Compute implementation of Fastly Log Analytics: two Rust/Wasm services (`fla` shell + `fla-worker` ingest/maintenance worker), a Fastly VCL front service (`vcl/front/`), and the browser-side Next.js static export + DuckDB-WASM analytical engine (`../../frontend/lib/cloud-engine/`).

## Layout

- [`src/`](src/) — Compute HTTP router (`shell.rs`), WebAuthn Passkey auth (`auth/`), admin & provision APIs (`admin/`), streaming ingest & Parquet/summary/bloom builders (`ingest/`), VCL/logging/`rum-tracker.js` generators (`logging/`), plus MCP (`mcp.rs`), realtime (`realtime.rs`), telemetry (`telemetry/`), saved views (`views.rs`), and catalog metadata (`catalog.rs`)
- [`vcl/`](vcl/) — Front VCL router (`vcl/front/main.vcl`, `falco` tests) and generated log-capture templates
- [`infra/`](infra/) — Customer provisioning, store setup, VCL upload, and FOS disaster-recovery CLI ([`infra/README.md`](infra/README.md))
- [`tools/`](tools/) — Frozen-source static-export release packaging and E2E build helpers
- [`tests/`](tests/) — Native Rust integration, ingest convergence, auth, and WireMock-style parity suites
- [`Makefile`](Makefile) & [`fastly.toml`](fastly.toml) — Crate build/test/lint targets and Fastly Compute manifest

## Quick Commands

Run from the repository root (see [Infrastructure & Provisioning Guide](infra/README.md) and root [`Makefile`](../../Makefile)):

```sh
make cloud-lint     # cargo fmt + clippy (workspace, -D warnings) + ruff on infra/ and tools/
make cloud-test     # fla shell + compute-common crates, cloud-engine Vitest, infra/tools pytest
make cloud-build    # Frozen-source frontend export + Compute package build
make cloud-deploy   # Verify provenance, deploy Compute + front VCL, purge HTML
```

## Categorical count recipes

Cloud uses `categorical_rollup="categorical_count_v1"` in
[`backend/core/catalog.py`](../../backend/core/catalog.py) for HTTP method and
response Content-Encoding. `make cloud-sync-catalog` validates the logged
`VARCHAR` source and its capture-marker slot, then writes the recipe and its
position to `src/logging/catalog.json`. `summary::fields()` resolves recipes
and legacy fields in the original order. Empty strings count; nulls don't.
The existing top-K limits, truncation flags and output budgets still apply.

Compaction drops a declared counter and its slices if the recipe is unsupported
or any input lacks its `field_totals` row. An explicit zero counts as a total.
Capture is separate: `ins_source` still reports the intersection of capture
markers, not whether a counter ran. An older bundle can already contain partial
counts behind a total. Neither that row nor a capture marker proves compatible
derivation across the underlying population.

These declarations preserve two existing counters. Don't introduce a new
historical measure or change its meaning until producers, compactors and readers
can verify that every contributor computed the same recipe for the same
population, or recompute it within budget. This does not enable new Insights,
change High-Scale behavior or make compression detection summary-only.

## Request-window provenance and summary partial replay

Request-summary maintenance binds durable partial names to the existing request
schema identity, ordered categorical-count and IP-sketch field selections,
categorical recipe declarations, count and sketch limits, summary version,
effective virtual CSV sources and enum
decoding maps, and capture-marker field/slot interpretations. The producer and
descriptor share the CSV and enum resolvers, including their legacy fallbacks;
presentation metadata and shadowed fallback values do not change the identity.
These inputs come from the existing producer/catalog; there is no second field
registry.

New request windows record the SHA-256 of this descriptor in the Parquet footer
as `flp_request_catalog_plan`. The producer and partial replay code share one
cached hash. The marker describes the catalog, not capture, sampling, custom
transformations or source bytes. Captured and uncaptured windows can have the
same hash. Legacy windows without the marker have unknown catalog provenance.
Open, hour and day bundles omit it, even after resume or when every input
agrees. Readers don't use it to certify results.

The hash joins the existing partial layout and source-name fingerprint.
Fixed processing changes still require a `PARTIAL_VERSION` bump.

The maintenance consumer does not resume a partial from a different or unknown
catalog plan, including the pre-recipe and older layout-only identities. It
re-folds retained source summaries within the existing I/O, CPU and memory bounds.
This intentionally repeats an invalidated partial's already-folded prefix once;
compatible replay retains its existing request count. See the
[processing contract](../../docs/ARCHITECTURE.md#analytics-objects-and-processing)
for the distinction between replay identity and derivation evidence.

## Request capture markers

The `_fla_source_fields_v1` capture marker accepts at most 32 bitmap bytes
(64 hexadecimal characters) and a 3,200-character custom-field suffix. Shorter
legacy bitmaps remain valid. Oversized or malformed markers mean unknown
capture, not zero observations, in request queries and newly produced summaries.
These checks do not retroactively revalidate existing summaries or partials.
