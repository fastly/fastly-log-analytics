# Contributing

Contributions are welcome — bug reports, feature requests, and pull requests alike.

## Development setup

```bash
make install   # uv sync + frontend npm ci
make dev       # backend + frontend with hot reload
```

See the [README "Development" section](README.md#development) for the full command list (typecheck, lint, format, type generation) and [Manual Installation](README.md#manual-installation) for the non-Docker path.

## Running the tests

Run the full gate before opening a PR:

```bash
make ci        # lint + format + typecheck + tests + osv scan
```

…or the individual suites:

```bash
make test            # backend pytest
make test-frontend   # frontend vitest
```

For release confidence, `make fast-ci` runs the deterministic cross-stack
canonical-ingest, storage-cursor, access-revocation, and custom-field
assertions. Run the heavier `make release-confidence-offline` before a release
to exercise the existing two-day Cloud ingestion simulation. It is fully local
and checks backlog, scan lag, and representative ingest latency; it does not
deploy, open a browser, or generate live traffic.

Backend dependencies live in `.venv` via `uv.lock`, so always invoke pytest through uv — `uv run pytest` — rather than a system `pytest`, which drifts off the locked deps. The frontend suite is `cd frontend && npm test`.

## Adding log fields and Insights

Define log fields in `backend/core/catalog.py`, including their collection
expression, types, settings, and a new stable `wire_slot` for a logged field.
Never reuse or reorder an existing slot. Update `catalog_data/request_log_schema.json`
when the field needs a shared query column, and add the storage and query support
needed by each edition. Catalog flags such as `cloud_summary` describe generic
summaries; they do not implement a custom aggregate.

For a logged dashboard card supported only by Cloud, set
`cloud_card_category` and `dashboard_cloud_only=True` on the field. The
generated UI metadata registers the card for Cloud without exposing it in
High-Scale. This controls the card, not the underlying field: it does not hide
that field from the High-Scale catalog or filter picker, or implement
collection, query support or historical coverage.

Define an Insight's field requirements in `catalog_data/catalogs.json`. For a
Cloud Insight backed by specialized summary groups, declare its `cloud_rollup`
requirements alongside them: `all` and `window_all` identify required groups,
`any` identifies alternatives, and `uncut` requires an untruncated group (for
example, `region_latency`, `origin_latency_spike`, and `timeout_split` declare
`ins_lat/*` and `network_asn_health` declares `ins_asn/health`, with legacy
raw fallback in `frontend/lib/cloud-engine/insights-residual.ts`;
`crawler_disparity` remains `raw_only` / `initially_deferred` while reading
`crawler_ua/ua` byte summaries when both window and baseline carry them).
Use `extra_fields` for additional source columns the reducer needs and
`exclude_fields` only when an alternative expresses the requirement instead.
Add the detector and any specialized producer, bundle reducer, projection, and
tests explicitly; these algorithms are not inferred from field definitions.

Define declarative widget and panel prerequisites under `widgets` in
`catalog_data/catalogs.json` (`required_fields`, `required_any_fields`, and
optional `prereq_message`). `get_widget_prereqs()` in `backend/core/catalog.py`
validates them against logged catalog fields, and
`scripts/generate_catalog_artifacts.py` exports `GENERATED_WIDGET_PREREQS`,
`GENERATED_FIELD_GROUP_LABELS`, and `areCatalogRequirementsMet()` to
`frontend/lib/generated/catalogMeta.generated.ts` — use those generated
helpers instead of hardcoding group labels or field checks in TSX.

When adding or changing filterable fields, preserve the unambiguous
`FilterSpec | FilterSpec[]` (`dict[str, FilterSpec | list[FilterSpec]]`) wire
contract across frontend (`FiltersPayload`, `asFilterSpecs()`,
`buildFiltersPayload()` in `frontend/types/api.ts`), Cloud, High-Scale, URL hydration, and saved views; never
append `_<digits>` suffixes to disambiguate multiple filter modes on the same
column, so custom fields ending in `_[0-9]+` work directly.

Cloud source coverage records which fields were captured, not whether their
values were non-empty. A missing marker, including one in historical data, is
unknown rather than proof of an empty field. For capture-proof on specific
fields: High-Scale stamps `custom_fields['_fla_encoding_captured_v1'] = '1'`
when `resp_header_content_encoding` is captured (`compression_snapshot_sql`),
and Cloud CMCD summaries (`compute/cloud/src/ingest/cmcd_summary.rs`) emit
`dim_totals` (including `cmcd_sid` only when every source batch captured it)
checked by `frontend/lib/cloud-engine/cmcd-rollup.ts`. Preserve this
distinction and the window and baseline coverage checks through compaction and
queries. Test disabled, empty, mixed-version, and truncated inputs as well as
successful results. Dashboard filters and field searches check coverage
before filtering; cached results must preserve coverage or be treated as
unknown.
When an Insight can use alternative inputs, compare the same selected input
across the window and baseline and identify it in the result. Combine raw and
summary evidence only when the summary proves the same input and recipe.

High-Scale request facts can omit empty top-level fields from `custom_fields`,
and archive canonicalization can pad absent keys with null when reconciling
rows. Neither a missing map key nor an archive null proves a source field was
absent. Retained `raw_json` is usable only when the archive exists and is
replayable. Capture source evidence before normalization, and verify it through
replay, publication and mixed-version processing before using it as coverage.

For a virtual CSV card, `csv_source_field` must name a directly logged field
or a request system custom field with a Cloud string column, not another
virtual card. It also makes that field a current-settings prerequisite, not
proof of historical capture or compatibility with every consumer.

For other virtual card prerequisites, use logged catalog or request system
field IDs. Wrap an intentional service-defined custom-field name in
`_CustomFieldRef(...)` in `required_fields` or `required_any_fields`.
Generation rejects unknown unwrapped IDs and invalid custom names. These
requirements check current settings, not the meaning or historical coverage
of a custom field.

When changing a field, check its consumers as well as ingestion:

| Consumer | Dependency checks to inspect |
| --- | --- |
| Dashboard | `GENERATED_WIDGET_PREREQS` / `areCatalogRequirementsMet` and virtual-field prerequisites; Cloud filters and field searches also check historical source coverage. |
| Insights | Catalog availability and Cloud rollup requirements (`ins_lat/*`, `ins_asn/health`, `crawler_ua/ua`); the contract test checks the High-Scale detector registry against the catalog. |
| Security | Bot and Threat Intel panels use `GENERATED_WIDGET_PREREQS` / `areCatalogRequirementsMet`; the proxy classification uses current `p_type` settings. |
| Fastly Value / Image Optimizer | IO format settings distinguish an unavailable field from an enabled field with no transforms. |
| Assets & Shield, Origin, Network | Panels use `GENERATED_WIDGET_PREREQS` / `areCatalogRequirementsMet` or response availability; Network also reads Cloud's missing TCP-field metadata. |
| Alerts | The creation form checks the selected metric's required fields against current settings. |

These settings checks do not prove that a field was captured throughout a
historical window. Unfiltered cards and analytics panels do not all propagate
Cloud source-coverage metadata, and High-Scale field settings describe the
current configuration. Treat their historical completeness as unverified, not
as an empty result. Cache is browser-storage diagnostics, not a request-field
rollup. Logs shows the ingestion and schema views; Query discovers fields from
the catalog and schema and reads the selected dataset.
Performance has explicit raw columns, summary projections and reducers;
Sessions has explicit list/detail columns and uses current settings for field
flags. Streaming has its own CMCD columns and summaries. These pages still need
individual checks for field changes and historical coverage; the inventory
above is not a guarantee for every page or widget.

Run `make cloud-sync-catalog` after changing catalog metadata, then run
`uv run python scripts/generate_catalog_artifacts.py --check` and the focused
tests for each affected producer and consumer.

## Before you open a PR

- For significant changes, open an issue first to discuss the approach.
- Keep pull requests focused. One feature or fix per PR.
- Make sure the project builds and runs before submitting.

### PR checklist

A few habits the project leans on to keep complexity from accumulating.

- [ ] **Mutable operational config + drift detection in the same PR.** Anything that can drift over time (IP allowlists, public-key pins, third-party API surfaces, version locks) should ship with either a CI check or a scheduled refresh job in the same commit. Don't defer the automation — see [.github/workflows/cidr-refresh.yml](.github/workflows/cidr-refresh.yml) for the pattern.
- [ ] **Placeholder fields have a delete-by date.** If you add a field, stub, or scaffolding "for future use," leave a `# delete by <YYYY-MM-DD>` comment. Unused scaffolding gets deleted on a 7-day clock unless a real consumer lands first.
- [ ] **Compound abstractions justify themselves.** Adding a hook, context, mixin, or wrapper that bundles multiple independent concerns? Confirm every consumer actually needs every part. If any consumer reads fewer than half the properties, split it (or don't compound in the first place).
- [ ] **New endpoints state their budget.** Each new analytics/query endpoint declares its target p95 latency, storage growth, and scale boundary in its docstring or route comment. Catches debt-inducing designs at PR time instead of at incident time. Policy + format in [docs/adr/07-feature-budgets.md](docs/adr/07-feature-budgets.md).

### Secret scan findings

Run `make secret-scan` before opening a PR. Treat every Gitleaks finding as a
potential credential until it is adjudicated; rotate or remove genuine
credentials rather than suppressing them. For a confirmed fixture, prefer an
inline `#gitleaks:allow` on the exact line. Use an exact fixture path in
`.gitleaks.toml` only when repeated full-history findings make line annotations
impractical. Use `.gitleaksignore` only for an exact historical fingerprint
whose status has been reviewed. Never allowlist a directory, documentation
tree, config pattern, or filename family.

## Rust scorer prerequisites

The session scoring Fastly Compute service (`compute/scorer/`) requires:

- Rust 1.96.0 (pinned for the whole `compute/` workspace in `compute/rust-toolchain.toml`)
- `wasm32-wasip1` target: `rustup target add wasm32-wasip1`
- [viceroy](https://github.com/fastly/Viceroy) (Fastly's local Compute runtime) — optional, only needed for running the scorer locally
- Build the Wasm package with `make scorer-package` (native unit tests: `make scorer-test`). Deploy it to a service with `uv run python -m backend.provision.cli enable-scoring --service-id <ID>`; see the [session scoring runbook](docs/session_scoring_runbook.md).

## License

This project is licensed under the [Apache License 2.0](LICENSE). Contributions you submit are licensed under the Apache License 2.0, as set out in its Section 5, with no additional license or rights granted. You retain copyright over your contributions.
