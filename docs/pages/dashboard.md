# Dashboard (`/dashboard`)

Landing analytics page: a traffic time series, a country map and a grid of Top-N cards over one service, one time window and one global filter set. Clicking any value adds a filter that re-queries every panel.

Source: [`frontend/app/dashboard/`](../../frontend/app/dashboard/) (`page.tsx`, `_sections/DashboardPageClient.tsx`, `_sections/DashboardCore.tsx`, `_sections/DashboardWidgets.tsx`, `_sections/DashboardHelp.tsx`, `loading.tsx`). The page is a client component built inside `ReportLayout` ([`frontend/components/ReportLayout.tsx`](../../frontend/components/ReportLayout.tsx)); it is not SSR-seeded.

## URL parameters

| Parameter | Meaning |
|---|---|
| `service` | Active service (logging service ID). |
| `range` | Relative preset label (`1h`, `3h`, `6h`, `12h`, `24h`, `3d`, `7d`, `30d`). |
| `start_time`, `end_time` | Absolute window (ISO). |
| `filters` | JSON filter object keyed by column with `{mode, values}`; legacy `filter_<column>=value` is also read. |
| `metric` | Chart metric (see below). Synced directly via `useQueryState('metric', ...)` in `DashboardCore.tsx` (and `useViewMetricUrlSync` on view switch). |
| `view` | Saved-view ID to apply, then stripped. |

`range`, `start_time`, `end_time` and `filters` are read once on load by `hydrateFilterStoreFromUrl` ([`frontend/lib/urlFilter.ts`](../../frontend/lib/urlFilter.ts)) and removed from the address bar. The default window is the last 24 hours; a service with less history uses its full extent (`isAutoRange`, see `useReportRangeAnchor`).

## Panels

- **Traffic over Time**: metric buttons come from the log-field catalog's `METRICS` group (`requests`, `5xx`, `4xx`, `hit_rate`, `throughput`, `req_size`, `ttfb`) plus a Latency menu (`p50_latency`, `p95_latency`, `p99_latency`). Interval buttons `1s / 1m / 1h / 1d`, trend-overlay buttons, a clickable series legend for stacked bars, and drag-to-zoom on the chart (sets a custom range). Series transforms run in a Web Worker above 2,000 points.
- **Map**: country choropleth (`map_data`); clicking a country adds a `country` filter.
- **Card grid**: Top-N cards in collapsible categories Request, Cache, Geography, Network & Connection, Edge Infrastructure, Security, Origin, QUIC / HTTP3, Image Optimization, plus Custom for user-defined fields (definitions in [`useDashboardCardDefinitions.ts`](../../frontend/hooks/useDashboardCardDefinitions.ts)). Each card's magnifying-glass icon opens `FieldSearchDialog` ([`TopTenTable.tsx`](../../frontend/components/Dashboard/TopTenTable.tsx)) to search that dimension (`limit: 100`), pin active include/exclude filters for the field at the top so multiple filters can be cleared without closing the dialog, display enriched human-readable labels for **ASN** (`Comcast Cable Communications, LLC, US (7922)`), **Country** (`United States`), and **Edge PoP** (`DEN (Denver, CO - USA)`), and match typed queries against both raw codes/AS numbers and human-readable names across physical and virtual cards (`_bot_name`, `_ngwaf_bot_name`, `waf_sig_ind`, `edge_score_reason_ind`). Cards for fields absent from the active log format (`bootstrap.active_log_field_ids`: the resolved log field groups and overrides plus enabled custom fields) are off by default and show an `EyeOff` marker in the Cards popover; virtual fields such as Score Reasons are never in that list. Cloud gets the list from the Compute `/api/services` record's `active_log_field_ids`; an older Compute without it treats every card as logged. NGWAF cards (`_ngwaf_bot_name`, `waf_sig_ind`) are hidden unless `bootstrap.ngwaf_configured` is true, and Fastly Bots (`_bot_name`) is hidden when `bootstrap.fastly_bots_available` is false. Both installs send true; the flag stays so an install without a known-bot classifier can switch the card off.
- **Cards popover** (header): per-card checkboxes, Show all, Reset. Visibility is stored in `localStorage` key `dashboard_cards`; collapsed categories in `dashboard_collapsed_sections`. Both are per browser, so an analyst's layout is independent of the admin's.
- **Raw Request Log Inspector**: "See Raw Logs" navigates to `/query` with `service`, `start_time`, `end_time` and `filters`.

Filter bar (shared, from `ReportLayout`): time presets and custom range, filter pills with include/exclude, an "Edge only" switch, a Compare toggle with offset presets (`1w`, `4w`, `1y`; the default compare window is the preceding window of equal length) that also unlocks **BubbleUp Compare** ([`BubbleUpPanel.tsx`](../../frontend/components/BubbleUpPanel.tsx)) to rank dimension shifts between the selected and comparison windows, and saved views (select and save). A row click adds an include filter; a pill can be negated.

States: skeletons reserve fixed 300px boxes ("Crunching logs...", "Loading map…", "Loading..."); while refetching, panels dim (`opacity-40`) and an "Updating" badge appears. Query errors show a Retry banner.

## Roles

| Capability | Admin | Analyst (remote share) |
|---|---|---|
| Analytics, filters, drill-down | yes | yes, within the invite's services and time ceiling (`RequestContext.clamp`) |
| Client IP / `cookie_session` | raw | Both editions assign the `analyst_masked` role when client and stable-session identifiers must be redacted |
| Save / delete views | yes | no (`POST`/`DELETE` on `/api/views` return 403 `read_only`) |
| `/query` handoff | yes | yes (analyst SQL is validated and masked server-side) |

## Backend

Routes are in [`backend/routers/dashboard.py`](../../backend/routers/dashboard.py); models in [`backend/models/analytics/dashboard.py`](../../backend/models/analytics/dashboard.py).

- `POST /api/dashboard/bundle` (`BundleResponse`): one round trip for the page. The request is `AggregatesRequest` (`start_time`, `end_time`, `range_token`, `anchor`, `filters`, `chart_metric`, `chart_interval`, `fields`, `sections` from `core | topten | bots`, plus include flags). Response: `aggregates` (`data`: field -> `{top: [{value, count, label}], total}`, `time_series`, `map_data`, `where_clause`, `interval`, `metric`, `total_rows`, `total_rows_total`, optional `reader_coverage` / `history` observations) and `top_bots` (`bots`, `ngwaf_bots`). The page requests all three sections. `top_bots.bots` classifies the top 2,000 user agents in the filtered range against the arcjet well-known-bots list (see [Security](security.md#known-bot-classification)); Cloud reads those user agents from the same summaries or DuckDB scan and merges `top_bots.ngwaf_bots` from Compute's `GET /api/security/ngwaf-bots` (`securityNgwafBotsDecorator` in `adapter.ts`, [`compute/cloud/src/ingest/ngwaf_bots.rs`](../../compute/cloud/src/ingest/ngwaf_bots.rs)) when an NGWAF workspace is configured.
- `POST /api/dashboard/aggregates`: same request/response without bots; used only for the Compare window.
- `POST /api/dashboard/bubbleup`: `BubbleUpRequest` (`dimensions`, `start_time`, `end_time`, `baseline_start_time`, `baseline_end_time`, `filters`) -> `BubbleUpResponse` (`dimensions`), ranking dimension value shifts between the selected and baseline windows ([`backend/high_scale/bubbleup.py`](../../backend/high_scale/bubbleup.py) on High-Scale; [`frontend/lib/cloud-engine/bubbleup.ts`](../../frontend/lib/cloud-engine/bubbleup.ts) in DuckDB-WASM on Cloud). Omits PII dimensions and scrubs embedded IPs when `mask_ips` is active.
- `POST /api/dashboard/field-values`: `FieldValuesRequest` (`field`, `search`, `limit` up to 500, `start_time`, `end_time`, `filters`) -> `FieldValuesResponse` (`field`, `values: [{value, count, label}]`) backing both the filter editor and Top-N card search popups. Supports label-aware search for ASN orgs (`search_matching_asn_ints`), country names (`_matching_country_codes`), and PoPs (`_matching_pop_codes`), virtual security cards (`_bot_name`, `_ngwaf_bot_name`, `waf_sig_ind`, `edge_score_reason_ind`), normalized numeric bucket values (`ttl`, `age`, `conn_requests`), and `403 pii_policy_violation` when `analyst_masked` queries PII fields. High-Scale checks `request_watermark` before rollup reads; Cloud reuses decoded v3 summaries on empty modal open (`search == ""`, `limit <= 500`), uses `projectedReader` HTTP range reads when typed searches fall back to raw Parquet, and enriches ASN labels from `/geo/asn-names.tsv` ([`asn-names.ts`](../../frontend/lib/cloud-engine/asn-names.ts)).
- Saved views use `GET /api/views/{service_id}`, `POST /api/views/`, `DELETE /api/views/{view_id}` ([`backend/routers/alerts.py`](../../backend/routers/alerts.py)); the log-field catalog comes from bootstrap.

Requests are served by the ClickHouse reader ([`backend/high_scale/dashboard.py`](../../backend/high_scale/dashboard.py)), using minute projections (`request_minute_summary`, `request_minute_dimensions`, `security_minute_dimensions`) on unfiltered windows and `request_facts` when filters are active; failures surface as errors, never as empty data. See [AGENTS.md](../../AGENTS.md) trap #53 for cache-key and window-clamping rules.

On Cloud, an unfiltered dashboard reads v3 summaries for whole windows. A filtered one uses a summary already cached by an unfiltered view, and only when every row in its window matches the filter or none does (`classifySummaryAgainstFilters`). Otherwise it scans raw. So a single filter such as `status=200` scans raw for nearly every window. That raw scan fetches only the column chunks the cards and filters read: byte ranges planned from each file's Parquet footer (`dashboard/projected-read.ts`), persisted as derived files so a repeat view downloads nothing. Files over 64 MiB keep DuckDB's own HTTP range reads, and a whole file already in the browser cache is reused. Summaries hold per-field counts over all rows and per-dimension totals for a few dimensions, never counts split by another field's value. Serving a filtered dashboard from summaries would need, for each filterable value, per-minute requests, 4xx, 5xx, cache hits, cache rows and bytes, card top-K counts and a client IP sketch.

## Tests

- Frontend unit: [`frontend/__tests__/app/dashboard.test.tsx`](../../frontend/__tests__/app/dashboard.test.tsx), [`frontend/__tests__/components/widgets.test.tsx`](../../frontend/__tests__/components/widgets.test.tsx), [`frontend/lib/cloud-engine/field-search-wire.test.ts`](../../frontend/lib/cloud-engine/field-search-wire.test.ts), [`frontend/lib/cloud-engine/dashboard/summaries.test.ts`](../../frontend/lib/cloud-engine/dashboard/summaries.test.ts)
- E2E: `Dashboard Page Contract` in [`frontend/e2e/pages/dashboard.spec.ts`](../../frontend/e2e/pages/dashboard.spec.ts) (single bundle call, metric switching, compare query, click-to-filter, map, card/collapse persistence, NGWAF card gating)
- Backend: [`tests/routers/test_dashboard_router.py`](../../tests/routers/test_dashboard_router.py), [`tests/high_scale/test_query_service.py`](../../tests/high_scale/test_query_service.py), [`tests/high_scale/test_dashboard_card_parity.py`](../../tests/high_scale/test_dashboard_card_parity.py)
