# Insights (`/insights`)

Automated anomaly detection. Each registered detector compares a recent window against a baseline and renders a card with severity, current vs baseline values and a drill-down modal. There are 51 detectors in five categories.

Source: [`frontend/app/insights/page.tsx`](../../frontend/app/insights/page.tsx) (barrel re-export of [`frontend/app/insights/_sections/InsightsClient.tsx`](../../frontend/app/insights/_sections/InsightsClient.tsx)) and [`frontend/components/Insights/`](../../frontend/components/Insights/) (`index.tsx`, `InsightCard.tsx`, `InsightTabsAndControls.tsx`, `InsightDetailModal/`, `InsightHelpModal/`). Category labels and order are in `INSIGHT_SECTIONS` in [`frontend/lib/utils.ts`](../../frontend/lib/utils.ts).

## URL parameters

| Parameter | Meaning |
|---|---|
| `tab` | `all`, `patterns`, or a category key: `security`, `origin`, `edge`, `network`, `traffic`. `performance` is an alias of `edge`, `routing` of `network` (`normalizeTabKey`). |
| `window` | Window in hours: `0.25`, `1`, `4`, `24`. |
| `baseline` | Baseline in hours: `1`, `24`, `168`, `720`. |
| `status` | Severity filter (default `all`). |

Defaults adapt to available history (a young service compares the last hour against the previous hour rather than showing "not enough data"); `pickInsightsDefault` in [`frontend/lib/chartUtils.ts`](../../frontend/lib/chartUtils.ts) and its server-side counterpart in [`backend/utils/time_window.py`](../../backend/utils/time_window.py) must agree so the prewarmer warms the pair the page will request. Tab switching filters the already-loaded cards client-side. Window/baseline changes are debounced by 400 ms.

## Behavior

- Cards load from one `POST /api/insights` call; skeleton cards come from the availability response while it is in flight. `InsightCard` opens lazy drill-down/help modals (`InsightHelpModal`, `InsightDataModal`, `ImpossibleDistanceModal`, `CacheCollapseModal`, `ScriptedTrafficModal`, `BotFindingModal`). Each category shows "No anomalies detected" style empty state when all of its detectors are clean.
- Detectors whose required log fields the service's log field settings leave off are listed as unavailable in a banner (on High-Scale the evaluator also skips them); `GET /api/insight-availability` supplies the available and unavailable lists.
- Admins get a Re-scan action (`force_refresh: true`). Analysts do not see it, and the server forces `force_refresh` to false for analyst sessions.
- A 24h window with a 720h baseline is prefetched when the service has at least 30 days of history, once the selected request has finished.

## Detectors

**traffic** (6): `new_country_traffic`, `city_surges`, `new_city_traffic`, `ua_monoculture`, `referer_monoculture`, `method_drift`

**edge** (10): `cache_collapse`, `cacheability_regression`, `cache_ttl_mismatch`, `cache_hit_cliff`, `city_latency_regressions`, `latency_regression`, `tail_latency`, `image_optimization_opportunities`, `pop_latency_regression`, `payload_compression_regression`

**origin** (8): `error_spikes`, `city_error_spikes`, `origin_error_rate`, `origin_retries`, `origin_ip_failure`, `origin_latency_spike`, `shield_path_degradation`, `timeout_split`

**security** (18): `botnet_grouping`, `new_probe_urls`, `waf_signal_spikes`, `proxy_surge`, `cipher_spread`, `request_size_anomaly`, `connection_abuse`, `repeated_patterns`, `repeated_patterns_fp`, `low_and_slow`, `credential_enumeration`, `content_discovery`, `session_harvesting`, `crawler_disparity`, `stale_browser_version`, `orphaned_deep_crawl`, `residential_fingerprint_dispersion`, `impossible_distance`

**network** (9): `asn_metro_performance`, `region_latency`, `network_asn_health`, `metro_delivery_degradation`, `http3_fallback`, `asn_concentration`, `new_asn_traffic`, `asn_hosting_shift`, `connection_type_mix`

Definitions (id, category, title, `required_fields`, `required_groups`, ClickHouse SQL, row processor) live in [`backend/repositories/insights/`](../../backend/repositories/insights/) (registry and `definitions/`) with the ClickHouse SQL in [`backend/high_scale/insights/`](../../backend/high_scale/insights/); [`backend/core/insight_definitions.py`](../../backend/core/insight_definitions.py) exposes the catalog (`INSIGHT_DEFINITIONS`) loaded from the shared catalog data. Key invariants:
- Every definition must declare an `InsightCategory` (`INSIGHT_DEFINITIONS`; registration without one fails validation at import). A new insight in an existing category needs no frontend change; a new category needs a tab entry in [`frontend/components/Insights/InsightTabsAndControls.tsx`](../../frontend/components/Insights/InsightTabsAndControls.tsx).
- Set `required_groups=[]` when the gate should be only core fields — declaring a group grays the card out in previews even if it would run.

## Cloud local analysis

Cloud achieves **full 51/51 detector parity** (`CLOUD_INSIGHT_DETECTORS` in [`frontend/lib/cloud-engine/insights.ts`](../../frontend/lib/cloud-engine/insights.ts)) over downloaded request Parquet and v3 summary bundles using browser-local DuckDB-WASM (no `cloud_detector_unsupported` stub cards):

- All 51 catalog detectors (`traffic`: 6, `edge`: 10, `origin`: 8, `security`: 18, `network`: 9) run locally when their required Parquet columns exist. `session_harvesting` uses `NULLIF("edge_sid", '')` and availability requires `ip` and `edge_sid`. Detectors whose log fields are absent report `missing_fields`. Availability (`GET /api/insight-availability`) never assumes the entire catalog exists when schema discovery returns no columns.

The page has no time picker, so a dashboard `range` does not apply here: the scans read the `window` plus its `baseline`, and their sizes follow those. Availability comes from the service's log field settings (`active_log_field_ids`, stored when the settings are saved), so it reads no files; the summaries path and the raw scans use the same settings to decide which detectors run.

An unfiltered page answers the window and baseline from v3 Tier-1 summary bundles (`ins_ip`/`ip_win`, `all_fields_ip/{ja4,ja3,tls_ciphers_sha}`, `shield_routes/route`, `dims/city`, `series5`, `all_fields`) merged in the browser with any unsummarized residual raw files ([`frontend/lib/cloud-engine/insights-residual.ts`](../../frontend/lib/cloud-engine/insights-residual.ts)). When the residual's listed bytes exceed `INSIGHTS_RESIDUAL.maxBytes`, or summaries are unavailable, the request falls back cleanly to raw Parquet scans. A listed summary returning 404 is replanned cleanly without failing the pass.

- **Exact Tier-1 rule-outs & deferred follow-ups:** [`insights-rollup.ts`](../../frontend/lib/cloud-engine/insights-rollup.ts) evaluates `rawDetectorsRuledOut(wRollup, bRollup, fpCol)` mathematically from uncut summaries so detectors that cannot trigger emit clean findings without scanning raw Parquet. Only the non-ruled-out raw-baseline detectors (`INSIGHTS_DEFERRED`, 11 detectors) and window-only summary-deferred detectors (`SUMMARY_WINDOW_DEFERRED`, 4 detectors) trigger raw follow-up scans; older summaries missing new Tier-1 fields mark `botnet_grouping` / `shield_path_degradation` cleanly (`not_evaluated: { reason: "summary_schema" }`) unless a raw pass runs.
- **Over-budget follow-up splitting (`adapter.ts`):** A raw follow-up reads at most `16 MiB` of its detectors' columns from at most `64` files (`FOLLOWUP_PROJECTION_BYTES`, `FOLLOWUP_MAX_FILES`), a tighter bound than the general `64 MiB` / `256`-file browser scan budget. Every scan covers the selected window and baseline exactly: Cloud never compares against a shorter baseline than the page selected. When a follow-up is over budget, `insightsFollowUpOverBudget` retries it as smaller follow-ups (`insightFollowUpChunks`) that together share that one follow-up's `16 MiB`, so the split never reads more than the single follow-up could have: one `x-flp-insights-window-only: 1` scan for the **9 current-window-only detectors** (`CURRENT_WINDOW_INSIGHT_DETECTORS`: `content_discovery`, `tail_latency`, `origin_ip_failure`, `cache_ttl_mismatch`, `origin_retries`, `image_optimization_opportunities`, `impossible_distance`, `repeated_patterns`, `repeated_patterns_fp`), then one per coalesced scan for the baseline-requiring detectors, so each reads only its own scan's columns. The detectors of a scan that does not fit in what is left of the budget are marked `not_evaluated: { reason: "scan_budget" }`, and once the budget is spent the remaining scans are not planned at all. A filtered page, whose whole scan is raw, reports HTTP `413` when its window plus baseline exceed the budget.

The local scans share the selected filters and analysis bounds, including fractional-hour windows. Comparisons require at least `min(24, selected baseline hours)` of baseline history; insufficient history or an empty current window produces an informational **not evaluated** card, never a clean result. Current-window-only detectors can run without baseline history. Credential enumeration only counts authentication paths and scales baseline denials to the selected window duration.

Cache-collapse drill-down reads actual local hit/miss/pass counts, timeline buckets and recent misses. Masked sessions (`analyst_masked`) omit original client and stable-session identifiers from findings and drill-down evidence. Local query failures remain visible errors with sensitive values scrubbed.

## Roles

| Role | Access |
|---|---|
| Admin | Full, including Re-scan. |
| Analyst (remote share) | Read-only. `/api/insights` is in the analyst POST allowlist; window and baseline are clamped to the invite's lookback ceiling; IP-keyed detections are masked; results use a stable invite-keyed cache so they can be prewarmed. |

## Backend

Routes in [`backend/routers/insights.py`](../../backend/routers/insights.py), models in [`backend/models/analytics/insights.py`](../../backend/models/analytics/insights.py).

- `POST /api/insights` (`InsightsResponse`): request `window_size_hrs` (default 24, max 168), `baseline_hours` (default 168, max 2160), `filters`, `force_refresh`. Response carries the insight items (card payload, severity, per-detector `meta`) and evaluation metadata.
- `POST /api/insights/patterns` (`PatternsRequest` -> `PatternsResponse`): Drain-3 URL pattern clustering over the selected window ([`backend/repositories/patterns.py`](../../backend/repositories/patterns.py) on High-Scale; DuckDB-WASM in `adapter.ts` on Cloud), shared with the `/query` `Patterns` tab.
- `POST /api/insights/cache-collapse-detail` (`CacheCollapseDetailResponse`): timeline, disposition breakdown and recent misses for one URL (`url`, `window_size_hrs`, `baseline_hours`).
- `GET /api/insight-availability` ([`backend/routers/bootstrap.py`](../../backend/routers/bootstrap.py)): `InsightsAvailabilityResponse` listing available and unavailable detectors for the active service.

Results are cached in-process (TTL 300 s). If some cards fail (for example a ClickHouse timeout), the successful cards are cached for 60 s with the failed cards' errors kept, so a retry or a queued request doesn't recompute them. Results are warmed by the `insights_prewarmer` cron, which is demand-driven ([cron spec](../cron/jobs/insights-prewarmer.md)).

On High-Scale an evaluation runs every detection over the whole baseline and can take minutes, so page requests never run it inline. Each request shape has at most one evaluation in flight, in a background thread; the prewarmer and *Re-scan* (`force_refresh`) join it and wait for its result. Shapes with no result yet run on `_COLD_POOL` (`ThreadPoolExecutor(max_workers=1)`), while prewarms and stale refreshes use `_REFRESH_POOL` (`ThreadPoolExecutor(max_workers=1)`); a page request for a shape whose prewarm is still queued moves it to the cold pool ([`backend/high_scale/insights/evaluator.py`](../../backend/high_scale/insights/evaluator.py)). Once the 300 s or 60 s entry expires, the last result (kept up to 24 h, error cards included) is returned at once with its original `computed_at`, `_is_cached: true`, `refreshing: true` and, if the previous refresh failed, `refresh_error`, while one refresh runs. With no previous result the request waits up to `1.3 s` (`_COLD_WAIT_SECONDS`; meta wait `15.0 s` `_META_WAIT_SECONDS`) from when the evaluation starts; if it is still running, the response has `pending: true`, an empty `computed_at` and one `info` card with `placeholder: true` per detection to be evaluated ("Evaluating in the background…"), plus the exact insufficient-baseline cards. Poll until `pending` and `refreshing` are false. A failed evaluation is raised to the next page request if it failed in the last 60 s (a failed *Re-scan* is raised to its caller only); after that the next request starts a new evaluation. Failures are never shown as pending or clean.

Cache misses use the existing `HighScaleSections` telemetry: metadata reads are `insights.history` and `insights.fields`, and detector reads are `insights.<detector_id>`, all with `source=fact`. These stable labels and request correlation survive the async and worker-thread boundaries. Section events contain timings and outcomes, not SQL, filter values or request bodies.

The Insights engine ([`backend/high_scale/insights/`](../../backend/high_scale/insights/)) runs every registered detection natively in ClickHouse over visible `request_facts` (`sql_queries.py`, one query per detection), so cards, thresholds and severities come from the unified registry. For sampled services, `_base_sql(..., weight_counts=True)` scales counts by `_sample_weight` (`1 / sample_prob`) in `detection.sql` (leaving `from_clause` subqueries unweighted so nested window guards do not reference outer aliases) and propagates `_sample_weight` through intermediate CTEs. Unfiltered evaluations read the baseline hours of 20 count-only detections from the exact hourly rollup (`request_insight_hourly_v2_effective`), only for whole hours whose row counts and batch checksums match the raw facts; the window, edge hours and any mismatched hour read raw facts, so results are identical ([rollup runbook](../runbooks/high-scale-insights-rollup.md)). Detections whose required field is absent are omitted; a service with less history than the baseline gets the standard `info` card ("Requires Nh of historical data"), except `impossible_distance`, which needs no baseline; a failing query becomes an `error` card, never `clean`.

## Widgets and data

One row per data request the page makes. "Cloud" is the in-browser engine (`frontend/lib/cloud-engine/`); "summaries" are the v3 summary bundles written at ingest; "raw scan" is a DuckDB-WASM read of Parquet under the browser scan limit (64 MiB, 256 files). "Narrowed" means an over-limit raw scan answers over only the newest part of the range and returns `raw_window`.

| Widget | Request | Data needed | High-Scale source | Cloud source, unfiltered | Cloud when filtered or over the scan limit |
|---|---|---|---|---|---|
| Detector grid, first pass | `POST /api/insights` (`components/Insights/index.tsx`); polls every 5 s while High-Scale is still evaluating | Per detector, the selected window compared with the selected baseline; distinct counts, per-IP and per-fingerprint rows, percentiles | `backend/high_scale/insights/evaluator.py`: raw `request_facts` for the window; baseline hours of the count-only detections from the hourly rollup `request_insight_hourly_v2_effective` (`insights/rollup.py`) where its coverage is verified. Filtered: `request_facts` only. Results cached 300 s | Summaries merged with residual raw files (`cloudInsightsRollup`, `insights-rollup.ts`, `insights-residual.ts`) | Any filter turns summaries off: the whole window plus baseline is a raw scan (`insightScanColumns`), or `413` when over the limit. The baseline is never shortened |
| Detector grid, follow-up for detectors summaries cannot answer | `POST /api/insights` with `detectors` and `x-flp-insights-followup: 1`; Cloud only, sent when the first response lists `deferred_detectors` | The 11 `INSIGHTS_DEFERRED` and 4 `SUMMARY_WINDOW_DEFERRED` detectors, from raw rows | Not applicable: High-Scale evaluates every detector in the first pass | Raw scan under a 16 MiB / 64-file bound | Split per scan when over the bound, with all the scans sharing that one 16 MiB; detectors of a scan that no longer fits are marked `not_evaluated: { reason: "scan_budget" }` |
| 24 h / 720 h prefetch | Same route with `x-flp-cloud-prefetch: 1`, 3 s after the page settles when at least 720 h of history exists | Speculative warm-up | Same as the first pass | Same as the first pass, under a 32 MiB bound | A miss is discarded silently |
| Skeleton cards and unavailable banner | `GET /api/insight-availability` | Detector catalog against the enabled log fields | `backend/routers/bootstrap.py` | `handleInsightAvailability`, from the service's log field settings; no file read | Not applicable |
| Patterns tab | `POST /api/insights/patterns` (`PatternsTab.tsx`) with window and baseline hours | Per URL, counts in the window and baseline, with sample request IDs | `backend/repositories/patterns.py`: `request_facts`, first 50,000 URLs with no ordering | Raw scan, first 50,000 URLs with no ordering | No filters are sent. Narrowed when over the limit; the tab does not show the narrowed range |
| Cache-collapse drill-down | `POST /api/insights/cache-collapse-detail`, while the dialog is open | One URL: hit, miss and pass counts, timeline buckets, 50 recent misses | `evaluator.py`: three `request_facts` queries for that URL | Raw scan of the window plus baseline with every Insights column | Not narrowed. Over the limit: `413` |

## Tests

- Frontend / Cloud: [`frontend/__tests__/components/InsightsClient.test.tsx`](../../frontend/__tests__/components/InsightsClient.test.tsx), [`frontend/lib/cloud-engine/insights.test.ts`](../../frontend/lib/cloud-engine/insights.test.ts), [`frontend/lib/cloud-engine/insights-rollup.test.ts`](../../frontend/lib/cloud-engine/insights-rollup.test.ts), [`frontend/lib/cloud-engine/insights-residual.test.ts`](../../frontend/lib/cloud-engine/insights-residual.test.ts), [`frontend/lib/cloud-engine/insight-scans.test.ts`](../../frontend/lib/cloud-engine/insight-scans.test.ts)
- Backend & Golden: [`tests/cron/test_insights_prewarmer.py`](../../tests/cron/test_insights_prewarmer.py), [`tests/routers/test_analytics_routers.py`](../../tests/routers/test_analytics_routers.py), [`tests/repositories/test_insights_golden.py`](../../tests/repositories/test_insights_golden.py), [`tests/routers/test_insights_envelopes.py`](../../tests/routers/test_insights_envelopes.py)
- E2E: `Insights Page Contract` in [`frontend/e2e/pages/dashboard.spec.ts`](../../frontend/e2e/pages/dashboard.spec.ts)
