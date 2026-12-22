# Usage & Cost (`/usage`)

Object-storage and delivery usage for a service, with an interactive cost estimator. It shows FOS storage, Class A/B operations, CDN bandwidth, log and RUM activity, and projected cost.

Source: [`frontend/app/usage/`](../../frontend/app/usage/) (`page.tsx` re-exports `_sections/UsageClient.tsx`, `UsageStatCards.tsx`, `UsageChartsGrid.tsx`) and [`frontend/components/CostCalculator/`](../../frontend/components/CostCalculator/) (`CostCalculator.tsx`, `costCalculatorModel.ts`). Built on `ReportLayout`.

## Panels

- Stat cards: Storage Impact (period), Class A Ops (period), Class B Ops (period), Estimated Incurred Cost. On Cloud the cost card lists every line of `incurred` from `/api/usage/current-storage` (Object Storage, storage operations, CDN delivery with egress and requests, Compute requests and vCPU across app, worker, and session scorer, KV operations, Secret Store, Config Store) at the service's configured rates, and its total is their sum. CDN delivery includes the front service's billed requests and bytes, clock probes among them; a line whose quantity is unavailable shows n/a and marks the total partial. High-Scale's incurred card (`highScaleIncurredLines` in [`frontend/lib/usage-incurred.ts`](../../frontend/lib/usage-incurred.ts)) similarly breaks out Object Storage, Storage Operations, CDN Delivery (with Requests sub-part), Compute (session scorer), and KV Store (session scorer).
- Storage Impact breakdown (both editions, from `/api/usage/current-storage`): **Live Storage** splits into processed request data and processed RUM data (`processed_request_bytes`, `processed_rum_bytes`, with `processed_objects`; the High-Scale archive split by manifest `domain`, Cloud's `pq_request` and `pq_rum` Parquet from the storage inventory), quarantine (High-Scale) and Other (the rest, such as telemetry and state). **Deleted (Still Billed)** splits into raw request and RUM logs deleted after ingest within the 30-day minimum (`regular_log_bytes`, `rum_bytes`), compaction (`cloud_copy_deleted_bytes`; High-Scale's cloud copy, Cloud's compaction callers) and expired by retention (`archive_expired_bytes`; High-Scale's expired archive, Cloud's `cron:retention`). When raw deletion is off (`raw_logs_deleted` false) the raw logs are listed under Live Storage as kept instead; Cloud infers that from raw files that stay live in the inventory with no raw deletions.
- Charts: FOS Operations, CDN Bandwidth, Estimated Cost, Log Activity (Processed), Real User Monitoring (RUM) Operations, Compute Requests, and Compute vCPU. Estimated Cost covers measured storage operations and front CDN egress only. It applies the prorated allowance once, then allocates the cost by bytes delivered in each bucket. Log Activity compares ingested log lines (raw lines received from Fastly) with Fastly log records when available, not API traffic. A RUM beacon line counts once, however many vitals and resources it expands into. On High-Scale, objects ingested before line counts were stored count their decoded rows.

Both editions populate the Estimated Incurred Cost card's **Compute & vCPU** row and the **Compute Requests** / **Compute vCPU** charts from `GET /api/usage/compute` (up to 31 days; hourly buckets summed to UTC days at the 1d interval). On Cloud, Platform Metrics (`/api/admin/usage/compute-billing`) stacks app, worker, and session-scorer series (with `Compute (session scorer)` and `KV Store (session scorer)` lines in `usage/summary.ts`), falling back to logged `/api/usage/current-storage` counts on failure or shell runtime. On High-Scale, `usage_compute` queries `SCORER_BILLING_METRICS` (`compute_requests`, `compute_execution_time_ms`, `compute_request_time_billed_ms`, `kv_store_class_a_operations`, `kv_store_class_b_operations`) for `scope="scorer"`, falling back to `_logged_scorer_compute` (`request_facts` `edge_score` counts scaled by `sample_rate`) when Fastly stats/tokens are unavailable, and prefills the Cost Estimator via `scorerPrefillFromUsage` (`costCalculatorModel.ts`).

The **Cost Estimator** runs in the browser using traffic volumes, retention settings and the rates configured in Admin. Both editions model monthly storage with a minimum charge per object (30 days by default) and use one year for unlimited retention. The selected date range controls the incurred cost card and charts, not the monthly projection.

Both editions use the last seven days of scorer usage and the service's measured daily edge volume to estimate the share of edge requests scored. The monthly breakdown shows full counts and separate Class A and Class B costs. Cloud applies account allowances to the app and worker first. High-Scale assumes the full Compute and KV allowances are available to the scorer. The same usage can therefore cost different amounts. A zero charge means the measured usage costs nothing under the model. Missing measurements are excluded and the estimate is marked partial.

- **High-Scale** ([`costCalculatorModel.ts`](../../frontend/components/CostCalculator/costCalculatorModel.ts)) models compressed raw request logs and the request and RUM Parquet archives. Auto-deleted raw logs stay for the snapshot interval plus 15 minutes. Before deleting them, the worker reads the manifest and commit marker and checks the Parquet object's size (two `GET`s and one `HEAD` per batch). Keeping raw logs avoids those checks. The estimate assumes 30 daily DR state writes per month. State changes can trigger additional writes. Archives use their respective retention periods plus one day. A configured retention of zero (keep forever) is modeled as 365 days. The estimate excludes raw RUM log storage.
- **Cloud** ([`usage/estimate.ts`](../../frontend/lib/cloud-engine/usage/estimate.ts)) models raw logs, Parquet, summary bundles, RUM, fixed operational storage and compaction (scaling dispatch checks with `logPeriodS` and backing off to `1,800` s when idle). It applies request and RUM retention separately, charging the minimum for auto-deleted raw logs and merged-away compaction sources.

On Cloud the Monthly Estimate Breakdown has one line per Fastly product, each listing its priced components under its total, which is their sum: Object Storage (storage, Class A, Class B), CDN delivery (egress, requests), Compute (requests, vCPU), KV Store (Class A, Class B), Secret Store and Config Store. Ingest, summary bundles, split raw files, multipart uploads, relayed fan-out, RUM and compaction have no lines of their own; each adds its usage to the products it uses, and compaction's saved dashboard reads come off Object Storage Class B and CDN requests. The delivery line also models the clock probes: about 53 POPs probing `/_tick` at 2× the shortest log period (clamped to 1–120 s; 120 s on Cloud) plus `/_flush` every 240 s (about 57K requests a day combined), so the probe cost is flat for any log period of a minute or more.

The Cloud calculator (`CloudCostCalculator.tsx`) has three parts:

- **Your Traffic & Config:** editable total requests per day (prefilled from the service's live request volume), log sample rate, edge-only logging (plus edge requests per day), log file period, average bytes per log line, and data retention (plus RUM settings when enabled), with the same Minimum Charge per Object summary card as High-Scale.
- **What generates operations:** A breakdown of the reads, writes and lists behind the estimate, with a link to update pricing in Admin.
- **Monthly Estimate Breakdown & Volume Estimates:** grouped product lines, Total Estimated Monthly Cost, and the 2-column Volume Estimates grid with footer assumptions. Both estimators can use measured inputs such as request volume and compressed log size, but project monthly usage from the model for that edition.

There is no capacity panel and no compaction toggle: compaction follows the logged service's setting from the prefill (off otherwise), and the ingest capacity model ([cost-methodology.md](../cloud/cost-methodology.md#ingest-capacity)) is not shown. The Cloud adapter supplies measured inputs, unit costs and configured rates through `/api/usage/prefill`; unavailable measurements remain labelled reference assumptions. Editing an input recalculates the estimate locally.

On both Cloud and High-Scale, `/api/usage/current-storage` computes selected-period storage GB-hours from service-local lifecycle intervals (`StorageBillingInterval`): every live owned object plus every locally recorded deletion still inside its minimum billing window (30 days by default), integrated over the selected `[start, end)` range. Cloud reads the latest complete background `ops:storage_inventory` snapshot (never performing an on-demand full-bucket LIST on page load) together with `ops:ingest_files` (compacted days read from their `ops:ingest_billing` summaries, see [log_compact](../cloud/crons/log-compact.md#billing-rollup)) and `fos_usage` deletion records; High-Scale reads Postgres `high_scale_source_objects`, `high_scale_archive_manifests`, and local cloud-copy deletion records. Both editions share the same response semantics (`total_billed_gb_hours`, `live_billed_gb_hours`, `deleted_billed_gb_hours`, `minimum_billed_gb_hours`, `storage_billing_complete`, `storage_billing_provenance`) and frontend calculator. Incomplete lifecycle coverage is marked `storage_billing_complete: false` and shown as partial, never fabricated as an exact zero.

The Usage page requests `include_intervals=false` because it uses the calculated totals, not individual intervals. Cloud's in-browser endpoint streams the full interval array when requested; consumers of very large arrays need an incremental JSON reader, since `response.json()` still buffers the complete response and can exceed the browser's string limit.

## Roles

- **High-Scale:** Admin only. `/api/usage/` is in `_ANALYST_BLOCKED_PREFIXES` and `AppLayout` hides/redirects analysts away from `/usage`.
- **Cloud Serverless:** Note a current asymmetry: Compute serves static `/usage` assets without auth (`compute/cloud/src/shell.rs`) and `AppLayout` keeps the `/usage` sidebar link visible to Cloud analysts (`cloudMode`), yet Compute enforces `Role::Admin` (`403`) on `/api/admin/usage/*` and `/api/files?dataset=ops*` (`fos_usage`, `ingest_files`, `storage_inventory`), so data queries reject non-admins server-side.

## Backend & Cloud Differences

High-Scale routes are in [`backend/routers/usage.py`](../../backend/routers/usage.py), prefix `/api/usage`. Range endpoints take `start`, `end` and `by` (`hour` or `day`) — except `GET /api/usage/compute`, which takes `start_time` and `end_time`.

| Endpoint | Purpose |
|---|---|
| `GET /api/usage/prefill/rates` | Configured rates and `billing_zone` for the stat cards without a data scan. |
| `GET /api/usage/prefill` | Estimator prefill: historical log volumes, retention (`log_retention_days`, `rum_retention_days`), RUM beacon rates. |
| `GET /api/usage/current-storage` | Live FOS object count and bytes; adds the batch archive and recently expired artifacts, which still bill. |
| `GET /api/usage/operations` | Class A / Class B operations over time. |
| `GET /api/usage/bandwidth` | CDN bandwidth over time from Fastly stats. |
| `GET /api/usage/log-activity` | Processed log activity over time. High-Scale hour and day buckets add up finished hours stored in `high_scale_source_activity_hours` and count only the newest hours from the ingest ledger. |
| `GET /api/usage/rum-breakdown` | RUM operations breakdown. |
| `GET /api/usage/compute` | `start_time`, `end_time`: Fastly Platform Metrics Compute requests, vCPU, & KV usage on Cloud (`adapter.ts`; app + worker + scorer) and High-Scale (`scope="scorer"`, with `_logged_scorer_compute` fallback). |

`/api/usage/operations` reports Class A/B counts for this service (`source: "local"`). Neither edition falls back to Fastly account-wide totals.

- **High-Scale** reads `usage_log_hourly_summary` and boundary `usage_log` rows. Fastly's log delivery counts as one Class A `PUT_OBJECT` per log object, recorded when discovery first adds it (dated from the object key). A successful query is `complete: true` even if the counts are zero. A failed query returns no rows, zero totals, empty `provenance` and `complete: false`.
- **Cloud** returns the available `fos_usage` counts and sets `complete: true` only when telemetry covers the range. Missing, disabled or incomplete coverage gives `complete: false`.

On error or `complete: false`, the operations cards show `Unavailable` and the incurred total excludes operations. Storage Impact and Estimated Incurred Cost use this install's selected-period `total_billed_gb_hours`; the storage charge is GB-hours divided by 720 times the monthly rate. Rates and the billing zone are managed with `GET`/`PATCH /api/admin/usage-logging` ([`backend/routers/admin/admin_queries.py`](../../backend/routers/admin/admin_queries.py)); the per-operation ledger page is [admin/usage-log.md](admin/usage-log.md).

Cloud's measured Compute figures appear only in the cost card's Compute row and the two Compute charts; the top Platform and Traffic Geography cards were removed. Unavailable metrics do not replace real zero values with modeled data or make the rest of the page fail.

High-Scale estimator traffic comes from the selected monitored logging service, not the separate archive-delivery CDN service. Missing Fastly edge-request counters remain unavailable; an explicit zero remains measured zero.

## Widgets and data

One row per data request the page makes. "Cloud" is the in-browser engine (`frontend/lib/cloud-engine/`); "summaries" are the v3 summary bundles written at ingest; "raw scan" is a DuckDB-WASM read of Parquet under the single-load browser scan limit (64 MiB, 256 request files or 2,048 RUM files). Over-limit raw scans for `rum-breakdown` stream disjoint chunks via `cloudRumUsageChunked` (`streamCloudRange`) and merge results across the full range rather than narrowing.

| Widget | Request | Data needed | High-Scale source | Cloud source |
|---|---|---|---|---|
| Stat cards, Storage Impact, Estimated Incurred Cost | `GET /api/usage/current-storage?start&end&include_intervals=false` (`UsageClient.tsx`) | Billed GB-hours, storage totals, incurred cost lines | `backend/routers/usage.py`: Postgres source-object and archive manifests plus the usage log; cached 60 s, served stale up to 24 h | `fetchUsageSummary` and `storageBillingIntervals` over the `ops:` datasets (`fos_usage`, `ingest_files`, `storage_inventory`) |
| Class A / B operations cards and FOS Operations chart | `GET /api/usage/operations?start&end&by` | Operation counts over time | Usage log tables | `fos_usage` (`usage/endpoints.ts`) |
| CDN Bandwidth chart | `GET /api/usage/bandwidth` | CDN bytes and requests over time | Fastly stats API, cached 60 s | Hourly CDN stats when they are available (`hasCdnStats` in `usage/endpoints.ts`); otherwise the chart is marked incomplete |
| Log Activity (Processed) chart | `GET /api/usage/log-activity` | Rows and bytes over time | Ingest log merged with Fastly stats | `usage/endpoints.ts` `logActivity` (15 s `fetchUsageSummary` cache; `bytes` reports CDN `bytesOut` and is labelled `bytes reflect CDN Egress Bytes` in `UsageChartsGrid.tsx`) |
| RUM Operations chart | `GET /api/usage/rum-breakdown?start&end&by=day`, only when RUM is enabled and the chart is in view | Distinct beacons per day | `rum_beacons_by_date`, cached 60 s | Raw scan counting distinct beacon IDs over the RUM files (`cloudRumUsage`); streams chunks with HLL merging via `cloudRumUsageChunked` (`streamCloudRange`) when over the single-load limit |
| Compute Requests / vCPU charts and the cost card's Compute row | `GET /api/usage/compute?start_time&end_time` | Hourly Platform Metrics | Fastly Platform Metrics; falls back to counts logged in `request_facts` | `GET /api/admin/usage/compute-billing` through Compute; falls back to logged counts |
| Cost Estimator prefill | `GET /api/usage/prefill/rates` on load; `GET /api/usage/prefill` once the estimator is in view | Rates and measured volumes | `usage.py` prefill handlers, cached 60 s | `buildCloudPrefillRatesResponse`, `buildCloudPrefillResponse` |

## Tests

- Frontend: [`frontend/__tests__/app/usage-sessions-streaming.test.tsx`](../../frontend/__tests__/app/usage-sessions-streaming.test.tsx)
- Calculator regressions: [`frontend/__tests__/components/CloudCostCalculator.test.tsx`](../../frontend/__tests__/components/CloudCostCalculator.test.tsx), [`frontend/lib/cloud-engine/usage/estimate.test.ts`](../../frontend/lib/cloud-engine/usage/estimate.test.ts), [`tests/routers/test_usage_prefill.py`](../../tests/routers/test_usage_prefill.py).
- E2E: `Usage & Cost Estimator Page Contract` in [`frontend/e2e/pages/dashboard.spec.ts`](../../frontend/e2e/pages/dashboard.spec.ts)
