# Streaming (`/streaming`)

Fleet-level video Quality-of-Experience analytics built from Common Media Client Data (CMCD v1/v2) that players attach to requests. The per-session companion is [sessions-stream.md](sessions-stream.md).

Source: [`frontend/app/streaming/`](../../frontend/app/streaming/): `page.tsx` is a server wrapper that prefetches and dehydrates the default aggregates on High-Scale (only when the response is `available` and `has_data`); `_sections/StreamingClient.tsx`, `StreamingChartsGrid.tsx`, `StreamingSecondaryCharts.tsx`, `StreamingConstants.tsx`.

## Availability

Metrics come from the `cmcd_*` log fields the generated edge VCL extracts (`cmcd_sid`, `cmcd_br`, `cmcd_bl`, `cmcd_bs`, `cmcd_mtp`, `cmcd_ot`, ...). The sidebar entry is shown only when the active service's schema contains `cmcd_sid` (`requiresCmcd` in `AppLayout`). If the response says `available: false` the page shows "CMCD data not available" and points at Admin settings. CMCD settings and VCL snippets are read and updated through `/api/services/{service_id}/logging-settings` and `/logging-settings/update` ([`backend/routers/services/vcl.py`](../../backend/routers/services/vcl.py), VCL in [`backend/provision/cmcd_fields.py`](../../backend/provision/cmcd_fields.py)). CMCD booleans are encoded as bare keys in v1 and `key=?1` in v2, so the service's version setting decides which form is parsed.

## Panels

- Headline cards: Total Sessions, Peak Viewers, Avg Duration, Rebuffer Rate, Avg Bitrate, Avg Buffer, Median Throughput.
- Charts and tables: Active Viewers, Session Starts, Buffer Health (buffer length plus starvation rate), Bitrate & Quality, ABR Bitrate Ladder (`bitrate_ladder`), Stream Type (Live vs VOD) (`stream_type_dist`), Measured Throughput, Startup Requests, Top Content, Session Duration, Object Type Distribution, Streaming Formats (`streaming_format_dist`), Rebuffer Rate by Country, Rebuffer Rate by ASN, plus an **Inspect Streaming Sessions** link to `/sessions?streaming=true`.
- Each card has its own loading and error state; a failed query does not blank the page. Zooming a time-series chart writes the global range. The primary `cmcdQuery` refetches every 30 seconds (`staleTime` 30 s) and cancels `cmcd` queries on unmount, while the lazy `extendedQuery` (`bitrate_ladder`, `stream_type_dist`) does not poll (`refetchInterval: false`).

Global range and filters apply plus `bucket_seconds` (default `300`) and `top_n` (default `30`), synced via `nuqs` (`StreamingClient.tsx`).

## Roles

| Role | Access |
|---|---|
| Admin | All sections. |
| Analyst (remote share) | Read-only; `/api/cmcd/` is in the analyst POST allowlist; window clamped to the invite. CMCD enable/disable under `/api/services/...` is not an analyst-reachable write. |

## Backend

`POST /api/cmcd/aggregates` ([`backend/routers/performance.py`](../../backend/routers/performance.py), models in [`backend/models/analytics/cmcd.py`](../../backend/models/analytics/cmcd.py)): `CmcdRequest` with `filters`, `bucket_seconds` (page sends 300), `top_n` (page sends 30), range fields, and optional `sections` from `overview`, `sessions_ts`, `buffer_health_ts`, `bitrate_ts`, `throughput_ts`, `top_content`, `rebuffer_by_country`, `rebuffer_by_asn`, `object_type_dist`, `streaming_format_dist`, `bitrate_ladder`, `stream_type_dist`, `startup_ts`, `session_duration_dist`. Returns `CmcdAggregatesResponse` (`available`, `has_data`, each section, `_approx`, `_approx_note`). Average session duration includes zero-duration sessions; no sessions returns `null`, while sessions that are all zero-duration return `0`.

If any part of the selected range lacks session ID coverage, the page shows dashes for session counts, duration and session-based rebuffer rates. It omits the session charts and country/ASN breakdowns. Request counts, bitrate, buffer length and the percentage of requests that reported starvation still use all matching CMCD requests. Cloud distinguishes a captured but empty ID from missing coverage using source markers in raw files and `dim_totals` in summaries.

- **High-Scale:** The ClickHouse reader ([`backend/high_scale/cmcd.py`](../../backend/high_scale/cmcd.py)) computes the requested sections over `cmcd_projection_facts`. For >= 24 h windows it applies session-hash sampling (`_cmcd_sample_stride`: 4/8/10/20) and automatically retries unsampled (`allow_sampling=False`) when a CMCD request lacks a session ID or sampled results are sparse (`events == 0`, `sessions < 10`, or `peak_viewers < 5`). `_approx_note` discloses active sampling; throughput percentiles use approximate quantiles in both editions, and Cloud rollups reconstruct them from histograms.
- **Cloud Serverless:** [`frontend/lib/cloud-engine/cmcd.ts`](../../frontend/lib/cloud-engine/cmcd.ts) and [`cmcd-rollup.ts`](../../frontend/lib/cloud-engine/cmcd-rollup.ts) serve unfiltered ranges with `bucket_seconds >= 300` from `cmcd_summary` bundles (`cmcdRollupEligible`, falling back to raw Parquet above 250 files or `64 MiB`), while `bitrate_ladder` and `stream_type_dist` (`CMCD_RESIDUAL_SECTIONS`) load lazily via `useInViewOnce` (`extendedQuery`, `refetchInterval: false`) over raw Parquet with `requireAnyColumns: CMCD_REQUIRED_ANY_COLUMNS` (`256` files / `64 MiB` single-load budget). Legacy scalar filter params (`filter_sf`, `filter_ot`, `filter_st`, `filter_cid`) were removed from `cmcd.ts` and `adapter.ts`; standard `filters` are used instead. Over-budget raw scans stream and merge chunks via `queryCmcdAggregatesChunked` (`streamCloudRange`) across the full range rather than narrowing.

## Widgets and data

One row per data request the page makes. "Cloud" is the in-browser engine (`frontend/lib/cloud-engine/`); "summaries" are the v3 summary bundles written at ingest; "raw scan" is a DuckDB-WASM read of Parquet under the single-load browser scan limit (64 MiB, 256 files). Over-limit raw scans stream disjoint chunks via `queryCmcdAggregatesChunked` (`streamCloudRange`) and merge results across the full range rather than narrowing.

| Widget | Request | Data needed | High-Scale source | Cloud source, unfiltered | Cloud when filtered or over the scan limit |
|---|---|---|---|---|---|
| Headline cards, time-series charts, Top Content, Session Duration, Object Type, Streaming Formats, Rebuffer by Country and ASN, Streaming Telemetry | `POST /api/cmcd/aggregates` (`StreamingClient.tsx`), refetched every 30 s | Per time bucket, content ID, country, ASN, object type and format: sessions, rebuffer share, bitrate, buffer length, throughput percentiles, startup time | `backend/high_scale/cmcd.py`: `cmcd_projection_facts`; filters other than country and ASN switch the query to `request_facts`. Stride-sampled on longer ranges | `cmcd_summary` bundles (`cmcd-rollup.ts`) when unfiltered and the bucket is at least 300 s; session counts are estimates | Projected raw scan (`cmcdScanColumns`); streams and merges chunks via `queryCmcdAggregatesChunked` when over the single-load limit |
| ABR Bitrate Ladder, Stream Type (Live vs VOD) | The same route (`extendedQuery`) with the sections the first response listed as `partial_sections`, started when scrolled near (`refetchInterval: false`) | Counts per bitrate and stream type | In the first response | Not in summaries: always a projected raw scan | Streams and merges chunks via `queryCmcdAggregatesChunked` when over the single-load limit |

## Tests

- Frontend / Cloud: [`frontend/__tests__/app/usage-sessions-streaming.test.tsx`](../../frontend/__tests__/app/usage-sessions-streaming.test.tsx), [`frontend/lib/cloud-engine/cmcd.test.ts`](../../frontend/lib/cloud-engine/cmcd.test.ts)
- Backend: [`tests/high_scale/test_cmcd_rum_clickhouse.py`](../../tests/high_scale/test_cmcd_rum_clickhouse.py)
- E2E: `Streaming (CMCD) Page Contract` in [`frontend/e2e/pages/dashboard.spec.ts`](../../frontend/e2e/pages/dashboard.spec.ts) (populated render, not-available state, accessibility and layout stability on a warm reload). The e2e dataset has no CMCD columns, so the isolated contract backend ([`scripts/run_contract_backend.py`](../../scripts/run_contract_backend.py)) serves a per-browser fixture when `CONTRACT_STREAMING_FIXTURES=1`.
