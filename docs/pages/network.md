# Network & ASN Health (`/network`)

Client-network quality for one service: an animated ASN/geo health map, KPI cards, edge transport metrics, PoP health, ASN and metro leaderboards, an ASN health-over-time heatmap, RTT breakdowns and shielding analysis.

Source: [`frontend/app/network/`](../../frontend/app/network/) (`page.tsx` re-exports `_sections/NetworkClient.tsx`, `NetworkKpiGrid.tsx`, `NetworkLeaderboardsSection.tsx`, `NetworkLeaderboardsAndQuality.tsx`, `TransportSection.tsx`, `TransportAndShielding.tsx`, `shieldingColumns.tsx`, `shieldingConfig.ts`, `NetworkHelp.tsx`), [`frontend/components/network/PopHealthHeatmap.tsx`](../../frontend/components/network/PopHealthHeatmap.tsx) and the map in [`frontend/components/Map/`](../../frontend/components/Map/). Built on `ReportLayout`; not SSR-seeded.

## URL parameters

Shared range and filter parameters (see [dashboard.md](dashboard.md)) plus component state for `map_asn`, `region_country` (default `US`), and `SHIELDING_MIN_REQUESTS_DEFAULT = 10` (`No minimum, 10, 30, 50, 100` in `shieldingConfig.ts`).

## Panels

- **Network map** with metric selector, time-bucket animation and ASN selector.
- **KPI grid** (`NetworkKpiGrid`): Global Health, Avg RTT, Worst ASN, Worst Region. Renders `ApproxBadge` when `data._approx === true`.
- **Transport** (`/api/network/bundle`, section `transport`, `TransportSection.tsx`): TCP RTT (p50 / p95), TCP Retransmissions, Packet Loss, Delivery Rate, Transport Protocol Share. Renders `ApproxBadge` when `transport._approx === true` (set by both High-Scale `get_transport_metrics` and Cloud summaries). If the log format lacks the needed fields the response lists `missing_fields` and the section says so.

  In Cloud, TCP Retransmissions shows `—` unless every selected request has proven `retrans` capture and a numeric sample. Captured zeros remain `0.00%`. Historical or mixed-coverage ranges stay unknown, regardless of the current log settings. Summaries retain the numeric sample count in transport `count`; older summaries without that count cannot prove coverage. Hour/day compaction and fresh raw tails preserve the same rule.

  New log formats record the direct-edge TCP retransmission counter at log time, including zero. Fastly measures [`client.socket.tcpi_delta_retrans`](https://www.fastly.com/documentation/reference/vcl/variables/client-connection/client-socket-tcpi-delta-retrans/) from request start to the current phase; `vcl_recv` is too early to measure response retransmissions. The existing forwarded edge header and its precedence on shield/other hops are unchanged. QUIC, unavailable counters, and historical nulls remain unknown, so a mixed TCP/QUIC range does not produce a misleading TCP percentage. Regenerate and apply an existing endpoint's log format to capture new zero samples; this does not repair historical data.
- **PoP health heatmap** (`PopHealthHeatmap.tsx`, fed via `POST /api/network/bundle` `pop_health` section; standalone `useServiceQuery` removed): renders `ApproxBadge` when `_component_observations.pop_health._approx === true` (or `bundleQuery.data._approx === true`) on High-Scale, and `approxMark`/`boundMark` from `_component_observations.pop_health.rollup` (falling back to `health.rollup`) on Cloud summaries.
- **ASN Health Score over Time** heatmap, **ASN Performance Leaderboard**, **Metro / Region Leaderboard**.
- **Network Quality**: Avg RTT by Country / ASN / Region (country selectable, default `US`) / POP, and an RTT vs TTFB scatter. Clicking a bar adds the matching filter.
- **Shielding Analysis** and Edge-to-Shield transit map, with a selectable minimum-request threshold (`SHIELDING_MIN_REQUESTS_DEFAULT = 10` in the UI, `min_requests = 30` backend/help default); rows below the threshold are not graded.
- If the health response has `available: false`, the page shows "Network Metrics Unavailable" with the server's `reason`.

## Roles

| Role | Access |
|---|---|
| Admin | Full. |
| Analyst (remote share) | Read-only. `/api/network-health`, `/api/network-quality` and `/api/network/` are in the analyst POST allowlist; time window clamped to the invite; IP masking per invite. |

## Backend

Routes in [`backend/routers/network.py`](../../backend/routers/network.py), models in [`backend/models/analytics/network.py`](../../backend/models/analytics/network.py).

- `POST /api/network/bundle` (`NetworkBundleResponse`, **primary page call**): `NetworkClient.tsx` freezes `bundleDefaults` (`bucketSeconds`, `regionCountry`) per scope/range/filters so changing `animBucketSeconds`, `mapAsn`, or `regionCountry` only triggers `mapQuery` or `qualityQuery` rather than refetching the bundle.
  - High-Scale (`!cloudMode`): 1 `POST /api/network/bundle` (`summary`, `leaderboard`, `metro_leaderboard`, `heatmap`, `buckets`, `cities`, `map_buckets`, `pop_health`, `quality`, `transport`, `shielding_analysis`), plus `POST /api/network-health` (`NETWORK_MAP_SECTIONS = ['cities', 'map_buckets']`, reusing `bundleQuery.data.health.buckets`) when `mapAsn !== 'all' || mapBucketChanged`, and `POST /api/network-quality` when `qualityRegionChanged`.
  - Cloud filtered: `POST /api/network/bundle` (without shielding), lazy `shieldingQuery` (`POST /api/network-health`, `useInViewOnce`, `rootMargin: '600px'`), `mapQuery` when `mapAsn !== 'all' || mapBucketChanged`, and `qualityQuery` when `qualityRegionChanged`.
  - Cloud unfiltered (`rollupFirst`): `POST /api/network/bundle` (core + `pop_health` + `transport`) + `mapQuery` (`POST /api/network-health` with `cities`, `map_buckets`) + `qualityQuery` (`POST /api/network-quality`) + lazy `shieldingQuery`.
- `POST /api/network-health` (`NetworkHealthResponse`): request `metric` (default `health_score`), `bucket_seconds`, `top_n`, `map_asn`, `sections`, plus range fields (`health`, `summary`, `heatmap`, `buckets`, `leaderboard`, `metro_leaderboard`, `cities`, `map_buckets`, `shielding_analysis`, `quality`, `pop_health`, `transport`).
- `POST /api/network-quality` (`NetworkQualityResponse`): `by_country`, `by_asn`, `by_region`, `by_pop`, `scatter`; request `region_country`. Cloud-internal `quality_parts` (`throughput`, `region`, `asn_client`) with `quality_asns` returns only `{ quality_parts }`, for the summary fallback below.
- `GET /api/network/pop-health` and `GET /api/network/bundle` have been removed from `backend/routers/network.py` (along with `PopHealthHeatmap`'s standalone `useServiceQuery`).

ASN names come from the PostgreSQL `asn_names` table via `enrich_asn_labels` on High-Scale (or bundled JSON lookup in Cloud); unresolved ASNs display as `AS<number>`. The ClickHouse reader ([`backend/high_scale/network.py`](../../backend/high_scale/network.py)) reads `request_facts` with `_network_sample_stride` sampling from 6 hours upward (every 5th row at 6 h, 20th at 12 h, 50th at 2 days, 100th at 7 days, 500th at 14 days, 1,000th at 20 days; skipped for `<= 24 h` windows estimated at `<= 1.5M` rows via `_hs_window_small_enough_for_exact`), `network_minute_dimensions` (with `_network_dim_sample_stride` from >7 days upward: 5x >7d, 10x at 14d, 20x at 20d) for PoP health and the quality tables, and `request_aggregates_1h` / `request_aggregates` only for the unfiltered top-ASN list. PoP health also preserves PoPs present in `network_minute_dimensions` even if missed by a sampled `request_facts` pass.

## Cloud

Cloud answers unfiltered reads from the v3 summaries when it can, without loading raw Parquet: the core health call (`/api/network-health` with `summary`, `leaderboard`, `metro_leaderboard`, `heatmap` and `buckets`), the all-ASN map (`cities`, `map_buckets` with `map_asn` unset or `all`), `/api/network-quality`, and a `/api/network/bundle` that asks only for the core health sections, `pop_health` and `transport`. Quantiles and health scores from summaries are approximate; PoP cache hit rate is a lower bound. The transport card's requests, bytes, packet loss, delivery rate and protocol shares come exactly from the summaries' `transport` rows and its TCP RTT percentiles from their RTT histogram, so the card shows `Approximate`; if protocols were cut to a top K, their counts are lower bounds. Summaries written before the `transport` rows existed can't answer transport. If the summaries can't answer, the read falls back to the raw scan.

Microcube (`/api/microcube`, `microcube.ts`) and `filtered_rollups` (`NETWORK_FILTERED_SUMMARY_SPEC` in `network-rollup.ts`) have been removed, so any filtered `/network` request runs raw DuckDB scans.

The map comes from the summaries' `series5` `city` rows (the top 200 cities by requests per window and hour bundle, 50 per day bundle): requests, loss and 5xx shares are exact, coordinates are each cell's average, and RTT medians and health scores come from histograms (≈). Cities outside the top K are missing from the map. Quality comes from the summary's country, ASN, protocol and PoP rows plus its `quality` rows (average throughput, the per-country region table and the client-only ASN loss and RTT variance). Its counts, averages and shares are exact. The RTT vs TTFB scatter is a hashed sample of the summaries' rows (≈), and tables cut to a top K are lower bounds (≥). Two figures differ from raw: rows with an empty PoP fall into the `Unknown` PoP bar instead of their own, and an ASN with several AS names is one row under its smallest name.

Summaries written before the map and `quality` rows (for up to a day after an upgrade on the default range) fall back per section; `networkScanColumns` (`frontend/lib/cloud-engine/network.ts`) projects the shared `NETWORK_SCAN_COLUMNS` superset plus any dynamic filter columns so concurrent `/network` requests share one `file.scopedKey` and DuckDB registration.

Unfiltered shielding is answered from the summaries' `shield_routes` rows (`canServeHealthFromRollup`, `shieldingFromRollup`), an approximate join within each summary window, and falls back to raw when summaries lack those rows. Everything else reads raw Parquet in local DuckDB: any filtered read and the map for one ASN, using `NETWORK_SCAN_COLUMNS` plus filtered fields. When a raw scan exceeds the single-load browser budget (`64 MiB` / `256` files), `handleNetworkRequestChunked` (`network.ts`, `streamCloudRange`) streams and merges disjoint chunks across the full requested range instead of narrowing.

## Widgets and data

One row per data request the page makes. "Cloud" is the in-browser engine (`frontend/lib/cloud-engine/`); "summaries" are the v3 summary bundles written at ingest; "raw scan" is a DuckDB-WASM read of Parquet under the single-load browser scan limit (64 MiB, 256 files). Over-limit raw scans stream disjoint chunks via `handleNetworkRequestChunked` (`streamCloudRange`) and merge results across the full range rather than narrowing.

| Widget | Request | Data needed | High-Scale source | Cloud source, unfiltered | Cloud when filtered or over the scan limit |
|---|---|---|---|---|---|
| KPI grid, ASN health heatmap, ASN leaderboard, Metro leaderboard | `POST /api/network/bundle` (`bundleQuery`, `NetworkClient.tsx`, using frozen `bundleDefaults`) | Per country, ASN and metro, per time bucket: RTT median and percentiles, average loss, 5xx share, health score | `backend/high_scale/network.py` `network_health`: `request_facts`, stride-sampled on longer ranges; the unfiltered top-ASN list comes from `request_aggregates_1h` / `request_aggregates` | Summaries (`dims`, `series5`) through `networkHealthFromRollup` (`network-rollup.ts`) | Raw scan (`queryNetworkHealth`, `NETWORK_SCAN_COLUMNS` plus filter columns); streams chunks via `handleNetworkRequestChunked` when over the single-load limit |
| Transport card | Same bundle, `transport` section | Overall protocol share, RTT percentiles, retransmissions, loss, delivery rate | `get_transport_metrics`: `request_facts`, stride-sampled (`_approx` set when sampled) | `transport` summary rows; RTT percentiles from a histogram, marked approximate | Raw scan (`queryNetworkTransport`); chunked via `handleNetworkRequestChunked` when over the single-load limit |
| PoP health heatmap | Same bundle, `pop_health` section | Per PoP: requests, errors, median RTT, p95 TTFB, cache hit rate | `get_pop_health`: `network_minute_dimensions` (`_network_dim_sample_stride` >7d) or `request_facts` | `dims/pop` rows; cache hit rate is a lower bound | Raw scan (`queryPopHealth`); chunked via `handleNetworkRequestChunked` when over the single-load limit |
| Map | All ASNs, Cloud unfiltered: `POST /api/network-health` with `cities`, `map_buckets` (`mapQuery`, reusing bundle `buckets`). Filtered or High-Scale: part of the bundle unless `mapAsn !== 'all'` or `animBucketSeconds` changed (`mapQuery`) | Per time bucket and city (and ASN): coordinates, RTT median, loss, 5xx | `network_health` map path: `request_facts`, stride-sampled | `series5/city` rows, top 200 cities per window (50 in day bundles); cities outside the cap are missing | Raw scan (`queryNetworkBuckets`), chunked via `handleNetworkRequestChunked` when over the single-load limit |
| Shielding table and Edge-to-Shield map | Cloud: `POST /api/network-health` with `shielding_analysis`, started when scrolled near. High-Scale: part of the bundle | Per edge and shield pair: requests, median overhead, anomaly flag | `_shielding_analysis`: self-join of `request_facts` on parent request ID | `shield_routes` summary rows (`shieldingFromRollup`), approximate; raw when summaries lack them | Raw scan (`queryNetworkShielding`), chunked via `handleNetworkRequestChunked` when over the single-load limit |
| Quality tables and RTT vs TTFB scatter | Cloud unfiltered: `POST /api/network-quality` (`qualityQuery`). Filtered or High-Scale: `quality` section of the bundle unless `regionCountry` changed (`qualityQuery`) | Per country, ASN, region and PoP: throughput, RTT, retransmission rate; a scatter sample | `network_quality`: `network_minute_dimensions` (`_network_dim_sample_stride` >7d) for country, ASN and PoP; `request_facts` for region and scatter | `dims`, `quality` and `sample` rows (`qualityFromRollup`); parts summaries lack are read raw for only those columns | Raw scan (`queryNetworkQuality`), chunked via `handleNetworkRequestChunked` when over the single-load limit |

## Tests

- Backend: [`tests/routers/test_analytics_routers.py`](../../tests/routers/test_analytics_routers.py), [`tests/high_scale/test_query_service.py`](../../tests/high_scale/test_query_service.py), [`tests/high_scale/test_network_parity.py`](../../tests/high_scale/test_network_parity.py)
- Frontend / Cloud: [`frontend/__tests__/components/Map/NetworkMap.test.tsx`](../../frontend/__tests__/components/Map/NetworkMap.test.tsx), [`frontend/__tests__/components/NetworkRollup.test.tsx`](../../frontend/__tests__/components/NetworkRollup.test.tsx), [`frontend/lib/cloud-engine/network.test.ts`](../../frontend/lib/cloud-engine/network.test.ts), [`frontend/lib/cloud-engine/network-rollup.test.ts`](../../frontend/lib/cloud-engine/network-rollup.test.ts)
- E2E: `Network Page Contract` in [`frontend/e2e/pages/dashboard.spec.ts`](../../frontend/e2e/pages/dashboard.spec.ts)
