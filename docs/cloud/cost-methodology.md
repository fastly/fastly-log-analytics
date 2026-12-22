# Cost methodology

How this install reports and estimates cost. Admins see it on `/usage`, which also embeds the calculator as the Cost Estimator; there is no separate public calculator page. **Usage is not an invoice.** Fastly bills by contract, and nothing here calls a Fastly billing API.

## Measured vs. estimated

Every figure on `/usage` is labelled.

| Figure | Label | Source |
|---|---|---|
| Class A / Class B / CDN-hit operation counts | measured | `fos_usage` rows recorded at the S3 and `/fos` chokepoints |
| Dollars for those operations | estimated | `est_cost_usd`, priced at the `UsageLogging` rates |
| CDN hit ratio on `/fos` reads | measured | `fos_usage` GETs by `cdn_cache` |
| Compute requests and vCPU ms by route and cron kind | measured | `api_telemetry` and `cron_runs` (`vcpu_ms`) |
| Billed excess Compute vCPU ms | estimated | per-execution excess CPU above `compute_vcpu_free_ms_per_request`, rounded to the nearest `compute_vcpu_rounding_ms` |
| KV and Cache API operations | measured counts | not priced |
| Storage by dataset | estimated | storage ledger (below) |
| Retention lag | measured | time since the last completed retention sweep |

The **Estimated Incurred Cost** card prices every product the install uses: FOS storage and operations, delivery (every request and byte Fastly bills on the front VCL service, its own `/_tick` and `/_flush` health probes included, plus Compute bandwidth; logged `/fos/...` file deliveries stand in only when the front service wasn't read), Compute requests and vCPU on both the app and worker services, KV Class A/B operations, Secret Store secrets and Config Store ($0, package entitlement). Delivery, Compute, KV and secrets figures come from Fastly Platform Metrics (admin only), from the same read for the page's range as the Compute charts; when it fails, or the range is longer than its 31-day limit, Compute and delivery fall back to logged values and KV and secrets show n/a. Secrets are priced over the page's range. Compute vCPU is priced per Compute execution using the contract CPU terms (`round(max(0, vcpu_ms_per_request - compute_vcpu_free_ms_per_request) / compute_vcpu_rounding_ms) × compute_vcpu_rounding_ms`, charged at `compute_vcpu_excess_rate_per_second / 1000` per excess ms); for logged telemetry, idle clock ticks (`idle_ticks` / `idle_vcpu_ms`) and active cron/worker executions are evaluated separately so sub-20 ms idle ticks do not dilute active conversion or maintenance runs. KV storage size and Cache API operations are not priced.

The card's **Compute & vCPU** row and the `/usage` Compute Requests and Compute vCPU charts show Platform Metrics' `compute_requests`, `compute_execution_time_ms` and `compute_request_time_billed_ms` for the app and worker services. `compute-billing` returns these as hourly `<field>_buckets` alongside the totals. The row falls back to the logged `compute_requests` / `compute_vcpu_ms`, labelled "logged". The logged figures count Compute executions. Each `compute_api` row is one request (or the file reads it folded in) with its own vCPU. Stage rows share their root's `run_id` prefix (`<root>-<cron_kind>`): a clock tick or `/_flush` root is one app-service request carrying its tick stages' `vcpu_ms`, while a manual run's tick stages ran inside its `/api/cron-runs/trigger` request, whose `compute_api` row already holds their vCPU. Each root's worker side adds `worker_executions` and compaction `passes` as requests, and the maintenance and compaction stage rows' `vcpu_ms` plus `worker_vcpu_ms` as vCPU. Idle execution counts and vCPU come from `cron_runs`; retired `cron_ticks` files remain readable as history but are not part of current accounting.

## Rates

`UsageLogging` (`compute/cloud/src/auth/settings.rs:7`) is the single source of rates; defaults are list/contract price: Class A $0.0025 per 1,000 ($2.50 per million), Class B $0.004 per 10,000 ($0.40 per million), storage $0.02/GB-month, egress $0.12/GB, CDN requests $0.01 per 10k, Compute $0.50 per million requests plus contract CPU terms (`compute_vcpu_free_ms_per_request = 20` ms included per request, `compute_vcpu_excess_rate_per_second = $0.00005`/s on excess CPU—equivalent to $0.05 per million excess ms—and `compute_vcpu_rounding_ms = 10` ms nearest-increment rounding per request), KV Class A $6.50 and Class B $0.55 per million, secrets $5/month each, `min_billed_days` 30. Account-level free tiers (first 1M CDN requests, first 10 secrets) are not subtracted, while the per-request Compute CPU allowance (`compute_vcpu_free_ms_per_request`) and nearest-increment rounding (`compute_vcpu_rounding_ms`) are applied per Compute request in both `/usage` and its Cost Estimator. Recording is on by default; when `enabled` is false `fos_usage` is not recorded and `/usage` says how to turn it on. The calculator works per million operations, so two helpers turn per-1k and per-10k rates into per-million (`perThousandToPerMillion` and `perTenThousandToPerMillion`, `frontend/lib/cloud-engine/usage/summary.ts:801-807`).

## Operation classes

PUT, LIST, DELETE and `DeleteObjects` are Class A. GET and HEAD are Class B. A CDN hit costs no Object Storage operation, and a MISS through `/fos` costs one Class B. Retention and compaction deletes and LISTs therefore cost Class A even though they remove data.

## Storage ledger and minimum billing

There is no recursive storage walk. Live object sizes come from the last `storage_reconcile` snapshot plus newly written ingest manifests since that snapshot (`liveSinceSnapshot`). Both active and deleted objects are integrated over `max(deleted_at, created_at + 30d)` (`StorageBillingInterval`, aligning with [`docs/pages/usage-and-cost.md`](../pages/usage-and-cost.md#panels)) to compute incurred 30-day minimum-billed GB-hours. Deletions known only from `fos_usage` carry no creation time and are billed for 30 days from deletion, except retention deletions, which are dated from the deleted key's date partition so expired files are not billed a second month. Because the [Fastly Object Storage lifecycle policy](https://www.fastly.com/documentation/guides/platform/object-storage/bucket-lifecycle-management/) bills a minimum storage duration of 30 days per object, a compacted-away hourly file still incurs that 30-day minimum, so compaction cuts operations and listing cost rather than short-term storage charges.

## Shield trade-off

Every `fla` execution runs at the IAD shield. That adds latency for far-away callers but concentrates cache lookups and collapses CDN fills, which lowers Class B reads. The effect is visible as the CDN hit ratio.

## Overhead of the logging system itself

A quiet install (defaults) adds roughly 93 Class A and 168 Class B operations a day, about $0.00030/day at list price (FOS operations only), plus retention LIST and delete batches at $0.0000025 each. Storage and egress follow the formulas above. `/usage` shows the measured figures under "Logging overhead" (calls from `log_flush`, `log_compact` and `retention_sweep`).

## Calculator

`/usage` embeds it as the Cost Estimator (`frontend/components/CostCalculator/CloudCostCalculator.tsx`, model `frontend/lib/cloud-engine/usage/estimate.ts`). Like FLA, it extrapolates a month from the logged service's traffic and logging settings rather than pricing hand-entered monthly quantities. Logged lines a day are requests (or edge requests when edge-only) × sample rate; raw files a day are the expected files when those lines spread over `filesPerPeriod` writing nodes each period, `P × N × (1 − e^(−L/P/N))`. Each product's monthly cost is 30 × (fixed per day + per raw file × files + per 1,000 lines × lines). The breakdown shows one line per Fastly product (Object Storage, CDN delivery, Compute, KV Store, Secret Store, Config Store) with its components; the features below add their usage to those products rather than appearing as lines, and `Estimate.featureUsd` keeps each feature's cost across products. Every Compute vCPU component (app fixed, worker conversion, summary bundles, split raw files, relayed fan-out, RUM and compaction) is priced per execution using the contract CPU formula: divide daily vCPU ms by the line's daily execution count, subtract `compute_vcpu_free_ms_per_request` (20 ms default), round excess ms to the nearest `compute_vcpu_rounding_ms` (10 ms default), multiply by daily executions × 30 days, and price at `compute_vcpu_excess_rate_per_second / 1000`. Admins get the install's measured values: traffic from the stats API over the last 3 complete UTC days (`/api/admin/usage/logged-traffic`), and unit costs from up to 7 days of Compute billing (divided by the hours Fastly actually reported), `ingest_files` (compacted days read from their [billing summaries](crons/log-compact.md#billing-rollup)), `request_ingest` cron runs, `fos_usage` and the latest storage reconcile. Billed KV operations are split into a per-file default and a fixed remainder, because those operations are not logged per caller. Front CDN requests are the logged file reads plus the front clock probes, modelled rather than measured because billed totals hold whatever interval the window ran at: `fla_clock` every `clockIntervalS` seconds (`2×` the shortest of the request and RUM log periods, 1–120 s, the interval reconcile sets) plus `fla_flush` every 240 s (`FLUSH_CLOCK_INTERVAL_S`) across `clockProbeSources` POPs (53 by default), each `clockProbeBytes` (2 KB) delivered. Editing a log period changes the probe cost. See [`docs/pages/usage-and-cost.md`](../pages/usage-and-cost.md).

### Summary bundles (always on)

The ingest worker writes one summary Parquet next to each window file, and a maintenance stage merges a closed hour's summaries into an hour bundle and hours into a day bundle. The calculator prices them on their own "Summary bundles" line:

- **Window files a day** `W = window_files_per_file × F`. It is measured as `request_ingest` runs' `parquet_files_written` ÷ converted raw files; the default 0.125 is one window file per worker execution at the reference install's measured 0.125 worker requests per raw file.
- **Class A:** one PUT per window summary, 24 hour bundles and 1 day bundle a day (`W + 25`).
- **Class B and front requests:** the hour bundles read every window summary through `/fos`, and the day bundle reads 24 hour bundles (`W + 24`), each counted as a front request and a Class B miss.
- **Storage:** `S(L/W) × W + 24 × S(L/24) + S(L)` bytes a day, retained like the request logs (`max(retention, min billed days)`), where `S(r) = 23 KB + ceiling × r / (r + 2,600)`.
  - The 23 KB footer, the 2,600-row half point and the 380 KB default ceiling are a fit on a native ZSTD(1) run of the summary v2 `write_summary` over 1–40,000 synthetic rows with about 30 fields (23 KB at 1 row, 39 KB at 100, 128 KB at 1,000, 223 KB at 5,000, 310 KB at 20,000 and 359 KB at 40,000).
  - Summary v3 adds latency histograms, city/proto/ASN groups, 5-minute series and a row sample, and its p=12 HyperLogLog++ sketches are sparse (a few bytes per distinct IP) up to 1,024 entries and 4,099 B dense above. On `compute/cloud/tests/summary_bench.rs`'s synthetic 800-row windows it writes 179 KB per window (v2: 95 KB) and 941 KB per hour bundle (v2: 254 KB), which keeps 4x top-value candidates so day bundles rank from the same margin; a day bundle is 660 KB (v2: 259 KB). The defaults above are not yet refitted for v3. The `transport`, `origin` and `urls` rows and the `series5` origin rows (for /network transport, /origin and the /performance rankings) take that to 201 KB per window, 1,063 KB per hour bundle and 699 KB per day bundle, and the bench's window write from 6.6 ms to 7.8 ms. The `series5` city and `quality` rows (for the /network map and quality) take it to 203 KB per window, 1,105 KB per hour bundle and 703 KB per day bundle; on one machine the window write went from 8.2 to 8.4 ms, the hour merge stayed near 160 ms and the day merge rose from 239 to 290 ms. The /security and /fastly-value rows (`header_ip`, `bot_ua`, `tls_fp`, `value`, `proxy` and the referrer-stem field) were added together with dropping the distinct-IP sketches nothing read, which kept only those of `tls_ciphers_sha` and the referrer stem. Measured back to back (medians of 3 runs on a busy machine), that took the window summary from 209 to 191 KB, the hour bundle from 1,171 to 772 KB and the day bundle from 777 to 381 KB. The window write went from 8.6 to 9.0 ms, the hour merge from 163 to 162 ms and the day merge from 274 to 234 ms.
  - High-cardinality services can reach a few MB per window. The worst case is 42 fields × 2,000 top values plus 42 × 500 HyperLogLog sketches; a field's sketches split its rows between them, so together they hold at most one sparse entry per IP row, and only a value with over 1,024 distinct IPs goes dense. The ceiling is an editable unit.
  - Hour and day bundles keep 500 values per field, so the same curve over-states them.
- **Worker CPU:** `summary_vcpu_ms_per_1k_lines × L / 1000` total daily vCPU ms across `W` window-summary executions, priced per execution with the contract CPU allowance (`compute_vcpu_free_ms_per_request`) and nearest-increment rounding (`compute_vcpu_rounding_ms`). A baseline benchmark of 34 `request_ingest` runs (267,300 rows) measured 79.7 ms per 1,000 rows out of 228.7 ms total worker CPU per 1,000 rows (~149 ms remainder); subsequent inline-summary tuning sets the default model assumptions to 32 ms for summaries and 64 ms for other worker work. The measured prefill partitions the billed worker total: subtract the estimated summary share, capped at that total, before pricing the worker line. It does not add the summary share to an already inclusive bill; the summary share remains labelled as an assumption.
- **Maintenance CPU and repeated partial I/O:** these belong to the existing fixed daily inputs, not the worker's per-row rate. Observed `summary_bundle` runs spent 197–795 ms of `elapsed_vcpu_ms()` per turn, independently of wall time, and repeatedly rewrote 426–491 KB partials. The default adds a busy-backlog allowance of 720 turns/day (one per 120 s): 795 ms vCPU (the observed maximum of 197–795 ms, not a mean), two LISTs, one partial PUT, one delete, one additional partial GET/front request and 500 KB delivered per turn. Source-window reads and completed-bundle writes remain in the summary formulas above. App execution count is unchanged because maintenance runs inside an already counted clock tick.
  - This adds 572,400 vCPU ms, 2,880 Class A operations, 720 Class B misses/front requests and 0.36 GB delivered per day. At list rates it adds about $2.40/month before partial storage. Measured app billing and FOS fixed-operation totals replace these defaults; maintenance is not added again to those inclusive totals.
  - Replaced partials still incur Object Storage's minimum duration. The editable `Partial bundles rewritten (GB/day)` starts at 0.36 GB/day and adds `0.36 × min_billed_days` GB-months to summaries in the Cost Estimator, not telemetry. At 30 days this adds $0.216/month. It stays a planning allowance for the forward-looking Cost Estimator even when live `/usage` integrates historical minimum-billed intervals from storage telemetry.
  - These assumptions budget backlog cost rather than guaranteeing convergence under Fastly's documented 50 ms per-execution CPU target; operators can reduce the fixed allowances and rewritten-partial input once any initial backlog clears.
  - **Catch-up cadence:** while `summary_bundle` reports work left, the current scheduler sets `MAINT_CATCHUP_S` to **2 seconds** instead of the regular 120-second maintenance interval, and each turn is a stage-worker execution. The figures that follow are a **historical simulation snapshot from the former 30-second catch-up**: `compute/cloud/tests/bundle_convergence.rs` modelled about 18 bundle turns an hour (435 a day, inside the 720 allowance), averaging 803 ms of vCPU (maximum 888 ms), and about 72 maintenance executions an hour instead of 30. Each closed hour was published with all its windows 16–20 minutes after it ended. On the still older 120-second cadence, the same simulation published only 9 of 24 hours. Do not use those execution counts or convergence times to estimate the current 2-second scheduler.
  - **CMCD bundles:** the same turns then bundle CMCD window summaries (about 75 an hour at 22 KB each on the live service). Each closed hour costs its window GETs once (spread over turns, at most `MAX_SOURCES` per execution), one bundle PUT, partial PUTs and deletes, and the LISTs of its window and bundle folders; `bundle_convergence.rs` (`cmcd_summaries_bundle_into_exact_hour_and_open_bundles_in_bounded_executions`) models it. These turns come only when the request bundler did not stop for its budget, so they fit inside the existing 720-turn allowance rather than adding to it. The /streaming read side drops from per-window files (or the raw fallback when those exceed 250) to about one bundle per hour.

### Compaction (optional, off by default)

A closed hour's window files below the target size can be merged. FOS bills every object for at least the minimum billed days, so merged-away sources still cost their full month (adding roughly 100% to Parquet storage at 30-day retention and about 33% at 90 days for a single compaction level). At high request rates window files are already 10–25 MB, so compaction mainly helps low and medium traffic.

The calculator's "Compaction" line uses the per-service setting `compaction = { "mode": "off" | "size_target", "size_target_mb": 64 }`, default `off`. With an admin's measured data, it follows the logged service's setting when `/api/admin/usage/logged-traffic` reports one (`measureEstimate`, `estimate.ts:1037-1062`); otherwise compaction is off. The Cost Estimator has no compaction toggle and never writes the setting.

Each hour holds `W/24` files of `L × parquet_bytes_per_row / W` bytes. `compactionPlan` merges them level by level:

- Each execution models up to 13 small sources within the 32-call HTTP budget (`compaction.rs`: 3 secret reads, state read, lease/job/final read-backs, multipart create/checkpoint/part/complete, and 1 HTTP GET per source; jobs chain up to `MAX_SOURCES = 32` across passes).
- The output stays within the target size and about 250 MB, the heap and 60 s an execution can stream.
- Compacts that are still below the target become sources at the next level, until the hour holds `ceil(hour bytes / target)` files or no two files fit in one output.

Priced on the "Compaction" line, per day:

- **Compute:** one request per dispatch (`COMPACT_IDLE_INTERVAL_S = 1,800` s when idle via `next_check_at`, scaling up to `COMPACT_JOB_INTERVAL_S = 60` s when active files arrive) + one request per execution, plus `compactVcpuMsPerMb` × MB copied across `executionsPerDay` executions (priced per execution after subtracting `compute_vcpu_free_ms_per_request` and rounding excess ms to the nearest `compute_vcpu_rounding_ms`).
  - The default of 22 ms per MB is the pre-summary worker rate (97 ms per 1,000 lines, before the 64 + 32 ms worker+summary split, ÷ 0.194 MB of Parquet per 1,000 lines ≈ 500 ms per MB written) × 0.044.
  - 0.044 is the native ratio, per output MB, of copying encoded column chunks with `append_column` (3.7 ms per MB for 13 × 42 KB sources) to converting and encoding them (83 ms per MB at 300-row windows).
  - Large sources copy at 0.6 ms per MB, so the default is conservative.
- **Class A:** per execution, a multipart create, a complete, one part per 8 MiB of output (`INGEST_LIMITS.partBytes`), and a `DeleteObjects` batch per 1,000 merged-away sources after the reader grace; plus one LIST per closed hour.
- **Class B and front requests:** one source read through `/fos` per source, counted as a miss.
- **KV:** per execution, a queue write and the delete-queue removal (Class A ×2) and the queue read (Class B).
- **Minimum-billed storage:** every merged-away byte, including intermediate compacts, is billed `min_billed_days`: `deleted GB a day × min_billed_days`. The surviving compacts replace the sources' retained bytes, so retention storage is unchanged. One level adds 100% at 30-day retention and 33% at 90 days; each further level adds the same again.
- **Offset:** `parquet hours read per day` (default 24, each closed hour fetched once) × the files each hour no longer has. Each saved `/api/file` read is an app request, a front request and a Class B miss. Panels served by summary bundles don't fetch files, so they don't count.

### RUM (optional, off without pageviews)

The tracker batches every metric and error of a pageview into one `POST /rum-beacon` per flush: a 1.5 s debounce, or immediately on `pagehide`/hidden. Each flush is one lean log line, about 380 raw bytes for nine metrics, where unbatched per-metric beacons with default field groups cost about 1,165 B × 9 lines. The tracker draws once per browser session against `rum.sample_rate` and `rum.error_sample_rate`, and unsampled sessions send nothing. `rum_ingest` runs once per `max(5, rum.log_period)` seconds, independent of the request stream.

Priced on the "RUM" line, per day:

- **Beacons:** `pageviews × sample rate × beacons per pageview`, each a CDN request on the logged service and one raw line. The default is 1 beacon per pageview; long-lived pages flush more than once.
- **Storage:** raw lines × `rumGzBytesPerLine` (default 95, the zstd-compressed positional-array size of a ~380 B line), billed like request raw files; rows (`rumRowsPerLine`, default 6) × `rumParquetBytesPerRow` (default 30), kept `max(rum retention, min billed days)`.
- **Per raw file:** raw RUM files a day use the request formula with the RUM period, priced at the request per-file units (Class A/B, front requests, worker requests, KV).
- **Runs:** one LIST of the raw RUM prefix (Class A) per due run. CPU is the request rate per 1,000 lines.

An admin's prefill sets the period, sample rate and retention from `logging` in `/api/admin/usage/logged-traffic`, and measures rows per line, Parquet bytes per row and pageviews (lines a day ÷ (sample rate × beacons per pageview)) from `rum_ingest` cron runs. Tracker and Faro bundle downloads are not priced; browsers cache them.


### Ingest capacity

The ingest capacity model (`ingestCapacity`, `frontend/lib/cloud-engine/usage/capacity.ts:157`) checks whether request ingest keeps up with the service's average logged traffic. It is a reference planning model rather than a live measurement. The Cost Estimator on `/usage` does not show it: there is no capacity panel. It is exported as `evaluateCapacity` (`capacity.ts:200`, re-exported by the Cloud adapter `frontend/lib/cloud-engine/adapter.ts`) for code and tests; the verdicts and figures below come from the model, not from the UI.

Limits, mirrored from `compute/cloud/src/ingest`:

| Limit | Value | Source |
|---|---|---|
| Worker calls per tick | 8 | `coordinator.rs` `MAX_FANOUT`, bounded in practice by the 32-call budget |
| Shards per relayed call | 0–16 (`ingest_relay`) | `worker.rs` `MAX_RELAY_SHARDS` |
| Objects per shard | 22 | `worker.rs` `SHARD_MAX_OBJECTS` |
| Compressed bytes per shard | 512 KiB | `coordinator.rs` `SHARD_MAX_ZSTD_BYTES` |
| Decompressed bytes per shard / max segment | 24 MiB | `mod.rs` `MAX_BATCH_DECOMPRESSED_BYTES` / `worker.rs` `MAX_SEGMENT_BYTES` |
| Default segment target | 6 MiB | `coordinator.rs` `DEFAULT_SEGMENT_BYTES` (configurable `64 KiB`–`24 MiB` via `ingest_segment_kib`) |
| Compressed bytes one segment reads | 24 MiB | `mod.rs` `SEGMENT_READ_LIMIT` |
| Decompressed bytes one object can be segmented over | 512 MiB | `convert.rs` `MAX_OBJECT_DECOMPRESSED_BYTES` |
| Raw keys planned per tick | 200 | `mod.rs` `LIST_PAGE` |
| Segments one object is cut into at a time | 30 | `coordinator.rs` `MAX_OBJECT_SEGMENTS`; a smaller `ingest_segment_kib` is raised to keep within it so worst-case per-shard reserves fit `PLAN_BYTES` |
| Saved plan, with the results its pending shards may add | 2 MiB | `coordinator.rs` `PLAN_BYTES`, the SDK's KV read limit |
| Worker stop | 28 s | `worker.rs` `WORKER_STOP` |

From the calculator inputs (lines L/s, raw files F/s, gzip bytes per line g, assumed 5:1 compression):

- Object size: `G = L·g / F` compressed, `R = 5·G` decompressed (`coordinator.rs` `ESTIMATED_RATIO = 5`, mirrored as `INGEST_LIMITS.rawBytesPerGzByte = 5`; real seeded zstd logs measure `~4.48×`). Segment size `Z = max(6 MiB, R / 30)`: `6 MiB` is the runtime default (`coordinator.rs` `DEFAULT_SEGMENT_BYTES`, mirrored as `INGEST_LIMITS.segmentBytes`; `ingest_segment_kib` sets it up to `24 MiB`, `worker::MAX_SEGMENT_BYTES`), and 30 is `MAX_OBJECT_SEGMENTS`. Segments per object `S = ceil(R / Z)` when `R > Z` and `G <= 24 MiB`, else 1 (`coordinator.rs` `segment_count`, `ingestShape.ts`). At 5:1 a raw file splits once it passes about 1.2 MiB compressed.
- Objects per shard `k = min(22, floor(24 MiB / R), floor(512 KiB / G))` (at least 1), or 1 for a segmented object.
- Shard time `t = k × 0.15 s GET + lines per shard × worker vCPU per line + 2 × 0.5 s window PUTs`. Worker vCPU per line is the calculator's conversion plus summary units.
- Tick time `T = 5 s` fixed coordinator work and clock gap `+ t`.
- Shards a tick `W = min(8 × max(relay, 1), floor(P(k) / S) × S)`: one plan keeps a raw file's segments together. `P(k)` is how many shards of k objects fit one 2 MiB plan once each reserves room for its worst-case result: up to `min((27 − k) / 2, 12k)` windows, each a window file and a summary entry, plus per object its key, a 512-byte bad-line sample escaped to 3,074 JSON bytes and its window list (`coordinator.rs` `result_reserve`; `ingestShape.ts` `planShards`, assuming 130-byte raw keys). P(1) = 31 and P(22) = 19. With relay 16 this plan bound, not the 128 relayed calls, sets the envelope below.
- Utilization `= max(F·S/k × T / W, F × T / 200)`. Over 1 is "over capacity", over 0.8 "near".
- "Not supported" when an object is over 24 MiB compressed or 512 MiB decompressed (shorten the log period), or a full shard needs more than the 28 s worker stop.
- Busiest worker execution vCPU `= min(lines per shard, L × max(log period, T)) × worker vCPU per line + (S − 1) × Z × 10 ms/MiB`. The second term is the last segment decompressing and skipping every segment before its range (`convert.rs` `read_segment`). Over Fastly's documented 50 ms per execution (`INGEST_LIMITS.executionVcpuMs`) is "Past documented CPU", with the busiest-execution figure in the model's result.
- Throughput envelope: the highest rate (sampling, nodes and period unchanged) that is not "not supported" and has utilization ≤ 1. Supported rate: the highest that also keeps the busiest execution within 50 ms vCPU. The model reports the throughput envelope separately when it is higher.

Worked results (CPU 96 ms/1k lines, the default conversion plus summary units; 109 nodes), supported rate / throughput envelope:

| Setup | Direct (relay 0) | Relay 16 |
|---|---|---|
| Calculator defaults (296 B/line, 300 s period) | ≈ 9 / 4.6k req/s | ≈ 9 / 15.4k req/s |
| 296 B/line, 10 s period *(historical; Cloud min is now 60 s)* | ≈ 258 / 1.8k req/s | ≈ 258 / 6.4k req/s |
| 88 B/line, 60 s period | ≈ 43 / 5.4k req/s | ≈ 43 / 52k req/s |
| 88 B/line, 300 s period | ≈ 9 / 10.4k req/s | ≈ 9 / 52k req/s |

**The 100k req/s target is past both limits.** With default segments the modelled envelope stops near 52k req/s at 88 B/line and relay 16, about half the target. Each worker execution also exceeds Fastly's documented 50 ms vCPU allowance: at 100k req/s and a 300 s period the busiest segment would need ≈ 2.5 s, 1,140 ms of it skipping 19 earlier segments. Even the calculator defaults pass 50 ms at a few hundred req/s. Ingest workers currently exceed 50 ms (`compaction.rs` enforces a 40 ms vCPU stop, `bundle.rs` enforces 320–600 ms per-phase stops, and ingest workers enforce an 800 ms stop in `worker.rs` / `coordinator.rs` under the active Compute execution runtime limits); the throughput envelope reflects shard and I/O headroom under those runtime limits rather than a 50 ms-bounded rate. Holding strictly to 50 ms would require far smaller shards and more executions per tick than the 32-call budget can dispatch.

Workers check their wall stop every 1 MiB decompressed (`convert.rs` `CHECKPOINT_BYTES`), including the skipped prefix and the measurement of an object too large to convert whole. A segment that reaches the stop answers `worker_budget_stopped`: nothing is written, the raw object stays, and the coordinator counts the failure, logs it as a platform error and retries (after 3, it abandons and replans the plan). The checkpoint does not enforce 50 ms vCPU: that would stop every conversion above a few hundred lines.

At 100k req/s, 88 B/line, a 60 s period gives ≈ 4.6 MiB gzip objects split into 4 segments; a 300 s period gives ≈ 23 MiB gzip objects split into 20. Objects past 24 MiB gzip need a shorter log period.

A plan is bounded to what the SDK can read back (2 MiB). A new plan keeps the objects whose shards, with every result they may still add, fit; the rest wait for the next plan. A split or re-segment that would pass the bound holds that shard's objects instead (reason `plan_too_large`, logged as a platform error): the commit moves them to quarantine and keeps their raw objects, so none is lost or stranded in an unreadable plan. A worker result larger than its reserve is a shard failure (`worker_result_too_large`). Straggler-sweep replans keep every key, because their sweep cursor has already moved past them.

Key unmeasured model inputs include per-execution worker vCPU headroom, the 5 s fixed tick, 0.15 s per GET, 0.5 s per window PUT, the 5:1 compression ratio, the decompress-and-skip CPU of later segments, and the worker-to-main relay hop latency. Averages hide peaks; sustained traffic above the supported rate drains as backlog afterwards.


### High-RPS ingest costs

The monthly estimate adds a line for each high-RPS path, only when the calculator's inputs trigger it, so a small service without relay prices exactly as before. Each line shows its monthly quantities as muted text under its label; the formulas are below, not in the UI. They share the capacity model's limits and object shape (`frontend/lib/cloud-engine/usage/ingestShape.ts`). F is raw files a day, S segments per file, W window files a day (`window files per file × F`), w windows per shard (`window files per file ÷ worker requests per file`).

- **Split raw files** (`S > 1`), per day:
  - Worker requests `F × (S − worker requests per file)`: one worker execution per segment instead of a share of one.
  - Reads `F × (S − 1)`: each segment reads the object through the front service, a front request and a Class B operation each. This assumes every read misses the front cache, an upper bound.
  - Re-downloaded raw bytes `F × (S − 1) × gzip size`, at the CDN egress rate ($0.12/GB list). Each segment downloads the whole compressed object (`mod.rs` `SEGMENT_READ_LIMIT`), so S segments move it S times; the first copy is already in the delivery line, so only S − 1 are added. At 100k req/s, 300 s, 88 B/line that is 760.32 GB/day × 19 = 14,446 GB/day, $35,039 a month after volume tiers.
  - Skip vCPU `F × Z × S(S − 1)/2 × 10 ms per MiB`, priced per extra segment execution with the contract CPU allowance and rounding. Segment i decompresses i × Z before its range (`convert.rs` `read_segment`), so a file's segments skip 0 + 1 + … + (S − 1) segments of text. The 10 ms/MiB (about 100 MiB/s inflate in Wasm) is an assumption, not a measurement.
  - Extra windows `F × (S × w − window files per file)`: each segment writes its own window files. Each extra window is a Parquet PUT and a summary PUT (2 Class A), a summary read (Class B and a front request) and a minimal 23 kB summary stored for the retention.
- **Multipart window uploads** (window over 8 MiB): window size `= logged lines × Parquet bytes per row ÷ (W + extra windows)`, parts `P = ceil(size / 8 MiB)`. CreateMultipartUpload, P UploadPart and CompleteMultipartUpload replace one PUT, so each window adds `P + 1` Class A. Aborts after a failure aren't priced, like other retries. The worker falls back to a single PUT when its call budget is short; the estimate ignores that.
- **Relayed fan-out** (`ingest_relay` r ≥ 2): per tick the pending shards `min(shards/s × T, 8 × r)` go out in `ceil(pending / r)` relay calls, when at least 2 are pending. Relay requests a day `= relay calls per tick × 86,400 / T`, with T the capacity model's tick time, each an extra Compute execution on the worker service at an assumed 5 vCPU ms (priced per execution against the contract CPU allowance, so under the default 20 ms per-request allowance only the Compute request fee applies). The relayed shards themselves are the same worker executions as direct dispatch, now on the main service through the peer backend, so they add no requests. Compute-to-Compute traffic has no billed line in this model. Ticks are assumed back to back; a slower clock packs more shards per relay, so this is an upper bound.

The prefill sets r from the install's `ingest_relay`, reported as `logging.ingest_relay` by `GET /api/admin/usage/logged-traffic`.

Monthly deltas at list prices and default units (109 nodes, 88 B/line):

| Load | Relay 0 | Relay 16 |
|---|---|---|
| 10k req/s, 60 s period | — | +$0.19 relay |
| 100k req/s, 60 s period | +$5,982 segments (4 a file; $5,765 re-downloaded raw, $67 skip vCPU) | same, +$0.67 relay |
| 100k req/s, 300 s period | +$35,716 segments (20 a file; $35,039 re-downloaded raw, $518 skip vCPU) | same, +$0.94 relay |

Relay is cheap; splitting is dominated by downloading the whole raw file once per segment, then by the assumed skip vCPU. A shorter log period makes smaller raw files, which split less, and not at all under about 1.2 MiB compressed.
