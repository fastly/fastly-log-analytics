# summary_bundle

Round-robin maintenance stage on `fla-worker` (`/_internal/stage`, `MAINT_STAGES` position 5) that folds per-window summaries into immutable `hour_bundle=`, `open_bundle=`, and `day_bundle=` files under `processed/summary_bundle/{table}/` across **three** datasets: `request`, `cmcd_summary`, and `rum` ([`stage-worker.md`](stage-worker.md)).

> **High-Scale Edition:** High-Scale uses ClickHouse materialized minute projections (`request_minute_summary`, `origin_minute_summary`, `performance_minute_dimensions`, `security_minute_dimensions`, `request_insight_hourly_v2` via `request_insight_hourly_v2_effective`) directly inside ClickHouse.

## How it works

- **Trigger & catch-up (`schedule.rs`, `admin/logs.rs`):** Dispatched on its maintenance turn (`MAINT_INTERVAL_S = 120` s, or `next_check_at = now + 300` s when all maintenance stages return idle). Whenever `summary_bundle` returns `bundle_pending: true` (ignoring disabled `cmcd`/`rum` datasets and future-dated `retire` grace entries whose timestamp is still `> now`), the clock sets `MAINT_CATCHUP_S = 2` s so closed hours and open-hour snapshots catch up rapidly; runs up to `MAX_BUNDLE_WORKER_PASSES = 6` passes per worker execution.
- **Covered datasets (`ingest/bundle.rs`):**
  1. `request`: folds request window summaries (overview, fields, `dims`, `series5`, `series1`, `bins`, `assets`, `transport`, `origin`, `urls`, `quality`, `ins_ip`/`ip_win`, `shield_routes`).
  2. `cmcd_summary`: folds CMCD video streaming summaries (`cmcd_summary::merge_windows`: sums, HLL sketches, histograms, sessions by ID); served via `GET /api/files?dataset=cmcd_summary&view=summary`.
  3. `rum`: folds RUM summary files (`rum_summary_bundle`, honoring `settle_s`) for fast unfiltered `/rum` loading.
- **Incremental open hours & partials:** Resumable `partial=c{k}-n{rows}-h{fp}.parquet` checkpoints (zstd-compressed, split <= 8 MiB CDN read limit, `Fold::layout` fingerprinted) prevent re-folding unchanged prefix windows. Corrupt/unreadable partials are discarded and rebuilt automatically; `500 ms` fold / `530 ms` write vCPU stops (`VCPU_STOP_MS` / `WRITE_VCPU_STOP_MS`; day bundles use 350 / 320 ms) keep every execution bounded.
- **Turn alternation:** Each dataset records when it last led (`led`); the least recent dataset leads with full execution headroom and remaining datasets follow when call/vCPU budget allows.

## Tests & Code

- Tests: `compute/cloud/tests/ingest/catalog_and_retention.rs`, `compute/cloud/src/ingest/bundle.rs` unit tests.
- Code: `compute/cloud/src/ingest/bundle.rs`, `compute/cloud/src/admin/logs.rs`, `compute/cloud/src/admin/schedule.rs`.
