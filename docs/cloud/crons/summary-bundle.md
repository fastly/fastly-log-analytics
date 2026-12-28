# summary_bundle

Round-robin maintenance stage on `fla-worker` (`/_internal/stage`, `MAINT_STAGES` position 5) that folds per-window summaries into immutable `hour_bundle=`, `open_bundle=`, and `day_bundle=` files under `processed/summary_bundle/{table}/` across **three** datasets: `request`, `cmcd_summary`, and `rum` ([`stage-worker.md`](stage-worker.md)).

> **High-Scale Edition:** High-Scale uses ClickHouse materialized minute projections (`request_minute_summary`, `origin_minute_summary`, `performance_minute_dimensions`, `security_minute_dimensions`, `request_insight_hourly_v2` via `request_insight_hourly_v2_effective`) directly inside ClickHouse.

## How it works

- **Trigger & catch-up (`schedule.rs`, `admin/logs.rs`):** Dispatched on its maintenance turn (`MAINT_INTERVAL_S = 120` s, or `next_check_at = now + 300` s when all maintenance stages return idle). Whenever `summary_bundle` returns `bundle_pending: true` (ignoring disabled `cmcd`/`rum` datasets and future-dated `retire` grace entries whose timestamp is still `> now`), the clock sets `MAINT_CATCHUP_S = 2` s so closed hours and open-hour snapshots catch up rapidly. After its own pass the stage chains up to `MAX_BUNDLE_WORKER_PASSES = 9` more while work is left. Each is a separate worker execution with its own limits. The chain ends early at the 40 s wall stop, when backend calls run out, or once the stage's own execution has spent `BUNDLE_CHAIN_VCPU_STOP_MS = 1,200` ms.
- **Covered datasets (`ingest/bundle/`):**
  1. `request`: folds request window summaries (overview, fields, `dims`, `series5`, `series1`, `bins`, `assets`, `transport`, `origin`, `urls`, `quality`, `ins_ip`/`ip_win`, `shield_routes`).
  2. `cmcd_summary`: folds CMCD video streaming summaries (`cmcd_summary::merge_windows`: sums, HLL sketches, histograms, sessions by ID); served via `GET /api/files?dataset=cmcd_summary&view=summary`.
  3. `rum`: folds RUM summary files (`rum_summary_bundle`, honoring `settle_s`) for fast unfiltered `/rum` loading. A bundle holds at most `MAX_METRIC_ENTRIES = 512` metric rows. Past that, as in every day bundle, it keeps metrics per hour instead of per 5 minutes and marks those rows `truncated`; only then are the least used custom metrics dropped.
- **Incremental open hours & partials:** Resumable `partial=c{k}-n{rows}-h{fp}.parquet` checkpoints (zstd-compressed, split into objects of at most 4 MiB, `Fold::layout` fingerprinted) prevent re-folding unchanged prefix windows. Corrupt/unreadable partials are discarded and rebuilt automatically; `400 ms` fold / `420 ms` write vCPU stops (`VCPU_STOP_MS` / `WRITE_VCPU_STOP_MS`; day bundles use 350 / 320 ms) keep every execution bounded.
- **Large closed hours (`Ctx::build_tree`):** A closed `request` hour of `SUB_BUNDLE_MIN = 32` windows or more folds as a tree, so no execution re-encodes the whole hour's state. Each pass writes one `partial=sub-L{level}-s{first}-c{n}-...` node over a run of windows (level 0) or of the nodes below. The last merge writes the hour bundle and deletes the nodes. A node keeps every candidate a single long fold would (`summary::TOP_K = 2,000` values per field, four times what the bundle publishes), so merging doesn't cost accuracy.
- **Shield routes (`bundle/shield_join.rs`):** An edge request and its shield request often land in different windows, so the merge pairs them by request ID. A shield request can only pair within its own window, the windows next to it, or 60 seconds, so the merge holds only the requests still in reach (at most 8 MiB) and settles the rest as it goes. The `!complete_v2` proof is written only when every shield request in the hour paired with exactly one edge request. Without it the browser reads that hour's raw logs instead.
- **Hour boundaries:** A closed hour with shield traffic also writes `partial=edges/last.bin`, the edge requests of its last minute, to its window folder. The next hour uses it to pair its first minute. If it's missing or unreadable, the next hour is still written, without the proof.
- **Lost bundles:** An hour or day whose bundle the catalog no longer lists is rebuilt from its windows (`Ctx::requeue_lost`). KV reads can lag a commit, so this only trusts a catalog at least as new as the bundler's own last commit (`State::committed`).
- **Turn alternation:** Each dataset records when it last led (`led`); the least recent dataset leads with full execution headroom and remaining datasets follow when call/vCPU budget allows.

## Tests & Code

- Tests: `compute/cloud/tests/ingest/catalog_and_retention.rs`, `compute/cloud/src/ingest/bundle/tests.rs`.
- Code: `compute/cloud/src/ingest/bundle/`, `compute/cloud/src/admin/logs.rs`, `compute/cloud/src/admin/schedule.rs`.
