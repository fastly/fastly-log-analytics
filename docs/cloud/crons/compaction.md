# request_compact & rum_compact

Dedicated compact-only `flp-worker` execution (`StageRequest { compact_only: true }`) that merges small settled `window=` Parquet files into `compact=` files (`<= MAX_COMPACT_BYTES = 3 MiB`, `<= MAX_SOURCES = 32`) inside each hour folder without decoding column chunks when possible, reducing browser read latency and FOS LIST/GET operations.

> **High-Scale Edition:** ClickHouse performs background MergeTree part merges automatically, so no request/RUM compaction cron exists on High-Scale.

## How it works

- **Trigger & yield (`compact_at` and `compact_catchup_yields` in `admin/schedule.rs`; `compaction.rs`):** Dispatched by `/_tick` every `COMPACT_INTERVAL_S = 30` s when steady-state, or `COMPACT_CATCHUP_S = 2` s while a pass leaves `more_pending` (`compaction` setting enabled). While `jobs.ingest.more_pending` is true, compaction gives up its catch-up cadence and runs only every `COMPACT_INTERVAL_S`, so ingest catch-up gets priority.
- **Request compaction (`cron_kind = "request_compact"`):** Reads committed catalog manifests (`ingest:compact_state`, `REQUEST_MIN_AGE_S = 60`, `REQUEST_FILE_TRIGGER = 8`, `COMPACT_TRIGGER = 8` for re-compacting open-hour compacts). Bumps `manifest_gen` (`bump_manifest_gen`) so browsers reload the updated hour listing cleanly, then schedules source deletion after `DELETE_GRACE_S = 660` s.
- **RUM compaction (`cron_kind = "rum_compact"`):** Runs in the same execution after request compaction across `client_errors` and `client_vitals` (`RUM_STATE_KEYS`), listing each table at most every `RUM_CHECK_S = 300` s once caught up and deleting superseded sources after the same `DELETE_GRACE_S = 660` s grace.
- **Checkpointing & resource stops:** Streams files > `PART_BYTES` (8 MiB) via multipart upload and checkpoints state cleanly inside `VCPU_STOP_MS = 40` ms, `HEAP_STOP_MIB = 76` MiB, `LINEAR_MEMORY_STOP_BYTES = 92` MiB, `MAX_EXECUTION_ROWS = 100,000`, and `MAX_EXECUTION_SOURCE_BYTES = 16 MiB`.

## Tests & Code

- Tests: `compute/cloud/tests/ingest/plans_and_workers.rs`, `catalog_and_retention.rs`, `rum_and_wire_formats.rs`.
- Code: `compute/cloud/src/ingest/compaction.rs`, `compute/cloud/src/admin/logs.rs`, `compute/cloud/src/admin/schedule.rs`.
