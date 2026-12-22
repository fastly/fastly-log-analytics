# storage_reconcile

A resumable job that LISTs every dataset with object sizes and records a byte/object snapshot plus a per-object `storage_inventory` snapshot. It runs on its own every 6 hours (`RECONCILE_INTERVAL_S`, the retention sweep's cadence), and an admin can also request one. That snapshot anchors the storage ledger.

## Purpose

Provides an exact-at-listing-time count of bytes and objects for every folder the app writes (`RECONCILE_LIST`):

| Dataset | Folders | Inventory rows |
| --- | --- | --- |
| `raw_request`, `raw_rum` | `raw/request/`, `raw/rum/` | one per object |
| `pq_request` | `processed/request/`, the window summaries in `processed/summary/` and `processed/summary_bundle/`, and `processed/bloom/` | one per object |
| `pq_rum` | `processed/rum/` | one per object |
| `pq_ops` | `processed/ops/` (with a per-kind breakdown) | one per object |
| `pq_ops` | `meta/` (DR state and cron records) | one per day |
| `internal` | `processed/_*` (`_catalog/`, `_sources/`, `_inflight/` and `_compact_work/`, listed together), `processed/scoring/`, `processed/ngwaf_bots/` | one per listing and day |

The `/usage` storage panel adds later `fos_usage` PUT bytes and subtracts deleted bytes on top of the snapshot. The result is labelled "estimated".

## Why it exists

A recursive storage-tree walk on every page load would consume too many backend calls and too much Compute CPU. Instead, storage is a ledger: the last snapshot plus deltas. A full LIST takes many 1,000-key pages, so it runs as a bounded job spread across ticks.

## How it works

**Request** (`POST /api/admin/usage/reconcile-storage`, `reconcile` in `admin/logs.rs`)
- `request_storage_reconcile` (`ingest/retention.rs`) CASes KV `storage:reconcile`, create-only when the key is absent, otherwise against the completed record's generation:
  - `{snapshot_id, requested_at, actor, index: 0, token: null, totals: [(0,0)×12], by_kind: {}, completed_at: null}`. `snapshot_id` is `snap-{requested_at}-{16 hex}`.
- It returns `{started: false}` if a reconcile is already running (`completed_at` unset). Only one runs at a time. A KV error returns 503.

**Schedule** (`request_scheduled_reconcile`, `ingest/retention.rs`)
- On the stage's maintenance turn, `reconcile_stage` first starts a reconcile (actor `system:schedule`) when none is running and the last one completed at least `RECONCILE_INTERVAL_S` (6 h) ago, or never.
- A full listing costs one Class A LIST per 1,000 objects, so at this cadence each million stored objects costs about 120,000 Class A LIST requests a month (1,000 per listing, four listings a day).
- The retention sweep can't double as the inventory: it lists only folders past retention and stops at the first live one.

**Step** (`storage_reconcile_step`, `ingest/retention.rs`)
1. Read `storage:reconcile`. If it is absent or already has `completed_at`, return `None` (no row).
2. While `room(2)` holds (the 40 s wall guard plus one LIST and the single state write), LIST one page of up to 1,000 keys of `{scope}{folder}` for the current `index` (`RECONCILE_LIST`). `scope` is the service's `fos_prefix`. Two limits apply:
   - After the first page, no further page is listed once the execution has spent `RECONCILE_VCPU_STOP_MS` (500 ms) of vCPU.
   - Each page is small enough that its rows, at worst-case size, still fit the outbox chunks the step can write, counting the bytes of the rows already encoded.
3. Add the sizes and counts to `totals[index]`, and emit one `storage_inventory` row per object (`snapshot_id`, `dataset`, `key`, `size`, `last_modified`), encoded page by page. For `processed/ops/`, also add them to `by_kind[first path segment]`.
   - The `internal` folders and `meta/` can hold tens of thousands of small files (catalog blocks), so their sizes are summed per `LastModified` day in the state and emitted when the folder finishes, as one row per day: `key` is `{prefix}*/{date}` (such as `processed/_*/2027-01-13`), `size` the day's bytes and `last_modified` their byte-weighted mean, so the page bills them as it would the files. Files older than `SUMMED_DAYS` (62) share one row. Such a folder's pages are always 1,000 keys, and it is listed only while the step has outbox room for its `SUMMED_ROWS` rows.
4. Advance `token`, or move to the next folder. The state is CASed once per step, after the last page it listed, against the generation read at the start: a KV read right after a write can still return the old generation, so a second CAS in the same execution could fail against its own write. A lost CAS returns `reconcile_state_conflict`.
5. After the last dataset:
   - emit a final `storage_inventory` row with `complete: true`, whose `expected_objects` counts rows rather than files and `expected_bytes` their bytes;
   - build `{snapshot_id, datasets: {name: {bytes, objects[, by_kind]}}, requested_at, completed_at}`, summing folders that share a dataset name;
   - keep `storage:reconcile` with `completed_at` set (one CAS on the generation read at the start of the step, as no cursor was written in it). The schedule reads this record; the logs status reports a reconcile only while `completed_at` is unset.

**Tick wiring** (`reconcile_stage`, `admin/logs.rs` & `scheduled_storage_reconcile_step`, `ingest/retention.rs`)
- The step runs on its round-robin turn in the stage worker ([stage-worker.md](stage-worker.md)), when `enough(RECONCILE_CALLS)` (4) holds, performing both the schedule check and step progression from a single `storage:reconcile` KV read.
- It runs with reserve `TAIL` (3).

**Output:** the totals are stored as `details_json` on a `cron_runs` row with `outcome = done` (its `objects` counts files), and the listing is written as `storage_inventory` rows ending in a `complete` marker.

**How usage reads it** (`fetchCloudStorageInventory`, `frontend/lib/cloud-engine/usage/summary.ts`)
- Live objects come from the newest complete snapshot. A newer snapshot still listing doesn't invalidate it.
- A complete snapshot older than 12 hours (two runs) is flagged `cloud:inventory_stale`, so a stopped schedule shows as a partial storage cost.
- Between snapshots, Parquet files that ingest or compaction wrote after the snapshot (`ingest_files.output_keys_json`) are added as live (`liveSinceSnapshot` in `frontend/lib/cloud-engine/usage/storageImpact.ts`, called from `storageBillingIntervals` in `adapter.ts`), so live storage stays current without listing more often.
- Parquet keys that compaction or retention deleted (`ingest_files` rows with `status = parquet_deleted`, read from one hour before the snapshot) are dropped from the live set, so they are not counted as live and deleted at once.

## Roles and permissions

Admin only (`authorize_admin` in `Shell::route`, then `admin_route`, `shell.rs`). A request that starts a job is audited as `storage_reconcile_requested` with target `storage`. A request that finds one already running is not audited.

## Manual triggers and admin controls

- No page calls `POST /api/admin/usage/reconcile-storage` today. The Cloud adapter maps `POST /api/admin/metadata-cleanup` with `action: "reconcile_storage"` to it (`frontend/lib/cloud-engine/adapter.ts`, `reconcileStorage` in `telemetry/admin.ts`).
- `GET /api/admin/logs/status` returns `storage_reconcile: {requested_at, actor}` while it runs (`status`, `admin/logs.rs`).
- `POST /api/cron-runs/trigger` advances it right away.
- The job cannot be cancelled.

## Telemetry

- Each step writes a `cron_runs` row with `cron_kind = storage_reconcile`, buffer `{run_id}-maint`, caller `cron:storage_reconcile`.
  - `partial` + `more_pending` while unfinished;
  - `done` + the snapshot once complete;
  - `busy` + `more_pending` when the state CAS lost (`reconcile_state_conflict`);
  - `error` on any other failure, including a failed schedule check.
- The usage summary reads the snapshot from `cron_runs` (`reconcileSnapshot`, `usage/summary.ts`).

## Constraints and gotchas

**Cost**
- Whenever the turn reaches reconcile, the stage execution spends 2 GETs on `storage:reconcile` (schedule check and step), even when nothing was requested, plus a CAS when the schedule starts one.
- Each page costs 1 LIST; each step adds 1 state CAS.

**Accuracy**
- The snapshot is not point-in-time. Ingest, flush, compaction and retention keep changing the tree while pages are listed across ticks.
- `by_kind` keys come from FOS keys. The state keeps at most `MAX_RECONCILE_KINDS` (32) of them and folds further folders into `other`. The whole map is rewritten into the KV state on every step.

**Where the snapshot lives**
- Completed snapshots persist as `storage_inventory` ops-log rows (per object or per summed day, closed by the `complete` marker), which `fetchCloudStorageInventory` reads with `latestCompleteSnapshotOnly`, and as totals in `cron_runs` (`cron_kind = storage_reconcile`). Both keep their history under the ops-log retention window (30 days by default).

**Web summary**
- `reconcileSnapshot` scans the `done` and `partial` `storage_reconcile` runs, newest first, for the first whose `details_json` carries non-empty `datasets`, so an in-progress reconcile never hides the previous completed snapshot. With none, it returns the newest run with empty `datasets`.

**Fan-out**
- Compute cannot call its own domain, and this job never fans out to a peer. Large trees take many ticks.

## Failure modes and recovery

- **Crash between pages:** the KV cursor resumes. Pages of a step whose CAS did not land are listed again. Their totals were never persisted, so they are not double counted (their `storage_inventory` rows may be written twice for the same `snapshot_id`).
- **CAS conflict:** the row is `busy`, the state stays, and the next turn retries.
- **LIST error:** the row is `error`, the state stays, and the next turn retries.
- **Crash after the final LIST:** completion CASes the same `storage:reconcile` record with `completed_at`; it does not delete the key. If the run row is lost after that CAS, the completed record still prevents an immediate scheduled restart, and the next reconcile starts after the normal interval (or an admin request).
- **Corrupt state** (`reconcile_state_invalid`): every tick fails until the key is deleted by hand. No endpoint clears it.

## Tests

- `compute/cloud/tests/ingest/sweep_and_api.rs`: `storage_reconcile_does_nothing_until_requested`, `storage_reconcile_sums_bytes_and_objects_per_dataset_across_resumed_steps`, `storage_reconcile_sizes_pages_by_the_rows_actual_bytes`, `sweep_and_reconcile_endpoints_run_on_demand_and_are_audited`, `retention_loops_stop_at_the_wall_and_resume`.
- `compute/cloud/tests/retention_state.rs`: `storage_reconcile_stops_listing_once_its_vcpu_share_is_spent`, `storage_reconcile_sums_index_folders_into_one_row_per_day`, `storage_reconcile_keeps_index_folder_totals_across_executions`.
- Web: `frontend/lib/cloud-engine/usage/summary.test.ts`.

## Notes

- High-Scale reads exact PostgreSQL metadata (`high_scale_source_objects`, `high_scale_archive_manifests`) rather than periodic FOS inventory snapshots ([`docs/pages/usage-and-cost.md`](../../pages/usage-and-cost.md)).

## Code

- `compute/cloud/src/ingest/retention.rs`: `RECONCILE_KEY`, `RECONCILE_INTERVAL_S`, `MAX_RECONCILE_KINDS`, `RECONCILE_VCPU_STOP_MS`, `RECONCILE_LIST`, `summed_by_day`, `ReconcileState`, `request_storage_reconcile`, `request_scheduled_reconcile`, `storage_reconcile_step`.
- `compute/cloud/src/admin/logs.rs`: `reconcile` (endpoint), `status`, `RECONCILE_CALLS`, `reconcile_stage`.
- `frontend/lib/cloud-engine/usage/summary.ts`: `fetchCloudStorageInventory`, `INVENTORY_STALE_MS`, `reconcileSnapshot`.
- `frontend/lib/cloud-engine/usage/storageImpact.ts`: `liveSinceSnapshot`.
- `frontend/lib/cloud-engine/adapter.ts`: `storageBillingIntervals`.
