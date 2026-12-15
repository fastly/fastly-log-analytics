# ngwaf_bots

Round-robin maintenance stage on `flp-worker` (`/_internal/stage`, `MAINT_STAGES` position 8, `ngwaf_bots_stage` in `admin/logs.rs`) that polls Fastly Next-Gen WAF (Signal Sciences) for `VERIFIED-BOT` tagged requests and writes minute-bucketed daily summaries to FOS so `/dashboard` and `/security` show verified NGWAF bots on Cloud Serverless.

> **High-Scale Edition:** [`ngwaf_sync_{service_id}`](../../cron/jobs/ngwaf-sync.md) runs in APScheduler every 5 min (2 min under backlog) and upserts rows into PostgreSQL `ngwaf_bots`.

## How it works

- **Trigger & interval (`ingest/ngwaf_bots.rs`):** Runs on its maintenance stage turn (interval `SYNC_INTERVAL_S = 120` s in `ngwaf_bots.rs`), skipped while no NGWAF workspace/token is configured or while a [`delete_data`](delete-data.md) job is fencing.
- **Bounded polling:** Fetches up to `MAX_PAGES_PER_RUN = 6` pages of `PAGE_LIMIT = 100` entries from `GET /ngwaf/v1/workspaces/{workspace_id}/requests?q=tag:VERIFIED-BOT`, staying within Compute's 2 MiB `bounded_json` cap and stage call/wall limits.
- **Deduplication & storage:** Tracks sync cursor and `last_ts` in KV `ingest:ngwaf_bots_state` (`STATE_KEY`), deduplicates by truncated SHA-256 of `waf_req_id` (capped at `MAX_SEEN_PER_DAY = 50,000` per day), and writes UTC minute buckets (`MinuteBucket`) per day to FOS at `{scope}processed/ngwaf_bots/day=YYYY-MM-DD.json` (`DAY_FILE_LIMIT = 2 MiB`).
- **Serving & telemetry:** Served to the frontend via `GET /api/security/ngwaf-bots` (`MAX_QUERY_DAYS = 31` window), merged into `/dashboard` (`top_bots.ngwaf_bots`) and `/security` (`ngwaf_verified_bots`, `ngwaf_verified_bots_ts`). Writes a `cron_runs` row with `cron_kind = "ngwaf_bots"`.

## Tests & Code

- Code: `compute/cloud/src/ingest/ngwaf_bots.rs`, `compute/cloud/src/admin/logs.rs` (`MAINT_STAGES`), `frontend/lib/cloud-engine/adapter.ts` (`securityNgwafBotsDecorator`).
