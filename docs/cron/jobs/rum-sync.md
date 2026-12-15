# RUM Faro Bundle Reconciliation & Shared Parsing Contract (`backend/cron/jobs/rum_sync.py`)

> **Edition Availability:** **High-Scale** (`rum_discovery_{service_id}` + `backend/high_scale/` worker decoding + `ledger_rum_sweep_{service_id}`). Cloud Serverless converts RUM objects via [`rum_ingest`](../../cloud/crons/rum-ingest.md) inside the Compute edge clock and reconciles the Faro bundle through Compute [`reconcile`](../../pages/admin/rum.md).

---

## 1. Overview & Objectives
- **Module:** `backend/cron/jobs/rum_sync.py`, `backend/core/rum_ingest.py`, and `backend/high_scale/`
- **Category:** Real User Monitoring (RUM) Faro Bundle Reconciliation & Beacon Parsing
- **Purpose:**
  1. Reconciles the self-hosted Grafana Faro Web SDK bundle in Fastly Object Storage (`_reconcile_faro_bundle`) and purges the CDN surrogate key (`_faro_purge_surrogate_key`) when the bundle changes.
  2. Shared RUM beacon parser (`_parse_rum_beacon_file`, `_parse_rum_line`) and exact-byte quarantine capture (`_quarantine_rum_corrupt_lines`) live in `backend/core/rum_ingest.py`, while `backend/high_scale/` drives worker claiming, decoding, archive writes, and ClickHouse publication (`rum_vitals_facts` and `rum_error_facts`).

---

## 2. Shared RUM Parsing & Quarantine Contract
1. **Incremental Minute-Prefix Discovery:**
   - Discovery lists one bounded page for each trailing 5-minute prefix (`rum_minute_list_prefix`) into `high_scale_source_objects` under `domain='rum_vitals'`. `ledger_rum_sweep` separately lists one page from the start of `raw/rum/` with `cursor=None`; the legacy `lookback_hours` argument is ignored and no four-hour window is enforced.
2. **Dual-Domain Shared Object Handling (`Trap #48`):**
   - Because a single `raw/rum/` object can carry both Web Vitals (`rum_vitals`) and JS Errors (`rum_errors`), the claiming worker decodes both domains from the payload, publishes sibling-domain rows under `build_batch_id_from_manifest_id(f"{manifest_id}:{sibling}")`, and verifies both before acknowledging the source.
3. **Exact-Byte Quarantine:**
   - Every line that is invalid JSON, fails to parse, or is missing a valid timestamp goes into `corrupt_lines` with a categorized reason and exact-byte local capture via `_quarantine_rum_corrupt_lines`.
   - Corrupt compressed containers go through `_capture_corrupt_container(service_id, "rum", ...)`.
4. **Faro Bundle Integrity (`_reconcile_faro_bundle`):**
   - Ensures the pinned Faro SDK bundle is present in FOS and live VCL routes to it.
   - A Faro-only issue sets an otherwise successful discovery run to `"warning"`, while any data-plane failure records `"error"`.
