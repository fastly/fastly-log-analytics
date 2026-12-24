# Disaster Recovery — Fastly Log Analytics (Cloud & High-Scale)

This runbook covers recovering a lost install from Fastly Object Storage (FOS) for both editions: [High-Scale cold start](#high-scale-cold-start-recovery) below, and the Cloud (Compute) recovery modes after it. FOS is the source of truth for both ([ADR-13](adr/13-backup-dr.md)).

## High-Scale Cold-Start Recovery

Use this when a High-Scale install's PostgreSQL and ClickHouse are gone but its FOS bucket survives. The `dr_state_sync_{id}` job keeps a non-secret snapshot of each service at `meta/dr_state.json` (or `<prefix>/meta/dr_state.json`) for exactly this.

1. Stand up a fresh High-Scale install (Helm chart or Compose) with empty PostgreSQL and ClickHouse. Don't add the service by hand.
2. Run the restore, using any one of:
   - **Admin UI:** `/admin` → **Restore from FOS**. Enter the Fastly Service ID, FOS bucket, region, optional prefix and a Fastly API key.
   - **API:** `POST /api/high-scale/restore-from-fos` (admin only) with `service_id`, `bucket`, `region`, optional `prefix` and `archive_prefix`, `fastly_api_key`, and `restore_serving_state` (default `true`).
   - **CLI:** `scripts/restore_from_fos.py`. It reads the Fastly API key only from `FASTLY_API_KEY` and refuses secret-valued flags:
     ```sh
     export FASTLY_API_KEY="<fastly-api-key>"
     uv run python scripts/restore_from_fos.py \
       --service-id "$SERVICE_ID" \
       --bucket "$FOS_BUCKET" \
       --region "$FOS_REGION"
     ```
3. The restore mints a fresh bucket-scoped FOS key, writes the service config to PostgreSQL, restores views, alerts, scoring labels and recent audit logs from `meta/dr_state.json`, registers the committed archive manifests so normal ingest won't ingest those objects twice, and rebuilds the ClickHouse serving tables from the archive. The CLI exits non-zero if any serving domain didn't fully rebuild. In the usage storage ledger, restored raw and archive objects keep their original write times (from the raw file's name and the archive's coverage end), so `/usage` doesn't bill them again as new. Restored RUM files have no raw line count, so **Log Lines Ingested** counts their expanded rows.
4. Open the dashboard and check that historical data and saved views load. The usage log and cron history start empty; restore them from your own PostgreSQL backup if you need them.

If `meta/dr_state.json` is missing or unreadable, the restore still rebuilds the service config from the request and replays the archive; views, alerts, labels and audit logs are skipped.

## Failure Scenarios & Recovery Modes (FLA Cloud)

| Scenario | What Survived | Recovery Mode | Outcome |
|---|---|---|---|
| **Mode A — Service Deletion** | KV Store (`fla_state`), Secret Store (`fla_secrets`), Config Store (`fla_config`), and FOS bucket survive; one or more Compute/Worker/Front services were accidentally deleted. | `provision.py recover --mode relink` followed by `make cloud-deploy` | Recreates only the deleted service(s), links them to the surviving stores, updates `fla_config`, and preserves all users, passkeys, saved views, watermarks, and historical data. Zero data loss. |
| **Mode B — Full Compute + KV Store Loss** | Only the **FOS bucket** (`processed/*` and `meta/cloud_dr_state.json`) survives; Compute services and `fla_state` KV Store are gone. | Fresh `bootstrap` + `make cloud-deploy` + Admin UI **Recover from FOS** or `provision.py recover --mode fos` (`POST /api/admin/provision/recover`) | Mints a fresh bucket-scoped FOS key from the Fastly API key, restores `svc:<sid>`, `views:<sid>`, `ingest:watermark` (`catalog::Head` + `floor_key`), `ingest:rum:watermark`, and `admin:install`, and syncs Front VCL dictionaries so historical `processed/*` dashboards work immediately. |

---

## DR State Mirroring (`meta/cloud_dr_state.json`)

Whenever an active service's configuration or saved views change (`PATCH /api/admin/services/:sid`, job finalization, `POST /api/views`, `DELETE /api/views/:id`), FLA Cloud mirrors a sanitized JSON snapshot to FOS at:

```text
{scope}meta/cloud_dr_state.json
```

where `{scope}` is `""` (empty prefix) or `"{fos_prefix}/"`.

### Telemetry Attribution

All `meta/` object operations are classified under the `pq_ops` dataset (caller `admin:dr_state`) in Usage telemetry rather than `raw_request`.

### Schema (`schema_version: 1`)

```json
{
  "schema_version": 1,
  "updated_at": 1732144800,
  "service_id": "<monitored-vcl-service-id>",
  "service": { "...sanitized non-secret Service config..." },
  "views": [ "...SavedView objects..." ],
  "catalog_head": { "...catalog::Head or null..." },
  "floor_key": "<optional raw floor key>",
  "rum_stats": { "...optional RUM watermark stats..." }
}
```

### Hard Security Guarantees

- **No secrets ever enter FOS.** Before serialization, `compute/cloud/src/admin/dr.rs` (`STRIPPED_SERVICE_FIELDS`) explicitly strips `fastly_token_ref`, `fos_access_key_ref`, `fos_secret_key_ref`, `pending_job_id`, `data_reset`, `generation`, `active_log_field_ids`, `deployed_snapshot`, `previous_deployed_snapshot`, `previous_activated_version`, `_audit`, `_audit_outbox`, `_audit_outbox_base`, `_job_checkpoint`, and any `_`-prefixed top-level KV metadata fields.
- **Recursive key scrubbing** (`scrub_secrets`, using `compute_common::secrets::is_secret_key`) removes any nested key in `service`, `views`, and `rum_stats` whose name, reduced to lowercase ASCII letters and digits, contains `token`, `secret`, `password`, `passwd`, `passcode`, `apikey`, `accesskey`, `privatekey`, `credential`, `cdnkey`, `frontkey`, `sessionkey`, `fastlykey`, `hmackey`, `signingkey`, `keyhex`, `authorization`, `cookie`, `signature`, or `bearer` (`SECRET_KEY_SUBSTRINGS`).
- **Sentinel-secret unit test** (`admin::dr::tests::dr_state_strips_secret_refs_transient_fields_and_sentinel_secrets`) proves that no sentinel secret can serialize into `meta/cloud_dr_state.json` while legitimate non-secret fields (`scoring_keys_store_id`, `floor_key`, `catalog_head`, `views`, `rum_stats`) are preserved. Keys that only look sensitive are dropped too: `log_fields.cookie_session` matches `cookie` and is not preserved.
- **Catalog fallback**: If `meta/cloud_dr_state.json` is missing, corrupt, or has no `catalog_head`, `POST /api/admin/provision/recover` performs a bounded scan of `{scope}processed/_catalog/` (newest objects first, respecting Fastly's backend call budget) to reconstruct a valid `catalog::Head`.

---

## Mode A Runbook — Re-Link Surviving Stores (`--mode relink`)

Use Mode A when one or more Fastly services (`<name>`, `<name>-worker`, `<name>-front`) were accidentally deleted, but the three stores (`<name>_state`, `<name>_secrets`, `<name>_config`) still exist.

### Prerequisites

- Provide `FASTLY_API_TOKEN` (or `FASTLY_API_KEY`) via environment variable or interactive `getpass` prompt. **Never pass tokens as CLI flags.**
- If the Front VCL service was also deleted, decide whether ERL is enabled (`--erl-service-id <vcl-sid>` or `--no-erl`).

### 1. Plan (Dry Run — Default)

```sh
uv run compute/cloud/infra/provision.py recover \
  --mode relink \
  --name fla
```

Dry run makes no network calls, requires no credentials, and outputs `"writes": false`.

### 2. Apply Recovery

```sh
uv run compute/cloud/infra/provision.py recover \
  --mode relink \
  --name fla \
  --inventory compute/cloud/pkg/fla-resources.local.json \
  --no-erl \
  --apply
```

Optional store ID overrides if store names differ from `<name>_state` / `<name>_secrets` / `<name>_config`:

```sh
  --kv-store-id <kv-id> \
  --secret-store-id <secret-id> \
  --config-store-id <config-id>
```

### 3. Deploy & Verify

```sh
make cloud-deploy NAME=fla
```

- `recover --mode relink` sets `admin_code_issued: true` in the recovered inventory so `make cloud-deploy` does **not** rotate `admin_setup_hash` on your surviving Secret Store.
- **If the Front VCL service was recreated**: Fastly Secret Stores are write-only, so `recover --mode relink` automatically rotates only `front_key` and `cdn_key` in both `fla_secrets` and the new `fla_front_auth` dictionary (leaving `session_key`, `worker_secret`, `admin_setup_hash`, and per-service FOS keys untouched). After `make cloud-deploy`, open `/admin` and run **Reconcile** to repopulate per-service `fla_fos_buckets`, `fla_fos_credentials`, and any regional FOS backend on the new Front VCL service.

---

## Mode B Runbook — FOS-Only Cold-Start Recovery (`--mode fos`)

Use Mode B when both the Compute services **and** the `fla_state` KV Store are gone, leaving only the FOS bucket containing historical `processed/*` data and `meta/cloud_dr_state.json`.

### 1. Bootstrap & Deploy a Fresh Cloud Install

1. Create fresh services and stores:
   ```sh
   uv run compute/cloud/infra/provision.py bootstrap \
     --name fla \
     --erl-service-id <existing-active-vcl-service-id> \
     --inventory compute/cloud/pkg/fla-resources.local.json \
     --apply
   ```
2. Build and deploy:
   ```sh
   make cloud-build
   make cloud-deploy NAME=fla
   ```
3. Open `https://<install>.freetls.fastly.net/share-login` (`/setup` redirects there; Fastly registers `<install>.global.ssl.fastly.net` and serves its paired HTTP/2 `freetls.fastly.net` origin), enter the one-time setup code printed by `make cloud-deploy` under **First-time setup or admin reset**, and register your admin passkey.

### 2. Trigger Cold-Start Recovery

#### Option 1 — Admin UI

1. Sign in and open `/admin`.
2. When 0 services are provisioned, click **Recover from FOS**.
3. Enter your **Fastly API key**, monitored **Service ID**, **FOS Bucket**, **FOS Region**, and optional **FOS Prefix**. Recovery mints a fresh bucket-scoped FOS key using only your Fastly API token.

#### Option 2 — CLI (`provision.py recover --mode fos`)

1. Dry run first (no credentials, no network calls):
   ```sh
   uv run compute/cloud/infra/provision.py recover \
     --mode fos \
     --base-url https://<install>.freetls.fastly.net \
     --service-id <monitored-vcl-service-id> \
     --bucket <fos-bucket> \
     --region <fos-region>
   ```
   (Pass `--inventory compute/cloud/pkg/<install>-resources.local.json` instead of `--base-url` to derive the origin automatically.)

2. Export credentials (never pass secrets as CLI flags) and apply:
   ```sh
   export FASTLY_API_TOKEN="<fastly-api-token>"
   export FLA_ADMIN_COOKIE="<fla_session-cookie-value-from-admin-browser>"
   uv run compute/cloud/infra/provision.py recover \
     --mode fos \
     --base-url https://<install>.freetls.fastly.net \
     --service-id <monitored-vcl-service-id> \
     --bucket <fos-bucket> \
     --region <fos-region> \
     --apply
   ```

#### Direct API Contract (`POST /api/admin/provision/recover`)

Requires Admin `Cookie: fla_session=<token>`, `Origin: <public_base_url>`, and `Content-Type: application/json`.

Request:
```json
{
  "token": "<fastly-api-token>",
  "service_id": "<monitored-vcl-service-id>",
  "fos_bucket": "<fos-bucket>",
  "fos_region": "us-east-1",
  "fos_prefix": ""
}
```

Response (`200 OK`):
```json
{
  "ok": true,
  "service_id": "<monitored-vcl-service-id>",
  "source": "dr_state",
  "views_restored": 2,
  "catalog_generation": 42,
  "front_synced": true
}
```

`source` is `"dr_state"` when restored from `meta/cloud_dr_state.json`, `"catalog_scan"` when reconstructed from `processed/_catalog/`, or `"minimal"` when the bucket had no catalog metadata yet.

### 3. Post-Recovery Verification

1. Open `/admin` and verify the recovered service shows `active` with its restored settings.
2. Open the main dashboard and verify historical `processed/*` data and saved views load immediately.
3. Run **Reconcile** in `/admin` if the monitored VCL logging endpoint needs verification or if the recovered bucket uses a non-default FOS region whose `fos_<region>` backend has not yet been added to the new Front VCL service.
