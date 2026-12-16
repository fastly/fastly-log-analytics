# Analyst SQL console: least-privilege ClickHouse identities

The free-form SQL console (`POST /api/query`) runs on ClickHouse. Analysts are an
adversary in this repo's trust model, so their SQL never runs as the application's ClickHouse user.

## How the boundary is enforced

The SQL guard in `backend/high_scale/query.py` (comment and quoted-identifier rejection, function allow-list, table
filters, wrapped row cap) is the **second** line of defence. The first is the database
([`backend/high_scale/postgres_control/console_access.py`](../../backend/high_scale/postgres_control/console_access.py)). Each service gets **two**
ClickHouse users, `masked` and `raw`, with these controls:

| Control | What it does |
|---|---|
| Reads only its own five **views** (`request_facts`, `rum_vitals_facts`, `rum_error_facts`, `slo_burn_5m`, `slo_burn_hourly`) | The users have `GRANT SELECT` on those views and nothing else: no base table, no publication table, no other identity's views, no `system.query_log` / `system.users`, no direct `remote()` / `url()` / `file()` / user-supplied `s3()` table functions, no inserts, no DDL. Analyst SQL that names `slo_burn_5m` / `slo_burn_hourly` reads the identity's own SLO views (the console prepends `WITH slo_burn_5m AS (SELECT * FROM <view>)`), so a reference that escapes that rename hits an ungranted base table and fails. Archive tables (`archive_logs`, `fla_cv_archive`) are admin-only: they read the bucket through `s3()` with its credentials, which no scoped identity may hold. Any analyst SQL that mentions either name, even inside a string literal, gets 403 `console_unavailable_for_analysts` (`ConsoleUnavailableError`) before a client is chosen, and `query_endpoint` refuses archive tables on a scoped identity before any bucket credential is read. Analysts' presets and schema omit `archive_logs`. |
| Views fix the service and the publication fence | Each fact view restricts rows to its service and visible batches for its domain. SLO views project a fixed column list for that service and require a visible request batch. All run with `SQL SECURITY DEFINER`, so the identity never needs access to the base tables. |
| Masked views redact in the data | Request `client_ip`, RUM `client_id` and recognized sensitive values in `custom_fields` and `cmcd` read `'[redacted]'` (empty stays empty). The map rules cover IP, session and credential aliases in `CONSOLE_EXTRA_MAP_MASKED_KEYS`, plus `cmcd['session']`. SQL functions see the masked values, and the masked user has no grant on the raw view. |
| Settings profile `fla_console_ro` | `readonly = 1`; memory, threads and timeout are capped with `MAX`; per-user memory (2 GiB) and result size (64 MiB) ceilings cannot be changed. Only the settings the client sends are `CHANGEABLE_IN_READONLY`. |

The analyst's time window is still applied by the console through `additional_table_filters` keyed on the view
name; it narrows rows inside the service the view already restricts. `console_masked()` selects the identity
from the session role. For legacy sessions without a role, only an explicit `pii_policy.mask_ips = false`
selects the raw identity.
SLO rollups include only buckets fully contained in the effective time window. A bucket that crosses either
boundary is omitted, since its aggregate cannot be split into in-window and out-of-window events.
Bounded SLO queries return `slo_window_may_be_incomplete: true`; the console displays a warning even for
empty results. An event exactly at the inclusive end may also be omitted when the end is bucket-aligned.

Credentials are derived: `password = HMAC-SHA256(CLICKHOUSE_CONSOLE_SECRET, "console:<service_id>:<m|r>")`. Nothing
per service is stored. User names are `fla_console_<first 16 hex of sha256(service_id)>_m` / `_r`; views are
`fla_cv_<same hash>_<m|r>_<table>`.

## Configuration

| Variable | Meaning |
|---|---|
| `CLICKHOUSE_CONSOLE_SECRET` | At least 32 bytes with at least 8 distinct byte values. Unset means analysts get **no** console (403 `console_unavailable_for_analysts`). Admins are unaffected. |
| `CLICKHOUSE_PROVISION_USER` / `CLICKHOUSE_PROVISION_PASSWORD` | Optional account used at startup and service provisioning instead of the application user (see "Keeping access management away from the application user"). |

Set it as a secret on the backend deployment only (the workers do not need it). It is read at process start.

## Provisioning

The backend provisions every registered high-scale service at startup (`provision_configured_services`), using
`CLICKHOUSE_PROVISION_USER`/`CLICKHOUSE_PROVISION_PASSWORD` when set or the application's own ClickHouse user
otherwise (the bundled ClickHouse chart defaults `auth.accessManagement: false` for least privilege, so either
set `auth.accessManagement=true` or enable `provisioner.enabled=true` and configure the backend account).
Per-service provisioning failures are logged and do not stop the loop. Invalid provisioner configuration
can still fail before the loop starts.

Statement order is deliberate: **each user's views are created and verified present before that user is granted
anything.** Provisioning updates the profile and password, drops and re-creates the views, checks their
presence, then revokes previous grants and grants `SELECT` on those views. A new user starts without grants;
an existing user's grants are not reset until the views pass that check. Provisioning manages only the
`_m` and `_r` identities, not a legacy unsuffixed `fla_console_<hash>` account.
Re-provision after adding a base-table column. The masked view omits materialized and alias columns and
refuses to be created over an identifier it cannot redact.

On first use per process the app also checks each identity: every view must return no row for another
`service_id`. For masked identities it also checks that no materialized `_cf_*` columns are exposed and probes
request IPs, selected map keys and RUM client IDs for unmasked values. A failed check blocks that identity.

## Keeping access management away from the application user (recommended)

Without `CLICKHOUSE_PROVISION_USER`, the application's own ClickHouse user provisions the identities, which
requires it to hold access management (`auth.accessManagement=true` in the ClickHouse chart, which defaults to
`false`). Anything that can run SQL as that user could then mint users and grants. To avoid it, give
provisioning its own account that is used only during provisioning and backend startup and then closed:

1. **ClickHouse chart** (`deploy/chart/clickhouse`): set `provisioner.enabled=true` and
   `auth.accessManagement=false`. Add `CLICKHOUSE_PROVISIONER_PASSWORD` to `auth.existingSecret`
   (or use `provisioner.password` with chart-managed credentials). The chart defines `fla_provisioner` in `users.d` (password read from
   the `CLICKHOUSE_PROVISIONER_PASSWORD` env var, which comes from the auth secret) holding exactly
   `GRANT ACCESS MANAGEMENT ON *.* WITH GRANT OPTION` and `GRANT SELECT, CREATE VIEW, DROP VIEW ON <database>.* WITH GRANT OPTION`,
   and starts the application user without access management. **Applying this restarts ClickHouse**, so roll it
   out in a maintenance window.
2. **Backend**: set `CLICKHOUSE_PROVISION_USER=fla_provisioner` and `CLICKHOUSE_PROVISION_PASSWORD` (a secret,
   backend only). Startup provisioning then runs on a separate connection as that account and closes it; if the
   variables are unset the application client is used. Wire these and `CLICKHOUSE_CONSOLE_SECRET` into
   the backend environment explicitly. The application chart does not import arbitrary keys from
   `secrets.existingSecret`.

The provisioner never gets `DROP TABLE`, `INSERT` or `CREATE TABLE`: it can read the data tables (its views run with
its rights) and manage access, and nothing else. For that reason views are dropped and created rather than
`CREATE OR REPLACE`d (which works through a temporary table and needs `DROP TABLE`); the brief gap between the two
statements fails closed. Do not combine `<access_management>` with `<grants>` in the `users.d` XML: ClickHouse
refuses to start with that user definition.

### ClickHouse deployed outside `deploy/chart/clickhouse`

If your ClickHouse is a release of a different chart or operator, apply the same change through that release's values, mirroring how any other config override is injected. The shape below is illustrative; adapt the keys to your chart:

```yaml
configs:
  provisioner-user.xml: |        # same XML the chart renders and the integration test boots
    <clickhouse>
      <users>
        <fla_provisioner>
          <password from_env="CLICKHOUSE_PROVISIONER_PASSWORD"/>
          <networks><ip>::/0</ip></networks>
          <profile>default</profile>
          <quota>default</quota>
          <grants>
            <query>GRANT ACCESS MANAGEMENT ON *.* WITH GRANT OPTION</query>
            <query>GRANT SELECT, CREATE VIEW, DROP VIEW ON fla.* WITH GRANT OPTION</query>
          </grants>
        </fla_provisioner>
      </users>
    </clickhouse>
containers:
  - envs:
      CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT: "0"
      CLICKHOUSE_PROVISIONER_PASSWORD: "<from your secret mechanism>"
    image:
      tag: "<your-running-version>"   # pin the version you run
    mounts:
      - path: /etc/clickhouse-server/users.d/provisioner-user.xml
        sub_path: provisioner-user.xml
        volume_name: clickhouse-config-override
```

Things to know before applying it:

- If the release uses a `Recreate` update strategy, ClickHouse is down for the restart (ingest retries; serving
  returns errors). Data is on a PVC and is kept.
- If the image is `latest` with `pullPolicy: Always`, **any** restart pulls whatever is newest. Pin the tag you are
  running (`SELECT version()`), or the restart is also an unplanned ClickHouse upgrade over the data volume.
- Order: (1) apply the ClickHouse values and confirm `fla_provisioner` can log in; (2) only then create the Secret
  `fla-provisioner-secret` (keys `CLICKHOUSE_PROVISION_USER`, `CLICKHOUSE_PROVISION_PASSWORD`) in the namespace;
  (3) reference those keys in the backend Deployment and roll it out. Pointing the
  backend at an account that does not exist yet means provisioning fails (logged) and analysts get no console.
- Once step 3 is verified, the application user no longer holds access management.

## Rotating the secret

1. Change `CLICKHOUSE_CONSOLE_SECRET` and restart the backend. Startup re-runs `ALTER USER ... IDENTIFIED`
   for each identity. Verify provisioning succeeded for each service before treating old credentials as invalid.
2. Check the next query from an open analyst console.

## Adding a service

Nothing to do: new high-scale services provision their console identities immediately during service provisioning
(and again on backend startup). If provisioning fails (for instance, because the ClickHouse account lacks
rights), analysts on that service see `console_unavailable_for_analysts` until repaired.

## Verifying

- `RUN_HS_CONSOLE_ACCESS_INTEGRATION=1 uv run pytest tests/high_scale/test_orchestration.py` includes the
  identity, grant and rotation tests (not all have `console` in their names). The integration suite starts a
  real `clickhouse-server` container and proves, through the production client, that an identity sees only its own
  service even when the SQL guard is bypassed, that other tables / table functions / DDL / limit overrides are
  refused by the server, and that rotation locks out the old credentials. Re-run it whenever the ClickHouse image
  is bumped.
- the `sql_console` cases in `tests/high_scale/test_schema.py` (`RUN_HS_READERS_CLICKHOUSE_INTEGRATION=1`) pin the SQL guard.

## Rollback

Unset `CLICKHOUSE_CONSOLE_SECRET` and restart to disable analyst access through the app. This does not
revoke existing ClickHouse credentials. To retire the identities, remove `DROP USER` targets
`fla_console_<hash>_m` and `fla_console_<hash>_r`, then the `fla_cv_<hash>_*` views. Drop the shared
`fla_console_ro` settings profile only after retiring all services' console users.
