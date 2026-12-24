# Install the app

Run from the repository root. Planning needs no token and makes no requests:

```sh
uv run compute/cloud/infra/provision.py bootstrap --name fla
```

`--name` defaults to `fla`. It namespaces the three services and physical stores.
Both Compute services use fixed resource-link aliases: `fla_config`,
`fla_secrets` and `fla_state`.

## Create drafts

Only run this after approving resource creation in the target account:

```sh
mkdir -p compute/cloud/pkg
uv run compute/cloud/infra/provision.py bootstrap \
  --name fla \
  --erl-service-id <existing-active-vcl-service-id> \
  --inventory compute/cloud/pkg/fla-resources.local.json \
  --apply
```

Provide one `FASTLY_API_TOKEN`, or the product's `FASTLY_API_KEY` (requested with `getpass` if both are unset; never put
credentials in command arguments). Bootstrap uses it to create services and
stores, and stores it in the Secret Store as `fastly_token` for the app's Fastly
API reads, following the log-analytics pattern. `admin-reset` also prompts for a
token and only writes the setup-code hash to the Secret Store, so it may use a
token scoped to Secret Store updates if Fastly allows it. To rotate the app's
token later, write a standalone `fastly_token` secret to the install's Secret
Store: the app reads it ahead of its secret bundle, folds it into the bundle on
its next admin pass and then removes the standalone entry. Compaction and
admin state confirmations use each service's own `fastly_token.<service_id>`;
rotate it the same way, with a standalone entry of that name. The CLI does not
create tokens. Bootstrap stores an expired placeholder and prints no setup code. The first
package-only deploy (via `make cloud-deploy NAME=<install>`, or crate-local `make deploy` inside `compute/cloud/`) issues the one-time admin setup code, prints it once at the end
of activation and records `admin_code_issued` in the inventory; later deploys
never issue another. `admin-reset` is the only way to replace it. The admin
enters this code on `/share-login` (under **First-time setup or admin reset**; `/setup` redirects there) to prove ownership and enter admin mode. New
admin-reset codes can take a minute or longer to reach the
app; wait rather than resubmitting or regenerating.

The CLI falco-lints the selected VCL variant, refuses existing same-name services
or stores, checkpoints IDs without secrets, links stores to both Compute drafts,
and creates static TLS backends and the front's dictionaries, routes and clock.
It validates the front draft but **does not upload packages or activate anything**.
Deploy through `make cloud-build` and `make cloud-deploy NAME=<install>` from the repository root, which own frozen-source provenance, paired Compute activation and the `fla-html` purge.

The default public HTTP/2 origin is `https://fla-<24hex>.freetls.fastly.net` (Fastly registers the paired `fla-<24hex>.global.ssl.fastly.net` service domain and automatically serves `freetls.fastly.net` over HTTP/2; generated opaque service label per install unless `--public-host` is set).
`--public-host`, `--compute-host` and `--worker-host` override the domains.
A custom public domain still needs Fastly TLS configured by its owner.

The one-time admin setup code is printed once. Only its SHA-256 hash is saved in
the Secret Store. The generated session, front, CDN and worker keys never enter
the inventory or console output. A failed bootstrap leaves its partial inventory
for explicit cleanup; it does not silently adopt resources or rotate live keys.

ERL detection reads the monitored service's generated VCL, matching High-Scale's `erl` helper.
`--no-erl` explicitly selects the Compute KV fallback. An unknown capability
without that override stops before creation.

## Recover admin access

Both names run the same operation:

```sh
uv run compute/cloud/infra/provision.py admin-setup-code --name fla --apply
uv run compute/cloud/infra/provision.py admin-reset --name fla --apply
```

Use `--secret-store-id` instead of name discovery when needed. Without `--apply`,
these commands only describe the operation. Rotation replaces `admin_setup_hash`;
it never resets users, sessions or other secrets.

## Disaster recovery

Deploy and relink use the resource names created by bootstrap. They don't rename
resources or migrate old Config Store keys. If the front service survives,
relink checks for `fla_front_auth`, `fla_fos_buckets` and `fla_fos_credentials`
before making any changes.

See [`docs/disaster-recovery.md`](../../../docs/disaster-recovery.md) for the full runbook covering both recovery modes:

- **Mode A (services deleted, stores survive)**: `uv run compute/cloud/infra/provision.py recover --mode relink --name <install> --inventory <path> --apply`, followed by `make cloud-deploy NAME=<install>`. Relink writes new standalone `front_key` and `cdn_key` secrets; the app reads them ahead of its secret bundle, folds them in on its next admin pass and then removes the standalone entries.
- **Mode B (Compute services and KV Store lost, FOS bucket survives)**: bootstrap and deploy a fresh install, complete first-time setup on `/share-login` (`/setup` redirects there), then run `uv run compute/cloud/infra/provision.py recover --mode fos --base-url https://fla-<24hex>.freetls.fastly.net --service-id <sid> --bucket <bucket> --region <region> --apply` (or use **Recover from FOS** in `/admin`).

Both commands default to dry-run (`"writes": false`) and read credentials only from environment variables or `getpass` prompts.

## Update front VCL

```sh
uv run compute/cloud/infra/provision.py front \
  --inventory compute/cloud/pkg/fla-resources.local.json --apply
```

This prepares and validates an unactivated draft. The release wrapper can call
`prepare_front(api, inventory_path)` directly, then activate after its package
and provenance checks.

The root Makefile calls `deploy --name <name> --package pkg/fla.tar.gz` from `compute/cloud/`.
It reads `pkg/provenance.json` and defaults to `pkg/<name>-resources.local.json`;
`FLA_INVENTORY` or `--inventory` selects another inventory. It checks the package
digest, the embedded build SHA and the committed app tree before uploads and
again before every activation. Front VCL comes from that same build commit, not
the mutable working tree. Both remote package-file hashes must match.
Worker, Compute and front activate in that order. Before purging HTML, the CLI
waits up to 180 seconds for the public front's `/version` to report the exact
deployed build SHA. This covers first-activation propagation without mistaking
an older build's HTTP 200 for readiness. Authorization errors fail immediately.
Each step is checkpointed; a partial release is not reported as complete.

If activation succeeded but readiness or the final purge failed, finish only
that step without uploading packages or activating versions again:

```sh
uv run compute/cloud/infra/provision.py purge-html \
  --inventory compute/cloud/pkg/fla-resources.local.json
```

This verifies the front's identity and deployed SHA before using the documented
`POST /service/{service_id}/purge/fla-html` endpoint. A purge error remains an
error; it never becomes a successful release or an implicit full redeploy.

## Early Hints

`make cloud-build` reads each exported route's `<head>` and writes
`pkg/early-hints.json`. It records that file's digest as `early_hints_sha256` in
`provenance.json`. Each route gets at most 10 links, in this order: stylesheets,
up to six boot scripts, then font preloads. Routes listed in
`frontend/static-export-policy.json` `earlyHintsDuckdbRoutes` also get
`rel=prefetch` links for the DuckDB worker and wasm. Keep that list in step with
the pages that start the DuckDB engine on load. DuckDB fetches both from a Web
Worker, which never consumes a document preload, so a preload would download
unused and warn in the console; a prefetch only warms the HTTP cache the worker
reads. Deploy rejects a hints file whose digest does not match. It writes the
hints into the front VCL's `#EARLYHINTS` block: the preloads as a 103 on
first-hop HTTP/2 and HTTP/3 GET document navigations, and all links, prefetches
included, as the `Link` header on the final 200 HTML response. Chrome ignores
prefetch in a 103. Every hinted route needs at least two preloads. API, auth, FOS, `_next`, `/duckdb`, `/geo`
and parquet paths are never hinted. Without a hints file, the block stays empty
and the VCL behaves as before.

## App shell cache

Deploy also writes the build SHA into the front VCL's `#BUILDKEY` block. Every
cached page and RSC file is keyed by build as well as by path and host, so a new
front version never serves an older build's HTML. Hashed `_next/static`,
`/duckdb`, `/geo` and FOS objects keep their build-independent keys. The
`fla-html` purge after readiness covers POPs that got the new VCL before the new
Compute. Analytics page shells are cached at the edge like `/`. Admin page
shells come from cache only for an edge-verified admin `fla_cdn` credential.
See `docs/cloud/security-route-access.md`. A frozen front source without the
block keeps passing app pages to Compute.

## Verify

```sh
uv run --with pytest pytest -q compute/cloud/infra
uv run --with ruff ruff check compute/cloud/infra
uv run --with ruff ruff format --check compute/cloud/infra
falco lint -I compute/cloud/vcl/front -I compute/cloud/vcl/front/tests compute/cloud/vcl/front/tests/main.vcl
falco test -I compute/cloud/vcl/front -I compute/cloud/vcl/front/tests compute/cloud/vcl/front/tests/main.vcl
```

Pytest also runs real falco tests against the stripped no-ERL variant. Falco
hardcodes `fastly.ff.visits_this_service`; its tests cannot prove actual
edge-to-shield forwarding. That remains a live acceptance check.

## Shielding

`build_front_plan` gives the `fla` and `fla_tick` backends `shield = iad-va-us`,
so every `fla` execution runs at the shield and Core Cache log buckets are shared.
`running_on()` may report a nearby POP when Fastly relocates shield traffic, so
code does not require a literal IAD POP; it records the actual `pop` on telemetry
rows and warns only on a persistent unexpected POP. Shielding adds a Virginia
round trip to every `/api/*` call. `x-fla-auth-fail` must survive the shield hop
(`unset` only on `fastly.ff.visits_this_service == 0`), and falco cannot prove the
real edge-to-shield behavior: confirm it live (`/api/*` rate limiting still
triggers once shielded). `fla-worker` never writes operational logs.

Lint and test both VCL variants with the `falco lint` / `falco test` commands
above (the no-ERL `tests-no-erl` variant is exercised by the pytest run).

Recorded GET contracts are under `compute/cloud/tests/fixtures/fastly-api/`. Each contains
its request, status, timestamp and redaction description. Token IDs/values and
full generated VCL are never recorded. The write-adapter tests verify 404 error
handling against recorded fixtures; 409, 422 and 429 write-error responses remain
unverified rather than fabricated. The `install-*` fixtures are actual readbacks from the bootstrap CLI, including store links, static TLS backends, write-only dictionaries and the clock.

Run `FLA_LIVE=1 uv run --with pytest pytest -q compute/cloud/infra/test_contracts.py` to
re-fetch the recorded GETs and fail on status or schema drift. This needs the
account token in the environment or the gitignored `.env`. It makes no writes.
Set `FLA_INVENTORY` to the corresponding install inventory to also re-fetch its
resource readbacks. Schema matching checks observed fields/types and list
variants; a recorded null does not establish a non-null primitive's type.

## Front VCL and storage routing

Bootstrap prepares `fla_front` on both Compute services, pointing to the front's
public domain rather than the Compute service itself. It also prepares fixed
regional FOS backends for the nine regions in Fastly's Shield/Object Storage map (`SHIELD_MAP`). Every backend
uses the domain as its address, override host, SNI and certificate hostname,
with IPv6 preference disabled. A normal, separately approved CLI deployment
adds missing backends to existing installs' drafts before validation. It refuses
to replace a backend whose domain identity differs.

The front has one registry item per service: `<sid>` -> `<bucket>|<region>` in
`fla_fos_buckets`. The write-only `fla_fos_credentials` dictionary holds
`<sid>.ak` and `<sid>.sk`; `fla_front_auth` holds the app-level `cdn_key`.
Bootstrap seeds the CDN key; provisioning synchronizes it for existing installs.
No key values belong in inventory or evidence.

Provisioning adds the selected region's backend and request condition to the
existing front, using a config-only draft when needed. The condition reads the
front's internally generated `x-fla-fos-region`; customer headers cannot select
it. The app backend condition excludes `/fos/`. No per-service CDN or Compute
package deployment is part of provisioning.

`/fos/<sid>/<key>` permits authenticated GET/HEAD only. It rejects missing keys
and unknown services before cache lookup, strips application credentials, signs
the storage request, and uses 20 MiB segmented caching. Listings and query-bearing
reads bypass cache. The cache identity includes the resolved bucket and region
so re-provisioning cannot reuse objects from an old bucket.

`querystring.filter_except` requires `querystring.filtersep()` between names, so
the Cloud front VCL uses the documented separator and tests that `prefix` and `max-keys`
survive while credentials and unexpected parameters do not, without altering the logging capture templates.
