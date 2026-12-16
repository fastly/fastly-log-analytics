# Single-VM Docker deployment (Google Compute Engine example)

This guide deploys the Docker Compose stack on one VM, using GCE as the worked
example. The same stack runs unchanged on AWS / Azure / bare metal; only the
host-provisioning steps differ. Production uses `docker-compose.yml` plus the
`docker-compose.prod.yml` overlay (host networking, loopback-only binds,
PostgreSQL 16 and ClickHouse 26.9.1 bound to `127.0.0.1`, anti-spoofing proxy settings), not a plain
`docker compose up`. Set `POSTGRES_PASSWORD`, `CLICKHOUSE_PASSWORD`, and `HIGH_SCALE_CURSOR_SECRET` in your environment or `.env`
before the first start; the built-in defaults are development values (`docker-compose.prod.yml` fails closed if any of the three is unset).

## 1. Host provisioning

- **Image**: `debian-12-bookworm-v*` or `ubuntu-2204-jammy-v*`. Both ship a
  recent enough kernel for the Docker overlay2 driver.
- **Machine type**: `e2-standard-2` (2 vCPU / 8 GB) is the minimum for running
  ClickHouse 26.9.1, PostgreSQL 16, the stateless ingest worker, the FastAPI
  backend, and the Next.js frontend together. `e2-standard-4` (16 GB) is the
  comfortable size for a busy single-tenant deploy.
- **Boot disk**: 50 GB pd-balanced is fine for the OS plus container images.
- **Data disk**: attach a separate persistent disk (100-500 GB pd-balanced
  depending on ClickHouse retention) and mount at `/mnt/app-data`. The data
  directory must live on a persistent disk — the boot disk is fine for
  software but a separate disk lets you snapshot data without snapshotting
  the OS.
- **Metadata service**: GCE's metadata service lives at `169.254.169.254`
  (the same link-local IP as AWS and Azure). The application never reads from the
  metadata service; restrict host-process access to it at the VM level.
- **Firewall rules** (VPC firewall, applied via tags):
  - `tcp/443` from Fastly's published v4 CIDR ranges (see `Caddyfile`)
  - `tcp/80` from Fastly's published v4 CIDR ranges (origin pulls)
  - `tcp/22` from your bastion or admin IP only — operators reach `/admin`
    via SSH tunnel (the frontend middleware blocks `/admin` when the Caddy
    proxy marker header is present)
  - egress: all (backend pulls from Fastly Object Storage over HTTPS)

## 2. Docker install

```sh
sudo apt-get update
sudo apt-get install -y ca-certificates curl gnupg git
sudo install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/debian/gpg | \
  sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] \
  https://download.docker.com/linux/debian $(. /etc/os-release && echo $VERSION_CODENAME) stable" \
  | sudo tee /etc/apt/sources.list.d/docker.list
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
sudo usermod -aG docker $USER
# Log out and back in so the group membership applies.
docker compose version  # confirm v2.x
```

## 3. Volume mount

```sh
# After attaching the data disk in the console (it shows up as /dev/sdb):
sudo mkfs.ext4 /dev/sdb
sudo mkdir -p /mnt/app-data
sudo mount /dev/sdb /mnt/app-data

# Persist across reboots:
echo "UUID=$(sudo blkid -s UUID -o value /dev/sdb) /mnt/app-data ext4 defaults,nofail 0 2" \
  | sudo tee -a /etc/fstab

sudo chown -R $USER:$USER /mnt/app-data
mkdir -p /mnt/app-data/{data,configs,postgres,clickhouse}
```

`docker-compose.prod.yml` bind-mounts `/mnt/app-data/{configs,data,postgres,clickhouse}`
directly into the `backend`, `worker`, `postgres`, and `clickhouse` containers (overriding the relative
paths in `docker-compose.yml`), so `/mnt/app-data` must exist at that path.

## 4. Caddy / SSL

Fastly terminates TLS at the edge and reverse-proxies to the origin on `:80`,
so Caddy on the VM speaks plain HTTP on `:80` (see `Caddyfile`'s `auto_https disable_redirects`).

If you also want a direct LE certificate (for a staging host that bypasses
Fastly), drop the `auto_https disable_redirects` line and replace `:80 {` with `your.host {`.
LE's HTTP-01 challenge needs port 80 reachable from the public internet —
open the firewall to `0.0.0.0/0` for `tcp/80` during the cert handshake.
For DNS-01 with Cloudflare, add the Caddy `cloudflare` DNS module to the
custom Caddy image and set `CLOUDFLARE_API_TOKEN` in the env file.

### Origin verification

Caddy trusts `Fastly-Client-IP` only from Fastly's edge ranges, but every
Fastly customer service connects from those same ranges. Without a shared
value, another Fastly service pointed at your origin could choose the client
IP that the invite allowlist and login lockouts see. To close that gap:

1. Generate a long random value and add it to your Fastly service as a
   request header: **Content → Headers**, type *Request*, action *Set*,
   destination `http.X-FLA-Origin-Verify`, source `"<value>"`. Activate the
   version.
2. Set `FLA_ORIGIN_VERIFY_SECRET=<value>` in `.env`, then recreate Caddy
   (see [Apply Caddyfile changes](#apply-caddyfile-changes)).

Caddy strips the header before proxying and redacts it from its logs. Leave
`FLA_ORIGIN_VERIFY_SECRET` unset to keep the edge-range check alone. Set the
Fastly header before the env value: once the value is set, requests without
it keep working but fall back to the Fastly POP address for client-IP checks.

## 5. First deploy + restart flow

```sh
cd /mnt/app-data
git clone --branch v3.0.0-rc2 https://github.com/fastly/fastly-log-analytics.git
cd fastly-log-analytics
# Create .env from .env.example and set POSTGRES_PASSWORD, CLICKHOUSE_PASSWORD, and HIGH_SCALE_CURSOR_SECRET.
# The backend and worker run as UID/GID 1000: make data/, configs/ and the
# database directories writable as needed (sudo chown -R 1000:1000 /mnt/app-data/{data,configs}).
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
```

Once the stack is up, provision your services from the wizard. To bring back a lost install's
services from FOS instead, follow the [High-Scale cold-start recovery](../disaster-recovery.md#high-scale-cold-start-recovery).

To redeploy the same release (after changing `.env`, a config file, or to rebuild the images), use
a small restart script like the one below (it works on every platform). It doesn't pull code:
moving to a new release is a fresh install, not an in-place update. Tear down your services, install
the new release from a fresh checkout of its tag, and provision again (see
[the reinstall guide](../MIGRATION_v3.0.0_GUIDE.md)).

**Do not use a bare `docker compose up -d --build` for a redeploy.** It takes
the whole stack down, including Caddy — and Caddy is both the sole ingress and
the thing that serves the styled auto-refreshing "updating" page (see
`handle_errors` in the `Caddyfile`). With Caddy down, visitors get the
browser's connection-refused error for the length of the deploy instead of
that page. Three specifics make the difference between ~45 s of downtime and
~1 s:

- **Build before stopping anything.** The build is the slow part; the old
  containers serve throughout it.
- **`--no-deps`, and never rebuild Caddy.** Caddy carries
  `depends_on: frontend`, so a plain `up -d` recreates it every deploy even
  though its image is unchanged. Worse, `compose build` with no service list
  rebuilds it too, and `caddy/Dockerfile` runs `xcaddy build`, which
  recompiles and yields a **new image id every time** — so compose then
  recreates it on principle. Build only `backend worker frontend`. A `Caddyfile`
  edit requires [validation and a container recreate](#apply-caddyfile-changes),
  not an image rebuild. Rebuild the Caddy image only if its build inputs change.
- **Recreate backend/worker and frontend as separate commands.** The base
  compose has `frontend depends_on backend: condition: service_healthy`, so
  naming both in one `up` makes compose hold the frontend until the backend
  healthcheck passes — roughly 40 s of extra downtime on its own.

```sh
#!/usr/bin/env bash
# restart.sh on the VM (save it yourself; it is not part of the repo)
set -uo pipefail
cd /mnt/app-data/fastly-log-analytics
COMPOSE=(docker compose -f docker-compose.yml -f docker-compose.prod.yml)

# 1. Build the app images while the current stack keeps serving.
"${COMPOSE[@]}" build backend worker frontend || {
  echo "build failed — nothing stopped, old stack still serving"; exit 1; }

# 2. Swap the app containers. Separate commands so compose can't serialize
#    the frontend behind the backend healthcheck.
"${COMPOSE[@]}" up -d --no-deps backend worker
"${COMPOSE[@]}" up -d --no-deps frontend

# 3. Poll the SAME readiness signal as the Docker healthcheck in
# docker-compose.prod.yml. Check the response BODY, not just the HTTP status:
# `/api/health` returns 200 the moment the HTTP server binds, but its body says
# "initializing" until the per-service warm-up loop (`_background_startup` in
# `backend/core/lifespan.py`) finishes, then the top-level "status":"ok".
echo "site is serving; waiting for warm-up (safe to Ctrl-C)..."
for i in $(seq 1 100); do  # 100 * 15s = 25 min budget, matches compose start_period
  if curl -fsS 'http://localhost:8000/api/health' 2>/dev/null | grep -q '^{"status":"ok"'; then
    echo "backend warm after $((i * 15))s"
    exit 0
  fi
  sleep 15
done
echo "backend did not report ready within 25 min — check: curl -s 'http://localhost:8000/api/health?deep=1&stale_minutes=180'" >&2
exit 1
```

### Apply Caddyfile changes

The production `Caddyfile` sets `admin off`, so Caddy can't reload in place.
Validate the edited file in a one-off container with a fresh bind mount.
Only if validation succeeds, recreate just `caddy`. Expect a brief interruption
at the ingress.

```sh
docker compose -f docker-compose.yml -f docker-compose.prod.yml run --rm --no-deps caddy \
  caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile &&
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --no-deps --force-recreate caddy
```

An already-loaded browser tab doesn't do a full navigation, so it never sees
Caddy's page — its in-flight XHR just fails. `useBootstrap` therefore polls
while (and only while) the bootstrap query is errored, so an open tab
reconnects on its own once the backend is back.

The browser needs a hard-refresh after a frontend rebuild — Caddy and the
Next.js static asset hashes are cached aggressively.

### Optional systemd unit

```ini
# /etc/systemd/system/fastly-log-analytics.service
[Unit]
Description=Fastly Log Analytics docker compose stack
Requires=docker.service
After=docker.service network-online.target
Wants=network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=/mnt/app-data/fastly-log-analytics
ExecStart=/usr/bin/docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d
ExecStop=/usr/bin/docker compose -f docker-compose.yml -f docker-compose.prod.yml down

[Install]
WantedBy=multi-user.target
```

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now fastly-log-analytics
```

## 6. Secrets management

The stack reads database and auth secrets (`POSTGRES_PASSWORD`, `METADATA_DSN`,
`CLICKHOUSE_PASSWORD`, `HIGH_SCALE_CURSOR_SECRET`, `SESSION_TOKEN_SECRET`,
`ADMIN_GATEWAY_SECRET`, `OAUTH_*`) from environment variables. Service configuration, including FOS credentials, is stored in
PostgreSQL (`service_configs` table).
Three options for managing VM environment secrets, in order of preference:

1. **Google Secret Manager** + a wrapper script that exports the values before
   `docker compose up`. The instance's default service account needs
   `roles/secretmanager.secretAccessor` on the specific secret only.
2. **Instance service account + service account key file** mounted into the
   container. Less preferred — long-lived JSON keys are a known compromise
   vector. If you must, restrict the SA's IAM role to the minimum (read one
   secret).
3. **`.env` file at `/mnt/app-data/fastly-log-analytics/.env`** with
   `chmod 600`. Simplest; acceptable for solo-dev deploys. Not acceptable
   if multiple operators share the VM.

Do **not** bake credentials into the docker image — the image is built from a
public repo.

## 7. Post-deploy verification

```sh
# Backend up?
curl -fsS http://localhost:8000/api/health

# Frontend up?
curl -fsSI http://localhost:3000 | head -1

# Caddy fronting both?
curl -fsS http://localhost/api/health

# End-to-end through Fastly:
curl -fsS https://your.fastly.host/api/health

# Logs:
docker compose logs --tail 100 backend
docker compose logs --tail 100 frontend
docker compose logs --tail 100 caddy | jq 'select(.status >= 400)'
```

To reach `/admin`, forward the frontend port over SSH (the tunneled connection presents a loopback address):

```sh
ssh -L 3000:127.0.0.1:3000 <user>@<instance-external-ip>
# then browse to http://localhost:3000/admin
```

The frontend middleware sees no `X-Proxied-By-Caddy` header on the tunneled
connection (which presents a loopback IP) and serves `/admin`.

## 8. RUM: self-hosted Faro Web SDK version

The generated RUM tracker (`backend/provision/rum_assets.py`, `generate_rum_tracker_js`) always loads the Faro Web SDK from `/js/faro-sdk.js`, a first-party path on the service's own domain served from FOS by the RUM asset VCL. There is no CDN fallback, so enabling RUM always downloads, integrity-verifies and uploads a bundle to the service's FOS bucket.

`cfg["rum"]["faro_version"]` pins the version; when unset it defaults to `DEFAULT_FARO_VERSION` in `backend/core/faro_versions.py`. A service enabled before a pin existed adopts the default on its next RUM sync tick, which uploads the bundle, persists the pin and reconciles the deployed VCL.

**Changing versions:** use the admin RUM page (`/admin/rum`): it shows the deployed version, lets you pick a target from the available versions and streams upload/reconcile progress. Never edit `faro_content_hash` or `faro_fos_etag_md5` by hand; the reconcile step owns them, and clobbering them makes it re-upload the bundle on every tick.
