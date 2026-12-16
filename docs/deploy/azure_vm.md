# Deploy to Azure VM

This runbook covers running the stack on an Ubuntu 22.04 Azure Linux VM with
Docker + docker compose. The backend image is the same as every other
platform; only the host-provisioning steps differ.

## 1. Host provisioning

- **Image**: `Canonical:0001-com-ubuntu-server-jammy:22_04-lts-gen2:latest`.
- **VM size**: `Standard_D2s_v5` (2 vCPU / 8 GB RAM) is the minimum for running
  ClickHouse 26.9.1, PostgreSQL 16, the stateless ingest worker, the FastAPI
  backend, and the Next.js frontend together. `Standard_D4s_v5` (16 GB) is the
  comfortable size for a busy single-tenant deploy.
- **OS disk**: 64 GB Premium SSD (P10) is sufficient for the OS plus
  container images.
- **Data disk**: attach a separate managed disk (128-512 GB Premium SSD)
  and mount at `/mnt/app-data`. Azure's ephemeral OS disk option is not
  appropriate for the data directory — use a managed disk so the data
  survives VM stop/dealloc.
- **Metadata service (IMDS)**: lives at `169.254.169.254` (same link-local
  IP as AWS and GCE). The application never reads from the metadata service.
- **NSG rules** (inbound, attached to the NIC or subnet):
  - `tcp/443` from Fastly's published v4 CIDR ranges (see `Caddyfile`)
  - `tcp/80` from Fastly's published v4 CIDR ranges (origin pulls)
  - `tcp/22` from your bastion or admin IP only — operators reach `/admin`
    via SSH tunnel (the frontend middleware blocks `/admin` when the
    Caddy proxy marker header is present)
  - outbound: allow `tcp/443` to the internet (backend pulls from Fastly
    Object Storage). Azure's default outbound rule already permits this,
    but check if your subscription has a custom NSG that locks egress.

## 2. Docker install

```sh
sudo apt-get update
sudo apt-get install -y ca-certificates curl gnupg git
sudo install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg | \
  sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] \
  https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo $VERSION_CODENAME) stable" \
  | sudo tee /etc/apt/sources.list.d/docker.list
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
sudo usermod -aG docker $USER
# Log out and back in so the group membership applies.
docker compose version  # confirm v2.x
```

## 3. Volume mount

```sh
# After attaching the data disk in the portal (typically shows as /dev/sdc):
lsblk  # confirm the device
sudo mkfs.ext4 /dev/sdc
sudo mkdir -p /mnt/app-data
sudo mount /dev/sdc /mnt/app-data

# Persist across reboots:
echo "UUID=$(sudo blkid -s UUID -o value /dev/sdc) /mnt/app-data ext4 defaults,nofail 0 2" \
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
open the NSG to `Internet` (Azure service tag) for `tcp/80` during the
cert handshake. For DNS-01 with Cloudflare, add the Caddy `cloudflare`
DNS module to the custom Caddy image and set `CLOUDFLARE_API_TOKEN` in
the env file.

Azure also offers Azure Front Door + App Service as a managed TLS terminator
if you want to skip Fastly. The stack does not care — it just sees plain
HTTP on `:80` either way.

## 5. First deploy + restart flow

```sh
cd /mnt/app-data
git clone --branch v3.0.0-rc2 https://github.com/fastly/fastly-log-analytics.git
cd fastly-log-analytics
# Create .env from .env.example and set POSTGRES_PASSWORD, CLICKHOUSE_PASSWORD, and HIGH_SCALE_CURSOR_SECRET.
# The backend and worker run as UID/GID 1000: make data/ and configs/ writable by that user
# (sudo chown -R 1000:1000 /mnt/app-data/{data,configs}).
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
```

Once the stack is up, provision your services from the wizard. To bring back a lost install's
services from FOS instead, follow the [High-Scale cold-start recovery](../disaster-recovery.md#high-scale-cold-start-recovery).

To redeploy the same release, use the low-downtime `restart.sh` sequence in
[gce.md](gce.md), including its Caddy safeguards. A new release is a fresh
install ([reinstall guide](../MIGRATION_v3.0.0_GUIDE.md)). When using the Key Vault wrapper
below, define its Compose array as:

```sh
COMPOSE=(/usr/local/sbin/fla-with-azure-secrets docker compose \
  -f docker-compose.yml -f docker-compose.prod.yml)
```

Do not replace the reference sequence with one broad `up -d --build`; that
unnecessarily recreates dependencies and can take Caddy offline.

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
User=<deploy-user>

[Install]
WantedBy=multi-user.target
```

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now fastly-log-analytics
```

Replace `<deploy-user>` before installing the unit. If the deployment uses
Key Vault, also replace both lifecycle commands with:

```ini
ExecStart=/usr/local/sbin/fla-with-azure-secrets /usr/bin/docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d
ExecStop=/usr/local/sbin/fla-with-azure-secrets /usr/bin/docker compose -f docker-compose.yml -f docker-compose.prod.yml down
```

The ID file contains only vault and secret names, not secret values, and
should be root-owned mode `0644` or stricter.

## 6. Secrets management

The stack reads database and auth secrets (`POSTGRES_PASSWORD`, `METADATA_DSN`,
`CLICKHOUSE_PASSWORD`, `HIGH_SCALE_CURSOR_SECRET`, `SESSION_TOKEN_SECRET`,
`ADMIN_GATEWAY_SECRET`, `OAUTH_*`) from environment variables. Service configuration, including FOS credentials, is stored in
PostgreSQL (`service_configs` table).
Two options for managing VM environment secrets, in order of preference:

1. **Azure Key Vault + system-assigned managed identity**. Enable a managed
   identity on the VM, grant it `get` on the specific Key Vault secret
   (`get` only — not `list`). Install Azure CLI from Microsoft's current
   package repository, then create
   `/etc/fastly-log-analytics/azure-secret-ids`:

   ```sh
   AZURE_KEY_VAULT=<vault-name>
   AZURE_POSTGRES_PASSWORD_SECRET=<secret-name>
   AZURE_CLICKHOUSE_PASSWORD_SECRET=<secret-name>
   AZURE_CURSOR_SECRET=<secret-name>
   ```

   Create `/usr/local/sbin/fla-with-azure-secrets` as root, mode `0755`:

   ```sh
   #!/usr/bin/env bash
   set -euo pipefail

   set -a
   . /etc/fastly-log-analytics/azure-secret-ids
   set +a

   : "${AZURE_KEY_VAULT:?missing AZURE_KEY_VAULT}"
   : "${AZURE_POSTGRES_PASSWORD_SECRET:?missing AZURE_POSTGRES_PASSWORD_SECRET}"
   : "${AZURE_CLICKHOUSE_PASSWORD_SECRET:?missing AZURE_CLICKHOUSE_PASSWORD_SECRET}"
   : "${AZURE_CURSOR_SECRET:?missing AZURE_CURSOR_SECRET}"

   az login --identity --allow-no-subscriptions >/dev/null
   export POSTGRES_PASSWORD="$(
     az keyvault secret show --vault-name "$AZURE_KEY_VAULT" \
       --name "$AZURE_POSTGRES_PASSWORD_SECRET" --query value --output tsv
   )"
   export CLICKHOUSE_PASSWORD="$(
     az keyvault secret show --vault-name "$AZURE_KEY_VAULT" \
       --name "$AZURE_CLICKHOUSE_PASSWORD_SECRET" --query value --output tsv
   )"
   export HIGH_SCALE_CURSOR_SECRET="$(
     az keyvault secret show --vault-name "$AZURE_KEY_VAULT" \
       --name "$AZURE_CURSOR_SECRET" --query value --output tsv
   )"
   exec "$@"
   ```

   Add equivalent secret-name variables and exports for optional auth secrets
   the install enables. Use the wrapper for manual restarts and systemd.
   Rotated values are loaded on the next invocation; no long-lived cloud
   credential is stored on the VM.
2. **`.env` file with the application secrets directly**, mode `0600` and
   owned by the deploy user. This is simpler but leaves long-lived values on
   the managed disk. Use it only when managed identity is unavailable and the
   operational tradeoff is acceptable.

Prefer managed identity whenever the subscription permits it. The wrapper
obtains a short-lived access token and never stores a long-lived Azure
credential on the VM.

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
ssh -L 3000:127.0.0.1:3000 <user>@<vm-public-ip>
# then browse to http://localhost:3000/admin
```

If you use Azure Bastion instead of a public IP, the tunnel goes through the
Bastion service — see Azure Bastion's native client documentation for the
exact `az network bastion tunnel` invocation.
