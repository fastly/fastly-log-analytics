# Deploy to AWS EC2

This runbook covers running the stack on an Amazon Linux 2023 EC2 instance with
Docker + docker compose. The backend image is the same as every other platform;
only the host-provisioning steps differ.

## 1. Host provisioning

- **AMI**: Amazon Linux 2023 (al2023-ami-*). Ubuntu 22.04 also works — switch
  `dnf` for `apt` in the install steps if you prefer it.
- **Instance type**: `t3.large` (2 vCPU / 8 GB RAM) is the minimum for running
  ClickHouse 26.9.1, PostgreSQL 16, the stateless ingest worker, the FastAPI
  backend, and the Next.js frontend together. `t3.xlarge` (16 GB) is the
  comfortable size for a busy single-tenant deploy.
- **EBS volume**: a single 100 GB gp3 root volume is sufficient for the OS plus
  the container images. Attach a second gp3 volume (100-500 GB depending on
  ClickHouse retention) and mount it at `/mnt/app-data`. The durable data directory
  must be on EBS — the instance store on `t3` types is ephemeral and will
  vanish on stop/start.
- **IMDSv2**: Amazon Linux 2023 defaults to IMDSv2 (session-token required).
  The backend does not call the metadata service in production
  paths. **Do not
  re-enable IMDSv1** on the instance; if you ever need to read instance
  metadata for debugging, use:

  ```sh
  TOKEN=$(curl -X PUT "http://169.254.169.254/latest/api/token" \
    -H "X-aws-ec2-metadata-token-ttl-seconds: 60")
  curl -H "X-aws-ec2-metadata-token: $TOKEN" \
    http://169.254.169.254/latest/meta-data/instance-id
  ```

- **Security group rules** (inbound):
  - `tcp/443` from Fastly's published v4 CIDR ranges (see `Caddyfile`)
  - `tcp/80` from Fastly's published v4 CIDR ranges (origin pulls)
  - `tcp/22` from your bastion or admin IP only — the SSH port-forward is
    how operators reach `/admin` (the frontend middleware blocks `/admin`
    when the Caddy proxy marker header is present, so admin traffic must
    bypass Caddy via SSH tunnel)
  - egress: all (the backend pulls from Fastly Object Storage over HTTPS)

## 2. Docker install

```sh
sudo dnf install -y docker git
sudo systemctl enable --now docker
sudo usermod -aG docker ec2-user
# Log out and back in so the group membership applies.

# Compose v2 plugin (Amazon Linux 2023 packages it as docker-compose-plugin):
sudo dnf install -y docker-compose-plugin
docker compose version  # confirm v2.x
```

## 3. Volume mount

```sh
# After attaching a second EBS volume in the console:
sudo mkfs.ext4 /dev/nvme1n1     # confirm device with `lsblk` first
sudo mkdir -p /mnt/app-data
sudo mount /dev/nvme1n1 /mnt/app-data

# Persist across reboots:
echo "UUID=$(sudo blkid -s UUID -o value /dev/nvme1n1) /mnt/app-data ext4 defaults,nofail 0 2" \
  | sudo tee -a /etc/fstab

sudo chown -R ec2-user:ec2-user /mnt/app-data
mkdir -p /mnt/app-data/{data,configs,postgres,clickhouse}
```

`docker-compose.prod.yml` bind-mounts `/mnt/app-data/{configs,data,postgres,clickhouse}`
directly into the `backend`, `worker`, `postgres`, and `clickhouse` containers (overriding the relative
paths in `docker-compose.yml`), so `/mnt/app-data` must exist at that path.

## 4. Caddy / SSL

Fastly terminates TLS at the edge and reverse-proxies to the origin on `:80`,
so Caddy on the VM speaks plain HTTP on `:80` (see `Caddyfile`'s `auto_https disable_redirects`).

If you also want a direct LE certificate (e.g. for a staging host that bypasses
Fastly), drop the `auto_https disable_redirects` line and replace `:80 {` with `your.host {`.
LE's HTTP-01 challenge needs port 80 reachable from the public internet — open
the security group to `0.0.0.0/0` for `tcp/80` during the cert handshake. For
DNS-01 (Cloudflare), add the Caddy `cloudflare` DNS module to the custom Caddy
image and set the `CLOUDFLARE_API_TOKEN` env var.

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
install ([reinstall guide](../MIGRATION_v3.0.0_GUIDE.md)). When using the Secrets Manager
wrapper below, define its Compose array as:

```sh
COMPOSE=(/usr/local/sbin/fla-with-aws-secrets docker compose \
  -f docker-compose.yml -f docker-compose.prod.yml)
```

Do not replace the reference sequence with one broad `up -d --build`; that
unnecessarily recreates dependencies and can take Caddy offline.

### Optional systemd unit

If you want the stack to come up after a reboot before any user logs in (the
`restart: unless-stopped` policy on the containers will do this once Docker
starts, but a unit gives you `systemctl status` visibility):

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
User=ec2-user

[Install]
WantedBy=multi-user.target
```

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now fastly-log-analytics
```

If the deployment uses Secrets Manager, replace both lifecycle commands with:

```ini
ExecStart=/usr/local/sbin/fla-with-aws-secrets /usr/bin/docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d
ExecStop=/usr/local/sbin/fla-with-aws-secrets /usr/bin/docker compose -f docker-compose.yml -f docker-compose.prod.yml down
```

The ID file contains only secret identifiers, not secret values, and should be
root-owned mode `0644` or stricter. Run `aws --version` first; install AWS CLI
v2 if the selected AMI does not include it.

## 6. Secrets management

The stack reads database and auth secrets (`POSTGRES_PASSWORD`, `METADATA_DSN`,
`CLICKHOUSE_PASSWORD`, `HIGH_SCALE_CURSOR_SECRET`, `SESSION_TOKEN_SECRET`,
`ADMIN_GATEWAY_SECRET`, `OAUTH_*`) from environment variables. Service configuration, including FOS credentials, is stored in
PostgreSQL (`service_configs` table).

Two options for managing VM environment secrets, in order of preference:

1. **AWS Secrets Manager through an EC2 instance profile.** Grant the instance
   role `secretsmanager:GetSecretValue` only for the required secret ARNs.
   Store each value as a plain Secrets Manager secret, then create
   `/etc/fastly-log-analytics/aws-secret-ids`:

   ```sh
   AWS_POSTGRES_PASSWORD_SECRET_ID=<secret-id-or-arn>
   AWS_CLICKHOUSE_PASSWORD_SECRET_ID=<secret-id-or-arn>
   AWS_CURSOR_SECRET_ID=<secret-id-or-arn>
   ```

   Create `/usr/local/sbin/fla-with-aws-secrets` as root, mode `0755`:

   ```sh
   #!/usr/bin/env bash
   set -euo pipefail

   set -a
   . /etc/fastly-log-analytics/aws-secret-ids
   set +a

   : "${AWS_POSTGRES_PASSWORD_SECRET_ID:?missing AWS_POSTGRES_PASSWORD_SECRET_ID}"
   : "${AWS_CLICKHOUSE_PASSWORD_SECRET_ID:?missing AWS_CLICKHOUSE_PASSWORD_SECRET_ID}"
   : "${AWS_CURSOR_SECRET_ID:?missing AWS_CURSOR_SECRET_ID}"

   export POSTGRES_PASSWORD="$(
     aws secretsmanager get-secret-value \
       --secret-id "$AWS_POSTGRES_PASSWORD_SECRET_ID" \
       --query SecretString --output text
   )"
   export CLICKHOUSE_PASSWORD="$(
     aws secretsmanager get-secret-value \
       --secret-id "$AWS_CLICKHOUSE_PASSWORD_SECRET_ID" \
       --query SecretString --output text
   )"
   export HIGH_SCALE_CURSOR_SECRET="$(
     aws secretsmanager get-secret-value \
       --secret-id "$AWS_CURSOR_SECRET_ID" \
       --query SecretString --output text
   )"
   exec "$@"
   ```

   Add equivalent secret-ID variables and exports for any optional auth
   secrets the install enables. The wrapper must be used by manual restarts
   and systemd; otherwise Compose will not receive the fetched values.
2. **`.env` file at `/mnt/app-data/fastly-log-analytics/.env`** owned by
   `ec2-user:ec2-user` (`chown ec2-user:ec2-user /mnt/app-data/fastly-log-analytics/.env && chmod 600 /mnt/app-data/fastly-log-analytics/.env`). Simplest, but the secret sits at rest on
   the EBS volume. Acceptable for solo-dev deploys; not acceptable if you
   have multiple admin operators.

Do **not** bake credentials into the docker image — the image is built from a
public repo and the registry layer is content-addressed, so any baked secret
leaks forever.

## 7. Post-deploy verification

```sh
# Backend up?
curl -fsS http://localhost:8000/api/health

# Frontend up?
curl -fsSI http://localhost:3000 | head -1

# Caddy fronting both?
curl -fsS http://localhost/api/health

# End-to-end through Fastly (replace with your hostname):
curl -fsS https://your.fastly.host/api/health

# Logs:
docker compose logs --tail 100 backend
docker compose logs --tail 100 frontend
docker compose logs --tail 100 caddy | jq 'select(.status >= 400)'
```

If `/api/health` returns 200 but `/admin` returns 403 via the public URL,
that is correct — the admin surface only opens for SSH-port-forwarded
connections (which present loopback IPs and bypass the analyst proxy header).

To reach `/admin`, forward the frontend port over SSH (the tunneled connection presents a loopback address):

```sh
ssh -L 3000:127.0.0.1:3000 ec2-user@<instance-public-ip>
# then browse to http://localhost:3000/admin
```
