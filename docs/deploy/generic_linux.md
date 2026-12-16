# Deploy to a generic Linux VM (bare metal, Linode, DigitalOcean, Hetzner, etc.)

This runbook covers running the stack on any Linux host that does not provide
a cloud metadata service or a vendor secrets manager. The backend image is
the same as every other platform; only the host-provisioning steps differ.

## 1. Host provisioning

- **Distro**: Debian 12, Ubuntu 22.04, or any recent systemd-based distro
  that has a current `docker-ce` package. Alpine works but requires the
  community Docker package and a couple of glibc workarounds — stick with
  glibc distros for the production VM.
- **Sizing**: 2 vCPU / 8 GB RAM is the minimum for running ClickHouse 26.9.1,
  PostgreSQL 16, the stateless ingest worker, the FastAPI backend, and the
  Next.js frontend together. 4 vCPU / 16 GB RAM is the comfortable size for a
  busy single-tenant deploy. Provider-specific starting points:
  - Linode: `g6-standard-2` (4 GB) is too small; use `g6-standard-4` (8 GB)
    or `g6-standard-6` (16 GB).
  - DigitalOcean: `s-2vcpu-8gb` (Basic) or `g-2vcpu-8gb` (General Purpose).
  - Hetzner: `CX32` (4 GB) is too small; use `CX42` (8 GB) or `CCX13`
    (Dedicated 16 GB) for headroom.
  - Bare metal: any box with 8 GB+ RAM, an SSD, and a 1 Gbps NIC.
- **Storage**: a 100 GB+ SSD for the OS and container images, mounted as
  `/`. Mount the data directory at `/mnt/app-data` — either as a separate
  block-storage volume (Linode Block Storage, DO Volumes, Hetzner Volumes)
  or as a directory on the root disk if the provider doesn't offer
  attachable volumes. **A separate volume is strongly preferred** — it lets
  you snapshot, resize, and migrate the data independently of the OS.
- **No metadata service guarantees**: bare-metal and most VPS providers do
  not expose a `169.254.169.254` metadata endpoint. Even when they do
  (DigitalOcean droplets have one), it typically returns only network
  configuration, never credentials. The application never reads from the metadata service.
- **Firewall**: use `ufw` (Debian/Ubuntu) or the provider's network
  firewall. Required rules:
  - `tcp/443` from Fastly's complete published IPv4 and IPv6 CIDR lists
  - `tcp/80` from Fastly's complete published IPv4 and IPv6 CIDR lists
    (origin pulls)
  - `tcp/22` from your home or bastion IP only — operators reach `/admin`
    via SSH tunnel
  - egress: all (backend pulls from Fastly Object Storage over HTTPS)

  `ufw` must allow the complete current Fastly IPv4 **and IPv6** list. Do not
  copy one example range and assume it is representative. Confirm IPv6 is
  enabled in `/etc/default/ufw`, then fetch the authoritative list at install
  time. Install `curl` and `python3` first if the host image does not include
  them:

  ```sh
  sudo ufw default deny incoming
  sudo ufw default allow outgoing
  sudo ufw allow from <your-admin-ip> to any port 22
  for cidr in $(
    curl -fsS https://api.fastly.com/public-ip-list |
      python3 -c 'import json,sys; d=json.load(sys.stdin); print(*d["addresses"], *d["ipv6_addresses"])'
  ); do
    sudo ufw allow from "$cidr" to any port 80 proto tcp
    sudo ufw allow from "$cidr" to any port 443 proto tcp
  done
  sudo ufw enable
  ```

  Reconcile these rules when Fastly changes the published list. The Caddy
  allowlist is a second, separate copy. The current
  `scripts/refresh_fastly_cidrs.py` helper refreshes only
  `@from_fastly_v4`; also compare the API's `ipv6_addresses` with
  `@from_fastly_v6`, update both matchers as needed, then
  [validate the Caddyfile and recreate `caddy`](gce.md#apply-caddyfile-changes).

## 2. Docker install

```sh
sudo apt-get update
sudo apt-get install -y ca-certificates curl gnupg git
sudo install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/$(. /etc/os-release && echo $ID)/gpg | \
  sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] \
  https://download.docker.com/linux/$(. /etc/os-release && echo $ID) \
  $(. /etc/os-release && echo $VERSION_CODENAME) stable" \
  | sudo tee /etc/apt/sources.list.d/docker.list
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
sudo usermod -aG docker $USER
# Log out and back in so the group membership applies.
docker compose version  # confirm v2.x
```

## 3. Volume mount

If your provider offers attachable block storage:

```sh
# Confirm the device with `lsblk` (Linode: /dev/sdc, DO: /dev/disk/by-id/...,
# Hetzner: /dev/disk/by-id/scsi-...)
sudo mkfs.ext4 /dev/sdX
sudo mkdir -p /mnt/app-data
sudo mount /dev/sdX /mnt/app-data
echo "UUID=$(sudo blkid -s UUID -o value /dev/sdX) /mnt/app-data ext4 defaults,nofail 0 2" \
  | sudo tee -a /etc/fstab
```

If the host has only a root disk:

```sh
sudo mkdir -p /mnt/app-data
# Same path; just no separate device. Snapshots and resize now require
# resizing the root volume.
```

Either way:

```sh
sudo chown -R $USER:$USER /mnt/app-data
mkdir -p /mnt/app-data/{data,configs,postgres,clickhouse}
```

## 4. Caddy / SSL

Fastly terminates TLS at the edge and reverse-proxies to the origin on `:80`,
so Caddy on the VM speaks plain HTTP on `:80` (see `Caddyfile`'s `auto_https disable_redirects`).

If you also want a direct LE certificate (for a staging host that bypasses
Fastly), drop the `auto_https disable_redirects` line and replace `:80 {` with `your.host {`.
LE's HTTP-01 challenge needs port 80 reachable from the public internet —
temporarily open the firewall to `0.0.0.0/0` for `tcp/80` during the cert
handshake. For DNS-01 with Cloudflare, add the Caddy `cloudflare` DNS module
to the custom Caddy image and set `CLOUDFLARE_API_TOKEN` in the env file.

DNS-01 is the recommended path on bare metal — you do not have to open port
80 to the public internet, and the cert renews unattended every 60 days.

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
[gce.md](gce.md), including its selective container replacement, Caddy
safeguards, and deep-readiness polling. A new release is a fresh install
([reinstall guide](../MIGRATION_v3.0.0_GUIDE.md)). Do not replace it with one broad
`up -d --build`, which unnecessarily recreates dependencies and can take
Caddy offline.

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

No vendor secrets manager exists on bare metal / generic VPS. Credentials
come from an env file. Two patterns, in order of preference:

1. **`.env` file at `/mnt/app-data/fastly-log-analytics/.env`** with
   `chmod 600` and owned by the deploy user. `docker compose` reads this
   file automatically when starting the stack. The file lives on the data
   disk so it survives an OS reinstall but not a disk loss — back it up
   alongside any other secrets you care about (1Password, Bitwarden,
   `pass`, an encrypted git repo).
2. **External secrets fetcher**: a wrapper script that pulls from a
   self-hosted Vault / Doppler / Infisical / Bitwarden CLI before invoking
   `docker compose up`. Use this if you have more than one operator
   sharing the VM — it keeps the long-lived secret off the box entirely.

Whichever you pick, **do not** bake credentials into the docker image — the
image is built from a public repo.

### Backing up `.env`

A common mistake: deploy works, env file is on the VM, then six months later
the disk dies and the only copy of the Fastly access key is gone. Mitigation:

```sh
# On your laptop, immediately after first deploy:
scp deploy@your-vm:/mnt/app-data/fastly-log-analytics/.env ~/secrets/vm-env-backup
# Then store ~/secrets/vm-env-backup in your password manager.
```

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
ssh -L 3000:127.0.0.1:3000 <user>@<vm-ip>
# then browse to http://localhost:3000/admin
```

The frontend middleware sees no `X-Proxied-By-Caddy` header on the tunneled
connection (which presents a loopback IP) and serves `/admin`.

### Provider-specific gotchas

- **DigitalOcean**: the default Cloud Firewall opens nothing — you must add
  rules explicitly. The default droplet image has `ufw` installed but
  disabled.
- **Linode**: Linode's Cloud Firewall is separate from `ufw`. Pick one
  layer to own the rules — running both means every change happens twice.
- **Hetzner**: Hetzner's Cloud Firewall is at the network layer; `ufw` is
  on the host. Same advice as Linode.
- **Bare metal**: no provider firewall at all — `ufw` (or `nftables`) is
  the only line of defense. Confirm rules with `sudo ufw status numbered`
  before exposing the box.
