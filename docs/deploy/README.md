# Deployment runbooks

These High-Scale runbooks target Linux VMs with Docker and the Compose v2 plugin. Each install
uses local PostgreSQL 16, ClickHouse 26.9.1, and persistent volumes for
operational metadata, analytical data, and local application state. Fastly
Object Storage (FOS) holds the source and archive objects that the ingest
pipeline reads and writes. The runbooks share the same Compose stack and Caddy
configuration, but provisioning, firewall, secrets, startup, restart, and
verification details vary by platform.

## Platform runbooks

- [Optional private telemetry](observability.md) — direct SDK export to Prometheus
  and Tempo, delivery checks, and Grafana in the local multipod Compose overlay.
  The minimal Helm option installs only the receivers.

- [Optional admin mTLS gateway](admin-mtls.md) —
  shared Docker Compose/Kubernetes gateway, operator-owned certificates,
  [client installation, expiry and emergency CA rotation](../../deploy/chart/admin-gateway/README.md). The
  gateway is opt-in; retain host-management SSH.

- [aws_ec2.md](aws_ec2.md) — Amazon Linux 2023 + Docker, IMDSv2 session-token note, SG rules, EBS volume mount, optional systemd unit.
- [gce.md](gce.md) — Debian/Ubuntu + Docker, persistent-disk mount, `restart.sh` same-release redeploy flow.
- [azure_vm.md](azure_vm.md) — Ubuntu 22.04 + Docker, NSG rules, managed-identity secrets pattern with Key Vault.
- [generic_linux.md](generic_linux.md) — Linode / DigitalOcean / Hetzner / bare metal, env-file secrets pattern, provider-specific firewall gotchas.

The runbooks follow a similar task order where practical. They are not
section-for-section equivalents: GCE contains the full low-downtime restart
reference, while the other guides call out platform-specific startup and
secret-loading requirements.

## What stays the same across platforms

- The low-downtime `restart.sh` sequence: build app images while the old stack
  serves, replace backend/worker and frontend separately, avoid recreating
  Caddy, and poll deep readiness. The maintained reference is in
  [gce.md](gce.md); cloud secret wrappers must be included in every Compose
  invocation. It redeploys the same release; a new release is a fresh install
  ([reinstall guide](../MIGRATION_v3.0.0_GUIDE.md)).
- The docker compose files (`docker-compose.yml` + the `docker-compose.prod.yml` production overlay; never a plain `docker compose up` in production) and Caddy configuration.
- PostgreSQL 16 and ClickHouse 26.9.1 (provided by the compose stack) for operational metadata, the ingest ledger, and analytical storage, plus the stateless ingest worker (`python -m backend.high_scale.worker`).
- Fastly Object Storage access (boto3 + Fastly's S3-compatible endpoint) for
  source/archive objects; it does not replace PostgreSQL, ClickHouse, or the
  local persistent volumes.
- By default, administrators forward the frontend port over SSH. With
  `ADMIN_GATEWAY_REQUIRED=1`, use the certificate-authenticated gateway instead.
  Direct loopback requests no longer get admin access, so the `restart.sh`
  deep-readiness check must also go through that gateway with a client certificate.

## What varies

- **Cloud metadata service.** All three major clouds expose metadata at `169.254.169.254`. The Amazon Linux 2023 guide assumes IMDSv2 session tokens; GCE and Azure use different metadata protocols. The application does not query instance metadata.
- **Firewall.** AWS security groups, GCE firewall rules, Azure NSGs — same goal, different UX.
- **Secrets source.** AWS Secrets Manager / GCE Secret Manager / Azure Key Vault / env-file on generic Linux. The runbooks document the recommended pattern for each.

## Out of scope

- Non-Fastly object storage (GCS, S3, ADLS) for source/archive objects.
- Multi-region deploy. Single-region.
- Nomad / other orchestrators. The VM guides here use single-host docker compose; Kubernetes deployments are covered by the Helm charts under `deploy/chart/`.

## Cloud Serverless (Fastly Compute + Fastly Object Storage)

For zero-origin serverless deployments running entirely on Fastly Compute (`compute/cloud/`), Fastly VCL, Fastly Object Storage (FOS), and the Browser DuckDB-Wasm engine (`frontend/lib/cloud-engine/`):

- [System Architecture](../ARCHITECTURE.md#2-cloud-edition-architecture-computecloud) and [Cloud Provisioning](../cloud/provisioning.md) — serverless pipeline design, VCL `/_tick` clock, and Compute coordinator/worker fan-out.
- [Cost Methodology](../cloud/cost-methodology.md) — Fastly Compute, VCL, and FOS pricing formulas and rollup economics.
- [Security & Route Access](../cloud/security-route-access.md) — passkey authentication, front-service header validation, and route-level access control.
- [Autonomous Cron Jobs](../cloud/crons/README.md) — bounded ingest conversion, compaction, rollup construction, and retention stages.
- Build and deploy from the root `Makefile`: `make cloud-build` then `make cloud-deploy NAME=<install>`. `compute/cloud/tools/release.py` delegates to `scripts/release_compute.py`, which verifies the package and provenance before invoking `compute/cloud/infra/provision.py deploy`.
