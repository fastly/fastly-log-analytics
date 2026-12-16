# ADR-11 — Secret Rotation Policy

**Status:** Accepted
**Decided by:** Engineering retrospective

> [!NOTE]
> v3 updates to §2.1–2.2: FOS access keys support token-only one-click rotation via `PATCH /api/services/{service_id}/credentials`, session-scoring AES key rotation lives in [`backend/routers/session_scoring/scoring_admin.py`](../../backend/routers/session_scoring/scoring_admin.py), share audit lives in PostgreSQL `remote_share_audit_logs`, and database metadata lives in PostgreSQL 16 ([ADR-22](22-postgres-only-metadata.md)).

## 1. Context & Motivation

The project handles five categories of secret with different lifecycles:

| Secret | Where it lives | Today's rotation story |
|---|---|---|
| **Fastly API key** (`FASTLY_API_KEY`) | env var / per-service config, read via [`get_fastly_api_key`](../../backend/config.py) | No documented procedure |
| **FOS access key / secret** | per-service config | Generated at provision; rotate with a Fastly API token via [`PATCH /api/services/{service_id}/credentials`](../../backend/routers/services/crud.py#L285) |
| **CDN secret** (`cdn_secret`) | per-service config, embedded in `x-fastly-key` header | Regenerated only on explicit provisioning re-run |
| **Share / analyst session passcode** | per-invite, Argon2id-hashed in `share_db` | Rehashed on login if argon2id parameters change; no time-based rotation |
| **AES-256 cookie key** (session scoring) | Fastly ConfigStore, two-slot grace window | **Documented runbook** ([docs/session_scoring_runbook.md](../../docs/session_scoring_runbook.md)) — the model to generalize |

The AES rotation runbook works. It encodes a real operational pattern — current key in slot A, previous key in slot B for one full session-idle timeout window — and the runbook explicitly warns against double-rotating within that window (because the second rotation evicts the original key before in-flight sessions can re-issue). That same shape applies to most of the other secrets in the table, but nobody has written it down.

This ADR generalises the grace-window pattern, names the secrets we expect to rotate, and codifies what to do when one is suspected leaked. Rather than mandating a rigid calendar cadence without automated enforcement, it pairs quarterly AES key guidance with event-driven rotation on suspected exposure or operator transitions.

## 2. Decision

### 2.1 Secret inventory + rotation cadence

| Secret | Trigger for rotation | Mechanism | Grace window |
|---|---|---|---|
| Fastly API key | Suspected leak; departing operator with access; never on a fixed schedule | Manual: regenerate in Fastly UI, update env, redeploy. New key takes over immediately. | None — Fastly API keys are independent; old + new can both be valid until old is revoked |
| FOS access key / secret | Suspected leak; operator rotation policy; new bucket | Send the Fastly API token as `api_token` in the JSON body of `PATCH /api/services/{service_id}/credentials`. The backend creates a bucket-scoped key, saves it, reconciles CDN and RUM settings where applicable, and clears the cached FOS client. No redeploy required. | No fixed grace period. The backend attempts to revoke the old key after reconciliation. Verify revocation even if the request succeeds. |
| CDN secret | Suspected leak; on FOS bucket reprovisioning | Re-run `python -m backend.provision.cli update-cdn --service-id <id>` (or `POST /api/provision/reconcile`); deploy backend (clients re-read on next bootstrap) | None — single-secret per service; brief 4xx window during redeploy |
| Share passcode | User-initiated; on per-invite expiry; no time-based rotation | Per-login opportunistic rehash via `needs_rehash` (`backend/core/share_db/__init__.py`) when the argon2id parameters are raised. New invites get OWASP-2026 argon2id params. | N/A — hashes verify until the user logs in or the invite is revoked |
| AES cookie key | Quarterly, suspected leak, or on operator transition | [Two-slot rotation](../session_scoring_runbook.md#rotate-the-aes-cookie-key); new key in slot A, old in slot B | Two-slot ConfigStore. Wait ≥ session-idle-timeout (default 30 min) before second rotation |

### 2.2 The grace-window pattern (the AES model, generalised)

Use this pattern when a secret signs/encrypts material that needs to remain readable across a rotation. Concretely: anywhere a stored token, cookie, or signed artifact uses the secret.

1. **Generate** the new secret offline (or via the rotation endpoint).
2. **Stage** it as "primary" in the secret store, keep the previous secret as "secondary."
3. **Issue** new artifacts with primary; **verify** incoming artifacts against (primary OR secondary) for one full lifetime of the artifact.
4. **Demote** secondary after that window. Optional: keep secondary archived for forensic decrypt of historical artifacts.

The AES rotation endpoint in [`backend/routers/session_scoring/scoring_admin.py`](../../backend/routers/session_scoring/scoring_admin.py#L709) implements this. New rotation-bearing secrets follow the same shape.

**Do NOT** rotate twice within the grace window. The runbook IMPORTANT note exists because we've seen the consequence — every cookie signed under the original key becomes tampered-looking the moment the second rotation evicts the previous slot.

### 2.3 Incident response when a secret is suspected leaked

**Step 1 — Decide blast radius (5 min).** Which secret? Where could it have leaked from (commit, log, browser history, Slack)? What's signed/encrypted with it that someone could now forge?

**Step 2 — Revoke at the source if possible (15 min).** Fastly API keys: revoke in Fastly UI. FOS access keys: rotate per §2.1 and verify the old key is revoked. CDN secret / AES key: rotate per §2.2. Passcodes: rotate via `PATCH /api/admin/share/invites/{id}/passcode` or remove the invite via `DELETE /api/admin/share/invites/{id}`.

**Step 3 — Audit what touched the secret (rolling).** Backend has the `remote_share_audit_logs` table for analyst session events ([backend/core/share_db/\_\_init\_\_.py:86](../../backend/core/share_db/__init__.py)). Check `audit_logs` ([backend/core/metadata/pg_schema.py:120](../../backend/core/metadata/pg_schema.py)) and `cron_runs` for the relevant time window. There is no per-secret access log today; if the leak surface is unknown, treat all of the secret's usage window as potentially compromised.

**Step 4 — Force re-validation of clients.** Restart the backend if the secret is env-loaded (for example, `FASTLY_API_KEY`). For analyst sessions: the next request will fail fingerprint validation if the key changed; user logs in again.

**Step 5 — Record the rotation.** Note the date, secret category, what was rotated, and what was checked — a short rotation-log entry kept wherever you track operational changes.

### 2.4 Storage hygiene (what NOT to do)

These are operational rules with code-level enforcement where possible:

- **Never put a secret in a URL query parameter.** It leaks to browser history, Referer headers, intermediaries, server access logs. The 2026-06 CDN-secret incident moved `cdn_secret` from query param to `x-fastly-key` header (in the [backend/routers/admin/](../../backend/routers/admin/) package).
- **Never log a secret value.** Structlog redactor exists implicitly via `_SECRET_KEYS` masking in admin status responses; don't bypass.
- **Never commit a secret.** Pre-commit's `gitleaks` hook ([.pre-commit-config.yaml](../../.pre-commit-config.yaml)) is the gate; `.gitleaks.toml` allows tracked fixtures and Rust lockfile checksums. New legitimate placeholders need a `#gitleaks:allow` inline comment + entry in `.gitleaks.toml`.
- **Never email a secret.** Out-of-band delivery (1Password share, Slack DM with retention < 24h, in-person) only.

### 2.5 Practical rotation policy

Rather than mandating an unenforced compliance calendar, rotation triggers are risk- and event-driven:

- **Time-based rotation: NO** for static infrastructure tokens without a documented event-driven trigger above (quarterly schedule applies only to two-slot session-scoring AES keys where dual-slot rotation is zero-downtime).
- **Event-driven rotation: YES** for the triggers in §2.1. The grace-window pattern is the reusable machinery.
- **Cryptographic key strength: YES** — Argon2id with OWASP 2026 params, AES-256, never roll our own.

If/when SOC2 (or equivalent compliance) becomes a real requirement, replace this section with a real cadence. Until then, this is the honest answer.

## 3. Out of Scope

- **Frontend credential storage.** Tokens in localStorage, env-loaded API URLs, etc. live in the frontend codebase.
- **TLS certificate rotation** for production domains — Fastly-managed, not an application secret.
- **Database authentication** (PostgreSQL `METADATA_DSN`, ClickHouse `CLICKHOUSE_PASSWORD`) — deployment credentials supplied through the Helm chart's Secret (`secrets.metadataDsn` / `secrets.clickhousePassword` or `secrets.existingSecret`) and rotated with the database, not by this ADR's machinery.
- **External breach-list integration** (HIBP k-anonymity). [`validate_passcode_strength`](../../backend/core/share_db/__init__.py#L1408) checks a local list of common breached passcodes, not an external service.
- **Compute@Edge / VCL secrets** beyond what ConfigStore provisioning manages. The edge scorer's secret management is owned by the Compute service deployment, not this backend.
- **Compliance audit retention.** Audit log retention/export for compliance purposes is a separate problem; this ADR covers the rotation machinery, not the audit trail policy.

## 4. Failure Modes & Recovery

| Scenario | Behavior |
|---|---|
| AES key rotated twice within grace window | Every cookie signed under the original key flags as tampered → forced re-login for all active sessions. Recovery: wait out the session-idle-timeout (~30 min); affected users re-authenticate. Document in a session note. |
| Fastly API key revoked without backend env update | Backend's Fastly API calls start failing 401. Stats / provisioning ops break. Recovery: update env, redeploy, and monitor via `/api/admin/health-snapshot`. |
| CDN secret regenerated without service config save | New secret is in memory; restart loses it; clients calling with old secret get 4xx. Recovery: re-run the regenerate endpoint or POST the new secret via service-update. |
| Passcode hash parameters raised mid-flight | `verify_passcode` verifies argon2id hashes regardless of their cost parameters; `needs_rehash` flags lower-cost hashes and login rewrites them. No active recovery needed. |
| Share session host suspected compromised | Revoke all active share sessions/invites via `POST /api/admin/share/panic` (or per-invite revoke) and force all analysts to re-authenticate. |
| Secret accidentally committed | gitleaks fails the commit. Recovery: rewrite history (`git rebase -i` + force-push if branch is private) AND rotate the secret per §2.3 because git history is not a security boundary. |
| Secret leaked in a log line | Hard to detect after the fact. Recovery per §2.3 — assume the secret is public, rotate immediately, audit what's been accessed under it. |

## 5. Verification

This ADR succeeds if:

- A secret-leak incident in the next 12 months follows §2.3 step-by-step instead of getting improvised.
- A new operator can read the inventory + grace-window pattern and execute an AES key rotation without re-reading the source code.
- No secret gets committed to the repo — gitleaks remains green on `main`.
- The next time we add a new secret category (e.g., for an external service integration), it shows up in §2.1 as part of the same PR.

It fails if a secret rotation incident requires improvised playbook-writing in the moment, or if a new secret category lands without an entry in §2.1.

## 6. Rollback

The secret machinery (Argon2id hashing, AES rotation endpoint, gitleaks pre-commit, env-var loading) is load-bearing security infrastructure and cannot be rolled back without re-introducing the vulnerabilities they prevent.

Rolling back this ADR means deleting the doc; the code stays. If we adopt SOC2 or similar compliance, replace this ADR with a cadence-driven version that the auditor expects.
