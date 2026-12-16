# Sharing & Passkey Users Admin (`/admin/share`)

Admin console for user access in both editions (see [share-login.md](../share-login.md) for the login/claim side):
- **High-Scale ("Remote Dashboard Sharing"):** Start and stop sharing on an HTTPS `public_endpoint`, mint passcode/OIDC analyst invites, watch and boot active analyst sessions, optionally deploy/teardown a remote frontend proxy, and review `remote_share_audit_logs`.
- **Cloud Serverless ("Users & Passkey Invitations", `isPasskeyMode`):** Manage WebAuthn passkey invitations and registered users (`admin`, `analyst`, `analyst_masked`), revoke invites or users, and inspect `admin_audit` operational events.

Source: [`frontend/app/admin/share/`](../../../frontend/app/admin/share/) (`page.tsx`, `SharingControlPanel.tsx`, `InvitationsPanel.tsx`, `ShareSessionsAndAuditPanels.tsx`, `CreateInviteDialog.tsx`). High-Scale's remote-frontend deploy dialog lives in [`frontend/components/DeployRemoteFrontendDialog/`](../../../frontend/components/DeployRemoteFrontendDialog/).

## URL parameters

`tab`: `invites` (default), `sessions` ("Sessions" on High-Scale; "Users & Passkeys" on Cloud), `audit`. Invalid values fall back to `invites`; the parameter is written back as the tab changes. `service` (optional) selects the service used for Remote Frontend Deploy/Teardown on High-Scale.

## UI & Edition Differences

- **Control panel & remote frontend:** **High-Scale only** — `SharingControlPanel` (ACTIVE/OFF status, active vs max concurrent sessions, Start/Stop/Panic, rate-limit lockouts, HTTPS `public_endpoint`; old SSH-tunnel mode no longer exists) and `DeployRemoteFrontendDialog`. Both are hidden when `isPasskeyMode` on **Cloud**.
- **Invitations:**
  - **High-Scale:** Create passcode or OIDC SSO invites with name, email, service scope, expiry, IP CIDR whitelist, PII policy, and optional query-window limits. UI actions in `InvitationsPanel.tsx`: Copy Share Card, QR code, Edit services/PII/sharing, Edit passcode, Delete. (Backend route `claim-token` exists in `invites.py` without a dedicated UI button.)
  - **Cloud:** Create one-time WebAuthn passkey registration links (`/share-login?token=...`) via `POST /api/admin/invites` taking only `Display Name` and role (`analyst`, `analyst_masked`, `admin`) — no email, service scoping, passcode, OIDC, IP whitelist, or edit popovers. Invites can be revoked via `POST /api/admin/invites/{id}/revoke`.
- **Sessions / Users & Passkeys:** **High-Scale** shows live analyst sessions with service scope, IP attribution and activity. **Boot** ends one session (`POST /api/admin/share/sessions/{id}/boot`). **Cloud** shows users instead (`role` in the email column, `ip_address: "—"`). **Boot revokes the entire user**, not one passkey: `adapter.ts` maps the same action to `POST /api/admin/users/{id}/revoke`.
- **Audit:** **High-Scale** reads PostgreSQL `remote_share_audit_logs`. **Cloud** reads the `admin_audit` ops log via [`frontend/lib/cloud-engine/share-audit.ts`](../../../frontend/lib/cloud-engine/share-audit.ts), filtering to auth events (`INVITE_CREATE`, `INVITE_REVOKE`, `INVITE_CLAIMED`, `LOGIN_SUCCESS`, `LOGIN_FAIL`, `ROLE_CHANGED`, `USER_REVOKED`, `CREDENTIAL_REVOKED`, `OWNER_SETUP`) and showing the actor/role accordingly; `adapter.ts` checks `res.liveTruncated` and throws `"Cloud audit-log history is incomplete; choose a smaller range"` if the live scan truncated.
- Live updates on High-Scale arrive on the `share` channel of `GET /api/admin/events/stream`.

## Roles

Admin only in both editions (`require_admin` / `_ANALYST_BLOCKED_PREFIXES` on High-Scale; `Role::Admin` on `/admin/share` and `/api/admin/*` in Compute `shell.rs`).

## Backend

- **Cloud Compute routes (`compute/cloud/src/auth/`, `shell.rs`, bridged via `adapter.ts`):** `GET`/`POST /api/admin/invites`, `POST /api/admin/invites/{id}/revoke`, `GET /api/admin/users`, `POST /api/admin/users/{id}/revoke`. Compute also supports a native role PATCH and `POST /api/admin/users/{id}/passkeys/{credential_id}/revoke` for a single passkey. The Users & Passkeys panel doesn't call that per-credential endpoint.
- **High-Scale routers** in [`backend/routers/share_admin/`](../../../backend/routers/share_admin/) (`tunnel_routes.py`, `invites.py`, `sessions_and_tos.py`), mounted at `/api/admin/share`; models in [`backend/models/admin/sharing.py`](../../../backend/models/admin/sharing.py):

| Group | Endpoints (High-Scale `/api/admin/share`) |
|---|---|
| State | `GET /status`, `GET /live`, `GET /banner`, `GET /audit-logs` |
| Lifecycle | `POST /start` (`public_endpoint`, `forward_port`), `POST /stop`, `POST /panic` |
| Invites | `GET`/`POST /invites`; `PATCH /invites/{invite_id}/services`, `/pii`, `/sharing`, `/passcode`; `POST /invites/{invite_id}/claim-token`; `DELETE /invites/{invite_id}` |
| Sessions | `POST /sessions/{session_id}/boot` |
| Settings, terms & data | `GET`/`PATCH /settings`, `GET`/`POST`/`PUT /tos`, `GET /wordphrase`, `GET /oauth-providers`, `POST /backup/export`, `/backup/import`, `/gdpr/erase`, `/purge` (backend/API-only; no UI panel on `/admin/share`) |
| Remote frontend | `POST /api/sharing/deploy-frontend`, `POST /api/sharing/teardown-frontend` |

Share state (`remote_invites`, `invite_services`, `remote_sessions`, `remote_share_audit_logs`, `share_settings`, `share_tos_versions`, `remote_invite_claim_tokens`) is in PostgreSQL via [`backend/core/share_db/`](../../../backend/core/share_db/) (passcodes hashed with argon2id, rehashed on login when cost parameters change; per-IP and per-email lockout); the runtime (`TunnelManager` singleton via `get_tunnel_manager()`, `AnalystSession`, `_LoginRateLimiter`, `tunnel_state.json` persistence, session fingerprint hash, sever-all panic, and `reset_for_tests()` for pytest) lives in [`backend/utils/tunnel/`](../../../backend/utils/tunnel/).

### Middleware, Idle-Timeout & OAuth/OIDC Contract

- **`RemoteAccessMiddleware`** ([`backend/utils/remote_access.py`](../../../backend/utils/remote_access.py)): DNS-rebinding gate (Host/Origin allow-lists including `testclient`/`testserver`), blocks admin paths on remote requests (`_is_blocked_path()`), response hardening (`CSP`, `X-Frame-Options: DENY`, `no-store`, `no-referrer`), and `_StaticAssetLimiter`. Any endpoint analysts must reach over the tunnel must be registered under `/api/share/*` (auto-allowed) or explicitly allowed in `_is_blocked_path()` ([AGENTS.md Trap #20](../../../AGENTS.md#20-remoteaccessmiddleware-blocks-admin-routes-over-the-live-share-tunnel)).
- **Idle-timeout activity model:** the 2-hour idle deadline is refreshed only on genuine user interaction — requests carry `X-User-Active: 1|0` (driven by real DOM activity via `useAnalystHeartbeat`, not background refetches); SSE streams (`/api/log-extents/stream`) are exempt; an IP change updates the recorded address without bumping the clock; `/api/share/heartbeat` doubles as the activity channel. A watermark mounts in `AppLayout` when `bootstrap.settings.is_remote_analyst === true`.
- **Analyst OAuth/OIDC login** (opt-in alternative to passcode): `GET /api/share/oauth/authorize` and `/callback` are top-level browser navigations where every outcome is a 302 (never JSON), converging on the same `TunnelManager` session so RBAC/masking/ToS/boot are inherited. Provider registry in [`backend/core/oauth/`](../../../backend/core/oauth/): gitignored `data/system/oauth_providers.json` (`OAUTH_PROVIDERS_CONFIG_PATH` override), credentials via `OAUTH_<KEY>_CLIENT_ID` / `_CLIENT_SECRET`, inert unless `OAUTH_FLOW_STATE_SECRET` is set; `SHARE_PASSCODE_LOGIN_ENABLED=0` disables passcode login (enforced at the endpoint, not just the UI); `GET /api/share/auth-config` is unauthenticated and the frontend fails open to passcode on fetch error. Invites carry `auth_method` / `oauth_provider` / `oauth_subject`, with optional JIT invite provisioning for trusted org-restricted providers. The mock IdP mounts only when `OAUTH_MOCK_IDP=1`.

## Widgets and data

One row per data request the page makes.

| Widget | Request | Data needed | High-Scale source | Cloud source |
|---|---|---|---|---|
| Share status & live state | `GET /api/admin/share/status` (both editions), `GET /api/admin/share/live` (High-Scale only, `page.tsx`) | Share status, invites, sessions/users, service list | `backend/routers/share_admin/tunnel_routes.py` | `adapter.ts` fans out to Compute `GET /api/admin/invites`, `GET /api/admin/users`, and `GET /api/services` |
| Sharing control & remote frontend | `POST /api/admin/share/{start,stop,panic}`, `PATCH /api/admin/share/settings` (`SharingControlPanel.tsx`); `GET /api/provision/check-domain`, `POST /api/sharing/{deploy,teardown}-frontend` (`DeployRemoteFrontendDialog.tsx`) | Tunnel control & remote proxy lifecycle | `tunnel_routes.py`, `provision.py` | Hidden (`isPasskeyMode`) |
| Invitations | High-Scale: `GET /api/admin/share/{oauth-providers,wordphrase}`, `POST /api/admin/share/invites`, `PATCH /api/admin/share/invites/{id}/{services,pii,sharing,passcode}`, `DELETE /api/admin/share/invites/{id}`; Cloud: `POST /api/admin/invites`, `DELETE /api/admin/share/invites/{id}` (`CreateInviteDialog.tsx`, `InvitationsPanel.tsx`) | Invite creation, updates, revocation | `invites.py` + Postgres `remote_invites` | Compute `POST /api/admin/invites`; `DELETE /api/admin/share/invites/{id}` bridged by `adapter.ts` to `POST /api/admin/invites/{id}/revoke` |
| Sessions / Users & Passkeys | `POST /api/admin/share/sessions/{id}/boot` (`ShareSessionsAndAuditPanels.tsx`) | Boot analyst session / revoke passkey user | `tunnel_routes.py` | Bridged by `adapter.ts` to Compute `POST /api/admin/users/{id}/revoke` |
| Audit log | `GET /api/admin/share/audit-logs` (`ShareSessionsAndAuditPanels.tsx`) | Filtered share/auth audit events | Postgres `remote_share_audit_logs` | `adapter.ts` + `share-audit.ts` over `admin_audit` operational events (throws on `res.liveTruncated`) |

## Tests

- E2E: `/admin/share — Admin Live Share Management Contract` in [`frontend/e2e/pages/admin-overview.spec.ts`](../../../frontend/e2e/pages/admin-overview.spec.ts)
- Backend: [`tests/remote_access/test_middleware.py`](../../../tests/remote_access/test_middleware.py), [`tests/remote_access/test_share_db.py`](../../../tests/remote_access/test_share_db.py), [`tests/remote_access/test_oauth.py`](../../../tests/remote_access/test_oauth.py)
