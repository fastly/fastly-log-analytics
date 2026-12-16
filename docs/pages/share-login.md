# Sign-In & Analyst Share Login (`/share-login`)

Authentication entry point for **both editions**:
- **High-Scale:** Sign-in and terms-of-access flow for remote analysts using a live shared instance (see [admin/share.md](admin/share.md)). Analysts get no storage credentials; requests pass through `RemoteAccessMiddleware` and `RequestContext`.
- **Cloud Serverless:** Primary **WebAuthn Passkey** sign-in and onboarding page for all Cloud users (`admin`, `analyst`, `analyst_masked`); legacy Cloud paths `/setup`, `/sign-in`, and `/invite` redirect to `/share-login` (`compute/cloud/src/shell.rs`).

Source: [`frontend/app/share-login/page.tsx`](../../frontend/app/share-login/page.tsx) (sign-in / Cloud WebAuthn passkeys) and [`frontend/app/share-login/acknowledge/page.tsx`](../../frontend/app/share-login/acknowledge/page.tsx) (High-Scale-only terms gate via `fetchTosServerSide`, `force-dynamic`); both have a `loading.tsx`.

## URL parameters

- `token` or `invite`: on **High-Scale**, redeemed via `POST /api/share/claim/{token}` on mount to pre-fill email; on **Cloud**, passed directly to WebAuthn passkey invite registration (`registerPasskey(displayName, inviteToken)` via `POST /api/auth/register/options` & `verify`, assigning `admin`, `analyst`, or `analyst_masked` without calling `/api/share/claim/*`).
- `return` or `next`: in-app path validated by `safeReturnTarget` (rejects protocol-relative, backslash, and open redirects); default `/dashboard`.
- `oauth_error`: allowlisted High-Scale OAuth error codes (`unverified_email`, `not_invited`, `wrong_domain`, `idp_unavailable`) mapped to fixed copy.

## Flow & Edition Differences

### High-Scale (Passcode / OAuth + ToS)
1. Probes `GET /api/share/auth-config` (falls back to passcode form on error).
2. Passcode login posts `{email, passcode}` to `POST /api/share/login`: returns `401 invalid_credentials` on wrong passcode *or* unwhitelisted IP (to avoid leaking invite/IP existence; only `POST /api/share/claim/{token}` returns `403 ip_not_whitelisted`), `429` with countdown, and `503` at capacity.
3. If `tos_pending` is true, issues `analyst_pending_session_id` and redirects to `/share-login/acknowledge`; accepting terms promotes the session to `analyst_session_id`. Both cookies are `HttpOnly`, 24-hour max age, `SameSite=Strict` on passcode login (`SameSite=Lax` on OAuth callback in `invites.py`), and `Secure` over HTTPS.
4. Optional OAuth/OIDC PKCE flow (`GET /api/share/oauth/authorize`, `/oauth/callback`) uses `OAUTH_FLOW_STATE_SECRET`; `SHARE_PASSCODE_LOGIN_ENABLED=0` disables passcode login.

### Cloud Serverless (WebAuthn Passkeys)
Cloud disables High-Scale probes (`/api/share/auth-config` and `/api/share/claim/{token}` do not run when `IS_CLOUD_MODE`) and uses Fastly Compute KV-backed WebAuthn (`compute/cloud/src/auth/mod.rs`, `session.rs`) across three flows:
1. **First-time admin setup:** probes `GET /api/setup` on mount -> verify one-time setup code (`POST /api/setup/accept`, issuing 600 s `fla_setup` cookie) -> register passkey (`POST /api/auth/register/options` & `POST /api/auth/register/verify`).
2. **Sign in with Passkey:** `POST /api/auth/login/options` -> `POST /api/auth/login/verify`.
3. **Invite redemption (`?token=` / `?invite=`):** register new passkey with display name via `POST /api/auth/register/options` & `verify`.
4. **Cookies & ToS:** Successful WebAuthn verification sets `fla_session` (`HttpOnly`, `Secure`, `SameSite=Lax`, **12-hour** `SESSION_TTL = 43200` s) plus short-lived signed CDN access cookies (`fla_cdn` / `__Host-fla_cdn`, `180` s). Cloud has no `/api/share/tos` or ToS acknowledgement gate.

## Backend

Routes are in [`backend/routers/share_admin/sessions_and_tos.py`](../../backend/routers/share_admin/sessions_and_tos.py) (`share_auth_router`, prefix `/api/share`) and [`backend/routers/share_admin/invites.py`](../../backend/routers/share_admin/invites.py) (`share_oauth_router`); models in [`backend/models/admin/sharing.py`](../../backend/models/admin/sharing.py).

| Endpoint | Notes |
|---|---|
| `GET /api/share/auth-config` | Unauthenticated: `passcode_enabled`, `providers`. |
| `POST /api/share/claim/{token}` | Unauthenticated one-shot reveal (`ShareClaimResponse`); 404 `invalid_or_used`, 410 `invite_gone` for a revoked or deleted invite. |
| `POST /api/share/login` | Passcode login. Checks the invite's CIDR whitelist, the per-IP and per-email lockouts, and the global session cap. Returns `{ok, name, email, tos_pending, tos, service_ids, redirect}`; the session id is never in the body. |
| `GET /api/share/tos`, `POST /api/share/acknowledge` | Current terms; accept (`400 invalid_tos_version` on mismatch). |
| `GET /api/share/heartbeat` | Liveness; refreshes the idle deadline only when the request carries `X-User-Active: 1`. |
| `POST /api/share/logout` | Ends the session and clears both cookies. |
| `GET /api/share/oauth/authorize`, `/oauth/callback` | SSO. |

Passcodes are hashed with argon2id (legacy scrypt hashes are verified and rehashed on login). The per-IP limiter locks an address for 5 minutes after 5 failures within 60 seconds (`LOGIN_FAILURE_*` in [`backend/utils/tunnel/__init__.py`](../../backend/utils/tunnel/__init__.py)). A second limiter keys on the submitted email (trimmed, case-insensitive) and locks it for 15 minutes after 10 failures within 15 minutes (`EMAIL_LOGIN_*`), so rotating client IPs cannot keep guessing one analyst's passcode. Both return 429 with `Retry-After`, reporting the longer lock when both apply. Anyone who knows an analyst's email can lock that email for 15 minutes; the looser thresholds limit that, and the lockout never reveals whether the email exists. Sessions, invites, terms versions and the audit trail (`remote_share_audit_logs`, including login success/failure, terms acceptance and session events) are PostgreSQL tables in [`backend/core/share_db/`](../../backend/core/share_db/). Admin-side paths (`/api/admin/share/*`) are blocked for analysts.

## Tests

- Frontend: [`frontend/__tests__/app/share-login.test.tsx`](../../frontend/__tests__/app/share-login.test.tsx), [`frontend/__tests__/app/share-login-cloud-setup.test.tsx`](../../frontend/__tests__/app/share-login-cloud-setup.test.tsx)
- Backend: [`tests/remote_access/test_middleware.py`](../../tests/remote_access/test_middleware.py), [`tests/remote_access/test_oauth.py`](../../tests/remote_access/test_oauth.py), [`tests/remote_access/test_share_db.py`](../../tests/remote_access/test_share_db.py)
- E2E: `Analyst Share Login Page Contract` and `analyst OAuth login` in [`frontend/e2e/zz-analyst-share-login-lockout.spec.ts`](../../frontend/e2e/zz-analyst-share-login-lockout.spec.ts)
