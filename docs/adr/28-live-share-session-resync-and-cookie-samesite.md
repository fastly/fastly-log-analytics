# ADR-28 (ADR-028) — Live-Share Session Permission Re-Sync, OAuth Cookie SameSite, and Telemetry Gating

**Status:** Accepted
**Date:** 2026-12-02

## Context

Live Share exposes scoped read-only analytics dashboards to external or least-privilege analysts over public HTTPS endpoints alongside admin workflows. Three subtle security and wire-contract invariants govern analyst sessions, authentication cookies, and API response envelopes:

1. **Debug Telemetry Information-Leak vs. OpenAPI Schema Stability:** During local development and operator triage, `BaseResponse` can attach raw ClickHouse/Postgres SQL statements and outbound FOS/Fastly URLs (`_debug_queries`, `_debug_calls`, `_debug_sqlite`, `_debug_postgres`). Emitting those fields by default leaks internal SQL structure and FOS object keys to every analyst browser fetch, yet conditionally hiding them with Pydantic `Field(exclude=True)` alters `app.openapi()` depending on runtime environment variables and breaks `make openapi-drift` / generated frontend types (`frontend/types/api.generated.ts`).
2. **OAuth 2.0 / OIDC Redirect Cookie Drop Under `SameSite=Strict`:** Passcode login (`POST /api/share/login`) sets the analyst session cookie with `SameSite=Strict`. However, OAuth login (`GET /api/share/oauth/{provider}/callback`) finishes with a `302` redirect to `/share-login/acknowledge` or the dashboard at the end of a navigation chain initiated cross-site by the external Identity Provider (IdP). Browsers withhold `SameSite=Strict` cookies on that initial IdP-initiated top-level redirect hop, causing the landing page to see an unauthenticated request and bounce the user back to `/share-login`.
3. **Mid-Session Permission Tightening and Explicit Null Revocation (`F014`):** Analyst sessions live up to 2 hours idle (`IDLE_TIMEOUT_S`) and 24 hours absolute (`ABSOLUTE_TIMEOUT_S`). Caching invite permissions only at login time — or guarding re-sync updates with `is not None` checks — caused an admin's mid-session scope revocation (such as setting `service_ids` or `pii_policy` to `None`) to be silently ignored until natural session expiration.

## Decision

### 1. Gate `_debug_*` Envelope Fields via `@model_serializer` on `DEBUG_RESPONSES`
- `BaseResponse` in `backend/models/common/base.py` gates both telemetry collection (`with_telemetry`) and serialized emission (`_strip_debug_when_disabled`, a `mode="wrap"` `@model_serializer`) on `_debug_responses_enabled()` (`DEBUG_RESPONSES` in `{"1", "true", "yes"}`, disabled by default in production).
- Using `model_serializer` rather than `Field(exclude=...)` keeps `_debug_queries`, `_debug_calls`, `_debug_sqlite`, and `_debug_postgres` stably declared in `frontend/openapi.json` across all environments while stripping them from production wire payloads. Benign phase durations (`_section_timings`) remain safe to emit, and `DebugPanel` reads `_debug_*` via optional chaining.

### 2. `SameSite=Lax` on OAuth Callback `302`, `SameSite=Strict` on Passcode Login
- `oauth_callback()` in `backend/routers/share_admin/invites.py` calls `set_analyst_session_cookies(..., samesite="lax")` on the `302` `RedirectResponse` (matching `flow_state` cookie deletion). `SameSite=Lax` permits the browser to attach the session cookie on the top-level `GET` landing navigation returning from the IdP while still blocking cross-site subresource requests and cross-site `POST` CSRF.
- Direct passcode login (`share_login` in `backend/routers/share_admin/sessions_and_tos.py`) and same-site TOS acceptance (`/api/share/acknowledge`) continue to issue cookies with the default `samesite="strict"`.

### 3. Per-Request Invite Re-Sync Using Key Presence in `TunnelManager.validate_session`
- On every `TunnelManager.validate_session(session_id)` call (`backend/utils/tunnel/__init__.py`), after verifying session idle/absolute timeouts, the manager loads the live invite row (`share_db.get_remote_invite(session.invite_id)`), immediately evicts the session if the invite was deleted, revoked, or expired, and re-synchronizes `role`, `pii_policy`, `query_window_hours`, `query_start_time`, `query_end_time`, `service_ids`, `auth_method`, `oauth_provider`, and `tos_pending`.
- Revocation propagation uses **dictionary key presence** rather than `is not None` (`F014`): when `"service_ids" in invite` has value `None`, `session.service_ids` becomes `[]` (zero accessible services), and `parse_invitable_role(invite.get("role"), pii_policy=invite.get("pii_policy"))` recomputes effective PII masking directly from the current invite state on the very next request.

## Implementation & Code Pointers

- [`backend/models/common/base.py`](../../backend/models/common/base.py) — `_debug_responses_enabled`, `_DEBUG_ENVELOPE_KEYS`, `BaseResponse._strip_debug_when_disabled` (`@model_serializer(mode="wrap")`), and `BaseResponse.with_telemetry`.
- [`backend/routers/share_admin/invites.py`](../../backend/routers/share_admin/invites.py) — `oauth_callback` `302` `RedirectResponse` issuing analyst cookies with `samesite="lax"`.
- [`backend/utils/auth.py`](../../backend/utils/auth.py) & [`backend/routers/share_admin/sessions_and_tos.py`](../../backend/routers/share_admin/sessions_and_tos.py) — `set_analyst_session_cookies` (`samesite="strict"` default on same-site login/acknowledge).
- [`backend/utils/tunnel/__init__.py`](../../backend/utils/tunnel/__init__.py) — `TunnelManager.validate_session` live invite lookup and key-presence permission re-sync (`F014`).

## Consequences

- Production API responses never leak internal SQL text or FOS object keys to analysts unless an operator explicitly enables `DEBUG_RESPONSES=1`, with zero OpenAPI or TypeScript schema drift.
- External IdP OAuth logins land cleanly on `/share-login/acknowledge` or `/dashboard` on the first redirect without weakening CSRF protections on state-changing endpoints.
- Tightening or clearing an invite's role, PII policy, time bounds, or allowed `service_ids` takes effect on the analyst's next HTTP request.
