# ADR-25 (ADR-025) — Edge Session Scorer Security and Latency Invariants

**Status:** Accepted
**Date:** 2026-12-02

## Context

The edge session scorer (`compute/scorer/`) runs in Fastly Compute on the synchronous request path behind customer VCL services, scoring behavioral timing/cookie compliance (Layer 1) and Markov route-transition probabilities (Layer 2). Several coupled security, cross-language parity, and cold-start latency constraints recur across `main.rs`, `normalize.rs`, and `scorer.rs`:

- Every Fastly Compute service exposes a public `.edgecompute.app` domain alongside the customer's VCL backend link, and Fastly Compute `ConfigStore` / `KVStore` host calls carry measurable per-request cold-start cost.
- Client-controlled HTTP headers (`X-Edge-Prev-Route`, `X-Edge-Prev-Anchor`, `Cookie`) and crafted URLs (multi-encoded `..`, `%2F` encoded slashes, raw ASCII `\t`/`\n`/`\r` control bytes, or untracked prefix routes) can otherwise be used to spoof transition context, desynchronize Rust edge route keys from Python `backend/scoring` training keys, or replay a single low-`seq` session cookie indefinitely.
- Layer-2 transition models vary by tenant traffic maturity; automatically switching L2 from observe-only to blocking on a deployment-age timer or resetting ramp state on matrix retrains risks unexpected production false positives.

## Decision

We enforce seven invariants across the edge session scorer:

1. **Shared-secret VCL-to-Compute authentication and single `scoring_keys` handle (`main.rs`)**:
   - Every request must present `X-Edge-Scorer-Auth` matching `request_secret` in the `scoring_keys` `ConfigStore` via constant-time comparison (`compute_common::crypto::constant_time_secret_eq`). Missing stores, missing secrets, or mismatched headers fail closed with `401 Unauthorized` before any scoring or cookie issuance, preventing direct `.edgecompute.app` traffic from probing the model or minting sealed cookies.
   - `scoring_keys` is opened once per request and shared between `request_auth_ok` and `load_keys` to halve host-boundary `ConfigStore` opens.
2. **Explicit operator L2 opt-in and server-stamped 3-day fade-in (`main.rs`, `scorer.rs`)**:
   - Layer 2 contributes to the enforced combined score only when `l2_enforce_enabled` in `scoring_config` trims to `"1"`. Every other state (missing store, absent key, empty or non-`"1"` value) stays observe-only (`weight = 0.0` in `score_combined`, while L2 sub-scores and headers are still computed and logged). No deployment-age timer auto-enables blocking.
   - Post-opt-in weight ramps linearly from `0.0` to `1.0` over `L2_RAMP_DAYS` (`3.0` days) via `optin_ramp_weight`, derived server-side from the UNIX-epoch `l2_enabled_at` timestamp stamped by the backend on `off -> on`. Missing, unparseable, or future `l2_enabled_at` values clamp to `0.0` days (`weight = 0.0`), preventing client header spoofing and keeping the ramp monotonic across matrix retrains.
   - `scoring_config` is opened once per request and reused across `load_l2_enforce_enabled`, `load_l2_days_since_optin`, `debug_logging_enabled`, and `load_enforce_threshold`.
3. **AEAD-cookie-only `prev_route` trust boundary (`main.rs`, `cookie.rs`, audit F009)**:
   - Layer-2 `prev_route` is sourced exclusively from the AES-256-GCM-authenticated `X-Session-State` cookie (bound to `{service_id}|v{schema_version}` via AAD). Unauthenticated `X-Edge-Prev-Route` and `X-Edge-Prev-Anchor` request headers are never trusted for scoring (recorded only in optional debug logs), closing the F009 bypass where omitting the cookie and supplying a benign header route depressed L2 scores.
4. **Lazy `scoring_matrix` KV fetch gated on `prev_route.is_some()` (`main.rs`, `matrix.rs`)**:
   - Cookie-missing, expired, tampered, replayed, and initial-request sessions yield `prev_route == None` and cannot score a route transition. `matrix::load_matrix()` is skipped whenever `prev_route` is `None`, keeping cold-start KV fetches off the common cookie-missing path so Wasm instances remain within VCL's timeout budget rather than failing open.
5. **Lock-free first-seen replay ring with `Release`/`Acquire` publication ordering (`main.rs`)**:
   - Because valid responses rotate `X-Session-State` via `Set-Cookie`, benign repeats of an identical cookie token occur only during concurrent in-flight bursts (`<= REPLAY_WINDOW_S = 5` seconds). Keying the 8,192-slot open-addressed replay ring (`REPLAY_HASH` / `REPLAY_FIRST_SEEN`, `REPLAY_PROBES = 8`) on this Wasm instance's `first_seen` timestamp — rather than the cookie's `last_ts` — tolerates idle-then-burst clients while flagging attackers who ignore `Set-Cookie` to hold `seq = 1`.
   - On insert or slot eviction, `REPLAY_FIRST_SEEN[idx]` is stored with `Ordering::Release` strictly before `REPLAY_HASH[idx]` is published with `Ordering::Release`, paired with `Ordering::Acquire` loads. Any reader observing a matching non-zero hash is guaranteed to read a valid `first_seen` timestamp rather than a torn `0` that would manufacture a false-positive replay. Full probe chains evict an idle-expired (`> SESSION_IDLE_EXPIRE_S`) or oldest slot and return `false` (fail-open on eviction).
6. **Fail-closed `1e-12` floor on unseen or sink `prev` routes (`scorer.rs`)**:
   - In `transition_prob`, when `matrix.has_rows()` is true, `prev` is considered known only when present in the matrix vocabulary **and** `matrix.row_total(id) > 0` (observed as an outgoing transition source, not merely a destination-only route, matching Python `backend/scoring/__init__.py::_transition_prob` / EC-04). Unseen or zero-outgoing `prev` routes return the `1e-12` floor (`l2_score_from_trans_prob` -> `100`) so prepending an untracked route cannot neutralize L2. Truly empty matrices (`!matrix.has_rows()`) still fall through to uniform prior so L2 self-disables until trained.
7. **C0 control-byte stripping and fixed-point `%2F`-preserving normalization (`normalize.rs`)**:
   - `normalize` strips raw ASCII `\t`, `\n`, and `\r` before path splitting (allocating only when control bytes are present), matching Python `urllib.parse.urlsplit` (CPython bpo-43882 / WHATWG URL, EC-02) so inputs such as `/adm\tin` cannot evade `CATEGORY_MAP` at the edge while training as `admin` in Python.
   - `unquote_except_slash_until_stable(raw_path, 4)` iteratively decodes all percent-escapes except `%2f`/`%2F` to fixed point before collapsing `.` and `..` on literal `/` separators, followed by per-segment `percent_decode`. Multi-encoded traversals (`/admin/%252e%252e/items`) unwind and resolve prior to category assignment, while `%2F` remains intra-segment data (`/auth/login%2F..%2F..%2Fproduct` stays in `auth`), preserving exact train/score key parity with Python.

## Implementation & Code Pointers

- [`compute/scorer/src/main.rs`](../../compute/scorer/src/main.rs):
  - `REPLAY_CACHE_SIZE`, `REPLAY_HASH`, `REPLAY_FIRST_SEEN`, `is_sustained_replay`, and `check_replay_hash` (`L44-52`, `L529-569`) — lock-free sustained-replay ring and `Release` timestamp-before-hash publication.
  - `L2_ENFORCE_ENABLED_KEY`, `L2_ENABLED_AT_KEY`, `load_l2_enforce_enabled`, and `load_l2_days_since_optin` (`L67-69`, `L116-125`, `L376-400`) — explicit `"1"` opt-in and server-derived fade-in age from a single `scoring_config` handle.
  - `try_score_request` and `request_auth_ok` (`L96-103`, `L457-473`) — `X-Edge-Scorer-Auth` gate and shared `scoring_keys` handle.
  - `try_score_request` (`L202-226`) — AEAD-cookie-only `prev_route` extraction and lazy `matrix::load_matrix()` gating.
- [`compute/scorer/src/normalize.rs`](../../compute/scorer/src/normalize.rs):
  - `unquote_except_slash_until_stable` and `normalize` (`L208-286`) — ASCII `\t`/`\n`/`\r` stripping, fixed-point non-slash decoding before `..` collapse, and post-split segment decoding; pinned against Python by `PARITY_GOLDEN` and `tests/scoring/test_scorer_and_matrix.py`.
- [`compute/scorer/src/scorer.rs`](../../compute/scorer/src/scorer.rs):
  - `transition_prob` and `optin_ramp_weight` (`L147-167`, `L211-228`) — `row_total > 0` fail-closed `1e-12` floor and 3-day linear opt-in ramp.

## Consequences

- **Positive:** Closes header-spoofing (`F009`), sustained `seq=1` cookie replay, encoded-traversal/control-char category evasion, and untracked-prefix L2 evasion while keeping cookie-missing requests free of cold-start KV reads and capping `ConfigStore` host opens at two per request.
- **Trade-offs:** L2 skip-gram anchor scoring (`prev_anchor_route`) remains disabled (`None`, tracked under `DEBT(FLA-DEBT-003)`) until the AEAD cookie schema carries a sealed anchor route; replay-ring probe exhaustion fails open by evicting the oldest/expired slot in a bucket rather than blocking legitimate concurrent traffic.
