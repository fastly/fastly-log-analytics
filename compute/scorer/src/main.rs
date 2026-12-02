//! Fastly Compute entrypoint for the edge session scorer.
//!
//! Wire-up:
//!   1. Read `X-Session-State` cookie from inbound request.
//!   2. Look up the AES-GCM key(s) from the `scoring_keys` Edge Dictionary.
//!   3. Decode + verify the cookie. On any failure, mark compliance accordingly.
//!   4. Pull the previous route from the cookie's seq context (carried in
//!      separate header by VCL; see vcl/snippet.fetch.vcl in Phase D).
//!   5. Normalize the current request URL → Route.
//!   6. Score (L1 + L2 + combined) against the embedded matrix.
//!   7. Re-encode the updated state into a fresh cookie.
//!   8. Return X-Edge-* headers + Set-Cookie. VCL strips X-Edge-* before
//!      client delivery (research doc §1.3).
//!
//! Fail-open: any internal error path returns score=0 + reason=internal-error
//! so a Compute-side bug never blocks real users (§6).

mod cookie;
mod matrix;
mod normalize;
mod scorer;

use fastly::{ConfigStore, Error, Request, Response};
use session_scorer::scorer_runtime::{
    cookie_nonce, request_time, session_id, HostRuntime, ScorerError, ScorerRuntime,
};
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

// Lightweight in-process counters. Emitted via dbg_log every
// METRICS_EMIT_EVERY requests so the operator can grep `metrics:` in
// `fastly log-tail` for a rough sense of how often the cookie is being
// tampered with, how often we're hard-blocking, and whether the
// embedded matrix ever fails to load (it shouldn't — it's compiled in).
// Counters are process-wide on the Wasm instance and reset whenever
// Fastly recycles the instance; we accept that imprecision in exchange
// for zero-coordination atomics on the hot path.
static TAMPERED_COOKIE_COUNT: AtomicU64 = AtomicU64::new(0);
static ENFORCE_BLOCK_COUNT: AtomicU64 = AtomicU64::new(0);
static MATRIX_LOAD_FAIL_COUNT: AtomicU64 = AtomicU64::new(0);
static REQUEST_COUNT: AtomicU64 = AtomicU64::new(0);
static REPLAY_FLAGGED_COUNT: AtomicU64 = AtomicU64::new(0);
// EC-05: fail-open observability. keys_fail counts key-load fail-opens (which
// early-return before the bottom-of-function metrics flush) so they land in the
// in-process denominator; cookie_encode_fail counts the silent drop of a rotated
// Set-Cookie when re-encode fails. Both were previously invisible to `metrics:`.
static KEYS_FAIL_COUNT: AtomicU64 = AtomicU64::new(0);
static COOKIE_ENCODE_FAIL_COUNT: AtomicU64 = AtomicU64::new(0);
const METRICS_EMIT_EVERY: u64 = 1000;

// ── Sustained-replay detector (per-instance, lock-free) ──────────────────────
// The session cookie is rotated on every response, so a legit client sends a
// DISTINCT sealed value each request. The only benign reason to see the SAME
// value twice is concurrency — a burst of in-flight requests carrying the
// cookie the client most recently held, before they process the new
// Set-Cookie. Those settle within a second or two. An attacker REPLAYS one
// low-score cookie indefinitely (ignoring Set-Cookie) to keep seq=1 and dodge
// the L1 warmup/velocity rules inside the idle window. We remember when each
// value was FIRST seen and flag a repeat only once it's still being presented
// past REPLAY_WINDOW_S — long after any legit burst. Keyed on first-seen (not
// the cookie's last_ts) so an idle-then-burst client is never falsely flagged.
const REPLAY_CACHE_SIZE: usize = 8192; // power of two → mask indexing
const REPLAY_PROBES: usize = 8;
const REPLAY_WINDOW_S: u32 = 5;
#[allow(clippy::declare_interior_mutable_const)]
const ZERO_SLOT: AtomicU64 = AtomicU64::new(0);
static REPLAY_HASH: [AtomicU64; REPLAY_CACHE_SIZE] = [ZERO_SLOT; REPLAY_CACHE_SIZE];
static REPLAY_FIRST_SEEN: [AtomicU64; REPLAY_CACHE_SIZE] = [ZERO_SLOT; REPLAY_CACHE_SIZE];

const SERVICE_ID_HEADER: &str = "X-Edge-Service-Id";
const PREV_ROUTE_HEADER: &str = "X-Edge-Prev-Route";
const PREV_ANCHOR_HEADER: &str = "X-Edge-Prev-Anchor";
const SCORER_AUTH_HEADER: &str = "X-Edge-Scorer-Auth";
const COOKIE_NAME: &str = "X-Session-State";
const KEYS_STORE: &str = "scoring_keys";
const REQUEST_SECRET_KEY: &str = "request_secret";
// Separate config store from the keys so the dev/debug toggle can be flipped
// without ever touching the cookie key. We default-load both — missing
// config store reads degrade to "no debug logging" so a fresh service that
// hasn't been fully configured still serves real requests.
const CONFIG_STORE: &str = "scoring_config";
const DEBUG_LOG_KEY: &str = "debug_logging_enabled";
const ENFORCE_THRESHOLD_KEY: &str = "enforce_threshold";
// Layer-2 enforcement opt-in (scoring_config). `l2_enforce_enabled` is the
// explicit operator switch: L2 joins the *enforced* combined score only when it
// trims to "1" — never on a deployment-age clock. `l2_enabled_at` is the
// UNIX-epoch (seconds) anchor the backend stamps on off→on; the scorer derives
// the opt-in fade-in age from it live (see load_l2_days_since_optin), so it
// can't be spoofed by a client and doesn't reset on retrain. The 7-day
// deployment-age "readiness" signal is now an advisory gauge computed
// backend-side — the scorer no longer reads scoring_enabled_at.
const L2_ENFORCE_ENABLED_KEY: &str = "l2_enforce_enabled";
const L2_ENABLED_AT_KEY: &str = "l2_enabled_at";

#[fastly::main]
fn main(req: Request) -> Result<Response, Error> {
    // The score function never panics; the worst case returns a
    // diagnostic-only response with X-Edge-Score=0 so VCL fails open.
    Ok(score_request(&req))
}

fn score_request(req: &Request) -> Response {
    finish_request(try_score_request(req, &HostRuntime))
}

fn finish_request(result: Result<Response, ScorerError>) -> Response {
    match result {
        Ok(response) => response,
        Err(error) => {
            dbg_log(&format!("[ERROR] Scorer request failed: {error:?}"));
            fail_open_response(error.fail_open_reason())
        }
    }
}

fn try_score_request<R: ScorerRuntime>(
    req: &Request,
    runtime: &R,
) -> Result<Response, ScorerError> {
    // ── Auth: reject any request that doesn't bear the right shared
    //         secret from our VCL service. The secret is written into
    //         the scoring_keys ConfigStore at provision time and
    //         embedded into the VCL recv snippet. Stops the scorer
    //         domain (which is reachable from anywhere on the public
    //         internet) from being scored on by random people who
    //         find the hostname.
    // Open the scoring_keys ConfigStore ONCE for the whole request: auth reads
    // the shared secret from it; load_keys reads the AES-GCM key(s) from the
    // same handle below. Opening per-helper crossed the host boundary twice for
    // the same store on every request — one reused handle halves that.
    let keys_store = ConfigStore::try_open(KEYS_STORE).ok();
    if !request_auth_ok(req, keys_store.as_ref()) {
        dbg_log("[ERROR] Unauthorized request: X-Edge-Scorer-Auth header missing or invalid");
        return Ok(Response::from_status(401)
            .with_header("X-Edge-Score-Reason", "unauthorized")
            .with_body("unauthorized"));
    }

    // ── Header inputs (VCL fills these before Compute is invoked). ───────────
    let service_id = req.get_header_str(SERVICE_ID_HEADER).unwrap_or("default");
    // Read the host clock once at request entry: feeds `t0` (nanosecond start
    // for X-Edge-Score-Exec-Us), `now_secs` (cookie expiry + replay window),
    // and `load_l2_days_since_optin` (L2 fade-in ramp age).
    // A clock failure cannot safely substitute zero because that would disable
    // cookie expiration and replay detection. Propagate it to the request
    // boundary, which returns the documented fail-open diagnostic response.
    let entry_now = request_time(runtime)?;
    let t0 = entry_now.as_nanos();
    let now_secs: u32 = entry_now.as_secs() as u32;

    // Layer-2 enforcement gate. L2 joins the *enforced* combined score only when
    // an operator has explicitly opted in (l2_enforce_enabled="1"); on opt-in it
    // fades in over L2_RAMP_DAYS from the l2_enabled_at anchor. Both are
    // self-derived server-side from scoring_config, so a client can't spoof them
    // (the F009 evasion class closed for prev_route/anchor). Flag absent/off →
    // L2 observe-only forever: its sub-score is still computed + logged, just
    // weighted 0 in the combined score — no auto monitoring→blocking transition.
    // Open the scoring_config ConfigStore ONCE and read every toggle from the
    // single handle: the L2 opt-in flag + anchor here, the debug switch below,
    // and the enforce threshold near the end. `None` = store unavailable → each
    // reader falls back to its safe default, exactly as the per-helper try_open
    // calls did before (3 fewer host-boundary opens of the same store).
    let config_store = ConfigStore::try_open(CONFIG_STORE).ok();
    let l2_enforce_enabled: bool = config_store
        .as_ref()
        .map(load_l2_enforce_enabled)
        .unwrap_or(false);
    let l2_days_since_optin: f64 = config_store
        .as_ref()
        .map(|dict| load_l2_days_since_optin(dict, u64::from(now_secs)))
        .unwrap_or(0.0);

    // Cheap toggle: flip the `debug_logging_enabled` key in the
    // `scoring_config` ConfigStore to true (any truthy string), tail the
    // service with `fastly log-tail`, then flip back to off. The store
    // lookup is a constant-time hash hit so leaving the check in costs
    // ~nothing on the hot path.
    let debug = config_store
        .as_ref()
        .map(debug_logging_enabled)
        .unwrap_or(false);
    if debug {
        let prev_route_raw = req.get_header_str(PREV_ROUTE_HEADER);
        let prev_anchor_raw = req.get_header_str(PREV_ANCHOR_HEADER);
        dbg_log(&format!(
            "incoming: url={:?} service={} prev_route={:?} prev_anchor={:?} l2_enforce_enabled={} l2_days_since_optin={}",
            req.get_url_str(),
            service_id,
            prev_route_raw,
            prev_anchor_raw,
            l2_enforce_enabled,
            l2_days_since_optin,
        ));
    }

    // ── Resolve current route from the request URL. ──────────────────────────
    let current_route = normalize::normalize(req.get_url_str());

    // ── Load AES-GCM keys from the Edge Dictionary. ──────────────────────────
    let (key, prev_key) = match load_keys(keys_store.as_ref()) {
        Ok(pair) => pair,
        Err(e) => {
            // Misconfigured dictionary is operationally critical but should
            // fail open in the request path. Emit a diagnostic header so the
            // outage is visible in VCL logs.
            dbg_log(&format!(
                "[ERROR] Failed to load keys from ConfigStore: {:?}",
                e
            ));
            // EC-05: bump the keys fail-open counter AND flush metrics BEFORE the
            // early return — otherwise this path skips maybe_emit_metrics() at the
            // bottom, leaving key-load outages out of the in-process `metrics:`
            // line and its request denominator entirely.
            KEYS_FAIL_COUNT.fetch_add(1, Ordering::Relaxed);
            maybe_emit_metrics();
            return Ok(fail_open_response("internal-error-keys"));
        }
    };

    // ── Decode the inbound cookie (if any). ──────────────────────────────────
    let inbound_cookie = req
        .get_header_str("cookie")
        .and_then(|h| extract_cookie_value(h, COOKIE_NAME));

    let (state, compliance) = classify_inbound_cookie(
        inbound_cookie,
        &key,
        prev_key.as_deref(),
        service_id,
        now_secs,
    );

    if debug {
        match &state {
            Some(s) => {
                dbg_log(&format!(
                    "inbound_cookie: status={} sid={} seq={} dwell_len={} last_ts={} issued_at={} prev_route_path={:?} last_score={}",
                    compliance,
                    hex::encode(s.sid),
                    s.seq,
                    s.dwell_len,
                    s.last_ts,
                    s.issued_at,
                    s.prev_route_path,
                    s.score,
                ));
            }
            None => {
                dbg_log(&format!("inbound_cookie: status={}", compliance));
            }
        }
    }

    // ── Resolve previous route(s) for L2. ────────────────────────────────────
    // Use ONLY the prev_route stored in the cookie state (carried forward
    // from the last scored request in this session). The session cookie is
    // AEAD-sealed; an attacker can't forge it without the AES-GCM key.
    //
    // The prior implementation fell back to the unauthenticated
    // X-Edge-Prev-Route header when the cookie was missing — an attacker
    // could omit the session cookie and supply a benign route in the
    // header, deterministically depressing the L2 sequence anomaly score
    // and bypassing enforcement thresholds (audit F009, run 7ba15352).
    // The header is dropped here; missing-cookie sessions get a None
    // prev_route, matching the safe-by-default L2 fallback. The
    // ``prev_route_raw`` variable is still bound up-top for the debug log
    // so operators can see what the client tried to send.
    let prev_route = state
        .as_ref()
        .filter(|s| !s.prev_route_path.is_empty())
        .map(|s| normalize::Route {
            path: s.prev_route_path.clone(),
            // L2 transition lookup only uses path; category is unused.
            // Leaving empty avoids re-running the full normalize() pass.
            category: "",
        });
    // The skip-gram anchor is treated-like prev_route above: it is NOT taken
    // from the unauthenticated X-Edge-Prev-Anchor header (audit F009). There is
    // no trusted server-side source for the anchor today (it is not carried in
    // the sealed cookie state), so `prev_anchor_route` is passed as `None`
    // below and the skip-gram self-disables.

    // ── Score. ───────────────────────────────────────────────────────────────
    // Lazy matrix load: L2 only fires when there's a trusted previous-route
    // signal (the sealed-cookie prev_route).
    // Cookie-missing requests — the large majority — never use the matrix, so
    // skip the ~1.8MB KV fetch entirely for them. The fetch (and its cold-start
    // cost) was pushing the scorer round-trip past the timeout budget and
    // causing fail-opens; keeping it off the common path fixes that while
    // still serving the matrix (cached per-instance) to L2-eligible requests.
    // Behaviour is unchanged: with prev_route None, L2 has no transition to
    // score regardless of whether the matrix is loaded.
    let needs_matrix = prev_route.is_some();
    let matrix = if needs_matrix {
        matrix::load_matrix()
    } else {
        None
    };
    if needs_matrix && matrix.is_none() {
        // We needed the matrix but it's unlinked/empty/unparseable. L2
        // self-disables; bump the counter so the periodic metrics line
        // surfaces a service not yet seeded with a trained matrix.
        MATRIX_LOAD_FAIL_COUNT.fetch_add(1, Ordering::Relaxed);
    }
    let scoring_state = state.as_ref().map(|s| advance_session_timing(s, now_secs));
    let result = scorer::score_combined(scorer::ScoreInputs {
        state: scoring_state.as_ref(),
        cookie_compliance: compliance,
        current_route: &current_route,
        prev_route: prev_route.as_ref(),
        prev_anchor_route: None,
        matrix,
        l2_enforce_enabled,
        l2_days_since_optin,
    });

    // ── Re-encode the updated cookie. ────────────────────────────────────────
    // We rotate the cookie on every request so the seq/sum_dt fields stay
    // fresh and the encryption nonce never repeats. The just-scored
    // current_route becomes the next request's prev_route. `now_secs` was
    // computed near the top of the function so the expiration check could
    // run before scoring (see audit finding 009).
    let updated = update_state(
        state.as_ref(),
        &result,
        &current_route.path,
        now_secs,
        runtime,
    )?;
    let nonce = random_nonce(runtime)?;
    let set_cookie =
        match cookie::encode(&updated, &key, &nonce, service_id, cookie::SCHEMA_VERSION) {
            Ok(c) => Some(c),
            Err(e) => {
                dbg_log(&format!("[ERROR] Failed to encode rotated cookie: {:?}", e));
                // EC-05: count the silent Set-Cookie drop so a re-encode regression is
                // visible in `metrics:` (this request still completes — no rotated
                // cookie means the next request is cookie-missing).
                COOKIE_ENCODE_FAIL_COUNT.fetch_add(1, Ordering::Relaxed);
                None
            }
        };

    // ── Build response. ──────────────────────────────────────────────────────
    let mut resp = Response::from_status(200);
    for (k, v) in result.headers() {
        resp.set_header(k, v);
    }
    // Emit the session id as a hex-encoded response header so VCL can
    // capture it into the log line. Used by the admin to label specific
    // sessions (good / bad / neutral) for ROC-AUC training. The VCL
    // deliver snippet strips this header from the client-facing response
    // (same hardening as the other X-Edge-* fields, per research doc
    // §1.3).
    resp.set_header("X-Edge-Sid", hex::encode(updated.sid));

    // ENFORCEMENT signal: when the operator has committed an
    // enforce_threshold value via the admin UI (writes to the
    // scoring_config ConfigStore), set X-Edge-Score-Enforce=1 when the
    // request's score meets or exceeds it. VCL reads this in a recv-
    // restart-2 snippet and `error 429`s the request. Missing key or
    // unparseable value → no enforcement (fail-open).
    if let Some(t) = config_store.as_ref().and_then(load_enforce_threshold) {
        if u32::from(result.score) >= t {
            ENFORCE_BLOCK_COUNT.fetch_add(1, Ordering::Relaxed);
            resp.set_header("X-Edge-Score-Enforce", "1");
        }
    }

    if let Some(cookie_value) = set_cookie {
        resp.set_header(
            "Set-Cookie",
            format!(
                "{}={}; Path=/; HttpOnly; Secure; SameSite=Lax",
                COOKIE_NAME, cookie_value
            ),
        );
    }

    // Wasm execution time for this request (µs). Emitted on every 200 so
    // VCL can stash it into edge_score_exec_us — compute-only latency,
    // separate from the edge-observed round-trip (edge_score_rtt_us, which
    // also includes network + cold-start and is measured in VCL). Computed
    // unconditionally here and reused by the debug log below.
    let t1 = request_time(runtime)?.as_nanos();
    let elapsed_us = exec_us(t0, t1);
    resp.set_header("X-Edge-Score-Exec-Us", elapsed_us.to_string());

    if debug {
        let current_dt_secs = state
            .as_ref()
            .map(|s| now_secs.saturating_sub(s.last_ts))
            .unwrap_or(0);

        dbg_log(&format!(
            "scored: score={} l1={} l2={} compliance={} reasons=[{}] mean_dwell_s={:.3} variance_s2={:.3} trans_prob={:.6} matrix_version={} elapsed_us={}",
            result.score,
            result.l1_score,
            result.l2_score,
            result.cookie_compliance,
            result.reasons.join(","),
            result.mean_dwell_s,
            result.variance_s2,
            result.trans_prob,
            result.matrix_version,
            elapsed_us,
        ));

        dbg_log(&format!(
            "outbound_cookie: sid={} seq={} current_dt={} dwell_len={} last_ts={} prev_route_path={:?}",
            hex::encode(updated.sid),
            updated.seq,
            current_dt_secs,
            updated.dwell_len,
            updated.last_ts,
            updated.prev_route_path,
        ));
    }

    maybe_emit_metrics();

    Ok(resp)
}

/// Read the debug toggle from the `scoring_config` ConfigStore. Any truthy
/// string ("1", "true", "yes", any non-empty value other than "0"/"false")
/// enables verbose log emission. Missing key → off. The store handle is opened
/// once at the top of `score_request` and shared with the other config readers;
/// a missing store is handled there (the reader is skipped → debug off).
///
/// Always returns a bool — never panics — because this is on the request
/// hot path and a misconfigured store must not 5xx real traffic.
fn debug_logging_enabled(dict: &ConfigStore) -> bool {
    match dict.get(DEBUG_LOG_KEY) {
        Some(v) => {
            let trimmed = v.trim().to_ascii_lowercase();
            !trimmed.is_empty() && trimmed != "0" && trimmed != "false" && trimmed != "no"
        }
        None => false,
    }
}

/// Read the operator's committed enforce_threshold from scoring_config.
///
/// Returns ``Some(0..=100)`` when set + parseable; ``None`` otherwise.
/// The fail-open posture matches debug_logging_enabled: missing store,
/// missing key, or unparseable value → None → no enforcement happens.
/// Operator clears enforcement by deleting the key or writing a non-
/// numeric value (e.g. "off"). Values outside 0..100 are clamped.
fn load_enforce_threshold(dict: &ConfigStore) -> Option<u32> {
    let raw = dict.get(ENFORCE_THRESHOLD_KEY)?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let n: u32 = trimmed.parse().ok()?;
    Some(n.min(100))
}

/// Read the operator's explicit Layer-2 enforcement opt-in flag from
/// scoring_config. Returns ``true`` only when ``l2_enforce_enabled`` is present
/// AND trims to exactly "1".
///
/// Fail-CLOSED-to-observe-only on EVERY other path (missing store, missing/empty/
/// any-other value) → ``false`` → L2 contributes nothing to the enforced
/// combined score. This is the safe default: L2's sub-score is still always
/// computed + logged, but it never joins blocking until an operator explicitly
/// opts in via the admin UI. There is deliberately no deployment-age clock that
/// flips this on automatically.
fn load_l2_enforce_enabled(dict: &ConfigStore) -> bool {
    match dict.get(L2_ENFORCE_ENABLED_KEY) {
        Some(v) => v.trim() == "1",
        None => false,
    }
}

/// Resolve the L2 opt-in fade-in age: days (with fractional part) since the
/// operator opted L2 into enforcement, read from the ``l2_enabled_at`` anchor
/// (UNIX epoch seconds) in the scoring_config ConfigStore. The backend stamps
/// this key on the off→on transition; the scorer derives the age live so the
/// fade-in (optin_ramp_weight: day 0 → 0 … day L2_RAMP_DAYS → 1, scorer.rs)
/// advances continuously. Deriving it here — rather than from a request header
/// or the matrix's build date — means it cannot be spoofed by a client AND does
/// not reset every time the matrix is retrained (a build-date clock would).
///
/// Fail-open to 0.0 on EVERY error path (missing store, missing/empty/unparseable
/// key, clock read failure, future anchor). age 0.0 → optin_ramp_weight 0 → L2
/// contributes nothing until the fade-in advances — so a service whose anchor is
/// missing (flag never set) or just-stamped scores L2 as observe-only.
fn load_l2_days_since_optin(dict: &ConfigStore, now: u64) -> f64 {
    let raw = match dict.get(L2_ENABLED_AT_KEY) {
        Some(v) => v,
        None => return 0.0,
    };
    let enabled_at: u64 = match raw.trim().parse() {
        Ok(n) => n,
        Err(_) => return 0.0,
    };
    if now <= enabled_at {
        // Anchor in the future (clock skew / mis-seed) → treat as just-opted-in
        // → fade-in keeps L2 weight at 0 rather than over-trusting it.
        return 0.0;
    }
    (now - enabled_at) as f64 / 86_400.0
}

/// Wasm execution time in microseconds from two `SystemTime`-derived
/// nanosecond stamps. `saturating_sub` so a non-monotonic clock (t1 < t0)
/// yields 0 rather than a wrapped enormous value — this feeds the
/// X-Edge-Score-Exec-Us header → edge_score_exec_us, and a bogus spike
/// there would skew the latency percentiles operators tune timeouts on.
fn exec_us(t0_nanos: u128, t1_nanos: u128) -> u128 {
    t1_nanos.saturating_sub(t0_nanos) / 1_000
}

/// Write a structured log line to stderr via `eprintln!`. On Wasm,
/// Fastly's runtime captures stderr (alongside stdout) and surfaces it
/// via `fastly log-tail`, so eprintln is the right destination here —
/// it keeps these diagnostic lines visually distinct from any future
/// real stdout output the binary might emit. Native test builds also
/// just print so the dbg_log call sites compile and can be exercised
/// without a Wasm runtime.
fn dbg_log(msg: &str) {
    eprintln!("[scoring/dbg] {}", msg);
}

/// Bump the per-instance request counter and, every `METRICS_EMIT_EVERY`
/// requests, emit a one-line metrics summary via dbg_log. Runs
/// unconditionally (independent of the debug toggle) because the
/// counters themselves are always incremented and the emission cost is
/// amortized to ~one log line per 1000 requests. Reads counters with
/// Relaxed ordering — exact values aren't required, only rough
/// magnitudes for operator visibility.
fn maybe_emit_metrics() {
    let count = REQUEST_COUNT
        .fetch_add(1, Ordering::Relaxed)
        .wrapping_add(1);
    if count.is_multiple_of(METRICS_EMIT_EVERY) {
        dbg_log(&format!(
            "metrics: tampered={} replayed={} enforce_block={} matrix_fail={} keys_fail={} cookie_encode_fail={} requests={}",
            TAMPERED_COOKIE_COUNT.load(Ordering::Relaxed),
            REPLAY_FLAGGED_COUNT.load(Ordering::Relaxed),
            ENFORCE_BLOCK_COUNT.load(Ordering::Relaxed),
            MATRIX_LOAD_FAIL_COUNT.load(Ordering::Relaxed),
            KEYS_FAIL_COUNT.load(Ordering::Relaxed),
            COOKIE_ENCODE_FAIL_COUNT.load(Ordering::Relaxed),
            count,
        ));
    }
}

fn fail_open_response(reason: &str) -> Response {
    let mut resp = Response::from_status(200);
    resp.set_header("X-Edge-Score", "0");
    resp.set_header("X-Edge-Score-L1", "0");
    resp.set_header("X-Edge-Score-L2", "0");
    resp.set_header("X-Edge-Cookie-Compliance", "unknown");
    resp.set_header("X-Edge-Score-Reason", reason);
    resp
}

fn request_auth_ok(req: &Request, keys: Option<&ConfigStore>) -> bool {
    let provided = req.get_header_str(SCORER_AUTH_HEADER).unwrap_or("");
    if provided.is_empty() {
        return false;
    }
    // A missing scoring_keys store (keys=None) or a missing/empty secret rejects
    // the request — better than letting unauthenticated traffic through on
    // misconfiguration. The store handle is opened once by the caller.
    let expected = match keys.and_then(load_request_secret) {
        Some(v) => v,
        None => return false,
    };
    // Constant-time compare to avoid timing-leak side channels. The
    // comparison is over short strings (32 hex chars) so the gain is
    // minor in practice but free to add.
    compute_common::crypto::constant_time_secret_eq(provided, &expected)
}

fn load_request_secret(dict: &ConfigStore) -> Option<String> {
    let v = dict.get(REQUEST_SECRET_KEY)?;
    if v.is_empty() {
        None
    } else {
        Some(v)
    }
}

fn load_keys(keys: Option<&ConfigStore>) -> Result<(Vec<u8>, Option<Vec<u8>>), Error> {
    // EC-05: a missing / unlinked scoring_keys store (keys=None) must fail OPEN
    // gracefully via the Err → fail_open_response("internal-error-keys") path,
    // not panic=abort the request. The handle is opened once at the top of
    // score_request and shared with the auth check (request_auth_ok).
    let dict = keys.ok_or_else(|| Error::msg("scoring_keys store unavailable"))?;
    parse_key_pair(
        dict.get("current_key_hex").as_deref(),
        dict.get("previous_key_hex").as_deref(),
    )
}

fn parse_key_pair(
    current_hex: Option<&str>,
    prev_hex: Option<&str>,
) -> Result<(Vec<u8>, Option<Vec<u8>>), Error> {
    let key_hex = current_hex.ok_or_else(|| Error::msg("scoring_keys.current_key_hex missing"))?;
    let key = hex_decode(key_hex)?;
    if key.len() != 32 {
        return Err(Error::msg("invalid key length"));
    }
    let prev = match prev_hex {
        Some(h) if !h.is_empty() => {
            let p = hex_decode(h)?;
            if p.len() != 32 {
                return Err(Error::msg("invalid key length"));
            }
            Some(p)
        }
        _ => None,
    };
    Ok((key, prev))
}

fn hex_decode(s: &str) -> Result<Vec<u8>, Error> {
    hex::decode(s).map_err(|_| Error::msg("invalid hex in key"))
}

/// Pull a single named cookie value out of a `Cookie:` header. Minimal —
/// doesn't handle quoted values or escapes (we only consume cookies we
/// ourselves emitted, so the value space is base64url alphabet only).
fn extract_cookie_value<'a>(cookie_header: &'a str, name: &str) -> Option<&'a str> {
    compute_common::http::extract_cookie_value(cookie_header, name)
}

/// Returns true when this sealed cookie value looks like a SUSTAINED replay:
/// the same value is still being presented more than `REPLAY_WINDOW_S` after
/// this instance first saw it. See the cache doc above for why first-seen
/// (not the cookie's `last_ts`) is the right key — it tolerates legit
/// concurrent bursts (including idle-then-burst) while catching a client
/// that ignores Set-Cookie and replays one cookie indefinitely.
///
/// Lock-free open-addressing over a fixed ring. On a fresh sighting the
/// timestamp is published BEFORE the hash so any reader that observes the
/// hash is guaranteed to read a valid first-seen (no torn "seen but ts=0"
/// false positive). Probe-chain exhaustion overwrites the home slot and
/// treats the value as not-replay (eviction is a documented residual risk —
/// it can only MISS a replay, never manufacture a false positive).
fn is_sustained_replay(cookie_value: &str, now_secs: u32) -> bool {
    static REPLAY_HASHER: OnceLock<RandomState> = OnceLock::new();
    let h = REPLAY_HASHER
        .get_or_init(RandomState::new)
        .hash_one(cookie_value);
    let h = if h == 0 { 1 } else { h }; // 0 marks an empty slot
    check_replay_hash(h, now_secs)
}

fn check_replay_hash(h: u64, now_secs: u32) -> bool {
    let start = (h as usize) & (REPLAY_CACHE_SIZE - 1);
    let mut expired_idx: Option<usize> = None;
    let mut oldest: Option<(u32, usize)> = None;
    for probe in 0..REPLAY_PROBES {
        let idx = (start + probe) & (REPLAY_CACHE_SIZE - 1);
        let slot = REPLAY_HASH[idx].load(Ordering::Acquire);
        if slot == h {
            let first = REPLAY_FIRST_SEEN[idx].load(Ordering::Acquire) as u32;
            return now_secs.saturating_sub(first) > REPLAY_WINDOW_S;
        }
        if slot == 0 {
            REPLAY_FIRST_SEEN[idx].store(u64::from(now_secs), Ordering::Release);
            REPLAY_HASH[idx].store(h, Ordering::Release);
            return false;
        }
        let first = REPLAY_FIRST_SEEN[idx].load(Ordering::Acquire) as u32;
        if now_secs.saturating_sub(first) > SESSION_IDLE_EXPIRE_S {
            expired_idx.get_or_insert(idx);
        }
        if oldest.is_none_or(|(min_first, _)| first < min_first) {
            oldest = Some((first, idx));
        }
    }
    let victim = expired_idx
        .or_else(|| oldest.map(|(_, idx)| idx))
        .unwrap_or(start);
    REPLAY_FIRST_SEEN[victim].store(u64::from(now_secs), Ordering::Release);
    REPLAY_HASH[victim].store(h, Ordering::Release);
    false
}

fn random_nonce<R: ScorerRuntime>(runtime: &R) -> Result<[u8; cookie::NONCE_BYTES], ScorerError> {
    cookie_nonce(runtime)
}

/// Classify an inbound `X-Session-State` cookie into its verified state and
/// compliance label.
///
/// Authentic legacy v2 cookies return `BadSchemaVersion(2)` from
/// `cookie::decode` so upgrading browsers rotate onto schema v3 at the normal
/// `"missing"` baseline rather than triggering `"tampered"` (`score = 100`),
/// while still applying sustained-replay detection to the raw cookie token.
fn classify_inbound_cookie(
    inbound_cookie: Option<&str>,
    key: &[u8],
    prev_key: Option<&[u8]>,
    service_id: &str,
    now_secs: u32,
) -> (Option<cookie::SessionState>, &'static str) {
    match inbound_cookie {
        None => (None, "missing"),
        Some(value) => {
            match cookie::decode(value, key, prev_key, service_id, cookie::SCHEMA_VERSION) {
                Ok(s) => {
                    if session_expired(&s, now_secs) {
                        (None, "expired")
                    } else if is_sustained_replay(value, now_secs) {
                        // Same sealed cookie still presented long after first
                        // sight → the client is ignoring Set-Cookie rotation
                        // (replay). Drop the cultivated low-seq state so the
                        // replayer can't sit at seq=1 dodging L1 warmup; scored
                        // as a fresh no-state session (penalized like missing).
                        REPLAY_FLAGGED_COUNT.fetch_add(1, Ordering::Relaxed);
                        (None, "replayed")
                    } else {
                        (Some(s), "ok")
                    }
                }
                Err(cookie::CookieError::BadSchemaVersion(cookie::LEGACY_V2_SCHEMA_VERSION)) => {
                    if is_sustained_replay(value, now_secs) {
                        REPLAY_FLAGGED_COUNT.fetch_add(1, Ordering::Relaxed);
                        (None, "replayed")
                    } else {
                        (None, "missing")
                    }
                }
                Err(_) => {
                    TAMPERED_COOKIE_COUNT.fetch_add(1, Ordering::Relaxed);
                    (None, "tampered")
                }
            }
        }
    }
}

/// Apply the just-computed score back into a new SessionState for the
/// next request's cookie. If the inbound state was missing/tampered we
/// start a fresh session here.
///
/// TIMING (used by L1 rules):
///   dwells     = sliding FIFO window of the last 20 (now − last_ts) intervals
///   mean_dwell = sum(dwells) / dwell_len         — L1 "impossibly fast" check
///   variance   = sum(dwells²) / dwell_len − mean_dwell²  — L1 "robotic consistency" check
///
/// Source of `now`: `SystemTime::now()` on wasm32-wasip1 reads the host
/// clock that Fastly's Compute runtime exposes — wall-clock second
/// precision, same source we already use for debug-log timestamps at
/// main.rs:81. The previous `now_secs = 0` placeholder collapsed both
/// L1 rules to identity functions; this lights them up for real.
/// Session-lifetime bounds. SESSION_IDLE_EXPIRE_S caps the gap between
/// adjacent requests in one session (default 30 min — covers typical
/// user idle on a tab); SESSION_HARD_CAP_S caps the total session
/// duration regardless of activity (default 24h — bounds long-lived
/// sessions so a stolen cookie can't be replayed indefinitely). When
/// either threshold is exceeded, update_state mints a fresh sid +
/// resets all timing accumulators — the cookie remains valid (AES
/// decrypt + AAD check still succeed) but acts as a new session.
const SESSION_IDLE_EXPIRE_S: u32 = 30 * 60; // 30 minutes
const SESSION_HARD_CAP_S: u32 = 24 * 60 * 60; // 24 hours

/// True when a session has exceeded either lifetime bound — the idle gap
/// since the last request or the total age since issue. Shared by the
/// decode-time "expired" verdict (score_request) and the update_state
/// sid-rotation so the two predicates stay in lockstep. saturating_sub
/// protects against clock skew where last_ts/issued_at > now_secs.
fn session_expired(s: &cookie::SessionState, now_secs: u32) -> bool {
    let idle = now_secs.saturating_sub(s.last_ts);
    let age = now_secs.saturating_sub(s.issued_at);
    idle > SESSION_IDLE_EXPIRE_S || age > SESSION_HARD_CAP_S
}

fn fresh_session_state<R: ScorerRuntime>(
    score: u8,
    prev_route_path: String,
    now_secs: u32,
    runtime: &R,
) -> Result<cookie::SessionState, ScorerError> {
    Ok(cookie::SessionState {
        v: cookie::SCHEMA_VERSION,
        sid: new_random_sid(runtime)?,
        seq: 1,
        dwell_len: 0,
        dwells: [0; cookie::DWELL_WINDOW_SIZE],
        last_ts: now_secs,
        score,
        issued_at: now_secs,
        prev_route_path,
    })
}

/// Project an authenticated non-expired inbound session onto the current
/// request's `(seq, dwell_window, last_ts)` so both L1 scoring and rotated
/// cookie emission observe the current request's dwell interval immediately.
fn advance_session_timing(s: &cookie::SessionState, now_secs: u32) -> cookie::SessionState {
    let idle = now_secs.saturating_sub(s.last_ts);
    let mut next = cookie::SessionState {
        v: cookie::SCHEMA_VERSION,
        sid: s.sid,
        seq: s.seq.saturating_add(1),
        dwell_len: s.dwell_len,
        dwells: s.dwells,
        last_ts: now_secs,
        score: s.score,
        issued_at: s.issued_at,
        prev_route_path: s.prev_route_path.clone(),
    };
    next.push_dwell(idle);
    next
}

fn update_state<R: ScorerRuntime>(
    prev: Option<&cookie::SessionState>,
    result: &scorer::ScoreResult,
    current_route_path: &str,
    now_secs: u32,
    runtime: &R,
) -> Result<cookie::SessionState, ScorerError> {
    let prev_route_path = current_route_path.to_string();
    match prev {
        Some(s) => {
            // SESSION ROTATION: idle-expire OR hard-cap → mint a fresh
            // sid and reset timing. Bounded session lifetime is a
            // security feature (stolen cookies can't be replayed after
            // their window) and a data-hygiene feature (long-running
            // sessions stop biasing the variance estimator).
            if session_expired(s, now_secs) {
                return fresh_session_state(result.score, prev_route_path, now_secs, runtime);
            }
            let mut next = advance_session_timing(s, now_secs);
            next.score = result.score;
            next.prev_route_path = prev_route_path;
            Ok(next)
        }
        None => fresh_session_state(result.score, prev_route_path, now_secs, runtime),
    }
}

fn new_random_sid<R: ScorerRuntime>(runtime: &R) -> Result<[u8; cookie::SID_BYTES], ScorerError> {
    session_id(runtime)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_cookie_value_basic() {
        let h = "X-Session-State=ABC; other=foo";
        assert_eq!(extract_cookie_value(h, "X-Session-State"), Some("ABC"));
        assert_eq!(extract_cookie_value(h, "other"), Some("foo"));
        assert_eq!(extract_cookie_value(h, "missing"), None);
    }

    #[test]
    fn extract_cookie_value_handles_spacing() {
        // Each `;`-delimited segment is .trim()'d, so leading/trailing
        // whitespace around the segment is dropped. Real cookies are
        // base64url so this is mostly cosmetic, but verify the trim works.
        let h = " a=1 ; X-Session-State=XYZ ; b=2";
        assert_eq!(extract_cookie_value(h, "X-Session-State"), Some("XYZ"));
    }

    #[test]
    fn hex_decode_round_trip() {
        let bytes: Vec<u8> = (0..32).collect();
        let hex: String = bytes.iter().map(|b| format!("{:02x}", b)).collect();
        assert_eq!(hex_decode(&hex).unwrap(), bytes);
    }

    #[test]
    fn exec_us_converts_ns_to_us_and_saturates() {
        // 5000ns = 5µs.
        assert_eq!(exec_us(1_000, 6_000), 5);
        // Zero elapsed.
        assert_eq!(exec_us(10_000, 10_000), 0);
        // Non-monotonic clock (t1 < t0) → 0, never a wrapped huge value
        // that would corrupt the latency percentiles.
        assert_eq!(exec_us(9_000, 1_000), 0);
    }

    #[test]
    fn hex_decode_rejects_odd_length() {
        assert!(hex_decode("abc").is_err());
    }

    #[test]
    fn hex_decode_rejects_non_hex() {
        assert!(hex_decode("zzzz").is_err());
    }

    // ── is_sustained_replay ──────────────────────────────────────────────────
    //
    // The replay cache is a process-wide static shared across the whole test
    // binary, so each test uses a UNIQUE cookie string. Slot collisions only
    // ever cause probing (the `slot == h` check compares the full 64-bit
    // hash, never just the index), so distinct strings can't false-match.

    #[test]
    fn replay_first_sighting_not_flagged() {
        assert!(!is_sustained_replay("replaytest-first-sighting", 1_000));
    }

    #[test]
    fn replay_concurrent_burst_within_window_not_flagged() {
        // A concurrent in-flight burst re-presents the SAME freshly-rotated
        // cookie a few seconds apart — must be tolerated, up to the window.
        assert!(!is_sustained_replay("replaytest-burst", 1_000));
        assert!(!is_sustained_replay("replaytest-burst", 1_003));
        assert!(!is_sustained_replay(
            "replaytest-burst",
            1_000 + REPLAY_WINDOW_S
        ));
    }

    #[test]
    fn replay_sustained_beyond_window_flagged() {
        assert!(!is_sustained_replay("replaytest-sustained", 5_000));
        // Still presenting the same sealed cookie well past first sight.
        assert!(is_sustained_replay(
            "replaytest-sustained",
            5_000 + REPLAY_WINDOW_S + 1
        ));
    }

    #[test]
    fn replay_rotating_client_never_flagged() {
        // A protocol-following client sends a distinct value each request.
        for i in 0..64u32 {
            let v = format!("replaytest-rotating-{i}");
            assert!(!is_sustained_replay(&v, 6_000 + i));
        }
    }

    // ── update_state lifecycle tests ────────────────────────────────────────
    //
    // These exercise the session-rotation rules in update_state without
    // touching the WASI runtime. The refactor that hoisted `now_secs` to
    // be a parameter (rather than reading SystemTime inside the function)
    // exists specifically so these tests can drive the clock forward in a
    // controlled way — see the comment block above SESSION_IDLE_EXPIRE_S
    // for why bounded session lifetime is a security feature.

    fn mk_score_result(score: u8) -> scorer::ScoreResult {
        scorer::ScoreResult {
            score,
            ..Default::default()
        }
    }

    fn update_state(
        prev: Option<&cookie::SessionState>,
        result: &scorer::ScoreResult,
        current_route_path: &str,
        now_secs: u32,
    ) -> cookie::SessionState {
        super::update_state(prev, result, current_route_path, now_secs, &HostRuntime).unwrap()
    }

    #[test]
    fn test_update_state_increments_event_count() {
        // First call (prev = None) → fresh session with seq = 1.
        let result = mk_score_result(10);
        let s1 = update_state(None, &result, "/home", 1_000);
        assert_eq!(s1.seq, 1, "first call should mint seq = 1");

        // Second call (prev = Some(&s1)) → seq grows by 1.
        let s2 = update_state(Some(&s1), &result, "/about", 1_001);
        assert_eq!(s2.seq, 2, "second call should bump seq to 2");
        assert_eq!(s2.sid, s1.sid, "sid should be preserved inside the window");
    }

    #[test]
    fn test_update_state_idle_expire_rotates_sid() {
        // Establish a session at t = 1000.
        let result = mk_score_result(20);
        let s1 = update_state(None, &result, "/home", 1_000);
        assert_eq!(s1.seq, 1);
        let original_sid = s1.sid;

        // Advance "now" past SESSION_IDLE_EXPIRE_S (30 min). idle =
        // now - last_ts > 30*60 → fresh sid + zeroed dwell window.
        let now = 1_000 + SESSION_IDLE_EXPIRE_S + 1;
        let s2 = update_state(Some(&s1), &result, "/home", now);

        assert_ne!(s2.sid, original_sid, "idle-expire must mint a new sid");
        assert_eq!(
            s2.seq, 1,
            "accumulators should reset to fresh-session state"
        );
        assert_eq!(s2.dwell_len, 0);
        assert_eq!(s2.dwells, [0; cookie::DWELL_WINDOW_SIZE]);
        assert_eq!(s2.issued_at, now);
        assert_eq!(s2.last_ts, now);
    }

    #[test]
    fn test_update_state_hard_cap_rotates_sid() {
        // Establish a session at t = 1000.
        let result = mk_score_result(20);
        let s1 = update_state(None, &result, "/home", 1_000);
        let original_sid = s1.sid;

        // Walk the session forward in small idle steps so idle stays
        // small but the cumulative age exceeds SESSION_HARD_CAP_S. We
        // can't just jump now forward in one step because that would
        // also blow past SESSION_IDLE_EXPIRE_S and trigger the idle
        // branch instead of the hard-cap branch. Simulate a long-lived
        // session by manually constructing prev with an old issued_at.
        let aged = cookie::SessionState {
            issued_at: 1_000,
            last_ts: 1_000 + SESSION_HARD_CAP_S, // recent activity
            ..s1
        };
        let now = 1_000 + SESSION_HARD_CAP_S + 1; // 1s past the cap
        let s2 = update_state(Some(&aged), &result, "/home", now);

        assert_ne!(s2.sid, original_sid, "hard-cap must mint a new sid");
        assert_eq!(s2.seq, 1, "accumulators should reset on hard-cap rotation");
        assert_eq!(s2.issued_at, now);
    }

    #[test]
    fn test_update_state_normal_idle_keeps_sid() {
        // Establish a session and advance by 5 min — well under the
        // 30-min idle ceiling.
        let result = mk_score_result(15);
        let s1 = update_state(None, &result, "/home", 1_000);
        let original_sid = s1.sid;
        let original_issued_at = s1.issued_at;

        let now = 1_000 + 5 * 60;
        let s2 = update_state(Some(&s1), &result, "/about", now);

        assert_eq!(s2.sid, original_sid, "sid must persist inside the window");
        assert_eq!(s2.seq, 2, "seq should grow on normal continuation");
        assert_eq!(
            s2.issued_at, original_issued_at,
            "issued_at is anchored to session start, not reset on continuation"
        );
        assert_eq!(s2.last_ts, now);
    }

    #[test]
    fn test_update_state_clock_skew_saturates_to_zero() {
        // Establish a session at now = 100, then call again at now = 50
        // (clock went backward — e.g. NTP correction, or two Compute
        // pops with skewed local clocks). idle = saturating_sub(50, 100)
        // = 0, which is well inside the idle window → no rotation.
        let result = mk_score_result(0);
        let s1 = update_state(None, &result, "/home", 100);
        let original_sid = s1.sid;

        let s2 = update_state(Some(&s1), &result, "/home", 50);

        assert_eq!(s2.sid, original_sid, "clock skew must not rotate sid");
        assert_eq!(s2.seq, 2, "session continues across clock skew");
        // dt = saturating_sub(50, 100) = 0, so the recorded dwell is 0.
        assert_eq!(
            s2.active_dwells(),
            &[0],
            "dwell should clamp backward clocks to 0"
        );
        assert_eq!(s2.last_ts, 50, "last_ts tracks the most recent observation");
    }

    #[test]
    fn test_update_state_dwell_window_and_fifo_eviction() {
        let result = mk_score_result(0);
        let mut s = update_state(None, &result, "/home", 1_000);
        assert_eq!(
            s.dwell_len, 0,
            "fresh session starts with empty dwell window"
        );

        let mut t = 1_007;
        s = update_state(Some(&s), &result, "/about", t);
        assert_eq!(
            s.active_dwells(),
            &[7],
            "dwell should record elapsed seconds"
        );

        // Record 20 more requests 1s apart; the initial 7s dwell must evict FIFO.
        for _ in 0..cookie::DWELL_WINDOW_SIZE {
            t += 1;
            s = update_state(Some(&s), &result, "/loop", t);
        }
        assert_eq!(s.dwell_len as usize, cookie::DWELL_WINDOW_SIZE);
        assert_eq!(s.active_dwells(), &[1; cookie::DWELL_WINDOW_SIZE]);

        // Crossing SESSION_IDLE_EXPIRE_S rotates the session and resets the window.
        let s_expired = update_state(Some(&s), &result, "/x", t + 7_200);
        assert_eq!(s_expired.seq, 1, "idle-expire rotates to fresh session");
        assert_eq!(s_expired.dwell_len, 0);
    }

    #[test]
    fn test_session_idle_expire_s_constant() {
        // 30 minutes, in seconds. Pinned so a refactor that
        // accidentally drops a zero is caught at test time rather
        // than discovered in production via mass session resets.
        assert_eq!(SESSION_IDLE_EXPIRE_S, 30 * 60);
    }

    #[test]
    fn test_session_hard_cap_s_constant() {
        // 24 hours, in seconds. Same rationale as the idle-expire
        // constant test above — a bounded session lifetime is a
        // security guarantee against indefinite cookie replay.
        assert_eq!(SESSION_HARD_CAP_S, 24 * 60 * 60);
    }

    #[test]
    fn test_session_expired_boundaries() {
        // Pin the shared predicate at both bounds: exactly == cap is NOT
        // expired (the comparison is strictly `>`); one second past IS.
        let base = update_state(None, &mk_score_result(0), "/home", 1_000);

        // Idle bound: age stays tiny, idle drives the verdict.
        assert!(
            !session_expired(&base, 1_000 + SESSION_IDLE_EXPIRE_S),
            "idle == cap must not expire"
        );
        assert!(
            session_expired(&base, 1_000 + SESSION_IDLE_EXPIRE_S + 1),
            "idle one second past cap must expire"
        );

        // Hard-cap bound: keep last_ts recent so only total age drives it.
        let aged = cookie::SessionState {
            issued_at: 1_000,
            last_ts: 1_000 + SESSION_HARD_CAP_S,
            ..base
        };
        assert!(
            !session_expired(&aged, 1_000 + SESSION_HARD_CAP_S),
            "age == cap must not expire"
        );
        assert!(
            session_expired(&aged, 1_000 + SESSION_HARD_CAP_S + 1),
            "age one second past cap must expire"
        );
    }

    #[test]
    fn cookie_decode_rejects_oversized_cookie_before_base64_and_aead() {
        let key = [0x11u8; cookie::KEY_BYTES];
        let oversized = "!".repeat(cookie::MAX_COOKIE_B64_LEN + 1);
        assert_eq!(
            cookie::decode(&oversized, &key, None, "TestSvc", cookie::SCHEMA_VERSION),
            Err(cookie::CookieError::BadFraming("cookie too long"))
        );
    }

    #[test]
    fn classify_inbound_cookie_rotates_legacy_v2_without_tamper_penalty() {
        use aes_gcm::{
            aead::{Aead, KeyInit, Payload},
            Aes256Gcm, Key, Nonce,
        };
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};

        let key = [0x22u8; cookie::KEY_BYTES];
        let nonce = [0x33u8; cookie::NONCE_BYTES];
        let svc = "LegacyV2TestSvc";

        // Build an authentic legacy v2 cookie under the deployment's key.
        let mut plaintext = Vec::with_capacity(31 + 5);
        plaintext.push(cookie::LEGACY_V2_SCHEMA_VERSION);
        plaintext.extend_from_slice(&[1, 2, 3, 4, 5, 6]);
        plaintext.extend_from_slice(&5u16.to_le_bytes());
        plaintext.extend_from_slice(&12u32.to_le_bytes());
        plaintext.extend_from_slice(&40u64.to_le_bytes());
        plaintext.extend_from_slice(&10_000u32.to_le_bytes());
        plaintext.push(15);
        plaintext.extend_from_slice(&9_900u32.to_le_bytes());
        plaintext.push(5);
        plaintext.extend_from_slice(b"/home");

        let aad_bytes = format!("{svc}|v{}", cookie::LEGACY_V2_SCHEMA_VERSION).into_bytes();
        let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&key));
        let ciphertext = cipher
            .encrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: &plaintext,
                    aad: &aad_bytes,
                },
            )
            .unwrap();
        let mut env = Vec::from(nonce);
        env.extend_from_slice(&ciphertext);
        let v2_cookie = URL_SAFE_NO_PAD.encode(env);

        let tamper_before = TAMPERED_COOKIE_COUNT.load(Ordering::Relaxed);
        let (st, compliance) = classify_inbound_cookie(Some(&v2_cookie), &key, None, svc, 10_005);
        assert!(st.is_none());
        assert_eq!(compliance, "missing");
        assert_eq!(TAMPERED_COOKIE_COUNT.load(Ordering::Relaxed), tamper_before);

        // Sustained replay of the same legacy v2 token still trips replay detection.
        let (st_replay, compliance_replay) = classify_inbound_cookie(
            Some(&v2_cookie),
            &key,
            None,
            svc,
            10_005 + REPLAY_WINDOW_S + 1,
        );
        assert!(st_replay.is_none());
        assert_eq!(compliance_replay, "replayed");
        assert_eq!(TAMPERED_COOKIE_COUNT.load(Ordering::Relaxed), tamper_before);

        // Tampered v2 ciphertext is still counted and labeled as tampered.
        let mut bad_raw = URL_SAFE_NO_PAD.decode(&v2_cookie).unwrap();
        bad_raw[cookie::NONCE_BYTES + 1] ^= 0x80;
        let bad_v2 = URL_SAFE_NO_PAD.encode(bad_raw);
        let (st_bad, compliance_bad) =
            classify_inbound_cookie(Some(&bad_v2), &key, None, svc, 10_005);
        assert!(st_bad.is_none());
        assert_eq!(compliance_bad, "tampered");
        assert!(TAMPERED_COOKIE_COUNT.load(Ordering::Relaxed) > tamper_before);
    }

    #[test]
    fn parse_key_pair_rejects_empty_and_wrong_length_keys() {
        let valid = "11".repeat(32);
        assert!(parse_key_pair(Some(&valid), None).is_ok());
        assert!(parse_key_pair(Some(&valid), Some("")).is_ok());
        assert!(parse_key_pair(Some(&valid), Some(&valid)).is_ok());

        for bad in ["", "11", &"11".repeat(16), &"11".repeat(33)] {
            assert_eq!(
                parse_key_pair(Some(bad), None).unwrap_err().to_string(),
                "invalid key length",
                "expected invalid key length for current={bad:?}"
            );
            if !bad.is_empty() {
                assert_eq!(
                    parse_key_pair(Some(&valid), Some(bad))
                        .unwrap_err()
                        .to_string(),
                    "invalid key length",
                    "expected invalid key length for prev={bad:?}"
                );
            }
        }
    }

    #[test]
    fn replay_reclaims_idle_expired_slot_and_evicts_oldest_when_full() {
        // Use dedicated buckets (0x0f00 and 0x0f80) with unique high bits so parallel tests don't collide.
        let bucket_a = 0x0f00u64;
        let hash_a = |k: u64| ((k + 1) << 16) | bucket_a;
        assert!(!check_replay_hash(hash_a(0), 2_000));
        assert!(!check_replay_hash(hash_a(1), 2_000));
        assert!(!check_replay_hash(hash_a(2), 2_000));
        // Slot 3 is old enough to be idle-expired at t=4000 (4000 - 100 = 3900 > 1800)
        assert!(!check_replay_hash(hash_a(3), 100));
        for k in 4..REPLAY_PROBES as u64 {
            assert!(!check_replay_hash(hash_a(k), 2_000));
        }
        // At t=4000 (wait: 4000 - 2000 = 2000 > 1800! Let's use t=3000 so 3000-2000=1000 < 1800 and 3000-100=2900 > 1800)
        assert!(!check_replay_hash(hash_a(99), 3_000));
        // Slot 0 (t=2000, age=1000 > REPLAY_WINDOW_S) must STILL be present and flagged!
        assert!(check_replay_hash(hash_a(0), 3_000));

        // Bucket B: all slots < SESSION_IDLE_EXPIRE_S; slot 4 is oldest (t=1000 vs t=1500)
        let bucket_b = 0x0f80u64;
        let hash_b = |k: u64| ((k + 1) << 16) | bucket_b;
        for k in 0..REPLAY_PROBES as u64 {
            let ts = if k == 4 { 1_000 } else { 1_500 };
            assert!(!check_replay_hash(hash_b(k), ts));
        }
        // Insert 9th hash at t=1600 -> must evict oldest (slot 4, t=1000), keeping slot 0 (t=1500)
        assert!(!check_replay_hash(hash_b(99), 1_600));
        assert!(check_replay_hash(hash_b(0), 1_600));
    }

    #[test]
    fn test_replay_window_s_constant() {
        assert_eq!(REPLAY_WINDOW_S, 5);
    }

    #[test]
    fn test_advance_session_timing_scores_current_request_immediately() {
        let zero_score = mk_score_result(0);
        let s1 = update_state(None, &zero_score, "/home", 1_000);
        let s2 = update_state(Some(&s1), &zero_score, "/p1", 1_000);
        let s3 = update_state(Some(&s2), &zero_score, "/p2", 1_000);

        // On request 4, the inbound cookie still carries seq=3 (below warmup),
        // but projecting the current 0s dwell before scoring reaches seq=4 and
        // fires impossibly-fast immediately instead of lagging by one request.
        let scoring_s4 = advance_session_timing(&s3, 1_000);
        assert_eq!(scoring_s4.seq, 4);
        assert_eq!(scoring_s4.active_dwells(), &[0, 0, 0]);
        let (score, reasons, mean, _) = scorer::score_layer1(&scoring_s4);
        assert!(score >= scorer::L1_SCORE_FAST);
        assert!(reasons.contains(&"impossibly-fast".to_string()));
        assert_eq!(mean, 0.0);
    }

    #[test]
    fn test_amortized_delay_pause_evicts_and_retriggers_l1() {
        let zero_score = mk_score_result(0);

        // Variant A: fast start + 60s pause (<= SESSION_IDLE_EXPIRE_S) + 20 zero-second burst requests.
        let mut s = update_state(None, &zero_score, "/home", 1_000);
        for _ in 0..3 {
            s = update_state(Some(&s), &zero_score, "/p", 1_000);
        }
        let (initial_score, initial_reasons, _, _) = scorer::score_layer1(&s);
        assert!(initial_score >= scorer::L1_SCORE_FAST);
        assert!(initial_reasons.contains(&"impossibly-fast".to_string()));

        let mut t = 1_060;
        s = update_state(Some(&s), &zero_score, "/pause", t);
        for _ in 0..20 {
            s = update_state(Some(&s), &zero_score, "/burst", t);
        }
        let (fast_score, fast_reasons, fast_mean, _) = scorer::score_layer1(&s);
        assert!(
            fast_score >= scorer::L1_SCORE_FAST,
            "expected impossibly-fast after 20 zero-second requests evict 60s pause, got score={fast_score}, mean={fast_mean}"
        );
        assert!(fast_reasons.contains(&"impossibly-fast".to_string()));
        assert_eq!(fast_mean, 0.0);

        // Variant B: 60s pause followed by 20 uniform 1s requests -> robotic-consistency retriggers.
        let mut r = update_state(None, &zero_score, "/home", 2_000);
        t = 2_060;
        r = update_state(Some(&r), &zero_score, "/pause", t);
        for _ in 0..20 {
            t += 1;
            r = update_state(Some(&r), &zero_score, "/loop", t);
        }
        let (_, robot_reasons, _, robot_var) = scorer::score_layer1(&r);
        assert!(
            robot_reasons.contains(&"robotic-consistency".to_string()),
            "expected robotic-consistency after 20 uniform 1s requests evict 60s pause, got reasons={robot_reasons:?}, var={robot_var}"
        );
        assert_eq!(robot_var, 0.0);
    }
}
