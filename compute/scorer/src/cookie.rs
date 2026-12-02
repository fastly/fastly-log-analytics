//! AES-GCM-with-AAD session cookie codec (Schema v3).
//!
//! Layout (variable, little-endian throughout):
//!
//! ```text
//!   v                u8         schema version (first byte, for dispatch)
//!   sid              [u8;6]     raw session id
//!   seq              u16        sequence count
//!   dwell_len        u8         valid entries in `dwells` (0..=20)
//!   dwells           [u16;20]   sliding window of last 20 Δt seconds (zero-padded)
//!   last_ts          u32        last-request unix epoch
//!   score            u8         quantized 0-100
//!   issued_at        u32        cookie creation unix epoch     ← end of fixed head (59 B)
//!   prev_route_len   u8         length of prev_route_path  (0-255)
//!   prev_route_path  [u8;N]     normalized path of last-scored URL (UTF-8)
//! ```
//!
//! Storing a fixed-width `[u16; 20]` array (zero-padded beyond `dwell_len`)
//! keeps the AEAD ciphertext length independent of how many intervals are in
//! the window. Valid plaintext is >= 60 bytes (59-byte head + 1-byte
//! `prev_route_len`). Authentic legacy v2 cookies fail current-version decode
//! with [`CookieError::BadSchemaVersion(2)`] so callers can rotate upgrading
//! browsers cleanly as fresh sessions without counting them as tampered.
//!
//! aad: ASCII `{service_id}|v{schema_version}`

use aes_gcm::{
    aead::{Aead, KeyInit, Payload},
    Aes256Gcm, Key, Nonce,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};

pub const SCHEMA_VERSION: u8 = 3;
pub const LEGACY_V2_SCHEMA_VERSION: u8 = 2;
pub const DWELL_WINDOW_SIZE: usize = 20;
pub const SID_BYTES: usize = 6;
pub const NONCE_BYTES: usize = 12;
pub const KEY_BYTES: usize = 32;
pub const SCORE_BUCKET: u8 = 5;
/// Fixed head size (59 bytes) — everything before the length-prefixed
/// prev_route_path suffix.
pub const HEAD_PLAINTEXT_BYTES: usize = 59;
const V2_HEAD_PLAINTEXT_BYTES: usize = 30;
const V2_MIN_ENVELOPE_BYTES: usize = NONCE_BYTES + V2_HEAD_PLAINTEXT_BYTES + 1 + GCM_TAG_BYTES;
const V2_MAX_ENVELOPE_BYTES: usize = V2_MIN_ENVELOPE_BYTES + PREV_ROUTE_MAX_BYTES;
/// Maximum bytes we'll encode for prev_route_path. Long paths get
/// truncated at encode time — the matrix transition lookup tolerates an
/// unknown prev_route by returning the uniform-prior probability, so the
/// failure mode of truncation is "L2 = uniform" not "crash".
pub const PREV_ROUTE_MAX_BYTES: usize = 255;
pub const GCM_TAG_BYTES: usize = 16;
/// Minimum total envelope size (nonce + head + length byte + tag). Used by
/// decode() to reject obviously-malformed cookies before attempting AEAD.
pub const ENVELOPE_BYTES: usize = NONCE_BYTES + HEAD_PLAINTEXT_BYTES + 1 + GCM_TAG_BYTES;
/// Maximum valid envelope size (nonce + head + length byte + max path + tag).
pub const MAX_ENVELOPE_BYTES: usize = ENVELOPE_BYTES + PREV_ROUTE_MAX_BYTES;
/// Maximum valid unpadded base64url cookie length (`ceil(MAX_ENVELOPE_BYTES * 4 / 3)`).
/// Checked before base64 decoding or AES-GCM allocation so oversized Cookie
/// headers are rejected in O(1) without heap amplification.
pub const MAX_COOKIE_B64_LEN: usize = (MAX_ENVELOPE_BYTES * 4).div_ceil(3);

#[derive(Debug, PartialEq, Eq)]
pub enum CookieError {
    /// Cookie too short, wrong nonce length, plaintext length mismatch.
    BadFraming(&'static str),
    /// Base64URL decode failed.
    BadBase64,
    /// AEAD verification failed (tampered, wrong key, wrong AAD).
    BadAuth,
    /// Decoded payload has a schema version this codec doesn't support.
    BadSchemaVersion(u8),
    /// SessionState bounds violation when building before encode.
    OutOfRange(&'static str),
    /// Wrong AES key length passed to codec constructor.
    BadKeyLength,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SessionState {
    pub v: u8,
    pub sid: [u8; SID_BYTES],
    pub seq: u16,
    pub dwell_len: u8,
    pub dwells: [u16; DWELL_WINDOW_SIZE],
    pub last_ts: u32,
    pub score: u8,
    pub issued_at: u32,
    /// Normalized path of the most-recently-scored URL for this session.
    /// Carried in the cookie so the scorer can compute the L2 transition
    /// probability without VCL having to pass prev_route via a header
    /// (req.http doesn't persist across separate client requests, so a
    /// header-based mechanism was always broken). Empty on the first
    /// request in a session.
    pub prev_route_path: String,
}

impl SessionState {
    /// Active dwell samples in insertion order (up to [`DWELL_WINDOW_SIZE`]).
    pub fn active_dwells(&self) -> &[u16] {
        let len = (self.dwell_len as usize).min(DWELL_WINDOW_SIZE);
        &self.dwells[..len]
    }

    /// Append an observed inter-request dwell interval in seconds, evicting
    /// the oldest interval when the sliding window is full.
    pub fn push_dwell(&mut self, dt_secs: u32) {
        let sample = u16::try_from(dt_secs).unwrap_or(u16::MAX);
        let len = (self.dwell_len as usize).min(DWELL_WINDOW_SIZE);
        if len < DWELL_WINDOW_SIZE {
            self.dwells[len] = sample;
            self.dwell_len = (len + 1) as u8;
        } else {
            self.dwells.copy_within(1..DWELL_WINDOW_SIZE, 0);
            self.dwells[DWELL_WINDOW_SIZE - 1] = sample;
            self.dwell_len = DWELL_WINDOW_SIZE as u8;
        }
    }

    #[cfg(test)]
    pub fn with_dwells(mut self, samples: &[u16]) -> Self {
        self.dwell_len = 0;
        self.dwells = [0; DWELL_WINDOW_SIZE];
        for &d in samples {
            self.push_dwell(u32::from(d));
        }
        self
    }

    /// Validate bounds before serialization so invalid window lengths or
    /// non-zero unused tail slots are rejected before encryption.
    pub fn validate(&self) -> Result<(), CookieError> {
        if self.score > 100 {
            return Err(CookieError::OutOfRange("score"));
        }
        let len = self.dwell_len as usize;
        if len > DWELL_WINDOW_SIZE {
            return Err(CookieError::OutOfRange("dwell_len"));
        }
        if self.dwells[len..].iter().any(|&d| d != 0) {
            return Err(CookieError::OutOfRange("dwells padding"));
        }
        // prev_route_path is silently truncated at PREV_ROUTE_MAX_BYTES
        // during pack_payload — we don't reject on long paths since the
        // fail-mode of truncation is L2 falls back to uniform-prior for
        // the unrecognized prefix, which is correct.
        Ok(())
    }
}

/// Quantize a score to the nearest [`SCORE_BUCKET`], clamped to [0, 100].
///
/// Matches Python's `quantize_score`: uses bankers-rounding (round-half-to-
/// even) so 12.5 → 10 and 17.5 → 20.
pub fn quantize_score(raw: f64) -> u8 {
    let clamped = raw.clamp(0.0, 100.0);
    let bucket = SCORE_BUCKET as f64;
    let rounded = compute_common::num::round_ties_even(clamped / bucket) * bucket;
    rounded as u8
}

fn pack_payload(state: &SessionState) -> Vec<u8> {
    // Layout: 59-byte fixed head + 1-byte length prefix + N bytes of
    // UTF-8 path. The length prefix is always emitted, even when the
    // path is empty.
    let truncated =
        compute_common::str::truncate_utf8(&state.prev_route_path, PREV_ROUTE_MAX_BYTES);
    let path_len = truncated.len();
    let path_bytes = truncated.as_bytes();
    let mut out = Vec::with_capacity(HEAD_PLAINTEXT_BYTES + 1 + path_len);
    out.push(state.v);
    out.extend_from_slice(&state.sid);
    out.extend_from_slice(&state.seq.to_le_bytes());
    out.push(state.dwell_len);
    for dwell in state.dwells {
        out.extend_from_slice(&dwell.to_le_bytes());
    }
    out.extend_from_slice(&state.last_ts.to_le_bytes());
    out.push(state.score);
    out.extend_from_slice(&state.issued_at.to_le_bytes());
    out.push(path_len as u8);
    out.extend_from_slice(&path_bytes[..path_len]);
    out
}

fn unpack_payload(buf: &[u8]) -> Result<SessionState, CookieError> {
    // Head + the always-present length byte is the minimum valid payload.
    if buf.len() < HEAD_PLAINTEXT_BYTES + 1 {
        return Err(CookieError::BadFraming("plaintext too short"));
    }
    let dwell_len = buf[9];
    if (dwell_len as usize) > DWELL_WINDOW_SIZE {
        return Err(CookieError::BadFraming("dwell_len out of range"));
    }
    let mut dwells = [0u16; DWELL_WINDOW_SIZE];
    for (idx, chunk) in buf[10..50].chunks_exact(2).enumerate() {
        dwells[idx] = u16::from_le_bytes([chunk[0], chunk[1]]);
    }
    if dwells[dwell_len as usize..].iter().any(|&d| d != 0) {
        return Err(CookieError::BadFraming("non-zero dwell padding"));
    }
    let score = buf[54];
    if score > 100 {
        return Err(CookieError::OutOfRange("score"));
    }
    let mut sid = [0u8; SID_BYTES];
    sid.copy_from_slice(&buf[1..7]);
    let mut state = SessionState {
        v: buf[0],
        sid,
        seq: u16::from_le_bytes(buf[7..9].try_into().unwrap()),
        dwell_len,
        dwells,
        last_ts: u32::from_le_bytes(buf[50..54].try_into().unwrap()),
        score,
        issued_at: u32::from_le_bytes(buf[55..59].try_into().unwrap()),
        prev_route_path: String::new(),
    };
    // Length-prefixed UTF-8 path suffix (length byte always present).
    let path_len = buf[HEAD_PLAINTEXT_BYTES] as usize;
    let path_end = HEAD_PLAINTEXT_BYTES + 1 + path_len;
    if buf.len() != path_end {
        return Err(CookieError::BadFraming("prev_route_path length"));
    }
    state.prev_route_path = std::str::from_utf8(&buf[HEAD_PLAINTEXT_BYTES + 1..path_end])
        .map_err(|_| CookieError::BadFraming("prev_route_path utf-8"))?
        .to_string();
    Ok(state)
}

fn aad(service_id: &str, schema_version: u8) -> Vec<u8> {
    format!("{}|v{}", service_id, schema_version).into_bytes()
}

/// Encrypt + base64url. `nonce` MUST be unique-per-encrypt under any key
/// (reused nonces under the same key destroy GCM's confidentiality + auth
/// guarantees simultaneously). The caller passes a fresh 96-bit random
/// nonce in production; tests use a fixed nonce to pin wire-format bytes.
pub fn encode(
    state: &SessionState,
    key: &[u8],
    nonce: &[u8],
    service_id: &str,
    schema_version: u8,
) -> Result<String, CookieError> {
    state.validate()?;
    if state.v != schema_version {
        return Err(CookieError::BadSchemaVersion(state.v));
    }
    if key.len() != KEY_BYTES {
        return Err(CookieError::BadKeyLength);
    }
    if nonce.len() != NONCE_BYTES {
        return Err(CookieError::BadFraming("nonce length"));
    }

    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let plaintext = pack_payload(state);
    let aad_bytes = aad(service_id, schema_version);
    let ciphertext = cipher
        .encrypt(
            Nonce::from_slice(nonce),
            Payload {
                msg: plaintext.as_slice(),
                aad: &aad_bytes,
            },
        )
        .map_err(|_| CookieError::BadAuth)?;

    let mut envelope = Vec::with_capacity(NONCE_BYTES + ciphertext.len());
    envelope.extend_from_slice(nonce);
    envelope.extend_from_slice(&ciphertext);
    Ok(URL_SAFE_NO_PAD.encode(&envelope))
}

fn decrypt_envelope(
    raw: &[u8],
    key: &[u8],
    previous_key: Option<&[u8]>,
    aad_bytes: &[u8],
) -> Option<Vec<u8>> {
    if raw.len() <= NONCE_BYTES + GCM_TAG_BYTES {
        return None;
    }
    let nonce = &raw[..NONCE_BYTES];
    let ciphertext = &raw[NONCE_BYTES..];
    let try_decrypt = |k: &[u8]| -> Option<Vec<u8>> {
        let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(k));
        cipher
            .decrypt(
                Nonce::from_slice(nonce),
                Payload {
                    msg: ciphertext,
                    aad: aad_bytes,
                },
            )
            .ok()
    };
    try_decrypt(key).or_else(|| previous_key.and_then(try_decrypt))
}

fn is_valid_v2_plaintext(buf: &[u8]) -> bool {
    if buf.len() < V2_HEAD_PLAINTEXT_BYTES + 1 {
        return false;
    }
    if buf[0] != LEGACY_V2_SCHEMA_VERSION || buf[25] > 100 {
        return false;
    }
    let path_len = buf[V2_HEAD_PLAINTEXT_BYTES] as usize;
    let path_end = V2_HEAD_PLAINTEXT_BYTES + 1 + path_len;
    buf.len() == path_end
        && std::str::from_utf8(&buf[V2_HEAD_PLAINTEXT_BYTES + 1..path_end]).is_ok()
}

/// Decrypt + verify. Trial-decrypts with `key`, then `previous_key` if
/// present (24h post-rotation grace window). Authentic legacy v2 cookies
/// fail current-version decode with [`CookieError::BadSchemaVersion(2)`] so
/// callers can rotate them onto v3 cleanly without penalizing upgrading browsers.
pub fn decode(
    cookie: &str,
    key: &[u8],
    previous_key: Option<&[u8]>,
    service_id: &str,
    schema_version: u8,
) -> Result<SessionState, CookieError> {
    if key.len() != KEY_BYTES {
        return Err(CookieError::BadKeyLength);
    }
    if let Some(p) = previous_key {
        if p.len() != KEY_BYTES {
            return Err(CookieError::BadKeyLength);
        }
    }

    if cookie.len() > MAX_COOKIE_B64_LEN {
        return Err(CookieError::BadFraming("cookie too long"));
    }

    let raw = URL_SAFE_NO_PAD
        .decode(cookie)
        .map_err(|_| CookieError::BadBase64)?;
    if raw.len() > MAX_ENVELOPE_BYTES {
        return Err(CookieError::BadFraming("envelope too long"));
    }

    if raw.len() >= ENVELOPE_BYTES {
        let aad_bytes = aad(service_id, schema_version);
        if let Some(plaintext) = decrypt_envelope(&raw, key, previous_key, &aad_bytes) {
            let state = unpack_payload(&plaintext)?;
            if state.v != schema_version {
                return Err(CookieError::BadSchemaVersion(state.v));
            }
            return Ok(state);
        }
    }

    if schema_version == SCHEMA_VERSION
        && (V2_MIN_ENVELOPE_BYTES..=V2_MAX_ENVELOPE_BYTES).contains(&raw.len())
    {
        let v2_aad = aad(service_id, LEGACY_V2_SCHEMA_VERSION);
        if decrypt_envelope(&raw, key, previous_key, &v2_aad)
            .is_some_and(|plaintext| is_valid_v2_plaintext(&plaintext))
        {
            return Err(CookieError::BadSchemaVersion(LEGACY_V2_SCHEMA_VERSION));
        }
    }

    if raw.len() < ENVELOPE_BYTES {
        return Err(CookieError::BadFraming("envelope too short"));
    }
    Err(CookieError::BadAuth)
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY_A: [u8; 32] = [
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
        25, 26, 27, 28, 29, 30, 31,
    ];
    const KEY_B: [u8; 32] = [
        31, 30, 29, 28, 27, 26, 25, 24, 23, 22, 21, 20, 19, 18, 17, 16, 15, 14, 13, 12, 11, 10, 9,
        8, 7, 6, 5, 4, 3, 2, 1, 0,
    ];
    const NONCE_FIXED: [u8; 12] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11];
    const SVC: &str = "TestSvc123";

    fn state() -> SessionState {
        SessionState {
            v: SCHEMA_VERSION,
            sid: [1, 2, 3, 4, 5, 6],
            seq: 10,
            dwell_len: 0,
            dwells: [0; DWELL_WINDOW_SIZE],
            last_ts: 1_700_000_000,
            score: 25,
            issued_at: 1_699_990_000,
            prev_route_path: String::new(),
        }
        .with_dwells(&[2, 3, 5])
    }

    fn encode_legacy_v2_cookie(
        key: &[u8],
        nonce: &[u8],
        service_id: &str,
        prev_route_path: &str,
        score: u8,
    ) -> String {
        let path_bytes = prev_route_path.as_bytes();
        let mut plaintext = Vec::with_capacity(V2_HEAD_PLAINTEXT_BYTES + 1 + path_bytes.len());
        plaintext.push(LEGACY_V2_SCHEMA_VERSION);
        plaintext.extend_from_slice(&[0x11, 0x22, 0x33, 0x44, 0x55, 0x66]); // sid
        plaintext.extend_from_slice(&10u16.to_le_bytes()); // seq
        plaintext.extend_from_slice(&100u32.to_le_bytes()); // sum_dt
        plaintext.extend_from_slice(&1500u64.to_le_bytes()); // sum_dt_sq
        plaintext.extend_from_slice(&1_700_000_000u32.to_le_bytes()); // last_ts
        plaintext.push(score);
        plaintext.extend_from_slice(&1_699_990_000u32.to_le_bytes()); // issued_at
        plaintext.push(path_bytes.len() as u8);
        plaintext.extend_from_slice(path_bytes);

        let aad_bytes = aad(service_id, LEGACY_V2_SCHEMA_VERSION);
        let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
        let ciphertext = cipher
            .encrypt(
                Nonce::from_slice(nonce),
                Payload {
                    msg: &plaintext,
                    aad: &aad_bytes,
                },
            )
            .unwrap();
        let mut envelope = Vec::with_capacity(NONCE_BYTES + ciphertext.len());
        envelope.extend_from_slice(nonce);
        envelope.extend_from_slice(&ciphertext);
        URL_SAFE_NO_PAD.encode(&envelope)
    }

    // ── quantize_score ──────────────────────────────────────────────────────

    #[test]
    fn quantize_buckets() {
        // Pinned values from the Python parametrized test set.
        assert_eq!(quantize_score(0.0), 0);
        assert_eq!(quantize_score(1.0), 0);
        assert_eq!(quantize_score(2.0), 0);
        assert_eq!(quantize_score(3.0), 5);
        assert_eq!(quantize_score(7.0), 5);
        assert_eq!(quantize_score(8.0), 10);
        assert_eq!(quantize_score(12.0), 10);
        assert_eq!(quantize_score(13.0), 15);
        assert_eq!(quantize_score(47.0), 45);
        assert_eq!(quantize_score(48.0), 50);
        assert_eq!(quantize_score(97.0), 95);
        assert_eq!(quantize_score(98.0), 100);
        assert_eq!(quantize_score(100.0), 100);
        assert_eq!(quantize_score(-5.0), 0);
        assert_eq!(quantize_score(150.0), 100);
        // Banker's rounding: 50.5 → 50 (matches Python's round())
        assert_eq!(quantize_score(50.5), 50);
        // 52.5/5 = 10.5 → bankers-rounds to 10 → *5 = 50
        assert_eq!(quantize_score(52.5), 50);
    }

    // ── pack / unpack ───────────────────────────────────────────────────────

    /// Pin the exact little-endian binary wire layout for Cookie Schema v3 so
    /// accidental offset or padding drift fails immediately.
    #[test]
    fn pack_layout_byte_exact() {
        let s = SessionState {
            v: 3,
            sid: [0x11, 0x22, 0x33, 0x44, 0x55, 0x66],
            seq: 0x1234,
            dwell_len: 0,
            dwells: [0; DWELL_WINDOW_SIZE],
            last_ts: 0x65000000,
            score: 80,
            issued_at: 0x64000000,
            // "/home" → 5 UTF-8 bytes: 2f 68 6f 6d 65
            prev_route_path: "/home".to_string(),
        }
        .with_dwells(&[5, 0x0102]);
        let packed = pack_payload(&s);
        let expected = hex::decode(
            "03\
             112233445566\
             3412\
             02\
             05000201\
             000000000000000000000000000000000000\
             000000000000000000000000000000000000\
             00000065\
             50\
             00000064\
             05\
             2f686f6d65",
        )
        .unwrap();
        assert_eq!(&packed[..], &expected[..]);
    }

    /// An empty prev_route_path still emits the length-prefix byte (= 0).
    #[test]
    fn pack_layout_empty_prev_route() {
        let mut s = state();
        s.prev_route_path = String::new();
        let packed = pack_payload(&s);
        assert_eq!(packed.len(), HEAD_PLAINTEXT_BYTES + 1);
        assert_eq!(packed[HEAD_PLAINTEXT_BYTES], 0);
    }

    /// Legacy v1/v2 short plaintexts (< 60 bytes) fail current-schema framing.
    #[test]
    fn unpack_rejects_legacy_v1_30_byte_plaintext() {
        let v1 = hex::decode(
            "01\
             112233445566\
             3412\
             40302010\
             0807060504030201\
             00000065\
             50\
             00000064",
        )
        .unwrap();
        assert!(matches!(
            unpack_payload(&v1),
            Err(CookieError::BadFraming(_))
        ));
    }

    #[test]
    fn pack_unpack_round_trip_with_path() {
        let mut s = state();
        s.prev_route_path = "/checkout".to_string();
        let packed = pack_payload(&s);
        // head (59) + 1 length byte + 9 path bytes = 69 bytes
        assert_eq!(packed.len(), HEAD_PLAINTEXT_BYTES + 1 + 9);
        let recovered = unpack_payload(&packed).unwrap();
        assert_eq!(recovered, s);
    }

    #[test]
    fn unpack_rejects_invalid_dwell_len_and_nonzero_padding() {
        let mut bad_len = pack_payload(&state());
        bad_len[9] = (DWELL_WINDOW_SIZE as u8) + 1;
        assert_eq!(
            unpack_payload(&bad_len),
            Err(CookieError::BadFraming("dwell_len out of range"))
        );

        let mut bad_pad = pack_payload(&state());
        // slot index 3 is past dwell_len (= 3); write non-zero bytes there.
        bad_pad[10 + 3 * 2] = 1;
        assert_eq!(
            unpack_payload(&bad_pad),
            Err(CookieError::BadFraming("non-zero dwell padding"))
        );
    }

    #[test]
    fn encode_rejects_invalid_dwell_window_before_encrypt() {
        let mut s = state();
        s.dwells[DWELL_WINDOW_SIZE - 1] = 42;
        assert_eq!(
            encode(&s, &KEY_A, &NONCE_FIXED, SVC, SCHEMA_VERSION),
            Err(CookieError::OutOfRange("dwells padding"))
        );

        let mut s2 = state();
        s2.dwell_len = (DWELL_WINDOW_SIZE as u8) + 1;
        assert_eq!(
            encode(&s2, &KEY_A, &NONCE_FIXED, SVC, SCHEMA_VERSION),
            Err(CookieError::OutOfRange("dwell_len"))
        );
    }

    #[test]
    fn unpack_rejects_too_short() {
        assert!(matches!(
            unpack_payload(&[0u8; 59]),
            Err(CookieError::BadFraming(_))
        ));
    }

    // ── encode / decode round-trip ──────────────────────────────────────────

    #[test]
    fn encode_decode_round_trip() {
        let s = state();
        let cookie = encode(&s, &KEY_A, &NONCE_FIXED, SVC, SCHEMA_VERSION).unwrap();
        let decoded = decode(&cookie, &KEY_A, None, SVC, SCHEMA_VERSION).unwrap();
        assert_eq!(decoded, s);
    }

    #[test]
    fn encode_envelope_size_with_empty_path() {
        // The length-prefix byte is always emitted, so an empty-path
        // envelope is exactly the ENVELOPE_BYTES minimum.
        let cookie = encode(&state(), &KEY_A, &NONCE_FIXED, SVC, SCHEMA_VERSION).unwrap();
        let raw = URL_SAFE_NO_PAD.decode(&cookie).unwrap();
        assert_eq!(raw.len(), ENVELOPE_BYTES);
        assert_eq!(
            raw.len(),
            NONCE_BYTES + HEAD_PLAINTEXT_BYTES + 1 + GCM_TAG_BYTES
        );
    }

    #[test]
    fn encode_decode_round_trip_preserves_prev_route_path() {
        let mut s = state();
        s.prev_route_path = "/users/{int}/profile".to_string();
        let cookie = encode(&s, &KEY_A, &NONCE_FIXED, SVC, SCHEMA_VERSION).unwrap();
        let decoded = decode(&cookie, &KEY_A, None, SVC, SCHEMA_VERSION).unwrap();
        assert_eq!(decoded.prev_route_path, "/users/{int}/profile");
        assert_eq!(decoded.score, s.score);
        assert_eq!(decoded.sid, s.sid);
    }

    #[test]
    fn encode_truncates_path_over_max() {
        let mut s = state();
        s.prev_route_path = "a".repeat(PREV_ROUTE_MAX_BYTES + 50);
        let cookie = encode(&s, &KEY_A, &NONCE_FIXED, SVC, SCHEMA_VERSION).unwrap();
        let decoded = decode(&cookie, &KEY_A, None, SVC, SCHEMA_VERSION).unwrap();
        // Truncated to the cap; decoder reads exactly what was encoded.
        assert_eq!(decoded.prev_route_path.len(), PREV_ROUTE_MAX_BYTES);
    }

    #[test]
    fn encode_truncates_path_safely_on_utf8_char_boundary() {
        let mut s = state();
        // A multi-byte character (🦀 is 4 bytes). Place it right at the boundary.
        let mut path = "a".repeat(PREV_ROUTE_MAX_BYTES - 1);
        path.push('🦀'); // Total: 254 + 4 = 258 bytes
        s.prev_route_path = path;

        let cookie = encode(&s, &KEY_A, &NONCE_FIXED, SVC, SCHEMA_VERSION).unwrap();
        let decoded = decode(&cookie, &KEY_A, None, SVC, SCHEMA_VERSION).unwrap();

        // Assert that the decoded path has exactly PREV_ROUTE_MAX_BYTES - 1 bytes,
        // dropping the whole straddling emoji cleanly instead of splitting its raw bytes.
        assert_eq!(decoded.prev_route_path.len(), PREV_ROUTE_MAX_BYTES - 1);
        assert_eq!(
            decoded.prev_route_path,
            "a".repeat(PREV_ROUTE_MAX_BYTES - 1)
        );
    }

    #[test]
    fn decode_rejects_tampered_ciphertext() {
        let cookie = encode(&state(), &KEY_A, &NONCE_FIXED, SVC, SCHEMA_VERSION).unwrap();
        let mut raw = URL_SAFE_NO_PAD.decode(&cookie).unwrap();
        raw[NONCE_BYTES + 5] ^= 0x01;
        let tampered = URL_SAFE_NO_PAD.encode(&raw);
        assert_eq!(
            decode(&tampered, &KEY_A, None, SVC, SCHEMA_VERSION),
            Err(CookieError::BadAuth)
        );
    }

    #[test]
    fn decode_rejects_wrong_key() {
        let cookie = encode(&state(), &KEY_A, &NONCE_FIXED, SVC, SCHEMA_VERSION).unwrap();
        assert_eq!(
            decode(&cookie, &KEY_B, None, SVC, SCHEMA_VERSION),
            Err(CookieError::BadAuth)
        );
    }

    #[test]
    fn decode_rejects_wrong_service_id() {
        let cookie = encode(&state(), &KEY_A, &NONCE_FIXED, "Foo", SCHEMA_VERSION).unwrap();
        assert_eq!(
            decode(&cookie, &KEY_A, None, "Bar", SCHEMA_VERSION),
            Err(CookieError::BadAuth)
        );
    }

    #[test]
    fn decode_rejects_wrong_schema_version() {
        // Encode at AAD "svc|v1", decode at AAD "svc|v99" → AAD mismatch
        // → BadAuth. The AAD pins the version, so a cross-version cookie
        // never even reaches the plaintext version check.
        let mut s = state();
        s.v = 1;
        let cookie = encode(&s, &KEY_A, &NONCE_FIXED, SVC, 1).unwrap();
        assert_eq!(
            decode(&cookie, &KEY_A, None, SVC, 99),
            Err(CookieError::BadAuth) // AAD mismatch surfaces first
        );
    }

    /// Legacy v1 acceptance removed: even when AEAD verifies (same key,
    /// v2 AAD — producible only by a key-holder, since the public encoder
    /// refuses v != schema_version), a payload tagged v=1 is rejected with
    /// BadSchemaVersion. Mirrors Python's
    /// `test_codec_decode_rejects_v1_schema_version`.
    #[test]
    fn decode_rejects_v1_payload_under_matching_aad() {
        let mut s = state();
        s.v = 1;
        let plaintext = pack_payload(&s);
        let aad_bytes = aad(SVC, SCHEMA_VERSION);
        let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&KEY_A));
        let ciphertext = cipher
            .encrypt(
                Nonce::from_slice(&NONCE_FIXED),
                Payload {
                    msg: &plaintext,
                    aad: &aad_bytes,
                },
            )
            .unwrap();
        let mut raw = NONCE_FIXED.to_vec();
        raw.extend_from_slice(&ciphertext);
        let cookie = URL_SAFE_NO_PAD.encode(&raw);
        assert_eq!(
            decode(&cookie, &KEY_A, None, SVC, SCHEMA_VERSION),
            Err(CookieError::BadSchemaVersion(1))
        );
    }

    #[test]
    fn decode_rejects_garbage_base64() {
        assert_eq!(
            decode("A", &KEY_A, None, SVC, SCHEMA_VERSION),
            Err(CookieError::BadBase64)
        );
    }

    #[test]
    fn decode_rejects_too_short_envelope() {
        let cookie = URL_SAFE_NO_PAD.encode([0u8; 20]);
        assert!(matches!(
            decode(&cookie, &KEY_A, None, SVC, SCHEMA_VERSION),
            Err(CookieError::BadFraming(_))
        ));
    }

    #[test]
    fn dual_key_decrypts_via_previous_during_grace() {
        let cookie_under_old = encode(&state(), &KEY_A, &NONCE_FIXED, SVC, SCHEMA_VERSION).unwrap();
        // Encode under A, decode via codec that holds B as current + A as previous.
        let decoded = decode(&cookie_under_old, &KEY_B, Some(&KEY_A), SVC, SCHEMA_VERSION).unwrap();
        assert_eq!(decoded, state());
    }

    #[test]
    fn no_previous_key_strict_mode_rejects_old_cookies() {
        let cookie = encode(&state(), &KEY_A, &NONCE_FIXED, SVC, SCHEMA_VERSION).unwrap();
        assert_eq!(
            decode(&cookie, &KEY_B, None, SVC, SCHEMA_VERSION),
            Err(CookieError::BadAuth)
        );
    }

    #[test]
    fn decode_rejects_oversized_cookie_before_base64_and_aead() {
        // Max valid cookie (255-byte prev_route_path) must fit exactly within MAX_COOKIE_B64_LEN.
        let mut max_state = state();
        max_state.prev_route_path = "a".repeat(PREV_ROUTE_MAX_BYTES);
        let max_cookie = encode(&max_state, &KEY_A, &NONCE_FIXED, SVC, SCHEMA_VERSION).unwrap();
        assert_eq!(max_cookie.len(), MAX_COOKIE_B64_LEN);
        assert_eq!(
            decode(&max_cookie, &KEY_A, None, SVC, SCHEMA_VERSION).unwrap(),
            max_state
        );

        // Oversized invalid-base64 string must return BadFraming (not BadBase64),
        // proving the length check runs BEFORE base64 decoding.
        let giant_garbage = "!".repeat(MAX_COOKIE_B64_LEN + 1);
        assert_eq!(
            decode(&giant_garbage, &KEY_A, None, SVC, SCHEMA_VERSION),
            Err(CookieError::BadFraming("cookie too long"))
        );

        // Oversized valid-base64 payload must return BadFraming (not BadAuth),
        // proving the length check runs BEFORE AES-GCM allocation/decryption.
        let giant_b64 = URL_SAFE_NO_PAD.encode(vec![0u8; 4096]);
        assert_eq!(
            decode(&giant_b64, &KEY_A, None, SVC, SCHEMA_VERSION),
            Err(CookieError::BadFraming("cookie too long"))
        );
    }

    #[test]
    fn decode_recognizes_authentic_legacy_v2_cookie_under_current_and_previous_key() {
        let short_v2 = encode_legacy_v2_cookie(&KEY_A, &NONCE_FIXED, SVC, "", 25);
        assert_eq!(
            decode(&short_v2, &KEY_A, None, SVC, SCHEMA_VERSION),
            Err(CookieError::BadSchemaVersion(LEGACY_V2_SCHEMA_VERSION))
        );
        assert_eq!(
            decode(&short_v2, &KEY_B, Some(&KEY_A), SVC, SCHEMA_VERSION),
            Err(CookieError::BadSchemaVersion(LEGACY_V2_SCHEMA_VERSION))
        );

        let long_path = format!("/products/{}", "x".repeat(48));
        let long_v2 = encode_legacy_v2_cookie(&KEY_A, &NONCE_FIXED, SVC, &long_path, 40);
        let long_raw = URL_SAFE_NO_PAD.decode(&long_v2).unwrap();
        assert!(long_raw.len() >= ENVELOPE_BYTES);
        assert_eq!(
            decode(&long_v2, &KEY_A, None, SVC, SCHEMA_VERSION),
            Err(CookieError::BadSchemaVersion(LEGACY_V2_SCHEMA_VERSION))
        );
    }

    #[test]
    fn decode_rejects_tampered_legacy_v2_cookie() {
        let short_v2 = encode_legacy_v2_cookie(&KEY_A, &NONCE_FIXED, SVC, "", 25);
        let mut raw = URL_SAFE_NO_PAD.decode(&short_v2).unwrap();
        raw[NONCE_BYTES + 2] ^= 0x01;
        let tampered_short = URL_SAFE_NO_PAD.encode(&raw);
        assert!(matches!(
            decode(&tampered_short, &KEY_A, None, SVC, SCHEMA_VERSION),
            Err(CookieError::BadFraming(_))
        ));

        let long_path = format!("/products/{}", "x".repeat(48));
        let long_v2 = encode_legacy_v2_cookie(&KEY_A, &NONCE_FIXED, SVC, &long_path, 25);
        let mut long_raw = URL_SAFE_NO_PAD.decode(&long_v2).unwrap();
        long_raw[NONCE_BYTES + 2] ^= 0x01;
        let tampered_long = URL_SAFE_NO_PAD.encode(&long_raw);
        assert_eq!(
            decode(&tampered_long, &KEY_A, None, SVC, SCHEMA_VERSION),
            Err(CookieError::BadAuth)
        );
        assert!(matches!(
            decode(&short_v2, &KEY_B, None, SVC, SCHEMA_VERSION),
            Err(CookieError::BadFraming(_))
        ));
        assert!(matches!(
            decode(&short_v2, &KEY_A, None, "OtherSvc", SCHEMA_VERSION),
            Err(CookieError::BadFraming(_))
        ));
    }
}
