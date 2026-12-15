use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, KeyInit, Mac};
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

/// Constant-time byte-slice equality check backed by `subtle::ConstantTimeEq`.
#[inline]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && bool::from(a.ct_eq(b))
}

/// Constant-time equality check over two secrets by comparing their 32-byte SHA-256 digests so
/// secret length does not leak.
#[inline]
pub fn constant_time_secret_eq(a: &str, b: &str) -> bool {
    let da = Sha256::digest(a.as_bytes());
    let db = Sha256::digest(b.as_bytes());
    bool::from(da.ct_eq(&db))
}

/// Computes a 32-byte HMAC-SHA256 digest over `data` using `key`.
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> Result<[u8; 32], &'static str> {
    let mut mac = HmacSha256::new_from_slice(key).map_err(|_| "invalid_hmac_key")?;
    mac.update(data);
    Ok(mac.finalize().into_bytes().into())
}

/// Computes a lowercase hex-encoded HMAC-SHA256 digest over `data` using `key`.
pub fn hmac_sha256_hex(key: &[u8], data: &[u8]) -> Result<String, &'static str> {
    Ok(hex::encode(hmac_sha256(key, data)?))
}

/// Computes a lowercase hex-encoded SHA-256 digest of `data`.
pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

/// Serializes `value` as JSON and returns `<b64url_payload>.<b64url_hmac_sha256>`.
pub fn seal_json<T: Serialize>(secret: &[u8], value: &T) -> Result<String, &'static str> {
    if secret.len() < 32 {
        return Err("invalid_hmac_key");
    }
    let bytes = serde_json::to_vec(value).map_err(|_| "seal_serialize_failed")?;
    let payload = URL_SAFE_NO_PAD.encode(bytes);
    let tag = hmac_sha256(secret, payload.as_bytes())?;
    let mac = URL_SAFE_NO_PAD.encode(tag);
    let token = format!("{payload}.{mac}");
    if token.len() > 16_384 {
        return Err("token_too_long");
    }
    Ok(token)
}

/// Verifies `<b64url_payload>.<b64url_hmac_sha256>` and deserializes JSON.
pub fn unseal_json<T: DeserializeOwned>(secret: &[u8], token: &str) -> Result<T, &'static str> {
    if secret.len() < 32 {
        return Err("invalid_hmac_key");
    }
    if token.len() > 16_384 {
        return Err("token_too_long");
    }
    let (payload, mac_str) = token.split_once('.').ok_or("invalid_token_format")?;
    let expected = hmac_sha256(secret, payload.as_bytes())?;
    let decoded_mac = URL_SAFE_NO_PAD
        .decode(mac_str)
        .map_err(|_| "invalid_token_signature")?;
    if !constant_time_eq(&decoded_mac, &expected) {
        return Err("invalid_token_signature");
    }
    let bytes = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| "invalid_token_payload")?;
    serde_json::from_slice(&bytes).map_err(|_| "invalid_token_json")
}

/// 32-bit FNV-1a hash over a sequence of bytes.
#[inline]
pub fn fnv1a32(bytes: impl IntoIterator<Item = u8>) -> u32 {
    bytes.into_iter().fold(0x811c_9dc5_u32, |hash, byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    })
}

/// 64-bit FNV-1a hash over a sequence of bytes.
#[inline]
pub fn fnv1a64(bytes: impl IntoIterator<Item = u8>) -> u64 {
    bytes
        .into_iter()
        .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    #[test]
    fn sha256_hex_matches_known_vectors_and_the_inline_form() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let body: Vec<u8> = (0..=255).collect();
        assert_eq!(sha256_hex(&body), hex::encode(Sha256::digest(&body)));
    }

    #[test]
    fn seal_and_unseal_round_trip_and_reject_tampering() {
        let secret = b"0123456789abcdef0123456789abcdef";
        let claims = json!({"sub": "u1", "exp": 1234});
        let sealed = seal_json(secret, &claims).unwrap();
        let unsealed: Value = unseal_json(secret, &sealed).unwrap();
        assert_eq!(unsealed, claims);

        assert!(unseal_json::<Value>(b"wrong-key", &sealed).is_err());
        assert!(unseal_json::<Value>(secret, &format!("{sealed}x")).is_err());
    }

    #[test]
    fn seal_and_unseal_enforce_key_length_and_token_size_and_reject_hex_mac() {
        let short_key = b"short-key-under-32-bytes";
        let secret = b"0123456789abcdef0123456789abcdef";
        let claims = json!({"sub": "u1", "exp": 1234});

        assert_eq!(seal_json(short_key, &claims), Err("invalid_hmac_key"));

        let sealed = seal_json(secret, &claims).unwrap();
        assert_eq!(
            unseal_json::<Value>(short_key, &sealed),
            Err("invalid_hmac_key")
        );

        let oversized_claims = json!({"pad": "a".repeat(16_385)});
        assert_eq!(seal_json(secret, &oversized_claims), Err("token_too_long"));

        let oversized_payload = URL_SAFE_NO_PAD.encode(b"a".repeat(16_385));
        let oversized_tag =
            URL_SAFE_NO_PAD.encode(hmac_sha256(secret, oversized_payload.as_bytes()).unwrap());
        let oversized_token = format!("{oversized_payload}.{oversized_tag}");
        assert!(oversized_token.len() > 16_384);
        assert_eq!(
            unseal_json::<Value>(secret, &oversized_token),
            Err("token_too_long")
        );

        let (payload, _) = sealed.split_once('.').unwrap();
        let hex_mac = hmac_sha256_hex(secret, payload.as_bytes()).unwrap();
        let hex_token = format!("{payload}.{hex_mac}");
        assert!(unseal_json::<Value>(secret, &hex_token).is_err());
    }

    #[test]
    fn fnv1a_matches_reference_vectors() {
        assert_eq!(fnv1a32(b"".iter().copied()), 0x811c_9dc5);
        assert_eq!(fnv1a64(b"".iter().copied()), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a32(b"foobar".iter().copied()), 0xbf9c_f968);
        assert_eq!(fnv1a64(b"foobar".iter().copied()), 0x8594_4171_f739_67e8);
    }
}
