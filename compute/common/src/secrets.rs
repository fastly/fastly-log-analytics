/// Matched as substrings of the key reduced to lowercase ASCII letters and digits, so separators,
/// camelCase, zero-width and fullwidth characters cannot split a needle. Shared by DR scrubbing,
/// telemetry redaction and MCP output so no site can miss a key another site treats as secret.
pub const SECRET_KEY_SUBSTRINGS: &[&str] = &[
    "token",
    "secret",
    "password",
    "passwd",
    "passcode",
    "apikey",
    "accesskey",
    "privatekey",
    "credential",
    "cdnkey",
    "frontkey",
    "sessionkey",
    "fastlykey",
    "hmackey",
    "signingkey",
    "keyhex",
    "authorization",
    "cookie",
    "signature",
    "bearer",
];

fn compact(key: &str) -> String {
    key.chars()
        .map(|c| match c {
            '\u{ff01}'..='\u{ff5e}' => char::from_u32(c as u32 - 0xfee0).unwrap_or(c),
            _ => c,
        })
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

pub fn is_secret_key(key: &str) -> bool {
    let norm = compact(key);
    SECRET_KEY_SUBSTRINGS
        .iter()
        .any(|needle| norm.contains(needle))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_header_and_snake_case_forms_but_not_plain_keys() {
        for key in [
            "Authorization",
            "Set-Cookie",
            "X-Amz-Signature",
            "x-api-key",
            "Fastly-Key",
            "fos_secret_key_ref",
            "private_key",
        ] {
            assert!(is_secret_key(key), "{key}");
        }
        for key in [
            "service_id",
            "key",
            "keys",
            "fastly_api",
            "owner",
            "hex",
            "signing",
        ] {
            assert!(!is_secret_key(key), "{key}");
        }
    }

    #[test]
    fn matches_camel_case_dotted_spaced_and_obfuscated_forms() {
        for key in [
            "apiKey",
            "accessKey",
            "accesskey",
            "privateKey",
            "fastlyKey",
            "sessionKey",
            "X-Api.Key",
            "api key",
            "Fastly Key",
            "hmac_key",
            "signing_key",
            "aes_key_hex",
            "current_key_hex",
            "bearer",
            "to\u{200b}ken",
            "\u{ff34}\u{ff2f}\u{ff2b}\u{ff25}\u{ff2e}",
        ] {
            assert!(is_secret_key(key), "{key:?}");
        }
    }
}
