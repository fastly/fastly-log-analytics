/// Returns the longest prefix of `s` with length `<= max_bytes` that ends on a valid UTF-8
/// character boundary.
#[inline]
pub fn truncate_utf8(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Truncates `value` in-place to at most `max_bytes` on a valid UTF-8 character boundary.
#[inline]
pub fn truncate_string_utf8(value: &mut String, max_bytes: usize) {
    if value.len() > max_bytes {
        let len = truncate_utf8(value, max_bytes).len();
        value.truncate(len);
    }
}

#[inline]
fn starts_with_ci(s: &[u8], prefix: &[u8]) -> bool {
    s.len() >= prefix.len() && s[..prefix.len()].eq_ignore_ascii_case(prefix)
}

#[inline]
fn is_media_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'+' | b'-')
}

/// Matches `<token>+<target>` where `<token>` is non-empty ASCII media-token bytes.
fn has_plus_suffix_ci(sub: &[u8], target: &[u8]) -> bool {
    let Some(pos) = sub.iter().rposition(|&b| b == b'+') else {
        return false;
    };
    pos > 0
        && sub[..pos].iter().copied().all(is_media_token_byte)
        && sub[pos + 1..].eq_ignore_ascii_case(target)
}

fn is_application_font_subtype(sub: &[u8]) -> bool {
    if starts_with_ci(sub, b"font")
        || starts_with_ci(sub, b"x-font")
        || sub.eq_ignore_ascii_case(b"vnd.ms-fontobject")
        || sub.eq_ignore_ascii_case(b"vnd.ms-opentype")
    {
        return true;
    }
    let Some(ext_len) = [b"woff2".as_slice(), b"woff", b"ttf", b"otf"]
        .into_iter()
        .find_map(|ext| {
            (sub.len() >= ext.len() && sub[sub.len() - ext.len()..].eq_ignore_ascii_case(ext))
                .then_some(ext.len())
        })
    else {
        return false;
    };
    let prefix = &sub[..sub.len() - ext_len];
    prefix.is_empty()
        || (prefix.ends_with(b"-")
            && prefix[..prefix.len() - 1]
                .iter()
                .copied()
                .all(is_media_token_byte))
}

#[inline]
fn matches_any_ci(s: &[u8], values: &[&[u8]]) -> bool {
    values.iter().any(|v| s.eq_ignore_ascii_case(v))
}

/// Classifies a raw `Content-Type` header into one of 13 canonical low-cardinality labels
/// (or `""` for empty/missing sentinels); zero-allocation and idempotent.
pub fn normalize_content_type(raw: &str) -> &'static str {
    let base = raw.split(';').next().unwrap_or(raw).trim();
    if base.is_empty() {
        return "";
    }
    for sentinel in ["-", "(null)", "null", "none", "unknown"] {
        if base.eq_ignore_ascii_case(sentinel) {
            return "";
        }
    }
    for label in [
        "html", "json", "js", "css", "image", "video", "audio", "font", "xml", "text", "binary",
        "form", "other",
    ] {
        if base.eq_ignore_ascii_case(label) {
            return label;
        }
    }
    let b = base.as_bytes();
    if b.eq_ignore_ascii_case(b"text/html") || starts_with_ci(b, b"application/xhtml") {
        return "html";
    }
    if b.eq_ignore_ascii_case(b"text/json") || b.eq_ignore_ascii_case(b"model/gltf+json") {
        return "json";
    }
    if let Some(sub) = b
        .get(..12)
        .filter(|p| p.eq_ignore_ascii_case(b"application/"))
        .map(|_| &b[12..])
    {
        if matches_any_ci(
            sub,
            &[b"json", b"ndjson", b"x-ndjson", b"json-seq", b"csp-report"],
        ) || has_plus_suffix_ci(sub, b"json")
        {
            return "json";
        }
        let script_sub = sub
            .get(..2)
            .filter(|p| p.eq_ignore_ascii_case(b"x-"))
            .map_or(sub, |_| &sub[2..]);
        if matches_any_ci(script_sub, &[b"javascript", b"ecmascript", b"typescript"]) {
            return "js";
        }
        // Check streaming manifests before `application/*+xml` so dash/sstr map to `video`.
        if matches_any_ci(
            sub,
            &[
                b"vnd.apple.mpegurl",
                b"x-mpegurl",
                b"dash+xml",
                b"vnd.ms-sstr+xml",
            ],
        ) {
            return "video";
        }
        if is_application_font_subtype(sub) {
            return "font";
        }
        if sub.eq_ignore_ascii_case(b"xml") || has_plus_suffix_ci(sub, b"xml") {
            return "xml";
        }
        if sub.eq_ignore_ascii_case(b"x-www-form-urlencoded") {
            return "form";
        }
        if matches_any_ci(
            sub,
            &[b"graphql", b"sql", b"yaml", b"x-yaml", b"toml", b"sdp"],
        ) {
            return "text";
        }
        if matches_any_ci(
            sub,
            &[
                b"octet-stream",
                b"x-binary",
                b"pdf",
                b"rtf",
                b"epub+zip",
                b"zip",
                b"x-zip-compressed",
                b"gzip",
                b"x-gzip",
                b"x-tar",
                b"x-bzip2",
                b"x-xz",
                b"x-7z-compressed",
                b"zstd",
                b"x-zstd",
                b"x-rar-compressed",
                b"brotli",
                b"wasm",
                b"protobuf",
                b"x-protobuf",
                b"msgpack",
                b"x-msgpack",
                b"cbor",
                b"avro",
                b"parquet",
                b"vnd.apache.parquet",
                b"java-archive",
                b"x-msdownload",
                b"x-apple-diskimage",
                b"vnd.android.package-archive",
                b"msword",
                b"vnd.ms-excel",
                b"vnd.ms-powerpoint",
                b"x-shockwave-flash",
                b"ocsp-response",
                b"pkix-cert",
                b"x-x509-ca-cert",
                b"dns-message",
            ],
        ) || [
            b"grpc".as_slice(),
            b"vnd.openxmlformats-officedocument.",
            b"pgp-",
            b"pkcs",
        ]
        .iter()
        .any(|p| starts_with_ci(sub, p))
        {
            return "binary";
        }
        return "other";
    }
    if let Some(sub) = b
        .get(..5)
        .filter(|p| p.eq_ignore_ascii_case(b"text/"))
        .map(|_| &b[5..])
    {
        let script_sub = sub
            .get(..2)
            .filter(|p| p.eq_ignore_ascii_case(b"x-"))
            .map_or(sub, |_| &sub[2..]);
        if matches_any_ci(script_sub, &[b"javascript", b"ecmascript", b"typescript"]) {
            return "js";
        }
        if sub.eq_ignore_ascii_case(b"css") {
            return "css";
        }
        if sub.eq_ignore_ascii_case(b"xml") {
            return "xml";
        }
        return "text";
    }
    if starts_with_ci(b, b"image/") {
        return "image";
    }
    if starts_with_ci(b, b"video/") || matches_any_ci(b, &[b"audio/mpegurl", b"audio/x-mpegurl"]) {
        return "video";
    }
    if starts_with_ci(b, b"audio/") {
        return "audio";
    }
    if starts_with_ci(b, b"font/") {
        return "font";
    }
    if starts_with_ci(b, b"multipart/") {
        return "form";
    }
    if b.eq_ignore_ascii_case(b"message/http") {
        return "text";
    }
    if b.eq_ignore_ascii_case(b"model/gltf-binary") {
        return "binary";
    }
    "other"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncates_multibyte_utf8_at_char_boundary() {
        let text = "aé😊b";
        assert_eq!(truncate_utf8(text, 2), "a");
        assert_eq!(truncate_utf8(text, 3), "aé");
        assert_eq!(truncate_utf8(text, 6), "aé");
        assert_eq!(truncate_utf8(text, 7), "aé😊");

        let mut owned = text.to_owned();
        truncate_string_utf8(&mut owned, 5);
        assert_eq!(owned, "aé");
    }

    #[test]
    fn normalizes_content_type_matches_shared_vectors_and_is_idempotent() {
        let vectors: Vec<(String, String)> =
            serde_json::from_str(include_str!("../tests/fixtures/content_type_vectors.json"))
                .expect("valid content_type_vectors.json");
        assert!(!vectors.is_empty());
        for (raw, expected) in vectors {
            let got = normalize_content_type(&raw);
            assert_eq!(got, expected, "raw={raw:?}");
            assert_eq!(
                normalize_content_type(got),
                expected,
                "idempotency raw={raw:?}"
            );
        }
    }
}
