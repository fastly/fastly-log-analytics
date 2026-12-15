//! URL -> canonical `(route, category)` pair.
//!
//! Mirrors `backend/scoring/__init__.py` (same patterns, category map, `%2F`-as-data
//! iterative percent-decoding, and lowercase-then-collapse order) so matrix keys trained
//! in Python match edge lookups in Rust. Cross-language parity is pinned by
//! `cross_lang_parity_*` below and `tests/scoring/test_scorer_and_matrix.py`.
//!
//! **ASCII-only normalization contract (EC-02).** Path keys normalize ASCII case and
//! digits (`to_ascii_lowercase` / `is_ascii_digit`), whereas Python's `str.lower()` / `\d`
//! fold full Unicode — a deliberate Wasm binary-size trade-off pinned in
//! `tests/scoring/test_scorer_and_matrix.py` (at worst treating non-ASCII paths as novel
//! routes, never a category-evasion bypass). Raw C0 control chars (`\t`, `\n`, `\r`) are
//! stripped on both sides.

use std::borrow::Cow;

/// Coarse first-segment → category map. Mirrors the Python `_CATEGORY_MAP`
/// dict exactly; both must be edited in lockstep when adding new buckets.
const CATEGORY_MAP: &[(&str, &str)] = &[
    ("", "home"),
    ("api", "api"),
    ("graphql", "api"),
    ("products", "product"),
    ("product", "product"),
    ("items", "product"),
    ("p", "product"),
    ("categories", "browse"),
    ("category", "browse"),
    ("search", "browse"),
    ("browse", "browse"),
    ("cart", "cart"),
    ("basket", "cart"),
    ("checkout", "checkout"),
    ("pay", "checkout"),
    ("order", "checkout"),
    ("orders", "checkout"),
    ("account", "account"),
    ("user", "account"),
    ("users", "account"),
    ("profile", "account"),
    ("settings", "account"),
    ("auth", "auth"),
    ("login", "auth"),
    ("signin", "auth"),
    ("signup", "auth"),
    ("register", "auth"),
    ("logout", "auth"),
    ("admin", "admin"),
    ("static", "asset"),
    ("assets", "asset"),
    ("blog", "content"),
    ("news", "content"),
    ("about", "content"),
    ("help", "content"),
    ("support", "content"),
    ("privacy", "content"),
    ("terms", "content"),
    ("faq", "content"),
];

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Route {
    pub path: String,
    pub category: &'static str,
}

fn strip_query(url: &str) -> &str {
    // Find a '?' or '#' to delimit. We don't bother with scheme/host parsing
    // because Fastly Compute hands us a relative path already, and the
    // Python side calls urlsplit which also discards everything after '?'.
    let path = url.split('?').next().unwrap_or(url);
    let path = path.split('#').next().unwrap_or(path);

    if let Some(idx) = path.find("://") {
        let scheme = &path[..idx];
        let is_valid_scheme = scheme
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '-' || c == '.');
        if is_valid_scheme {
            let rest = &path[idx + 3..];
            if let Some(slash) = rest.find('/') {
                return &rest[slash..];
            }
            return "/";
        }
    }
    path
}

fn is_numeric_id(segment: &str) -> bool {
    !segment.is_empty() && segment.chars().all(|c| c.is_ascii_digit())
}

fn is_uuid_v4(segment: &str) -> bool {
    segment.len() == 36
        && segment.chars().enumerate().all(|(i, c)| match i {
            8 | 13 | 18 | 23 => c == '-',
            _ => c.is_ascii_hexdigit(),
        })
}

fn is_hex_object_id(segment: &str) -> bool {
    segment.len() >= 24 && segment.chars().all(|c| c.is_ascii_hexdigit())
}

fn is_prefixed_id(segment: &str) -> bool {
    let Some(idx) = segment.find(['-', '_']) else {
        return false;
    };
    let prefix = &segment[..idx];
    let suffix = &segment[idx + 1..];
    (2..=5).contains(&prefix.len())
        && prefix.chars().all(|c| c.is_ascii_uppercase())
        && !suffix.is_empty()
        && suffix
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn is_long_opaque_token(segment: &str) -> bool {
    segment.len() >= 20
        && segment
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn looks_like_id(segment: &str) -> bool {
    !segment.is_empty()
        && (is_numeric_id(segment)
            || is_uuid_v4(segment)
            || is_hex_object_id(segment)
            || is_prefixed_id(segment)
            || is_long_opaque_token(segment))
}

fn category_for(first_segment: &str) -> &'static str {
    for (k, v) in CATEGORY_MAP {
        if k.eq_ignore_ascii_case(first_segment) {
            return v;
        }
    }
    "other"
}

/// Decode percent-encoded sequences (%XX → byte) into a UTF-8 string.
/// Mirrors Python's `urllib.parse.unquote` behaviour for the URL-encoded
/// characters that appear in real-world paths. Required so the Rust
/// scorer's category matching keeps parity with the Python normalizer —
/// without this, an attacker can submit `/%61dmin` and bypass the
/// `admin` category match downstream.
fn percent_decode(s: &str) -> Cow<'_, str> {
    if !s.as_bytes().contains(&b'%') {
        return Cow::Borrowed(s);
    }
    let mut bytes = Vec::with_capacity(s.len());
    let mut i = s.bytes();
    while let Some(b) = i.next() {
        if b == b'%' {
            let mut clone = i.clone();
            if let (Some(h1), Some(h2)) = (clone.next(), clone.next()) {
                if let (Some(n1), Some(n2)) = ((h1 as char).to_digit(16), (h2 as char).to_digit(16))
                {
                    bytes.push(((n1 << 4) | n2) as u8);
                    i = clone;
                    continue;
                }
            }
        }
        bytes.push(b);
    }
    Cow::Owned(String::from_utf8_lossy(&bytes).into_owned())
}

/// Decode percent-encoded sequences EXCEPT encoded slashes (`%2f`/`%2F`),
/// which are preserved verbatim. Mirrors Python's `unquote_except_slash`:
/// encoded traversal dots (`%2e%2e`) decode so they can be resolved by the
/// structural collapse, but an encoded slash never becomes a path separator
/// (preventing category evasion).
fn unquote_except_slash(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'%' && i + 2 < bytes.len() {
            if let (Some(n1), Some(n2)) = (
                (bytes[i + 1] as char).to_digit(16),
                (bytes[i + 2] as char).to_digit(16),
            ) {
                let decoded = ((n1 << 4) | n2) as u8;
                if decoded == b'/' {
                    out.push(b'%');
                    out.push(bytes[i + 1]);
                    out.push(bytes[i + 2]);
                } else {
                    out.push(decoded);
                }
                i += 3;
                continue;
            }
        }
        out.push(b);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

// ADR-025: Decode percent-escapes to fixed point while keeping `%2F` encoded so multi-encoded `..` resolves without slash-injection bypasses.
fn unquote_except_slash_until_stable(s: &str, max_iter: usize) -> Cow<'_, str> {
    if !s.as_bytes().contains(&b'%') {
        return Cow::Borrowed(s);
    }
    let mut current = s.to_string();
    for _ in 0..max_iter {
        let next = unquote_except_slash(&current);
        if next == current {
            return Cow::Owned(next);
        }
        current = next;
    }
    Cow::Owned(current)
}

/// Normalize a URL to its (canonical route, category) pair.
pub fn normalize(url: &str) -> Route {
    // ADR-025: Strip raw ASCII `\t`, `\n`, `\r` before segment parsing (matching Python `urlsplit`) so `/adm\tin` cannot evade `CATEGORY_MAP`.
    let stripped: String;
    let url = if url.bytes().any(|b| matches!(b, b'\t' | b'\n' | b'\r')) {
        stripped = url
            .chars()
            .filter(|c| !matches!(c, '\t' | '\n' | '\r'))
            .collect();
        stripped.as_str()
    } else {
        url
    };
    let raw_path = strip_query(url);
    // ADR-025: Resolve `..` after fixed-point non-slash decoding so `%2F` stays intra-segment data and matches Python training keys.
    let decoded = unquote_except_slash_until_stable(raw_path, 4);
    if decoded.is_empty() || decoded == "/" {
        return Route {
            path: "/".to_string(),
            category: "home",
        };
    }
    // posixpath.normpath equivalent: collapse `.`, `..`, and empty segments on
    // REAL slashes only. Because `%2F` is still encoded here, a `%2F`-hidden
    // `..` is part of one segment and never pops a parent.
    let mut norm_segments: Vec<&str> = Vec::new();
    for s in decoded.split('/').filter(|s| !s.is_empty()) {
        if s == "." {
            continue;
        } else if s == ".." {
            norm_segments.pop();
        } else {
            norm_segments.push(s);
        }
    }
    if norm_segments.is_empty() {
        return Route {
            path: "/".to_string(),
            category: "home",
        };
    }

    // 014: fully decode each segment AFTER the structural split, so an encoded
    // slash becomes a literal `/` *inside* a segment (data) without ever having
    // acted as a separator. Mirrors Python's per-segment `unquote`.
    let mut canonical = String::with_capacity(decoded.len() + 1);
    let mut first_raw_category: Option<&str> = None;
    for raw in &norm_segments {
        let seg = percent_decode(raw);
        if first_raw_category.is_none() {
            let cat = category_for(&seg);
            canonical.push('/');
            if looks_like_id(&seg) {
                canonical.push('*');
            } else {
                canonical.push_str(&seg.to_ascii_lowercase());
            }
            first_raw_category = Some(cat);
        } else {
            canonical.push('/');
            if looks_like_id(&seg) {
                canonical.push('*');
            } else {
                canonical.push_str(&seg.to_ascii_lowercase());
            }
        }
    }
    let category = first_raw_category.unwrap_or("other");
    Route {
        path: canonical,
        category,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Cross-language parity contract: `PARITY_GOLDEN` is parsed directly by
    // `tests/scoring/test_scorer_and_matrix.py::test_rust_static_tables_match_python`.
    // Every row produces the same `(path, category)` in Python and Rust; update both
    // sides together if normalization rules intentionally change.

    const PARITY_GOLDEN: &[(&str, &str, &str)] = &[
        ("/", "/", "home"),
        ("/items/10243", "/items/*", "product"),
        (
            "/api/v2/orders/00000abc-1234-5678-9abc-deadbeef0000",
            "/api/v2/orders/*",
            "api",
        ),
        ("/%61dmin", "/admin", "admin"),
        ("/static/../admin", "/admin", "admin"),
        ("/admin/%2e%2e/items/foo", "/items/foo", "product"),
        ("/search?q=red+shoes&page=2", "/search", "browse"),
        // Encoded `%2F` stays data: the slash never separates, so
        // the literal `..` survives inside the segment and the FIRST real
        // segment drives the category — no auth→product evasion.
        (
            "/auth/login%2F..%2F..%2Fproduct",
            "/auth/login/../../product",
            "auth",
        ),
        ("/items/%2e%2e%2fsecret", "/items/../secret", "product"),
        ("/a/b/%2e%2e%2f%2e%2e%2fc", "/a/b/../../c", "other"),
    ];

    #[test]
    fn cross_lang_parity_rust_side() {
        for (url, want_path, want_cat) in PARITY_GOLDEN {
            let r = normalize(url);
            assert_eq!(&r.path, want_path, "{url:?}: path drifted");
            assert_eq!(&r.category, want_cat, "{url:?}: category drifted");
        }
    }

    // One representative URL per category bucket, parsed and asserted byte-identical
    // against `CATEGORY_GOLDEN` in `tests/scoring/test_scorer_and_matrix.py`.
    const CATEGORY_GOLDEN: &[(&str, &str)] = &[
        ("/", "home"),
        ("/api/status", "api"),
        ("/products/widget", "product"),
        ("/search", "browse"),
        ("/cart", "cart"),
        ("/checkout/step-1", "checkout"),
        ("/account/settings", "account"),
        ("/login", "auth"),
        ("/admin/users", "admin"),
        ("/static/app.js", "asset"),
        ("/blog/post", "content"),
        ("/zzz-unknown", "other"),
    ];

    #[test]
    fn cross_lang_category_golden_rust_side() {
        for (url, want_cat) in CATEGORY_GOLDEN {
            assert_eq!(
                &normalize(url).category,
                want_cat,
                "{url:?}: category drifted"
            );
        }
    }

    #[test]
    fn doc_explicit_examples() {
        assert_eq!(normalize("/items/10243").path, "/items/*");
        assert_eq!(
            normalize("/api/v2/orders/00000abc-1234-5678-9abc-deadbeef0000").path,
            "/api/v2/orders/*"
        );
    }

    #[test]
    fn trivial_paths() {
        assert_eq!(normalize("/").path, "/");
        assert_eq!(normalize("").path, "/");
        assert_eq!(normalize("/home").path, "/home");
    }

    #[test]
    fn dot_segment_collapse() {
        assert_eq!(normalize("/static/../admin").path, "/admin");
        assert_eq!(normalize("/static/../admin").category, "admin");
        assert_eq!(normalize("/a/./b/../c").path, "/a/c");
    }

    #[test]
    fn query_string_stripped() {
        assert_eq!(normalize("/search?q=red+shoes").path, "/search");
        assert_eq!(normalize("/items/42?ref=email").path, "/items/*");
    }

    #[test]
    fn numeric_id_collapse() {
        assert_eq!(normalize("/blog/12345").path, "/blog/*");
        assert_eq!(normalize("/orders/789/items/42").path, "/orders/*/items/*");
    }

    #[test]
    fn uuid_collapse() {
        assert_eq!(
            normalize("/sessions/123e4567-e89b-12d3-a456-426614174000").path,
            "/sessions/*"
        );
    }

    #[test]
    fn hex_hash_collapse() {
        assert_eq!(normalize("/jobs/64bc89ff1a2b3c4d5e6f7081").path, "/jobs/*");
    }

    #[test]
    fn prefixed_id_collapse() {
        assert_eq!(normalize("/inventory/SKU-12345").path, "/inventory/*");
        assert_eq!(normalize("/orders/ORD-789-ABC").path, "/orders/*");
    }

    #[test]
    fn long_opaque_collapse() {
        assert_eq!(
            normalize("/oauth/callback/abcdef0123456789xyzwAA").path,
            "/oauth/callback/*"
        );
    }

    #[test]
    fn absolute_url_strips_scheme_host() {
        assert_eq!(
            normalize("https://www.example.com/api/v1/users/777?token=abc").path,
            "/api/v1/users/*"
        );
    }

    #[test]
    fn double_slashes_collapse() {
        assert_eq!(normalize("/foo//bar").path, "/foo/bar");
    }

    #[test]
    fn does_not_collapse_short_alphanumeric() {
        // "v2" — too short for LONG_OPAQUE
        assert_eq!(normalize("/api/v2").path, "/api/v2");
        assert_eq!(normalize("/faq").path, "/faq");
        assert_eq!(normalize("/cart").path, "/cart");
    }

    #[test]
    fn does_not_collapse_hyphenated_slug() {
        assert_eq!(normalize("/about-us").path, "/about-us");
        assert_eq!(normalize("/privacy-policy").path, "/privacy-policy");
    }

    #[test]
    fn lowercased() {
        assert_eq!(normalize("/Products/Foo").path, "/products/foo");
    }

    #[test]
    fn category_mapping() {
        assert_eq!(normalize("/").category, "home");
        assert_eq!(normalize("/products/42").category, "product");
        assert_eq!(normalize("/cart").category, "cart");
        assert_eq!(normalize("/checkout/step-1").category, "checkout");
        assert_eq!(normalize("/account/settings").category, "account");
        assert_eq!(normalize("/api/v2/orders/123").category, "api");
        assert_eq!(normalize("/graphql").category, "api");
        assert_eq!(normalize("/login").category, "auth");
        assert_eq!(normalize("/admin/dashboard").category, "admin");
        assert_eq!(normalize("/blog/post").category, "content");
        assert_eq!(normalize("/about-us").category, "other");
    }

    #[test]
    fn percent_decoding_matches_python_normalizer() {
        // Ensure encoded characters in the path are
        // decoded before category matching + segment collapse so the
        // scorer can't be evaded with `/%61dmin` / `/%2e%2e/`.
        assert_eq!(normalize("/%61dmin").category, "admin");
        assert_eq!(normalize("/a/%2e%2e/b").path, "/b");
    }

    #[test]
    fn embedded_scheme_separator_does_not_truncate_path() {
        // Regression guard: an unanchored "://" search
        // in strip_query treated ANY occurrence of "://" as a scheme/host
        // separator, letting an attacker bypass route-specific rules by
        // crafting paths like /admin/delete/http://x/. Now we only strip
        // the prefix when what precedes "://" looks like a valid RFC 3986
        // scheme (starts ascii-alpha, then ascii-alnum/+/-/.).
        assert_eq!(
            normalize("/admin/delete/http://x/").path,
            "/admin/delete/http:/x"
        );
        assert_eq!(
            normalize("/api/v2/orders/file://x/").path,
            "/api/v2/orders/file:/x"
        );
        assert_eq!(
            normalize("https://www.example.com/api/v1/users/777").path,
            "/api/v1/users/*"
        );
        assert_eq!(normalize("ftp://h/a/b").path, "/a/b");
    }

    #[test]
    fn known_limitation_word_like_user_id() {
        // DEBT(FLA-DEBT-004): Word-like dynamic path segments (`/users/<handle>/profile`) do not collapse until per-service route templates exist.
        let r = normalize("/users/alex/profile");
        assert_eq!(r.path, "/users/alex/profile");
        assert_eq!(r.category, "account");
    }

    #[test]
    fn finding_011_double_encoded_traversal_resolves() {
        // Single-pass decode would leave %252e%252e as %2e%2e and the
        // segment loop wouldn't see `..` segments to pop. Iterating to
        // fixed-point unwinds the encoding so traversal resolves before
        // segments are evaluated and the category reflects the resolved
        // target rather than the pre-traversal admin path.
        let r = normalize("/admin/%252e%252e/items");
        assert_eq!(r.path, "/items");
        assert_eq!(r.category, "product");

        // Triple-encoded variant — paranoid coverage that the loop
        // converges past two layers.
        let r3 = normalize("/admin/%25252e%25252e/items");
        assert_eq!(r3.path, "/items");
        assert_eq!(r3.category, "product");
    }

    #[test]
    fn finding_014_encoded_slash_is_not_a_separator() {
        // An encoded slash (`%2F`) must NOT act as a path separator, so a
        // `%2F`-hidden traversal can't pop a parent and relabel the route's
        // category (auth → product evasion). The literal `..` survives inside
        // the segment and the FIRST real segment keeps driving the category.
        // This mirrors Python's `test_normalize_finding_014_*` — the edge now
        // enforces the same contract the trainer does.
        let r = normalize("/auth/login%2F..%2F..%2Fproduct");
        assert_eq!(r.path, "/auth/login/../../product");
        assert_eq!(r.category, "auth");

        let r2 = normalize("/items/%2e%2e%2fsecret");
        assert_eq!(r2.path, "/items/../secret");
        assert_eq!(r2.category, "product");

        let r3 = normalize("/a%2Fb");
        assert_eq!(r3.path, "/a/b");
        assert_eq!(r3.category, "other");

        let r_utf8 = normalize("/products/caf%C3%A9");
        assert_eq!(r_utf8.path, "/products/caf\u{00e9}");
    }

    #[test]
    fn fast_path_borrows_percent_free_segments() {
        assert!(matches!(
            unquote_except_slash_until_stable("/items/abc", 4),
            Cow::Borrowed("/items/abc")
        ));
        assert!(matches!(
            unquote_except_slash_until_stable("/admin/%69tems", 4),
            Cow::Owned(ref s) if s == "/admin/items"
        ));
        assert!(matches!(percent_decode("abc"), Cow::Borrowed("abc")));
        assert!(matches!(
            percent_decode("a%2Fb"),
            Cow::Owned(ref s) if s == "a/b"
        ));
    }
}
