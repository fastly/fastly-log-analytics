/// Delay in milliseconds between KV write attempts: 1,100 ms on `wasm32` (for Fastly KV's 1 req/s
/// per-key write rate limit) and configurable via `FLAKY_KV_WRITE_DELAY_MS` on native tests.
pub fn kv_write_delay_ms() -> u64 {
    #[cfg(target_arch = "wasm32")]
    {
        1_100
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        std::env::var("FLAKY_KV_WRITE_DELAY_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    }
}

/// Fastly KV rejects prefix queries containing these characters with HTTP 400.
pub const KV_UNSEARCHABLE: &[char] = &[
    '!', '"', '$', '%', '&', '(', ')', '*', '+', ',', '/', '\\', ':', '<', '=', '>', '@', '[', ']',
    '`', '{', '}',
];

/// The longest searchable leading part of `prefix`; the caller filters the rest client-side.
#[inline]
pub fn kv_list_stem(prefix: &str) -> &str {
    prefix
        .find(KV_UNSEARCHABLE)
        .map_or(prefix, |end| &prefix[..end])
}

/// Filters a stem-listed KV page down to keys matching `prefix` while preserving the cursor until
/// the sorted listing has passed `prefix`.
pub fn kv_filter_stem_page(
    keys: Vec<String>,
    next_cursor: Option<String>,
    prefix: &str,
) -> (Vec<String>, Option<String>) {
    let past = keys
        .iter()
        .any(|k| !k.starts_with(prefix) && k.as_str() > prefix);
    let filtered = keys.into_iter().filter(|k| k.starts_with(prefix)).collect();
    let next = if past { None } else { next_cursor };
    (filtered, next)
}

/// In-memory KV list pagination helper used across native runtime and test fixtures.
pub fn kv_page_from_keys(
    all_keys: impl IntoIterator<Item = String>,
    prefix: &str,
    cursor: Option<&str>,
    limit: u32,
) -> (Vec<String>, Option<String>) {
    let limit = limit as usize;
    let mut matching: Vec<String> = all_keys
        .into_iter()
        .filter(|k| k.starts_with(prefix) && cursor.is_none_or(|c| k.as_str() > c))
        .collect();
    let more = matching.len() > limit;
    matching.truncate(limit);
    let next_cursor = more.then(|| matching.last().cloned()).flatten();
    (matching, next_cursor)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kv_stem_and_page_helpers_preserve_pagination() {
        assert_eq!(kv_list_stem("logs:cursor:a"), "logs");
        let (keys, next) = kv_filter_stem_page(
            vec!["logs:a".into(), "logs:cursor:b".into()],
            Some("c1".into()),
            "logs:cursor:",
        );
        assert_eq!(keys, vec!["logs:cursor:b"]);
        assert_eq!(next.as_deref(), Some("c1"));

        let (page1, cur1) = kv_page_from_keys(
            vec!["p:1".into(), "p:2".into(), "p:3".into()],
            "p:",
            None,
            2,
        );
        assert_eq!(page1, vec!["p:1", "p:2"]);
        assert_eq!(cur1.as_deref(), Some("p:2"));
        let (page2, cur2) = kv_page_from_keys(
            vec!["p:1".into(), "p:2".into(), "p:3".into()],
            "p:",
            cur1.as_deref(),
            2,
        );
        assert_eq!(page2, vec!["p:3"]);
        assert_eq!(cur2, None);
    }
}
