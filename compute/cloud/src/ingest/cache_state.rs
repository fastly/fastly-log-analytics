//! What a logged `fastly.info.state` (the `cache` log field) says actually happened, per the
//! canonical spec in `catalog_data/fastly_cache_states.json`. Every summary rollup that counts
//! hits, misses, passes, synthetic responses, errors or origin fetches classifies through
//! [`classify`] so the definitions cannot drift between columns.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Hit,
    Miss,
    Pass,
    Synthetic,
    Error,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    None,
    Fetched,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheState {
    pub outcome: Outcome,
    pub origin: Origin,
    pub clustered: bool,
    pub collapsed: bool,
    pub refreshed: bool,
}

impl CacheState {
    const UNKNOWN: Self = Self {
        outcome: Outcome::Other,
        origin: Origin::Unknown,
        clustered: false,
        collapsed: false,
        refreshed: false,
    };

    pub fn is_hit(self) -> bool {
        self.outcome == Outcome::Hit
    }

    pub fn no_origin(self) -> bool {
        self.origin == Origin::None
    }
}

/// Case folds ASCII letters only, so a non-ASCII letter such as a dotless `ı` never folds into
/// a state name the way Unicode uppercasing would.
pub fn classify(state: Option<&str>) -> CacheState {
    let Some(state) = state else {
        return CacheState::UNKNOWN;
    };
    classify_ascii_upper(trim(state).as_bytes())
}

/// The spec's trim: ASCII whitespace only, as the Python and SQL classifiers trim.
pub fn trim(state: &str) -> &str {
    state.trim_matches([' ', '\t', '\n', '\x0b', '\x0c', '\r'])
}

/// VCL regex matching exactly the canonical (trimmed, uppercase) states whose origin is fetched,
/// byte-identical to the Python generator's `VCL_ORIGIN_FETCHED_REGEX`, derived from the spec.
pub const VCL_ORIGIN_FETCHED_REGEX: &str = "^(?:(?:MISS|PASS|HITPASS|UPGRADE)(?:-(?:CLUSTER|WAIT|REFRESH))*|(?:HIT|HIT-STALE|HIT-SYNTH)(?:-(?:CLUSTER|WAIT|REFRESH))*-REFRESH(?:-(?:CLUSTER|WAIT|REFRESH))*)$";

/// Fastly's hit ratio (the spec's `ratios.hit_ratio`): hits over hits plus misses, `None` when
/// there are neither. Pass, synthetic, error and other outcomes are not cacheable and are excluded.
pub fn hit_ratio(hits: i64, misses: i64) -> Option<f64> {
    let cacheable = hits + misses;
    (cacheable > 0).then(|| hits as f64 / cacheable as f64)
}

fn classify_ascii_upper(mut base: &[u8]) -> CacheState {
    if base.is_empty() {
        return CacheState::UNKNOWN;
    }
    let (mut clustered, mut collapsed, mut refreshed) = (false, false, false);
    loop {
        if let Some(rest) = strip_suffix_ci(base, b"-CLUSTER") {
            clustered = true;
            base = rest;
        } else if let Some(rest) = strip_suffix_ci(base, b"-WAIT") {
            collapsed = true;
            base = rest;
        } else if let Some(rest) = strip_suffix_ci(base, b"-REFRESH") {
            refreshed = true;
            base = rest;
        } else {
            break;
        }
    }
    let (outcome, mut origin) = base_state(base);
    if refreshed && origin == Origin::None {
        origin = Origin::Fetched;
    }
    CacheState {
        outcome,
        origin,
        clustered,
        collapsed,
        refreshed,
    }
}

fn base_state(base: &[u8]) -> (Outcome, Origin) {
    let is = |name: &[u8]| base.eq_ignore_ascii_case(name);
    if is(b"HIT") || is(b"HIT-STALE") {
        (Outcome::Hit, Origin::None)
    } else if is(b"HIT-SYNTH") {
        (Outcome::Synthetic, Origin::None)
    } else if is(b"MISS") {
        (Outcome::Miss, Origin::Fetched)
    } else if is(b"PASS") || is(b"HITPASS") || is(b"UPGRADE") {
        (Outcome::Pass, Origin::Fetched)
    } else if is(b"ERROR") || starts_with_ci(base, b"ERROR-") || starts_with_ci(base, b"BG-ERROR-")
    {
        (Outcome::Error, Origin::Unknown)
    } else {
        (Outcome::Other, Origin::Unknown)
    }
}

fn strip_suffix_ci<'a>(s: &'a [u8], suffix: &[u8]) -> Option<&'a [u8]> {
    let at = s.len().checked_sub(suffix.len())?;
    s[at..].eq_ignore_ascii_case(suffix).then_some(&s[..at])
}

fn starts_with_ci(s: &[u8], prefix: &[u8]) -> bool {
    s.len() >= prefix.len() && s[..prefix.len()].eq_ignore_ascii_case(prefix)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Map, Value};

    fn spec() -> Value {
        serde_json::from_str(include_str!(
            "../../../../catalog_data/fastly_cache_states.json"
        ))
        .expect("cache state spec")
    }

    fn outcome(name: &str) -> Outcome {
        match name {
            "hit" => Outcome::Hit,
            "miss" => Outcome::Miss,
            "pass" => Outcome::Pass,
            "synthetic" => Outcome::Synthetic,
            "error" => Outcome::Error,
            "other" => Outcome::Other,
            other => panic!("unknown outcome {other}"),
        }
    }

    fn origin(name: &str) -> Origin {
        match name {
            "none" => Origin::None,
            "fetched" => Origin::Fetched,
            "unknown" => Origin::Unknown,
            other => panic!("unknown origin {other}"),
        }
    }

    fn base(entry: &Value) -> (Outcome, Origin) {
        (
            outcome(entry["outcome"].as_str().unwrap()),
            origin(entry["origin"].as_str().unwrap()),
        )
    }

    fn orderings(items: &[(String, String)]) -> Vec<Vec<(String, String)>> {
        let mut out = vec![Vec::new()];
        for (i, item) in items.iter().enumerate() {
            let rest: Vec<_> = items
                .iter()
                .enumerate()
                .filter(|(j, _)| *j != i)
                .map(|(_, v)| v.clone())
                .collect();
            for mut tail in orderings(&rest) {
                tail.insert(0, item.clone());
                out.push(tail);
            }
        }
        out.sort();
        out.dedup();
        out
    }

    #[test]
    fn every_spec_case_classifies_as_specified() {
        let spec = spec();
        let cases = spec["cases"].as_array().unwrap();
        assert!(!cases.is_empty());
        for case in cases {
            let state = case["state"].as_str();
            let expected = CacheState {
                outcome: outcome(case["outcome"].as_str().unwrap()),
                origin: origin(case["origin"].as_str().unwrap()),
                clustered: case["clustered"].as_bool().unwrap(),
                collapsed: case["collapsed"].as_bool().unwrap(),
                refreshed: case["refreshed"].as_bool().unwrap(),
            };
            assert_eq!(classify(state), expected, "{state:?}");
        }
    }

    #[test]
    fn every_base_with_every_suffix_ordering_matches_the_spec() {
        let spec = spec();
        let suffixes: Vec<(String, String)> = spec["suffixes"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, flag)| (name.clone(), flag.as_str().unwrap().to_owned()))
            .collect();
        assert_eq!(suffixes.len(), 3);
        let mut bases: Vec<(String, (Outcome, Origin))> = spec["base_states"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, entry)| (name.clone(), base(entry)))
            .collect();
        let prefixes: &Map<String, Value> = spec["base_prefixes"].as_object().unwrap();
        for (prefix, entry) in prefixes {
            for tail in ["X", "LOSTHDR", "PASS"] {
                bases.push((format!("{prefix}{tail}"), base(entry)));
            }
        }
        let orderings = orderings(&suffixes);
        assert_eq!(orderings.len(), 16);
        let mut checked = 0;
        for (name, (base_outcome, base_origin)) in &bases {
            for ordering in &orderings {
                let mut state = name.clone();
                let mut flags = Vec::new();
                for (suffix, flag) in ordering {
                    state.push('-');
                    state.push_str(suffix);
                    flags.push(flag.as_str());
                }
                let refreshed = flags.contains(&"refreshed");
                let expected = CacheState {
                    outcome: *base_outcome,
                    origin: if refreshed && *base_origin == Origin::None {
                        Origin::Fetched
                    } else {
                        *base_origin
                    },
                    clustered: flags.contains(&"clustered"),
                    collapsed: flags.contains(&"collapsed"),
                    refreshed,
                };
                for variant in [
                    state.clone(),
                    state.to_ascii_lowercase(),
                    format!(" {state}\t"),
                ] {
                    assert_eq!(classify(Some(&variant)), expected, "{variant:?}");
                    checked += 1;
                }
            }
        }
        assert!(checked >= bases.len() * 16 * 3);
    }

    #[test]
    fn hit_ratio_divides_the_spec_numerator_by_the_spec_denominator() {
        let spec = spec();
        let ratio = &spec["ratios"]["hit_ratio"];
        let outcomes = |key: &str| -> Vec<Outcome> {
            ratio[key]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| outcome(v.as_str().unwrap()))
                .collect()
        };
        let (numerator, denominator) = (outcomes("numerator"), outcomes("denominator"));
        let all = [
            Outcome::Hit,
            Outcome::Miss,
            Outcome::Pass,
            Outcome::Synthetic,
            Outcome::Error,
            Outcome::Other,
        ];
        for counts in [
            [7, 3, 5, 2, 1, 4],
            [0, 0, 9, 9, 9, 9],
            [0, 4, 1, 0, 0, 0],
            [5, 0, 0, 0, 0, 0],
        ] {
            let n = |set: &[Outcome]| -> i64 {
                all.iter()
                    .zip(counts)
                    .filter(|(o, _)| set.contains(o))
                    .map(|(_, c)| c)
                    .sum()
            };
            let expected =
                (n(&denominator) > 0).then(|| n(&numerator) as f64 / n(&denominator) as f64);
            assert_eq!(hit_ratio(counts[0], counts[1]), expected, "{counts:?}");
        }
    }

    /// A JSON object's entries in document order, which `serde_json::Map` doesn't keep.
    struct Ordered(Vec<(String, Value)>);

    impl<'de> serde::Deserialize<'de> for Ordered {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct Entries;
            impl<'de> serde::de::Visitor<'de> for Entries {
                type Value = Ordered;
                fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                    f.write_str("an object")
                }
                fn visit_map<A: serde::de::MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> Result<Ordered, A::Error> {
                    let mut out = Vec::new();
                    while let Some(entry) = map.next_entry()? {
                        out.push(entry);
                    }
                    Ok(Ordered(out))
                }
            }
            d.deserialize_map(Entries)
        }
    }

    #[derive(serde::Deserialize)]
    struct RegexSpec {
        suffixes: Ordered,
        base_states: Ordered,
    }

    #[test]
    fn vcl_origin_fetched_regex_is_built_from_the_spec_like_the_python_generator() {
        let spec: RegexSpec = serde_json::from_str(include_str!(
            "../../../../catalog_data/fastly_cache_states.json"
        ))
        .unwrap();
        let suffixes: Vec<&str> = spec.suffixes.0.iter().map(|(s, _)| s.as_str()).collect();
        let refresh = spec
            .suffixes
            .0
            .iter()
            .find(|(_, flag)| flag == "refreshed")
            .map(|(s, _)| s.as_str())
            .unwrap();
        let run = format!("(?:-(?:{}))", suffixes.join("|"));
        let alt = |origin: &str| {
            spec.base_states
                .0
                .iter()
                .filter(|(_, v)| v["origin"] == origin)
                .map(|(s, _)| s.as_str())
                .collect::<Vec<_>>()
                .join("|")
        };
        let built = format!(
            "^(?:(?:{}){run}*|(?:{}){run}*-{refresh}{run}*)$",
            alt("fetched"),
            alt("none")
        );
        assert_eq!(VCL_ORIGIN_FETCHED_REGEX, built);
    }

    #[test]
    fn vcl_origin_fetched_regex_matches_exactly_the_fetched_states() {
        let re = regex::Regex::new(VCL_ORIGIN_FETCHED_REGEX).unwrap();
        let spec = spec();
        let mut states: Vec<String> = spec["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|c| c["state"].as_str().map(str::to_owned))
            .collect();
        let suffixes: Vec<(String, String)> = spec["suffixes"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, flag)| (name.clone(), flag.as_str().unwrap().to_owned()))
            .collect();
        let mut bases: Vec<String> = spec["base_states"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        bases.extend(
            spec["base_prefixes"]
                .as_object()
                .unwrap()
                .keys()
                .map(|p| format!("{p}LOSTHDR")),
        );
        for base in &bases {
            for ordering in orderings(&suffixes) {
                let mut state = base.clone();
                for (suffix, _) in ordering {
                    state.push('-');
                    state.push_str(&suffix);
                }
                states.push(state);
            }
        }
        let mut fetched = 0;
        for state in &states {
            let canonical = trim(state).to_ascii_uppercase();
            let expected = classify(Some(state)).origin == Origin::Fetched;
            fetched += usize::from(expected);
            assert_eq!(re.is_match(&canonical), expected, "{state:?}");
        }
        assert!(fetched > 0 && fetched < states.len());
    }

    #[test]
    fn only_ascii_letters_fold_and_only_ascii_whitespace_trims() {
        assert_eq!(classify(Some("hıt")), CacheState::UNKNOWN);
        assert_eq!(classify(Some("ﬁt")), CacheState::UNKNOWN);
        assert_eq!(classify(Some("\u{a0}HIT")), CacheState::UNKNOWN);
        assert_eq!(classify(Some("\u{2003}")), CacheState::UNKNOWN);
        assert_eq!(classify(Some("\x0b\x0cMISS\r\n")).outcome, Outcome::Miss);
        assert_eq!(trim("\u{a0} \tHIT \u{a0}"), "\u{a0} \tHIT \u{a0}");
        assert_eq!(trim(" \t\r\n\x0b\x0c"), "");
        let dotless = classify(Some("ıt-cluster"));
        assert_eq!((dotless.outcome, dotless.clustered), (Outcome::Other, true));
    }
}
