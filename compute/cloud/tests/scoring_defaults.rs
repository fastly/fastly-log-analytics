use fastly_log_analytics::admin::scoring::{
    default_asset_ext_regex, default_enforce_status_code, enforce_status_code_range,
    resolve_enforce_status_code, resolve_exclude_url_regex,
};
use serde_json::Value;

#[test]
fn rust_scoring_defaults_equal_the_shared_json() {
    let spec: Value =
        serde_json::from_str(include_str!("../../../catalog_data/scoring_defaults.json")).unwrap();
    let regex = spec["default_asset_ext_regex"].as_str().unwrap();
    let code = &spec["enforce_status_code"];
    let [default, min, max] =
        ["default", "min", "max"].map(|key| u16::try_from(code[key].as_u64().unwrap()).unwrap());

    assert_eq!(default_asset_ext_regex(), regex);
    assert_eq!(resolve_exclude_url_regex(None), regex);
    assert_eq!(default_enforce_status_code(), default);
    assert_eq!(enforce_status_code_range(), min..=max);
    assert_eq!(resolve_enforce_status_code(None), default);
    assert_eq!(resolve_enforce_status_code(Some(min)), min);
    assert_eq!(resolve_enforce_status_code(Some(max)), max);
    assert_eq!(resolve_enforce_status_code(Some(min - 1)), default);
    assert_eq!(resolve_enforce_status_code(Some(max + 1)), default);
}
