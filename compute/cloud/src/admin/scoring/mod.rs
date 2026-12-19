mod api;
mod config;
mod deploy;
mod vcl;

include!(concat!(env!("OUT_DIR"), "/scorer.rs"));

pub use api::route;
pub use config::{
    default_asset_ext_regex, default_enforce_status_code, enforce_status_code_range, managed_field,
    merge_scoring_custom_fields, opaque_scoring_domain, remove_scoring_custom_fields,
    request_secret_ref, scoring_custom_fields, scoring_field_names, serialize_kv,
    service_has_scoring_pragmas, valid_matrix_version, SCORING_FIELD_NAMES,
};
pub(super) use config::{load_or_recover_request_secret, verify_scoring_resources};
pub(crate) use config::{own_stores, valid_store_id};
pub use deploy::{
    needs_failed_enable_rollback, needs_failed_strip_rewind, on_job_finalized,
    rewind_failed_strip_vcl, rollback_failed_enable, run_step,
};
pub use vcl::{
    checked_scoring_backend, deliver_snippet, desired_scoring_backend, desired_scoring_snippets,
    enforce_snippet, fetch_snippet, is_scoring_snippet_name, miss_snippet, pass_snippet,
    recv_snippet, resolve_enforce_status_code, resolve_exclude_url_regex, scorer_vcl_fingerprint,
    scoring_snippet_names, valid_scoring_domain, validate_exclude_url_regex, validate_vcl_literal,
    REQUEST_SECRET_PLACEHOLDER, SCORING_BACKEND_API_NAME, SCORING_BACKEND_VCL_NAME,
    SCORING_DELIVER_NAME, SCORING_ENFORCE_NAME, SCORING_FETCH_NAME, SCORING_MISS_NAME,
    SCORING_PASS_NAME, SCORING_RECV_NAME, SCORING_SNIPPET_PRIORITY,
};
