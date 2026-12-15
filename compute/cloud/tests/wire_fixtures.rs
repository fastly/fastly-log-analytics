mod common;

use common::{
    authed_get, authed_patch, session_cookie, FixtureRuntime, TEST_BASE_TS, TEST_SESSION_KEY,
};
use fastly_log_analytics::{
    admin::{self, ApiRawRequest, ApiRequest, FosRequest, FosResponse, Record},
    auth::{AuthState, Credential, Role, User},
    http::Request,
    setup::SetupStores,
    shell::{CoreCacheEntry, CoreCacheError, KvPage, Runtime, Shell},
    state::{MemoryStore, StateStore},
};
use serde_json::{json, Value};
use std::{cell::Cell, collections::BTreeMap, path::PathBuf, time::Duration};

const SERVICE: &str = "fixtureService";
const WRITE_ENV: &str = "FLA_WIRE_FIXTURES";

struct WireRuntime {
    base: FixtureRuntime,
    random_counter: Cell<u64>,
}

impl WireRuntime {
    fn new() -> Self {
        Self {
            base: FixtureRuntime::new(),
            random_counter: Cell::new(1),
        }
    }
}

impl SetupStores for WireRuntime {
    fn config_present(&self, _: &str) -> Result<bool, String> {
        Ok(true)
    }
    fn secret_present(&self, _: &str) -> Result<bool, String> {
        Ok(true)
    }
    fn state_linked(&self) -> Result<bool, String> {
        Ok(true)
    }
}

impl Runtime for WireRuntime {
    fn config(&self, name: &str) -> Result<Option<String>, String> {
        self.base.config(name)
    }
    fn secret(&self, name: &str) -> Result<Option<String>, String> {
        self.base.secret(name)
    }
    fn random(&self) -> Result<[u8; 32], String> {
        let n = self.random_counter.get();
        self.random_counter.set(n + 1);
        let mut out = [0u8; 32];
        out[..8].copy_from_slice(&n.to_le_bytes());
        out[8..16].copy_from_slice(&n.wrapping_mul(7).to_le_bytes());
        Ok(out)
    }
    fn now(&self) -> u64 {
        self.base.now()
    }
    fn checks(&self, front_rl: bool) -> Result<Value, String> {
        self.base.checks(front_rl)
    }
    fn versions(&self) -> Result<Value, String> {
        self.base.versions()
    }
    fn compute_service_id(&self) -> Option<String> {
        self.base.compute_service_id()
    }
    fn compute_service_version(&self) -> Option<String> {
        self.base.compute_service_version()
    }
    fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
        self.base.admin_get(key)
    }
    fn admin_get_fresh(&self, key: &str, token: &str) -> Result<Option<Record>, String> {
        self.base.admin_get_fresh(key, token)
    }
    fn admin_cas(
        &self,
        key: &str,
        generation: Option<&str>,
        value: &Value,
    ) -> Result<bool, String> {
        self.base.admin_cas(key, generation, value)
    }
    fn admin_api(&self, request: ApiRequest<'_>) -> Result<admin::ApiResponse, String> {
        self.base.admin_api(request)
    }
    fn admin_api_raw(&self, request: ApiRawRequest<'_>) -> Result<admin::ApiResponse, String> {
        self.base.adapter.api_raw(request).map(Into::into)
    }
    fn scorer_package(&self) -> Option<Vec<u8>> {
        Some(b"fixture-session-scorer-wasm-tar-gz".to_vec())
    }
    fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
        self.base.admin_fos(request)
    }
    fn kv_list(&self, prefix: &str, cursor: Option<&str>, limit: u32) -> Result<KvPage, String> {
        self.base.kv_list(prefix, cursor, limit)
    }
    fn kv_delete(&self, key: &str) -> Result<(), String> {
        self.base.kv_delete(key)
    }
    fn core_cache_replace(
        &self,
        key: &str,
        surrogate_keys: &[&str],
        ttl: Duration,
        update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
    ) -> Result<(), CoreCacheError> {
        self.base
            .core_cache_replace(key, surrogate_keys, ttl, update)
    }
    fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
        self.base.core_cache_lookup(key)
    }
    fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
        self.base.core_cache_purge(surrogate)
    }
    fn logged_traffic(&self, service_id: &str, from: u64, to: u64) -> Result<Value, String> {
        Ok(json!({
            "service_id": service_id, "from": from, "to": to,
            "days": [
                {"day": from, "requests": 1200, "edge_requests": 1000},
                {"day": from + 86_400, "requests": 1500, "edge_requests": 1300},
            ],
        }))
    }
}

fn admin_call(rt: &WireRuntime, method: &str, path: &str, body: Value) -> Value {
    let response = admin::handle(
        rt,
        "fixtureAdmin",
        &Request {
            method: method.into(),
            path: path.into(),
            headers: BTreeMap::new(),
            body: if method == "GET" {
                vec![]
            } else {
                body.to_string().into_bytes()
            },
        },
    );
    let parsed: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    assert_eq!(response.status, 200, "{method} {path}: {parsed}");
    parsed
}

fn run_job(rt: &WireRuntime, mut job: Value) {
    for _ in 0..200 {
        match job["status"].as_str() {
            Some("complete") => return,
            Some("failed") => panic!("job failed: {job}"),
            _ => {}
        }
        if let Some(at) = job["retry_at"].as_u64() {
            rt.base.now.set(rt.base.now.get().max(at));
        }
        let id = job["id"].as_str().unwrap().to_owned();
        job =
            admin_call(rt, "POST", &format!("/api/admin/jobs/{id}/step"), json!({}))["job"].clone();
    }
    panic!("job did not finish: {job}");
}

fn installed_platform() -> WireRuntime {
    let rt = WireRuntime::new();
    let job = admin_call(
        &rt,
        "POST",
        "/api/admin/provision/execute",
        json!({
            "token": "fixture-token",
            "service_id": SERVICE,
            "fos_bucket": "fla-000000000000000000000001",
            "fos_region": "us-east-1",
            "log_fields": {"groups":["A","C"],"custom_fields":[],"field_overrides":{},"field_limits":{}}
        }),
    )["job"]
        .clone();
    run_job(&rt, job);
    let scoring = format!("/api/services/{SERVICE}/scoring");
    let job = admin_call(&rt, "POST", &format!("{scoring}/enable"), json!({}))["job"].clone();
    run_job(&rt, job);
    admin_call(
        &rt,
        "PUT",
        &format!("{scoring}/threshold"),
        json!({"threshold": 65}),
    );
    admin_call(
        &rt,
        "PUT",
        &format!("{scoring}/enforce-threshold?confirm=true"),
        json!({"enforce_threshold": 80}),
    );
    admin_call(
        &rt,
        "PUT",
        &format!("{scoring}/l2-enforce?confirm=true"),
        json!({"enabled": true}),
    );
    admin_call(
        &rt,
        "PUT",
        &format!("{scoring}/exclude-regex?confirm=true"),
        json!({"exclude_url_regex": r"\.(png|jpg)$"}),
    );
    admin_call(
        &rt,
        "PUT",
        &format!("{scoring}/enforce-status-code?confirm=true"),
        json!({"status_code": 403}),
    );
    admin_call(
        &rt,
        "POST",
        &format!("{scoring}/labels"),
        json!({"sid": "esid-01", "label": "bad", "notes": "fixture"}),
    );
    rt
}

fn auth_store() -> MemoryStore {
    let store = MemoryStore::default();
    let mut state = AuthState::default();
    state.users.insert(
        "admin".into(),
        User {
            id: "admin".into(),
            display_name: "admin".into(),
            role: Role::Admin,
            credentials: vec![Credential {
                id: "admin-passkey".into(),
                public_key: vec![],
                sign_count: 0,
                revoked: false,
            }],
            revoked: false,
            created_by: "setup".into(),
            created_at: TEST_BASE_TS,
            last_login_at: None,
        },
    );
    assert!(store.compare_and_swap(None, &state).unwrap());
    store
}

fn front(mut request: Request) -> Request {
    request
        .headers
        .insert("x-flp-front-key".into(), "fixture-front-key".into());
    request
        .headers
        .insert("fastly-client-ip".into(), "192.0.2.1".into());
    request
        .headers
        .insert("origin".into(), "https://logs.example.com".into());
    request
}

fn wire_bodies() -> Vec<(&'static str, Vec<u8>)> {
    let rt = installed_platform();
    let store = auth_store();
    let shell = Shell::new(&rt, &store, &[]);
    let cookie = session_cookie("admin", Role::Admin, TEST_SESSION_KEY, rt.now());
    let scoring = format!("/api/services/{SERVICE}/scoring");
    let get = |path: &str| front(authed_get(path, &cookie));
    let requests: Vec<(&'static str, Request)> = vec![
        ("get_rum_versions", get("/api/rum/versions")),
        ("get_auth_session", get("/api/auth/session")),
        (
            "get_admin_operational_logging",
            get("/api/admin/operational-logging"),
        ),
        (
            "patch_admin_operational_logging",
            front(authed_patch(
                "/api/admin/operational-logging",
                &cookie,
                json!({"flush_max_rows": 750}),
            )),
        ),
        (
            "get_admin_usage_logged_traffic",
            get("/api/admin/usage/logged-traffic"),
        ),
        ("get_scoring_status", get(&format!("{scoring}/status"))),
        ("get_scoring_config", get(&format!("{scoring}/config"))),
        (
            "get_scoring_threshold",
            get(&format!("{scoring}/threshold")),
        ),
        (
            "get_scoring_enforce_threshold",
            get(&format!("{scoring}/enforce-threshold")),
        ),
        (
            "get_scoring_l2_enforce",
            get(&format!("{scoring}/l2-enforce")),
        ),
        (
            "get_scoring_exclude_regex",
            get(&format!("{scoring}/exclude-regex")),
        ),
        (
            "get_scoring_enforce_status_code",
            get(&format!("{scoring}/enforce-status-code")),
        ),
        ("get_scoring_labels", get(&format!("{scoring}/labels"))),
        ("get_scoring_audit", get(&format!("{scoring}/audit"))),
    ];
    requests
        .into_iter()
        .map(|(name, request)| {
            let response = shell.handle(&request);
            assert_eq!(
                response.status,
                200,
                "{name}: {}",
                String::from_utf8_lossy(&response.body)
            );
            serde_json::from_slice::<Value>(&response.body)
                .unwrap_or_else(|error| panic!("{name}: body is not JSON: {error}"));
            (name, response.body)
        })
        .collect()
}

#[test]
fn wire_fixtures_match_handler_output() {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/wire");
    let write = std::env::var(WRITE_ENV).as_deref() == Ok("write");
    let mut stale = Vec::new();
    for (name, body) in wire_bodies() {
        let path = dir.join(format!("{name}.json"));
        let mut expected = body;
        expected.push(b'\n');
        if write {
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(&path, &expected).unwrap();
        } else if std::fs::read(&path).ok().as_deref() != Some(expected.as_slice()) {
            stale.push(name);
        }
    }
    assert!(
        stale.is_empty(),
        "wire fixtures differ from handler output: {stale:?}; rerun with {WRITE_ENV}=write and review the diff"
    );
}
