#![cfg_attr(target_arch = "wasm32", allow(dead_code, unused_imports))]

use fastly_log_analytics::{
    admin::Service,
    auth,
    http::{Request, Response},
    setup::{SetupStores, CONFIG_KEYS, SECRET_KEYS},
    shell::{Runtime, Shell},
    state::MemoryStore,
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io::Read,
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
    time::{SystemTime, UNIX_EPOCH},
};

struct NativeRuntime {
    config: BTreeMap<String, String>,
    secrets: BTreeMap<String, String>,
    admin: fastly_log_analytics::admin::fixture::FixtureAdapter,
    csp_reports: Mutex<Vec<Value>>,
    extension_requests: Mutex<Vec<String>>,
    clock_override: AtomicU64,
}

impl NativeRuntime {
    fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let origin = std::env::var("FLA_TEST_ORIGIN")?;
        let code = std::env::var("FLA_TEST_SETUP_CODE")?;
        let front = std::env::var("FLA_TEST_FRONT_KEY")?;
        let mut config: BTreeMap<String, String> = CONFIG_KEYS
            .iter()
            .map(|name| ((*name).into(), "native-test".into()))
            .collect();
        config.insert("public_base_url".into(), origin);
        for (key, value) in [
            ("fla_service_id", "fixtureApp"),
            ("worker_service_id", "fixtureWorker"),
            ("front_service_id", "fixtureFront"),
            ("secret_store_id", "fixtureSecrets"),
            ("config_store_id", "fixtureConfig"),
            ("kv_store_id", "fixtureState"),
            ("buckets_dictionary_id", "fixtureBuckets"),
            ("credentials_dictionary_id", "fixtureCredentials"),
            ("front_auth_dictionary_id", "fixtureAuth"),
        ] {
            config.insert(key.into(), value.into());
        }
        let mut secrets: BTreeMap<String, String> = SECRET_KEYS
            .iter()
            .map(|name| {
                (
                    (*name).into(),
                    "native-test-material-not-a-real-secret".into(),
                )
            })
            .collect();
        secrets.insert(
            "admin_setup_hash".into(),
            serde_json::json!({
                "sha256":auth::hash(&code),
                "expires_at":SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() + 900,
            })
            .to_string(),
        );
        secrets.insert("front_key".into(), front);
        secrets.insert("fastly_token".into(), "fixture-token".into());
        let mut random = [0u8; 48];
        getrandom::getrandom(&mut random).map_err(|_| "native random unavailable")?;
        secrets.insert("session_key".into(), auth::encode(&random));
        if let Ok(name) = std::env::var("FLA_TEST_MISSING") {
            let trimmed = name
                .strip_prefix("secret:")
                .or_else(|| name.strip_prefix("config:"))
                .unwrap_or(&name);
            config.remove(trimmed);
            secrets.remove(trimmed);
        }
        if let Ok(dev) = std::env::var("FLA_DEV_TELEMETRY") {
            config.insert("dev_telemetry".into(), dev);
        }
        Ok(Self {
            config,
            secrets,
            admin: fastly_log_analytics::admin::fixture::FixtureAdapter::new(),
            csp_reports: Mutex::new(Vec::new()),
            extension_requests: Mutex::new(Vec::new()),
            clock_override: AtomicU64::new(0),
        })
    }
}

impl SetupStores for NativeRuntime {
    fn config_present(&self, name: &str) -> Result<bool, String> {
        Ok(self.config.contains_key(name))
    }
    fn secret_present(&self, name: &str) -> Result<bool, String> {
        Ok(self.secrets.contains_key(name))
    }
    fn state_linked(&self) -> Result<bool, String> {
        Ok(true)
    }
}
impl Runtime for NativeRuntime {
    fn config(&self, name: &str) -> Result<Option<String>, String> {
        Ok(self.config.get(name).cloned())
    }
    fn secret(&self, name: &str) -> Result<Option<String>, String> {
        Ok(self
            .admin
            .secret(name)?
            .or_else(|| self.secrets.get(name).cloned()))
    }
    fn random(&self) -> Result<[u8; 32], String> {
        let mut random = [0u8; 32];
        getrandom::getrandom(&mut random).map_err(|_| "native_random_unavailable")?;
        Ok(random)
    }
    fn now(&self) -> u64 {
        let override_now = self.clock_override.load(Ordering::SeqCst);
        if override_now != 0 {
            return override_now;
        }
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |time| time.as_secs())
    }
    fn on_log_shield(&self) -> bool {
        true
    }
    fn checks(&self, _: bool) -> Result<Value, String> {
        Err("Native harness cannot verify a Fastly account; run live checks".into())
    }
    fn versions(&self) -> Result<Value, String> {
        Err("Native harness has no deployed service versions".into())
    }
    fn compute_service_id(&self) -> Option<String> {
        None
    }
    fn compute_service_version(&self) -> Option<String> {
        None
    }
    fn admin_get(&self, key: &str) -> Result<Option<fastly_log_analytics::admin::Record>, String> {
        self.admin.get(key)
    }
    fn admin_cas(
        &self,
        key: &str,
        generation: Option<&str>,
        value: &Value,
    ) -> Result<bool, String> {
        self.admin.cas(key, generation, value)
    }
    fn admin_api(
        &self,
        request: fastly_log_analytics::admin::ApiRequest<'_>,
    ) -> Result<fastly_log_analytics::admin::ApiResponse, String> {
        self.admin.api(request).map(Into::into)
    }
    fn admin_fos(
        &self,
        request: fastly_log_analytics::admin::FosRequest<'_>,
    ) -> Result<fastly_log_analytics::admin::FosResponse, String> {
        self.admin.fos(request)
    }
    fn admin_fos_etag(
        &self,
        request: fastly_log_analytics::admin::FosRequest<'_>,
    ) -> Result<(fastly_log_analytics::admin::FosResponse, Option<String>), String> {
        use md5::{Digest, Md5};
        let tag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
        self.admin_fos(request)
            .map(|response| (response, Some(tag)))
    }
    fn worker_dispatch(
        &self,
        requests: &[(String, Value)],
        _deadline: std::time::Duration,
    ) -> Vec<Result<Value, String>> {
        let worker_key = self
            .secret("worker_secret")
            .ok()
            .flatten()
            .unwrap_or_default();
        requests
            .iter()
            .map(|(path, body)| {
                let request = Request {
                    method: "POST".into(),
                    path: path.clone(),
                    headers: [("x-fla-worker-key".to_owned(), worker_key.clone())].into(),
                    body: body.to_string().into_bytes(),
                };
                let response = if path == fastly_log_analytics::admin::stage::PATH {
                    fastly_log_analytics::admin::stage::handle_worker_stage(self, &request)
                } else if path == fastly_log_analytics::ingest::worker::PATH {
                    fastly_log_analytics::ingest::worker::handle_worker_ingest(self, &request)
                } else {
                    return Ok(serde_json::json!({ "path": path, "echo": body }));
                };
                if response.status == 200 {
                    serde_json::from_slice(&response.body).map_err(|err| err.to_string())
                } else {
                    Err(format!("worker_http_{}", response.status))
                }
            })
            .collect()
    }
    fn admin_cdn_get(
        &self,
        service_id: &str,
        key: &str,
        _cdn_key: &str,
        _max_bytes: usize,
        _timeout: std::time::Duration,
    ) -> Result<fastly_log_analytics::admin::FosResponse, String> {
        let record = self
            .admin
            .get(&format!("svc:{service_id}"))?
            .ok_or("fixture service unavailable")?;
        let service: Service =
            serde_json::from_value(record.value).map_err(|_| "fixture service invalid")?;
        if let Some(body) = self.admin.get_object_bytes(&service.fos_bucket, key) {
            return Ok(fastly_log_analytics::admin::FosResponse {
                cdn_cache: None,
                status: 200,
                body,
                retry_after: None,
            });
        }
        let prefix = if service.fos_prefix.is_empty() {
            String::new()
        } else {
            format!("{}/", service.fos_prefix.trim_end_matches('/'))
        };
        let fixture =
            format!("{prefix}processed/request/year=2027/month=01/day=15/journey.parquet");
        Ok(fastly_log_analytics::admin::FosResponse {
            cdn_cache: None,
            status: if key == fixture { 200 } else { 404 },
            body: if key == fixture {
                b"p1-journey-parquet-fixture".to_vec()
            } else {
                Vec::new()
            },
            retry_after: None,
        })
    }
    fn admin_cdn_read(
        &self,
        service_id: &str,
        key: &str,
        cdn_key: &str,
        max_bytes: usize,
        timeout: std::time::Duration,
        range: Option<(u64, u64)>,
    ) -> Result<fastly_log_analytics::admin::FosResponse, String> {
        let Some((start, end)) = range else {
            return self.admin_cdn_get(service_id, key, cdn_key, max_bytes, timeout);
        };
        let record = self
            .admin
            .get(&format!("svc:{service_id}"))?
            .ok_or("fixture service unavailable")?;
        let service: Service =
            serde_json::from_value(record.value).map_err(|_| "fixture service invalid")?;
        let body = self
            .admin
            .get_object_bytes(&service.fos_bucket, key)
            .and_then(|bytes| bytes.get(start as usize..=end as usize).map(<[u8]>::to_vec));
        Ok(fastly_log_analytics::admin::FosResponse {
            cdn_cache: None,
            status: if body.is_some() { 206 } else { 404 },
            body: body.unwrap_or_default(),
            retry_after: None,
        })
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn read_request(request: &mut tiny_http::Request) -> Result<Request, Box<dyn std::error::Error>> {
    let method = request.method().as_str().to_owned();
    let path = request.url().to_owned();
    let headers = request
        .headers()
        .iter()
        .map(|h| {
            (
                h.field.as_str().as_str().to_ascii_lowercase(),
                h.value.as_str().to_owned(),
            )
        })
        .collect();
    let mut body = Vec::new();
    request.as_reader().take(65_537).read_to_end(&mut body)?;
    if body.len() > 65_536 {
        return Err("HTTP body too large".into());
    }
    Ok(Request {
        method,
        path,
        headers,
        body,
    })
}

#[cfg(not(target_arch = "wasm32"))]
fn handle_test_endpoint(
    runtime: &mut NativeRuntime,
    state: &mut MemoryStore,
    request: &Request,
) -> Option<Response> {
    let path = request.path_only();
    if path.ends_with(".duckdb_extension.wasm") {
        if let Ok(mut paths) = runtime.extension_requests.lock() {
            paths.push(path.to_owned());
        }
    }
    match (request.method.as_str(), path) {
        ("POST", "/__test/csp-reports") => {
            let payload = request
                .json::<Value>()
                .unwrap_or_else(|_| serde_json::json!({}));
            if let Ok(mut reports) = runtime.csp_reports.lock() {
                reports.push(payload);
            }
            Some(Response::new(204, Vec::new()).private())
        }
        ("DELETE", "/__test/csp-reports") => {
            if let Ok(mut reports) = runtime.csp_reports.lock() {
                reports.clear();
            }
            Some(Response::json(200, &serde_json::json!({ "reports": [] })))
        }
        ("GET", "/__test/csp-reports") => {
            let reports = runtime
                .csp_reports
                .lock()
                .map(|r| r.clone())
                .unwrap_or_default();
            Some(Response::json(
                200,
                &serde_json::json!({ "reports": reports }),
            ))
        }
        ("DELETE", "/__test/extension-requests") => {
            if let Ok(mut paths) = runtime.extension_requests.lock() {
                paths.clear();
            }
            Some(Response::json(200, &serde_json::json!({ "paths": [] })))
        }
        ("GET", "/__test/extension-requests") => {
            let paths = runtime
                .extension_requests
                .lock()
                .map(|p| p.clone())
                .unwrap_or_default();
            Some(Response::json(200, &serde_json::json!({ "paths": paths })))
        }
        ("POST", "/__test/fos-put") => {
            use base64::Engine;
            let Ok(payload) = request.json::<Value>() else {
                return Some(Response::new(400, "Invalid request").private());
            };
            let (Some(bucket), Some(key), Some(body_b64)) = (
                payload["bucket"].as_str(),
                payload["key"].as_str(),
                payload["body_b64"].as_str(),
            ) else {
                return Some(Response::new(400, "Missing fos-put fields").private());
            };
            let Ok(mut body) = base64::engine::general_purpose::STANDARD.decode(body_b64) else {
                return Some(Response::new(400, "Invalid base64").private());
            };
            if payload["zstd_compress"].as_bool() == Some(true) {
                let Ok(encoded) = zstd::stream::encode_all(body.as_slice(), 1) else {
                    return Some(Response::new(500, "Zstd compression failed").private());
                };
                body = encoded;
            }
            runtime.admin.seed_object_bytes(bucket, key, body);
            Some(Response::json(200, &serde_json::json!({ "ok": true })))
        }
        ("POST", "/__test/clock") => {
            let Ok(payload) = request.json::<Value>() else {
                return Some(Response::new(400, "Invalid request").private());
            };
            let Some(now) = payload["now"].as_u64() else {
                return Some(Response::new(400, "Missing now").private());
            };
            runtime.clock_override.store(now, Ordering::SeqCst);
            Some(Response::json(200, &serde_json::json!({ "ok": true })))
        }
        ("POST", "/__test/reset") => {
            if let Ok(mut reports) = runtime.csp_reports.lock() {
                reports.clear();
            }
            if let Ok(mut paths) = runtime.extension_requests.lock() {
                paths.clear();
            }
            runtime.clock_override.store(0, Ordering::SeqCst);
            runtime.admin = fastly_log_analytics::admin::fixture::FixtureAdapter::new();
            *state = MemoryStore::default();
            Some(Response::json(200, &serde_json::json!({ "ok": true })))
        }
        _ => None,
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn to_response(response: Response) -> tiny_http::ResponseBox {
    let mut response = response.secured();
    if let Some(csp) = response.headers.get_mut("content-security-policy") {
        if !csp.contains("report-uri /__test/csp-reports") {
            csp.push_str("; report-uri /__test/csp-reports");
        }
    }
    let has_multi_cookies = !response.set_cookies.is_empty();
    let mut headers = Vec::with_capacity(response.headers.len() + response.set_cookies.len());
    for (name, value) in response.headers {
        if has_multi_cookies && name.eq_ignore_ascii_case("set-cookie") {
            continue;
        }
        if let Ok(header) = tiny_http::Header::from_bytes(name.as_bytes(), value.as_bytes()) {
            headers.push(header);
        }
    }
    for cookie in response.set_cookies {
        if let Ok(header) = tiny_http::Header::from_bytes(&b"set-cookie"[..], cookie.as_bytes()) {
            headers.push(header);
        }
    }
    let body: std::borrow::Cow<'static, [u8]> = match response.static_body {
        Some(body) => std::borrow::Cow::Borrowed(body),
        None => std::borrow::Cow::Owned(response.body),
    };
    let length = body.len();
    tiny_http::Response::new(
        tiny_http::StatusCode(response.status),
        headers,
        std::io::Cursor::new(body),
        Some(length),
        None,
    )
    .boxed()
}

#[cfg(not(target_arch = "wasm32"))]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut runtime = NativeRuntime::new()?;
    let mut state = MemoryStore::default();
    let address = std::env::var("FLA_TEST_LISTEN").unwrap_or_else(|_| "127.0.0.1:8787".into());
    let server =
        tiny_http::Server::http(&address).map_err(|err| std::io::Error::other(err.to_string()))?;
    println!("Native acceptance backend listening on {address}");
    for mut incoming in server.incoming_requests() {
        let response = match read_request(&mut incoming) {
            Ok(request) => {
                if let Some(response) = handle_test_endpoint(&mut runtime, &mut state, &request) {
                    response
                } else {
                    let response =
                        Shell::new(&runtime, &state, fastly_log_analytics::ASSETS).handle(&request);
                    fastly_log_analytics::shell::resolve_upstream(&runtime, response)
                }
            }
            Err(error) => {
                eprintln!("Native request rejected: {error}");
                Response::new(400, "Bad request").private()
            }
        };
        let _ = incoming.respond(to_response(response));
    }
    Ok(())
}

#[cfg(target_arch = "wasm32")]
fn main() {}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::to_response;
    use fastly_log_analytics::http::Response;
    use std::io::Read;

    #[test]
    fn to_response_preserves_static_and_owned_bodies() {
        const HTML: &[u8] = b"<script src=\"/_next/static/chunks/app.js\"></script>";
        let static_resp =
            to_response(Response::static_bytes(200, HTML).header("content-type", "text/html"));
        assert_eq!(static_resp.data_length(), Some(HTML.len()));
        let mut static_bytes = Vec::new();
        static_resp
            .into_reader()
            .read_to_end(&mut static_bytes)
            .unwrap();
        assert_eq!(static_bytes, HTML);

        let owned = br#"{"ok":true}"#;
        let owned_resp = to_response(
            Response::new(200, owned.to_vec()).header("content-type", "application/json"),
        );
        assert_eq!(owned_resp.data_length(), Some(owned.len()));
        let mut owned_bytes = Vec::new();
        owned_resp
            .into_reader()
            .read_to_end(&mut owned_bytes)
            .unwrap();
        assert_eq!(owned_bytes, owned);
    }
}
