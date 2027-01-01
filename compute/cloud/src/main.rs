#[cfg(any(target_arch = "wasm32", test))]
use std::collections::BTreeMap;

#[cfg(any(target_arch = "wasm32", test))]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TranslatedHeader {
    Set { name: String, value: String },
    AppendSetCookie(String),
}

#[cfg(any(target_arch = "wasm32", test))]
pub(crate) struct TranslatedApplicationResponse {
    pub(crate) status: u16,
    pub(crate) headers: Vec<TranslatedHeader>,
}

#[cfg(any(target_arch = "wasm32", test))]
pub(crate) fn translate_application_response(
    status: u16,
    headers: BTreeMap<String, String>,
    set_cookies: Vec<String>,
) -> TranslatedApplicationResponse {
    let has_multiple_cookies = !set_cookies.is_empty();
    let mut translated_headers = headers
        .into_iter()
        .filter(|(name, _)| !(has_multiple_cookies && name.eq_ignore_ascii_case("set-cookie")))
        .map(|(name, value)| TranslatedHeader::Set { name, value })
        .collect::<Vec<_>>();
    translated_headers.extend(
        set_cookies
            .into_iter()
            .map(TranslatedHeader::AppendSetCookie),
    );
    TranslatedApplicationResponse {
        status,
        headers: translated_headers,
    }
}

#[cfg(target_arch = "wasm32")]
fn apply_application_response(
    response: &mut fastly::Response,
    translated: TranslatedApplicationResponse,
) -> u16 {
    for header in translated.headers {
        match header {
            TranslatedHeader::Set { name, value } => response.set_header(name, value),
            TranslatedHeader::AppendSetCookie(value) => {
                response.append_header("set-cookie", value);
            }
        }
    }
    translated.status
}

// Undecorated so a clock probe can be answered before its work runs (`send_to_client`).
#[cfg(target_arch = "wasm32")]
fn main() -> Result<(), fastly::Error> {
    use fastly_log_analytics::{
        http, sdk,
        shell::{Runtime, Shell},
        state::FastlyState,
    };
    use std::{io::Read, time::Instant};

    let started = Instant::now();
    let mut request = fastly::Request::from_client();
    let method = request.get_method().to_string();
    let path = match request.get_query_str() {
        Some(query) => format!("{}?{query}", request.get_path()),
        None => request.get_path().to_owned(),
    };
    let headers = request
        .get_header_names()
        .filter_map(|name| {
            let canonical = http::canonical_request_header(name.as_str())?;
            request
                .get_header_str(name)
                .map(|value| (canonical.to_owned(), value.to_owned()))
        })
        .collect();
    let mut input = http::Request {
        method,
        path,
        headers,
        body: Vec::new(),
    };
    let send_raw = |output: http::Response| {
        let translated =
            translate_application_response(output.status, output.headers, output.set_cookies);
        let response = fastly::Response::from_status(translated.status);
        let mut response = match output.static_body {
            Some(body) => response.with_body(body),
            None => response.with_body(output.body),
        };
        let status = apply_application_response(&mut response, translated);
        response.send_to_client();
        status
    };
    let send = |output: http::Response| send_raw(output.secured());
    let (status, after_ack) = match sdk::FastlyRuntime::open() {
        Ok(runtime) => {
            let limit = http::body_limit_for_runtime(&runtime, &input) as u64 + 1;
            request
                .take_body()
                .take(limit)
                .read_to_end(&mut input.body)?;
            let worker_id = runtime
                .config("worker_service_id")
                .map_err(fastly::Error::msg)?;
            if worker_id.is_some() && std::env::var("FASTLY_SERVICE_ID").ok() == worker_id {
                (send(sdk::worker(&input, &runtime)), None)
            } else if sdk::is_relayed_shard(&input) {
                (
                    send(fastly_log_analytics::ingest::worker::handle_worker_ingest(
                        &runtime, &input,
                    )),
                    None,
                )
            } else {
                let state = FastlyState::open_with_counters(
                    runtime.kv_ops_counter(),
                    runtime.cache_ops_counters(),
                )?;
                let shell = Shell::new(&runtime, &state, fastly_log_analytics::ASSETS);
                match shell.prepare_clock(&input) {
                    // The work's own outcome is recorded in cron_runs and admin events.
                    Some((ack, prepared)) => {
                        let status = send_raw(ack);
                        (status, Some(shell.finish_clock(&input, prepared).status))
                    }
                    None => {
                        let mut output = shell.handle(&input).compress_hint();
                        match output.upstream.take() {
                            None => (send(output), None),
                            Some(upstream) => (stream(&runtime, upstream, output), None),
                        }
                    }
                }
            }
        }
        Err(_) => (
            send(http::Response::new(403, "Front authentication required").private()),
            None,
        ),
    };
    #[derive(serde::Serialize)]
    struct RequestEnd<'a> {
        event: &'static str,
        level: &'static str,
        method: &'a str,
        path: &'a str,
        status: u16,
        work_status: Option<u16>,
        duration_ms: u128,
    }
    if let Ok(line) = serde_json::to_string(&RequestEnd {
        event: "request.end",
        level: "info",
        method: &input.method,
        path: safe_path(input.path_only()),
        status,
        work_status: after_ack,
        duration_ms: started.elapsed().as_millis(),
    }) {
        println!("{line}");
    }
    Ok(())
}

#[cfg(target_arch = "wasm32")]
fn is_unexpected_xml_object_response(status: u16, key: &str, content_type: Option<&str>) -> bool {
    if !matches!(status, 200 | 206) {
        return false;
    }
    if !key.rsplit_once('.').is_some_and(|(_, ext)| {
        ext.eq_ignore_ascii_case("parquet") || ext.eq_ignore_ascii_case("bf")
    }) {
        return false;
    }
    content_type.is_some_and(|ct| {
        let media_type = ct.split(';').next().unwrap_or("").trim();
        media_type.eq_ignore_ascii_case("application/xml")
            || media_type.eq_ignore_ascii_case("text/xml")
    })
}

/// Sends `output` with its body streamed from `upstream`, keeping the upstream's status and
/// length and range headers; a missing object is a 404 and any other failure a 502.
#[cfg(target_arch = "wasm32")]
fn stream(
    runtime: &fastly_log_analytics::sdk::FastlyRuntime,
    upstream: Box<fastly_log_analytics::http::Upstream>,
    output: fastly_log_analytics::http::Response,
) -> u16 {
    use fastly_log_analytics::shell::{upstream_failure, UPSTREAM_HEADERS};
    let send = |output: fastly_log_analytics::http::Response, body: fastly::Body| {
        let output = output.secured();
        let translated =
            translate_application_response(output.status, output.headers, output.set_cookies);
        let mut response = fastly::Response::from_status(translated.status).with_body(body);
        let status = apply_application_response(&mut response, translated);
        if upstream.head_only {
            response
                .set_framing_headers_mode(fastly::http::FramingHeadersMode::ManuallyFromHeaders);
        }
        response.send_to_client();
        status
    };
    let fos_started = std::time::Instant::now();
    let fetched = runtime.upstream(&upstream);
    let fos = [("fos", fos_started.elapsed())];
    let mut fetched = match fetched {
        Ok(fetched) => fetched,
        Err(_) => {
            let mut failure = upstream_failure(502).unwrap_or(output).server_timing(&fos);
            let body = std::mem::take(&mut failure.body).into();
            return send(failure, body);
        }
    };
    let status = fetched.get_status().as_u16();
    if let Some(failure) = upstream_failure(status) {
        let mut failure = failure.server_timing(&fos);
        let body = std::mem::take(&mut failure.body).into();
        return send(failure, body);
    }
    if is_unexpected_xml_object_response(
        status,
        &upstream.key,
        fetched.get_header_str("content-type"),
    ) {
        use std::io::Read;
        const NO_SUCH_KEY: &[u8] = b"<Code>NoSuchKey</Code>";
        let mut snippet = Vec::new();
        let mapped = if fetched
            .take_body()
            .take(65_536)
            .read_to_end(&mut snippet)
            .is_ok()
            && snippet.windows(NO_SUCH_KEY.len()).any(|w| w == NO_SUCH_KEY)
        {
            404
        } else {
            502
        };
        let mut failure = upstream_failure(mapped)
            .unwrap_or(output)
            .server_timing(&fos);
        let body = std::mem::take(&mut failure.body).into();
        return send(failure, body);
    }
    let mut output = output.server_timing(&fos);
    output.status = status;
    for name in UPSTREAM_HEADERS {
        if let Some(value) = fetched.get_header_str(name) {
            output.headers.insert(name.to_owned(), value.to_owned());
        }
    }
    if let Some(value) = fetched.get_header_str("x-fla-fos-cache") {
        output
            .headers
            .insert("x-fla-cdn-cache".to_owned(), value.to_owned());
    }
    send(output, fetched.take_body())
}

#[cfg(target_arch = "wasm32")]
fn safe_path(path: &str) -> &str {
    if path.starts_with("/api/admin/users/") {
        "/api/admin/users/:id"
    } else if path.starts_with("/api/admin/invites/") {
        "/api/admin/invites/:id"
    } else if path.len() > 256 {
        "/other"
    } else {
        path
    }
}

#[cfg(all(not(target_arch = "wasm32"), not(test)))]
fn main() {
    eprintln!("Build fla for wasm32-wasip1; use shell-test-server for native acceptance tests");
    std::process::exit(2);
}
