use crate::{
    admin::{
        transport::{encode, request_timeout, FOS_TIMEOUT},
        FosRequest, Service,
    },
    shell::Runtime,
};
use serde::{Deserialize, Serialize};
use std::{
    cell::Cell,
    time::{Duration, Instant},
};

pub const DELETE_BATCH: usize = 1000;
pub const CDN_READ_LIMIT: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Object {
    pub key: String,
    pub size: u64,
    pub last_modified: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub struct ListRequest<'a> {
    pub prefix: &'a str,
    pub start_after: Option<&'a str>,
    pub token: Option<&'a str>,
    pub max_keys: usize,
    pub delimiter: Option<&'a str>,
}

#[derive(Debug, Default, Clone)]
pub struct Page {
    pub objects: Vec<Object>,
    pub prefixes: Vec<String>,
    pub next_token: Option<String>,
}

#[derive(Deserialize)]
struct ListResult {
    #[serde(rename = "Contents", default)]
    contents: Vec<Entry>,
    #[serde(rename = "CommonPrefixes", default)]
    prefixes: Vec<Prefix>,
    #[serde(rename = "IsTruncated", default)]
    truncated: bool,
    #[serde(rename = "NextContinuationToken", default)]
    token: Option<String>,
}
#[derive(Deserialize)]
struct Entry {
    #[serde(rename = "Key")]
    key: String,
    #[serde(rename = "Size", default)]
    size: u64,
    #[serde(rename = "LastModified", default)]
    last_modified: Option<String>,
}
#[derive(Deserialize)]
struct Prefix {
    #[serde(rename = "Prefix")]
    prefix: String,
}

pub fn parse_list(xml: &[u8]) -> Result<Page, String> {
    let text = std::str::from_utf8(xml).map_err(|_| "list_invalid")?;
    if !text.contains("<ListBucketResult") {
        return Err("list_invalid".into());
    }
    let parsed: ListResult = quick_xml::de::from_str(text).map_err(|_| "list_invalid")?;
    let next_token = if parsed.truncated {
        Some(
            parsed
                .token
                .filter(|t| !t.is_empty())
                .ok_or("list_missing_cursor")?,
        )
    } else {
        None
    };
    Ok(Page {
        objects: parsed
            .contents
            .into_iter()
            .map(|e| Object {
                key: e.key,
                size: e.size,
                last_modified: e.last_modified.filter(|v| !v.is_empty()),
            })
            .collect(),
        prefixes: parsed.prefixes.into_iter().map(|p| p.prefix).collect(),
        next_token,
    })
}

#[derive(Debug, Default)]
pub struct DeleteResult {
    pub deleted: Vec<String>,
    pub failed: Vec<String>,
}

#[derive(Deserialize)]
struct DeleteResponse {
    #[serde(rename = "$value", default)]
    items: Vec<DeleteItem>,
}
#[derive(Deserialize)]
enum DeleteItem {
    Deleted(KeyOnly),
    Error(KeyOnly),
    #[serde(other)]
    Other,
}
#[derive(Deserialize)]
struct KeyOnly {
    #[serde(rename = "Key")]
    key: String,
}

/// A `DeleteObjects` request body naming `keys`.
pub(crate) fn delete_body(keys: &[String]) -> Vec<u8> {
    let mut body = String::from("<Delete>");
    for key in keys {
        body.push_str(&format!("<Object><Key>{}</Key></Object>", xml_escape(key)));
    }
    body.push_str("</Delete>");
    body.into_bytes()
}

fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// Text of the first `<tag>` element in an XML body.
fn xml_text(xml: &[u8], tag: &str) -> Option<String> {
    let text = std::str::from_utf8(xml).ok()?;
    let start = text.find(&format!("<{tag}>"))? + tag.len() + 2;
    let end = start + text[start..].find(&format!("</{tag}>"))?;
    Some(
        text[start..end]
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&quot;", "\"")
            .replace("&apos;", "'")
            .replace("&amp;", "&"),
    )
}

/// The MD5 hex of a single-part upload's `ETag`; `None` for multipart (`-n`) or malformed tags.
pub fn normalize_etag(etag: &str) -> Option<String> {
    let tag = etag.trim().trim_matches('"').to_ascii_lowercase();
    (tag.len() == 32 && tag.bytes().all(|b| b.is_ascii_hexdigit())).then_some(tag)
}

/// Normalized strong `ETag` (unquoted, lowercase) for a single-part 32-hex MD5 or an S3
/// multipart `<32-hex>-<1..=10000>` tag; `None` for weak (`W/`), malformed, or out-of-range tags.
pub fn normalize_strong_etag(etag: &str) -> Option<String> {
    let raw = etag.trim();
    if raw.starts_with("W/") || raw.starts_with("w/") {
        return None;
    }
    let tag = raw
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(raw)
        .to_ascii_lowercase();
    let hex_part = match tag.split_once('-') {
        Some((h, n))
            if !n.is_empty()
                && !n.starts_with('0')
                && n.len() <= 5
                && n.bytes().all(|b| b.is_ascii_digit())
                && n.parse::<u32>().is_ok_and(|c| (1..=10_000).contains(&c)) =>
        {
            h
        }
        Some(_) => return None,
        None => tag.as_str(),
    };
    (hex_part.len() == 32 && hex_part.bytes().all(|b| b.is_ascii_hexdigit())).then_some(tag)
}

/// Bucket access for one provisioned service. LIST, PUT and DELETE go straight to object
/// storage; object reads go through the front's `/fos/<service>/<key>` path.
pub struct Store<'a, R: Runtime> {
    pub runtime: &'a R,
    pub service: &'a Service,
    pub access_key: String,
    pub secret_key: String,
    pub started: Instant,
    /// Execution vCPU already spent when this store's work began; vCPU admission counts from here.
    pub vcpu_start: u64,
}

/// Loops stop starting new work past this elapsed time, well inside the 60s Compute execution limit.
pub const WALL_STOP: std::time::Duration = std::time::Duration::from_secs(40);
/// The wait before a retry whose transient answer named no `Retry-After`.
pub const RETRY_DELAY: Duration = Duration::from_millis(500);
/// Short per-attempt ceiling for small retryable metadata/cursor I/O so wedged sockets fail over fast.
pub const RETRYABLE_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(1_000);
/// Largest object/PUT payload covered by [`RETRYABLE_ATTEMPT_TIMEOUT`] (4 MiB covers cursor/delta states).
pub const RETRYABLE_PAYLOAD_LIMIT: usize = 4 * 1024 * 1024;
/// Cap retryable PUT cloning at 1 MiB to bound peak Wasm memory during worker uploads.
pub const RETRYABLE_PUT_PAYLOAD_LIMIT: usize = 1024 * 1024;

/// Calls a job holds back for retrying idempotent GETs and PUTs after a transient answer, and
/// the elapsed time past which a retry would no longer start.
pub struct Retry {
    spare: Cell<u32>,
    used: Cell<u32>,
    stop: Duration,
}

impl Retry {
    pub fn new(spare: u32, stop: Duration) -> Self {
        Self {
            spare: Cell::new(spare),
            used: Cell::new(0),
            stop,
        }
    }
    pub fn used(&self) -> u32 {
        self.used.get()
    }
    pub fn stop(&self) -> Duration {
        self.stop
    }
}

/// A 5xx, 429 or S3 `SlowDown` answer: the same request may succeed if sent again.
pub fn transient_status(status: u16, body: &[u8]) -> bool {
    status == 429
        || (500..600).contains(&status)
        || body.windows(15).any(|w| w == b"<Code>SlowDown<")
}

/// Whether a job's error came from a transient object storage answer or transport failure
/// rather than the job itself, so retrying the job unchanged may succeed. A worker that never
/// answered (`worker_deadline`, `worker_http_*`) is not transient: it may have run out of memory.
pub fn transient_error(code: &str) -> bool {
    if code.starts_with("worker_") {
        return false;
    }
    let status = code
        .rsplit_once("_http_")
        .and_then(|(_, status)| status.parse::<u16>().ok());
    status.is_some_and(|status| transient_status(status, b""))
        || crate::admin::transport::retryable_transport(code)
}

fn get_answer(
    response: crate::admin::FosResponse,
    limit: usize,
) -> Result<Option<Vec<u8>>, String> {
    match response.status {
        200 if response.body.len() <= limit => Ok(Some(response.body)),
        200 => Err("get_body_too_large".into()),
        404 => Ok(None),
        status => Err(format!("get_http_{status}")),
    }
}

/// A `DeleteObjects` batch that failed: its error, whether sending it again may succeed, and
/// the `Retry-After` its answer asked for.
struct DeleteFailure {
    error: String,
    again: bool,
    wait: Option<Duration>,
}

enum Sent {
    Done(Result<String, String>),
    Transient(String, Option<Duration>),
}

impl<R: Runtime> Store<'_, R> {
    pub fn within_wall(&self) -> bool {
        self.runtime.admin_elapsed(self.started) < WALL_STOP
    }

    pub fn can_afford(&self, calls: u32, reserve: u32, vcpu_stop_ms: u64) -> bool {
        self.within_wall()
            && self.runtime.admin_remaining_calls() >= calls + reserve
            && self.vcpu_ms() < vcpu_stop_ms
    }

    /// vCPU spent since [`Self::vcpu_start`].
    pub fn vcpu_ms(&self) -> u64 {
        self.runtime.vcpu_ms().saturating_sub(self.vcpu_start)
    }

    fn fos(
        &self,
        method: &str,
        key: &str,
        query: &str,
        body: Vec<u8>,
    ) -> Result<crate::admin::FosResponse, String> {
        self.fos_with_limit(
            method,
            key,
            query,
            body,
            crate::admin::transport::FOS_RESPONSE_LIMIT,
        )
    }

    fn fos_with_limit(
        &self,
        method: &str,
        key: &str,
        query: &str,
        body: Vec<u8>,
        response_limit: usize,
    ) -> Result<crate::admin::FosResponse, String> {
        self.fos_with_limit_timeout(
            method,
            key,
            query,
            body,
            response_limit,
            request_timeout(FOS_TIMEOUT, self.runtime.admin_elapsed(self.started)),
        )
    }

    fn request<'s>(&'s self, method: &'s str, key: &'s str) -> FosRequest<'s> {
        FosRequest::new(
            method,
            &self.service.fos_region,
            &self.service.fos_bucket,
            key,
            &self.access_key,
            &self.secret_key,
        )
    }

    fn fos_with_limit_timeout(
        &self,
        method: &str,
        key: &str,
        query: &str,
        body: Vec<u8>,
        response_limit: usize,
        timeout: Duration,
    ) -> Result<crate::admin::FosResponse, String> {
        self.runtime.admin_fos(FosRequest {
            query,
            body,
            timeout,
            response_limit,
            ..self.request(method, key)
        })
    }

    fn attempt_timeout(&self, can_retry: bool, small_payload: bool) -> Duration {
        let ceiling = if can_retry && small_payload && self.within_wall() {
            RETRYABLE_ATTEMPT_TIMEOUT
        } else {
            FOS_TIMEOUT
        };
        request_timeout(ceiling, self.runtime.admin_elapsed(self.started))
    }

    fn list_query(
        prefix: &str,
        start_after: Option<&str>,
        token: Option<&str>,
        max_keys: usize,
        delimiter: Option<&str>,
    ) -> String {
        let mut query = format!(
            "list-type=2&max-keys={}&prefix={}",
            max_keys.clamp(1, 1000),
            encode(prefix)
        );
        if let Some(delimiter) = delimiter {
            query.push_str(&format!("&delimiter={}", encode(delimiter)));
        }
        if let Some(token) = token {
            query.push_str(&format!("&continuation-token={}", encode(token)));
        } else if let Some(after) = start_after {
            query.push_str(&format!("&start-after={}", encode(after)));
        }
        query
    }

    fn list_answer(&self, response: crate::admin::FosResponse) -> Result<Page, String> {
        if response.status != 200 {
            return Err(format!("list_http_{}", response.status));
        }
        let page = parse_list(&response.body)?;
        if let Some(usage) = self.runtime.usage_agg() {
            usage.note_sizes(page.objects.iter().map(|o| (o.key.as_str(), o.size)));
        }
        Ok(page)
    }

    pub fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        token: Option<&str>,
        max_keys: usize,
        delimiter: Option<&str>,
    ) -> Result<Page, String> {
        let query = Self::list_query(prefix, start_after, token, max_keys, delimiter);
        let response = self.fos("GET", "", &query, Vec::new())?;
        self.list_answer(response)
    }

    /// Sends one round of ListObjectsV2 GETs concurrently where the runtime allows, keeping
    /// request order and charging one backend call per entry.
    pub fn list_many(&self, requests: &[ListRequest<'_>]) -> Vec<Result<Page, String>> {
        if requests.is_empty() {
            return Vec::new();
        }
        let queries: Vec<String> = requests
            .iter()
            .map(|r| Self::list_query(r.prefix, r.start_after, r.token, r.max_keys, r.delimiter))
            .collect();
        let timeout = request_timeout(FOS_TIMEOUT, self.runtime.admin_elapsed(self.started));
        self.runtime
            .admin_fos_many(
                queries
                    .iter()
                    .map(|query| FosRequest {
                        query: query.as_str(),
                        timeout,
                        ..self.request("GET", "")
                    })
                    .collect(),
            )
            .into_iter()
            .map(|response| self.list_answer(response?))
            .collect()
    }

    pub fn put(&self, key: &str, body: Vec<u8>) -> Result<(), String> {
        let response = self.fos("PUT", key, "", body)?;
        if (200..300).contains(&response.status) {
            Ok(())
        } else {
            Err(format!("put_http_{}", response.status))
        }
    }

    /// Single PUT that succeeds only if the returned `ETag` is the body's MD5, i.e. object
    /// storage stored exactly these bytes. Returns the MD5 hex.
    pub fn put_verified(&self, key: &str, body: Vec<u8>) -> Result<String, String> {
        self.put_verified_retrying(key, body, None)
    }

    fn settle_verified_put(
        md5: &str,
        result: Result<(crate::admin::FosResponse, Option<String>), String>,
    ) -> Result<Sent, String> {
        let (response, etag) = match result {
            Ok(pair) => pair,
            Err(err) if crate::admin::transport::retryable_transport(&err) => {
                let wait = (err == "backend_deadline").then_some(Duration::ZERO);
                return Ok(Sent::Transient(err, wait));
            }
            Err(err) => return Err(err),
        };
        let error = format!("put_http_{}", response.status);
        if transient_status(response.status, &response.body) {
            return Ok(Sent::Transient(error, response.retry_after));
        }
        if !(200..300).contains(&response.status) {
            return Ok(Sent::Done(Err(error)));
        }
        let stored = etag.as_deref().and_then(normalize_etag).as_deref() == Some(md5);
        Ok(Sent::Done(if stored {
            Ok(md5.to_owned())
        } else {
            Err("etag_mismatch".into())
        }))
    }

    fn retry_single_verified_put(
        &self,
        key: &str,
        mut body: Vec<u8>,
        md5: &str,
        content_md5: &str,
        retry: Option<&Retry>,
    ) -> Result<String, String> {
        loop {
            let can_retry = retry.is_some_and(|r| r.spare.get() > 0)
                && body.len() <= RETRYABLE_PUT_PAYLOAD_LIMIT;
            let small_payload = body.len() <= RETRYABLE_PUT_PAYLOAD_LIMIT;
            let attempt = if can_retry {
                body.clone()
            } else {
                std::mem::take(&mut body)
            };
            let result = self.runtime.admin_fos_etag(FosRequest {
                body: attempt,
                timeout: self.attempt_timeout(can_retry, small_payload),
                content_md5: Some(content_md5),
                ..self.request("PUT", key)
            });
            match Self::settle_verified_put(md5, result)? {
                Sent::Done(result) => return result,
                Sent::Transient(_, wait) if can_retry && self.retry_wait(retry, wait) => continue,
                Sent::Transient(error, _) => return Err(error),
            }
        }
    }

    /// [`Self::put_verified`], sent once more after a transient answer while `retry` has a spare
    /// call. The body is kept for that only while a retry is possible.
    pub fn put_verified_retrying(
        &self,
        key: &str,
        body: Vec<u8>,
        retry: Option<&Retry>,
    ) -> Result<String, String> {
        use base64::Engine;
        use md5::{Digest, Md5};
        let digest = Md5::digest(&body);
        let md5 = hex::encode(digest);
        let content_md5 = base64::engine::general_purpose::STANDARD.encode(digest);
        self.retry_single_verified_put(key, body, &md5, &content_md5, retry)
    }

    /// Sends multiple verified single PUTs concurrently where the runtime allows, checking each
    /// returned `ETag` against its body's MD5. If any entry fails transiently while `retry` has a
    /// spare call (and the body fits [`RETRYABLE_PUT_PAYLOAD_LIMIT`]), only the failed entry is
    /// retried sequentially via [`Self::admin_fos_etag`].
    pub fn put_verified_many_retrying(
        &self,
        items: Vec<(&str, Vec<u8>)>,
        retry: Option<&Retry>,
    ) -> Result<Vec<String>, String> {
        use base64::Engine;
        use md5::{Digest, Md5};
        if items.is_empty() {
            return Ok(Vec::new());
        }
        if items.len() == 1 {
            let (key, body) = items.into_iter().next().expect("len == 1");
            return self
                .put_verified_retrying(key, body, retry)
                .map(|md5| vec![md5]);
        }
        let mut keys = Vec::with_capacity(items.len());
        let mut md5s = Vec::with_capacity(items.len());
        let mut content_md5s = Vec::with_capacity(items.len());
        let mut saved: Vec<Option<Vec<u8>>> = Vec::with_capacity(items.len());
        let mut bodies: Vec<Vec<u8>> = Vec::with_capacity(items.len());
        let mut timeouts = Vec::with_capacity(items.len());
        let spare_available = retry.is_some_and(|r| r.spare.get() > 0);
        for (key, body) in items {
            let digest = Md5::digest(&body);
            let small_payload = body.len() <= RETRYABLE_PUT_PAYLOAD_LIMIT;
            let can_retry = spare_available && small_payload;
            keys.push(key);
            md5s.push(hex::encode(digest));
            content_md5s.push(base64::engine::general_purpose::STANDARD.encode(digest));
            saved.push(can_retry.then(|| body.clone()));
            bodies.push(body);
            timeouts.push(self.attempt_timeout(can_retry, small_payload));
        }
        let requests = keys
            .iter()
            .zip(bodies)
            .zip(&content_md5s)
            .zip(timeouts)
            .map(|(((&key, body), content_md5), timeout)| FosRequest {
                body,
                timeout,
                content_md5: Some(content_md5.as_str()),
                ..self.request("PUT", key)
            })
            .collect();
        let responses = self.runtime.admin_fos_etag_many(requests);
        if responses.len() != keys.len() {
            return Err("put_many_response_mismatch".into());
        }
        let mut outcomes: Vec<Option<String>> = vec![None; keys.len()];
        let mut pending_retries: Vec<(usize, String, Option<Duration>)> = Vec::new();
        for (index, result) in responses.into_iter().enumerate() {
            match Self::settle_verified_put(&md5s[index], result)? {
                Sent::Done(Ok(md5)) => {
                    saved[index] = None;
                    outcomes[index] = Some(md5);
                }
                Sent::Done(Err(err)) => return Err(err),
                Sent::Transient(err, wait) => pending_retries.push((index, err, wait)),
            }
        }
        for (index, err, wait) in pending_retries {
            let Some(body) = saved[index].take() else {
                return Err(err);
            };
            if !self.retry_wait(retry, wait) {
                return Err(err);
            }
            let md5 = self.retry_single_verified_put(
                keys[index],
                body,
                &md5s[index],
                &content_md5s[index],
                retry,
            )?;
            outcomes[index] = Some(md5);
        }
        Ok(outcomes.into_iter().flatten().collect())
    }

    /// Starts a multipart upload of `key` and returns its upload id.
    pub fn multipart_create(&self, key: &str) -> Result<String, String> {
        let response = self.fos("POST", key, "uploads", Vec::new())?;
        if response.status != 200 {
            return Err(format!("multipart_create_http_{}", response.status));
        }
        xml_text(&response.body, "UploadId").ok_or_else(|| "multipart_create_no_id".into())
    }

    /// Uploads part `number` (from 1) and returns its `ETag`, which must be the part's MD5.
    pub fn multipart_part(
        &self,
        key: &str,
        upload_id: &str,
        number: u32,
        body: Vec<u8>,
    ) -> Result<String, String> {
        use base64::Engine;
        use md5::{Digest, Md5};
        let digest = Md5::digest(&body);
        let md5 = hex::encode(digest);
        let content_md5 = base64::engine::general_purpose::STANDARD.encode(digest);
        let query = format!("partNumber={number}&uploadId={}", encode(upload_id));
        let (response, etag) = self.runtime.admin_fos_etag(FosRequest {
            query: &query,
            body,
            timeout: request_timeout(FOS_TIMEOUT, self.runtime.admin_elapsed(self.started)),
            content_md5: Some(&content_md5),
            ..self.request("PUT", key)
        })?;
        if !(200..300).contains(&response.status) {
            if response.status == 404
                && xml_text(&response.body, "Code").as_deref() == Some("NoSuchUpload")
            {
                return Err("multipart_upload_missing".into());
            }
            return Err(format!("multipart_part_http_{}", response.status));
        }
        match etag.as_deref().and_then(normalize_etag) {
            Some(tag) if tag == md5 => Ok(md5),
            _ => Err("etag_mismatch".into()),
        }
    }

    /// Completes the upload from `etags`, part 1 first. Object storage can answer 200 with an
    /// error document, so the body is checked too. Returns the normalized strong `ETag` from the
    /// XML response body, or `None` when absent or weak.
    pub fn multipart_complete(
        &self,
        key: &str,
        upload_id: &str,
        etags: &[String],
    ) -> Result<Option<String>, String> {
        let mut body = String::from("<CompleteMultipartUpload>");
        for (index, etag) in etags.iter().enumerate() {
            body.push_str(&format!(
                "<Part><PartNumber>{}</PartNumber><ETag>\"{etag}\"</ETag></Part>",
                index + 1
            ));
        }
        body.push_str("</CompleteMultipartUpload>");
        let query = format!("uploadId={}", encode(upload_id));
        let response = self.fos("POST", key, &query, body.into_bytes())?;
        if response.status != 200 || xml_text(&response.body, "Code").is_some() {
            return Err(format!("multipart_complete_http_{}", response.status));
        }
        Ok(xml_text(&response.body, "ETag")
            .as_deref()
            .and_then(normalize_strong_etag))
    }

    pub fn multipart_abort(&self, key: &str, upload_id: &str) -> Result<(), String> {
        let query = format!("uploadId={}", encode(upload_id));
        let response = self.fos("DELETE", key, &query, Vec::new())?;
        match response.status {
            200..=299 | 404 => Ok(()),
            status => Err(format!("multipart_abort_http_{status}")),
        }
    }

    /// Spends `retry`'s spare call after waiting out `retry_after` (or [`RETRY_DELAY`]), unless
    /// none is left or the wait would end past its stop.
    pub(super) fn retry_wait(&self, retry: Option<&Retry>, retry_after: Option<Duration>) -> bool {
        let Some(retry) = retry.filter(|r| r.spare.get() > 0) else {
            return false;
        };
        let wait = retry_after.unwrap_or(RETRY_DELAY);
        if self.runtime.admin_elapsed(self.started) + wait >= retry.stop {
            return false;
        }
        retry.spare.set(retry.spare.get() - 1);
        retry.used.set(retry.used.get() + 1);
        if !wait.is_zero() {
            self.runtime.admin_wait(wait.as_millis() as u64);
        }
        true
    }

    /// Direct GET; `Ok(None)` is a missing object. On Wasm (`FastlyRuntime`), routes write-once
    /// object reads through the Front VCL CDN (`/fos/<service>/<key>`) when `cdn_key` is present.
    pub fn get_direct(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
        self.get_direct_with_reserve(key, limit, 0)
    }

    /// [`Self::get_direct`], allowing a transient retry only while at least `reserve` backend
    /// calls remain after it.
    pub fn get_direct_with_reserve(
        &self,
        key: &str,
        limit: usize,
        reserve: u32,
    ) -> Result<Option<Vec<u8>>, String> {
        let retry = (self.within_wall()
            && self.runtime.admin_remaining_calls() >= reserve.saturating_add(2))
        .then(|| Retry::new(1, WALL_STOP));
        #[cfg(target_arch = "wasm32")]
        {
            let cdn_key = self
                .runtime
                .secret("cdn_key")
                .map_err(|_| "cdn_key_unavailable".to_owned())?
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "cdn_key_missing".to_owned())?;
            match self.get_retrying(&cdn_key, key, limit, retry.as_ref()) {
                Ok(body) => Ok(body),
                Err(err) if err == "cdn_body_too_large" => Err("get_body_too_large".into()),
                Err(err) => Err(err),
            }
        }
        #[cfg(not(target_arch = "wasm32"))]
        loop {
            let can_retry = retry.as_ref().is_some_and(|r| r.spare.get() > 0);
            let timeout = self.attempt_timeout(can_retry, limit <= RETRYABLE_PAYLOAD_LIMIT);
            match self.fos_with_limit_timeout("GET", key, "", Vec::new(), limit, timeout) {
                Ok(response) => {
                    if transient_status(response.status, &response.body)
                        && self.retry_wait(retry.as_ref(), response.retry_after)
                    {
                        continue;
                    }
                    return get_answer(response, limit);
                }
                Err(err)
                    if crate::admin::transport::retryable_transport(&err)
                        && self.retry_wait(
                            retry.as_ref(),
                            (err == "backend_deadline").then_some(Duration::ZERO),
                        ) =>
                {
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Reads an object directly from FOS, bypassing the `/fos/` CDN cache.
    /// Use for mutable keys rewritten in place (e.g. `ngwaf_bots` daily summaries).
    pub fn get_uncached(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
        let response = self.fos_with_limit("GET", key, "", Vec::new(), limit)?;
        get_answer(response, limit)
    }

    /// Speculative reads sent alongside the first `(key, limit)`. Results keep request order;
    /// each sent request is one backend call. A speculative read whose answer was not read here
    /// answers [`PREFETCH_UNREAD`].
    pub fn get_direct_many_with_timeout(
        &self,
        requests: &[(String, usize)],
        ceiling: Duration,
    ) -> Vec<Result<Option<Vec<u8>>, String>> {
        if requests.is_empty() {
            return Vec::new();
        }
        #[cfg(target_arch = "wasm32")]
        {
            let cdn_key = match self
                .runtime
                .secret("cdn_key")
                .map_err(|_| "cdn_key_unavailable".to_owned())
                .and_then(|k| {
                    k.filter(|s| !s.is_empty())
                        .ok_or_else(|| "cdn_key_missing".to_owned())
                }) {
                Ok(key) => key,
                Err(err) => return requests.iter().map(|_| Err(err.clone())).collect(),
            };
            let timeout = request_timeout(ceiling, self.runtime.admin_elapsed(self.started));
            self.runtime
                .admin_cdn_get_many(&self.service.service_id, requests, &cdn_key, timeout)
                .into_iter()
                .map(|response| match response {
                    Ok(response) => get_answer(response, usize::MAX),
                    Err(err) if err == "cdn_body_too_large" => Err("get_body_too_large".into()),
                    Err(err) => Err(err),
                })
                .collect()
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            let Some((first, rest)) = requests.split_first() else {
                return Vec::new();
            };
            let abandoned = || Err(crate::shell::PREFETCH_UNREAD.to_owned());
            if !self.runtime.admin_fos_concurrent() {
                return std::iter::once(self.get_direct(&first.0, first.1))
                    .chain(rest.iter().map(|_| abandoned()))
                    .collect();
            }
            let timeout = request_timeout(ceiling, self.runtime.admin_elapsed(self.started));
            self.runtime
                .admin_fos_many(
                    requests
                        .iter()
                        .map(|(key, limit)| FosRequest {
                            timeout,
                            response_limit: *limit,
                            ..self.request("GET", key)
                        })
                        .collect(),
                )
                .into_iter()
                .zip(requests)
                .map(|(response, (_, limit))| get_answer(response?, *limit))
                .collect()
        }
    }

    pub fn exists(&self, key: &str) -> Result<bool, String> {
        let response = self.fos("HEAD", key, "", Vec::new())?;
        match response.status {
            200 => Ok(true),
            404 => Ok(false),
            status => Err(format!("head_http_{status}")),
        }
    }

    pub fn object_size(&self, key: &str) -> Result<Option<u64>, String> {
        let page = self.list(key, None, None, 1, None)?;
        Ok(page
            .objects
            .into_iter()
            .find(|obj| obj.key == key)
            .map(|obj| obj.size))
    }

    /// HEADs `key` and returns `(exists, normalized_strong_etag)`.
    pub fn head_etag(&self, key: &str) -> Result<(bool, Option<String>), String> {
        let (response, etag) = self.runtime.admin_fos_etag(FosRequest {
            timeout: request_timeout(FOS_TIMEOUT, self.runtime.admin_elapsed(self.started)),
            ..self.request("HEAD", key)
        })?;
        match response.status {
            200 => Ok((true, etag.as_deref().and_then(normalize_strong_etag))),
            404 => Ok((false, None)),
            status => Err(format!("head_http_{status}")),
        }
    }

    /// A missing object counts as deleted.
    pub fn delete(&self, key: &str) -> Result<(), String> {
        let response = self.fos("DELETE", key, "", Vec::new())?;
        if (200..300).contains(&response.status) || response.status == 404 {
            Ok(())
        } else {
            Err(format!("delete_http_{}", response.status))
        }
    }

    /// One `DeleteObjects` POST per 1,000 keys. A key the response neither confirms nor
    /// reports as an error counts as failed, so callers requeue it.
    pub fn delete_objects(&self, keys: &[String]) -> Result<DeleteResult, String> {
        let mut result = DeleteResult::default();
        for (index, chunk) in keys.chunks(DELETE_BATCH).enumerate() {
            let response = match self.fos("POST", "", "delete", delete_body(chunk)) {
                Ok(response) => response,
                Err(error) if index == 0 => return Err(error),
                Err(_) => {
                    result
                        .failed
                        .extend(keys[index * DELETE_BATCH..].iter().cloned());
                    break;
                }
            };
            let Some(answer) = self.delete_answer(chunk, &response) else {
                if index == 0 {
                    return Err(format!("delete_objects_http_{}", response.status));
                }
                result
                    .failed
                    .extend(keys[index * DELETE_BATCH..].iter().cloned());
                break;
            };
            result.deleted.extend(answer.deleted);
            result.failed.extend(answer.failed);
        }
        Ok(result)
    }

    /// One `DeleteObjects` POST per batch (at most [`DELETE_BATCH`] keys each), all in flight
    /// together where the runtime allows. Results keep batch order: a batch whose request failed
    /// or whose answer was not a readable 200 is an `Err`. Batches answered transiently (429,
    /// 5xx, `SlowDown`, or a retryable transport failure) are sent once more together after
    /// `retry`'s wait, while `reserve` calls would still be left over afterwards.
    pub fn delete_batches(
        &self,
        batches: &[&[String]],
        retry: Option<&Retry>,
        reserve: u32,
    ) -> Vec<Result<DeleteResult, String>> {
        let mut results: Vec<_> = self
            .delete_round(batches)
            .into_iter()
            .map(|sent| self.delete_settle(batches, sent))
            .collect();
        let again: Vec<usize> = (0..batches.len())
            .filter(|&i| results[i].as_ref().is_err_and(|failure| failure.again))
            .collect();
        let wait = again
            .iter()
            .filter_map(|&i| results[i].as_ref().err().and_then(|failure| failure.wait))
            .max();
        if !again.is_empty()
            && self.runtime.admin_remaining_calls() >= again.len() as u32 + reserve
            && self.retry_wait(retry, wait)
        {
            let resend: Vec<&[String]> = again.iter().map(|&i| batches[i]).collect();
            for (&i, (_, sent)) in again.iter().zip(self.delete_round(&resend)) {
                results[i] = self.delete_settle(batches, (i, sent));
            }
        }
        results
            .into_iter()
            .map(|result| result.map_err(|failure| failure.error))
            .collect()
    }

    /// Sends one round of `DeleteObjects` POSTs, concurrently when the runtime can.
    fn delete_round(
        &self,
        batches: &[&[String]],
    ) -> Vec<(usize, Result<crate::admin::FosResponse, String>)> {
        let timeout = request_timeout(FOS_TIMEOUT, self.runtime.admin_elapsed(self.started));
        self.runtime
            .admin_fos_many(
                batches
                    .iter()
                    .map(|batch| FosRequest {
                        query: "delete",
                        body: delete_body(batch),
                        timeout,
                        ..self.request("POST", "")
                    })
                    .collect(),
            )
            .into_iter()
            .enumerate()
            .collect()
    }

    /// One batch's answer, or why it failed.
    fn delete_settle(
        &self,
        batches: &[&[String]],
        (index, sent): (usize, Result<crate::admin::FosResponse, String>),
    ) -> Result<DeleteResult, DeleteFailure> {
        let response = sent.map_err(|error| DeleteFailure {
            again: crate::admin::transport::retryable_transport(&error),
            error,
            wait: None,
        })?;
        self.delete_answer(batches[index], &response)
            .ok_or_else(|| DeleteFailure {
                error: format!("delete_objects_http_{}", response.status),
                again: transient_status(response.status, &response.body),
                wait: response.retry_after,
            })
    }

    /// Which of `chunk` a `DeleteObjects` answer confirms; `None` unless it is a readable 200.
    /// A key the answer neither confirms nor reports as an error counts as failed.
    fn delete_answer(
        &self,
        chunk: &[String],
        response: &crate::admin::FosResponse,
    ) -> Option<DeleteResult> {
        let parsed = (response.status == 200)
            .then(|| std::str::from_utf8(&response.body).ok())
            .flatten()
            .and_then(|text| quick_xml::de::from_str::<DeleteResponse>(text).ok())?;
        let (mut confirmed, mut errored) = (
            std::collections::BTreeSet::new(),
            std::collections::BTreeSet::new(),
        );
        for item in parsed.items {
            match item {
                DeleteItem::Deleted(k) => confirmed.insert(k.key),
                DeleteItem::Error(k) => errored.insert(k.key),
                DeleteItem::Other => continue,
            };
        }
        let mut result = DeleteResult::default();
        for key in chunk {
            if confirmed.contains(key) && !errored.contains(key) {
                result.deleted.push(key.clone());
            } else {
                result.failed.push(key.clone());
            }
        }
        if let Some(usage) = self.runtime.usage_agg() {
            usage.record_deleted(&result.deleted);
        }
        Some(result)
    }

    /// `Ok(None)` is a missing object. Every read goes through the CDN path.
    pub fn get(&self, cdn_key: &str, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
        self.get_retrying(cdn_key, key, limit, None)
    }

    pub fn range(
        &self,
        cdn_key: &str,
        key: &str,
        start: u64,
        length: usize,
    ) -> Result<Vec<u8>, String> {
        let end = start
            .checked_add(length as u64)
            .and_then(|end| end.checked_sub(1))
            .ok_or("compact_range_invalid")?;
        let response = self.runtime.admin_cdn_read(
            &self.service.service_id,
            key,
            cdn_key,
            length,
            request_timeout(FOS_TIMEOUT, self.runtime.admin_elapsed(self.started)),
            Some((start, end)),
        )?;
        if response.status != 206 {
            return Err(format!("get_http_{}", response.status));
        }
        if response.body.len() != length {
            return Err("compact_range_invalid_response".into());
        }
        Ok(response.body)
    }

    /// [`Self::get`], sent once more after a transient answer while `retry` has a spare call.
    pub fn get_retrying(
        &self,
        cdn_key: &str,
        key: &str,
        limit: usize,
        retry: Option<&Retry>,
    ) -> Result<Option<Vec<u8>>, String> {
        let send = |can_retry: bool| {
            self.runtime.admin_cdn_get(
                &self.service.service_id,
                key,
                cdn_key,
                limit,
                self.attempt_timeout(can_retry, limit <= RETRYABLE_PAYLOAD_LIMIT),
            )
        };
        loop {
            let can_retry = retry.is_some_and(|r| r.spare.get() > 0);
            match send(can_retry) {
                Ok(response) => {
                    if transient_status(response.status, &response.body)
                        && self.retry_wait(retry, response.retry_after)
                    {
                        continue;
                    }
                    return get_answer(response, usize::MAX);
                }
                Err(err)
                    if crate::admin::transport::retryable_transport(&err)
                        && self.retry_wait(
                            retry,
                            (err == "backend_deadline").then_some(Duration::ZERO),
                        ) =>
                {
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::{FosResponse, Record};
    use serde_json::{json, Value};

    struct ScriptedRt;

    fn answer(key: &str) -> Result<FosResponse, String> {
        let (status, len) = key.split_once(':').unwrap();
        Ok(FosResponse {
            status: status.parse().unwrap(),
            body: vec![7; len.parse().unwrap()],
            cdn_cache: None,
            retry_after: None,
        })
    }

    impl crate::setup::SetupStores for ScriptedRt {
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

    impl Runtime for ScriptedRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            1_800_000_000
        }
        fn checks(&self, _: bool) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn versions(&self) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn compute_service_id(&self) -> Option<String> {
            None
        }
        fn compute_service_version(&self) -> Option<String> {
            None
        }
        fn admin_get(&self, _: &str) -> Result<Option<Record>, String> {
            Ok(None)
        }
        fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
            Ok(true)
        }
        fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
            answer(request.key)
        }
        fn admin_fos_concurrent(&self) -> bool {
            true
        }
        fn admin_cdn_get(
            &self,
            _: &str,
            key: &str,
            _: &str,
            _: usize,
            _: Duration,
        ) -> Result<FosResponse, String> {
            answer(key)
        }
    }

    fn service() -> Service {
        serde_json::from_value(json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "b", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null
        }))
        .unwrap()
    }

    #[test]
    fn get_answers_map_status_and_size_the_same_way_on_every_read_path() {
        let rt = ScriptedRt;
        let service = service();
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let limited = [
            ("200:3", Ok(Some(vec![7; 3]))),
            ("200:4", Ok(Some(vec![7; 4]))),
            ("200:5", Err("get_body_too_large".to_owned())),
            ("200:0", Ok(Some(Vec::new()))),
            ("404:2", Ok(None)),
            ("206:1", Err("get_http_206".to_owned())),
            ("403:0", Err("get_http_403".to_owned())),
        ];
        for (key, expected) in &limited {
            assert_eq!(&store.get_uncached(key, 4), expected, "uncached {key}");
            assert_eq!(&store.get_direct(key, 4), expected, "direct {key}");
        }
        let requests: Vec<(String, usize)> = limited
            .iter()
            .map(|(key, _)| ((*key).to_owned(), 4))
            .collect();
        let many = store.get_direct_many_with_timeout(&requests, Duration::from_secs(5));
        let expected: Vec<_> = limited.iter().map(|(_, e)| e.clone()).collect();
        assert_eq!(many, expected);

        let unlimited = [
            ("200:5", Ok(Some(vec![7; 5]))),
            ("404:2", Ok(None)),
            ("206:1", Err("get_http_206".to_owned())),
            ("403:0", Err("get_http_403".to_owned())),
        ];
        for (key, expected) in unlimited {
            assert_eq!(
                store.get_retrying("cdn", key, 4, None),
                expected,
                "cdn {key}"
            );
        }
    }

    #[test]
    fn get_direct_with_reserve_skips_retry_below_reserve_floor() {
        struct ReserveRt {
            remaining: Cell<u32>,
            calls: Cell<u32>,
        }
        impl crate::setup::SetupStores for ReserveRt {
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
        impl Runtime for ReserveRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn now(&self) -> u64 {
                1_800_000_000
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_wait(&self, _: u64) {}
            fn admin_fos(&self, _: FosRequest<'_>) -> Result<FosResponse, String> {
                let left = self.remaining.get().checked_sub(1).expect("call budget");
                self.remaining.set(left);
                let n = self.calls.get() + 1;
                self.calls.set(n);
                Ok(if n == 1 {
                    FosResponse {
                        status: 503,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    }
                } else {
                    FosResponse {
                        status: 200,
                        body: b"ok".to_vec(),
                        cdn_cache: None,
                        retry_after: None,
                    }
                })
            }
        }

        let service = service();
        let make = |remaining: u32| ReserveRt {
            remaining: Cell::new(remaining),
            calls: Cell::new(0),
        };
        fn store_for<'a>(rt: &'a ReserveRt, svc: &'a Service) -> Store<'a, ReserveRt> {
            Store {
                runtime: rt,
                service: svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            }
        }

        // 12 calls with reserve=11 cannot afford a retry (needs reserve + 2 = 13).
        let rt_low = make(12);
        assert_eq!(
            store_for(&rt_low, &service).get_direct_with_reserve("k", 16, 11),
            Err("get_http_503".to_owned())
        );
        assert_eq!(rt_low.calls.get(), 1);
        assert_eq!(rt_low.remaining.get(), 11);

        // 13 calls with reserve=11 retries once and preserves the 11 reserved calls.
        let rt_ok = make(13);
        assert_eq!(
            store_for(&rt_ok, &service).get_direct_with_reserve("k", 16, 11),
            Ok(Some(b"ok".to_vec()))
        );
        assert_eq!(rt_ok.calls.get(), 2);
        assert_eq!(rt_ok.remaining.get(), 11);

        // Default get_direct uses reserve=0 and retries with 2 calls remaining.
        let rt_default = make(2);
        assert_eq!(
            store_for(&rt_default, &service).get_direct("k", 16),
            Ok(Some(b"ok".to_vec()))
        );
        assert_eq!(rt_default.calls.get(), 2);
        assert_eq!(rt_default.remaining.get(), 0);
    }

    #[test]
    fn put_verified_retrying_caps_clone_at_put_limit_without_empty_retry() {
        use md5::{Digest, Md5};
        use std::cell::RefCell;

        struct PutRetryRt {
            bodies: RefCell<Vec<Vec<u8>>>,
        }
        impl crate::setup::SetupStores for PutRetryRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(false)
            }
        }
        impl Runtime for PutRetryRt {
            fn now(&self) -> u64 {
                0
            }
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_wait(&self, _: u64) {}
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                let md5 = hex::encode(Md5::digest(&request.body));
                let mut bodies = self.bodies.borrow_mut();
                bodies.push(request.body);
                if bodies.len() == 1 {
                    Ok((
                        FosResponse {
                            status: 503,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        },
                        None,
                    ))
                } else {
                    Ok((
                        FosResponse {
                            status: 200,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        },
                        Some(format!("\"{md5}\"")),
                    ))
                }
            }
        }

        let svc = service();
        let rt_large = PutRetryRt {
            bodies: RefCell::new(Vec::new()),
        };
        let store_large = Store {
            runtime: &rt_large,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let retry_large = Retry::new(1, WALL_STOP);
        let large = vec![7u8; RETRYABLE_PUT_PAYLOAD_LIMIT + 1];
        assert_eq!(
            store_large.put_verified_retrying("large.parquet", large, Some(&retry_large)),
            Err("put_http_503".to_owned())
        );
        assert_eq!(rt_large.bodies.borrow().len(), 1);
        assert_eq!(retry_large.used(), 0);

        let rt_small = PutRetryRt {
            bodies: RefCell::new(Vec::new()),
        };
        let store_small = Store {
            runtime: &rt_small,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let retry_small = Retry::new(1, WALL_STOP);
        let small = b"retry-me".to_vec();
        let expected_md5 = hex::encode(Md5::digest(&small));
        assert_eq!(
            store_small.put_verified_retrying("small.json", small.clone(), Some(&retry_small)),
            Ok(expected_md5)
        );
        assert_eq!(*rt_small.bodies.borrow(), vec![small.clone(), small]);
        assert_eq!(retry_small.used(), 1);
    }

    #[test]
    fn list_many_dispatches_one_round_and_preserves_order_and_errors() {
        use std::cell::RefCell;

        struct ListManyRt {
            batches: RefCell<Vec<Vec<String>>>,
        }
        impl crate::setup::SetupStores for ListManyRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(false)
            }
        }
        impl Runtime for ListManyRt {
            fn now(&self) -> u64 {
                0
            }
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_fos_concurrent(&self) -> bool {
                true
            }
            fn admin_fos_many(
                &self,
                requests: Vec<FosRequest<'_>>,
            ) -> Vec<Result<FosResponse, String>> {
                let prefixes: Vec<String> = requests
                    .iter()
                    .map(|req| {
                        url::form_urlencoded::parse(req.query.as_bytes())
                            .find(|(k, _)| k == "prefix")
                            .map(|(_, v)| v.into_owned())
                            .unwrap_or_default()
                    })
                    .collect();
                let out = prefixes
                    .iter()
                    .map(|prefix| match prefix.as_str() {
                        "d0/" => Ok(FosResponse {
                            status: 200,
                            body: br#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>d0/a</Key><Size>1</Size></Contents></ListBucketResult>"#.to_vec(),
                            cdn_cache: None,
                            retry_after: None,
                        }),
                        "d1/" => Ok(FosResponse {
                            status: 503,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        }),
                        _ => Ok(FosResponse {
                            status: 200,
                            body: br#"<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>tok</NextContinuationToken><Contents><Key>d2/b</Key><Size>2</Size></Contents></ListBucketResult>"#.to_vec(),
                            cdn_cache: None,
                            retry_after: None,
                        }),
                    })
                    .collect();
                self.batches.borrow_mut().push(prefixes);
                out
            }
        }

        let rt = ListManyRt {
            batches: RefCell::new(Vec::new()),
        };
        let svc = service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        assert!(store.list_many(&[]).is_empty());
        assert!(rt.batches.borrow().is_empty());

        let reqs = [
            ListRequest {
                prefix: "d0/",
                start_after: None,
                token: None,
                max_keys: 1000,
                delimiter: None,
            },
            ListRequest {
                prefix: "d1/",
                start_after: None,
                token: None,
                max_keys: 1000,
                delimiter: None,
            },
            ListRequest {
                prefix: "d2/",
                start_after: None,
                token: None,
                max_keys: 1000,
                delimiter: None,
            },
        ];
        let results = store.list_many(&reqs);
        assert_eq!(*rt.batches.borrow(), vec![vec!["d0/", "d1/", "d2/"]]);
        let p0 = results[0].as_ref().unwrap();
        assert_eq!(p0.objects.len(), 1);
        assert_eq!(p0.objects[0].key, "d0/a");
        assert_eq!(p0.next_token, None);
        assert_eq!(results[1].as_ref().unwrap_err(), "list_http_503");
        let p2 = results[2].as_ref().unwrap();
        assert_eq!(p2.objects[0].key, "d2/b");
        assert_eq!(p2.next_token.as_deref(), Some("tok"));
    }

    #[test]
    fn put_verified_many_retrying_preserves_etags_and_retries_only_failed_entry() {
        use md5::{Digest, Md5};
        use std::cell::RefCell;

        struct PutManyRt {
            many_batches: RefCell<Vec<Vec<String>>>,
            single_calls: RefCell<Vec<String>>,
            fail_many: RefCell<Vec<(String, u16)>>,
        }
        impl crate::setup::SetupStores for PutManyRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(false)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(false)
            }
        }
        impl Runtime for PutManyRt {
            fn now(&self) -> u64 {
                0
            }
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_wait(&self, _: u64) {}
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                self.single_calls.borrow_mut().push(request.key.to_owned());
                let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
                Ok((
                    FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    },
                    Some(etag),
                ))
            }
            fn admin_fos_etag_many(
                &self,
                requests: Vec<FosRequest<'_>>,
            ) -> Vec<Result<(FosResponse, Option<String>), String>> {
                self.many_batches
                    .borrow_mut()
                    .push(requests.iter().map(|r| r.key.to_owned()).collect());
                let fails = self.fail_many.borrow();
                requests
                    .into_iter()
                    .map(|req| {
                        if let Some((_, status)) = fails.iter().find(|(k, _)| k == req.key) {
                            return Ok((
                                FosResponse {
                                    status: *status,
                                    body: Vec::new(),
                                    cdn_cache: None,
                                    retry_after: None,
                                },
                                None,
                            ));
                        }
                        let etag = format!("\"{}\"", hex::encode(Md5::digest(&req.body)));
                        Ok((
                            FosResponse {
                                status: 200,
                                body: Vec::new(),
                                cdn_cache: None,
                                retry_after: None,
                            },
                            Some(etag),
                        ))
                    })
                    .collect()
            }
        }

        let svc = service();
        let b0 = b"summary-bytes".to_vec();
        let b1 = b"cmcd-bytes".to_vec();
        let e0 = hex::encode(Md5::digest(&b0));
        let e1 = hex::encode(Md5::digest(&b1));

        let rt = PutManyRt {
            many_batches: RefCell::new(Vec::new()),
            single_calls: RefCell::new(Vec::new()),
            fail_many: RefCell::new(vec![("cmcd.parquet".into(), 503)]),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let retry = Retry::new(1, WALL_STOP);
        let got = store
            .put_verified_many_retrying(
                vec![("sum.parquet", b0.clone()), ("cmcd.parquet", b1.clone())],
                Some(&retry),
            )
            .unwrap();
        assert_eq!(got, vec![e0, e1]);
        assert_eq!(
            *rt.many_batches.borrow(),
            vec![vec!["sum.parquet".to_owned(), "cmcd.parquet".to_owned()]]
        );
        assert_eq!(*rt.single_calls.borrow(), vec!["cmcd.parquet".to_owned()]);
        assert_eq!(retry.used(), 1);

        let rt_hard = PutManyRt {
            many_batches: RefCell::new(Vec::new()),
            single_calls: RefCell::new(Vec::new()),
            fail_many: RefCell::new(vec![
                ("sum.parquet".into(), 403),
                ("cmcd.parquet".into(), 503),
            ]),
        };
        let store_hard = Store {
            runtime: &rt_hard,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let retry_hard = Retry::new(1, WALL_STOP);
        assert_eq!(
            store_hard.put_verified_many_retrying(
                vec![("sum.parquet", b0), ("cmcd.parquet", b1)],
                Some(&retry_hard),
            ),
            Err("put_http_403".to_owned())
        );
        assert!(rt_hard.single_calls.borrow().is_empty());
        assert_eq!(retry_hard.used(), 0);
    }

    #[test]
    fn normalize_strong_etag_handles_single_multipart_quotes_and_rejects_weak_or_bad() {
        let md5 = "0123456789abcdef0123456789abcdef";
        let upper = "0123456789ABCDEF0123456789ABCDEF";
        assert_eq!(normalize_strong_etag(md5), Some(md5.into()));
        assert_eq!(
            normalize_strong_etag(&format!("\"{upper}\"")),
            Some(md5.into())
        );
        assert_eq!(
            normalize_strong_etag(&format!(" \"{upper}-12\" ")),
            Some(format!("{md5}-12"))
        );
        assert_eq!(
            normalize_strong_etag(&format!("{md5}-10000")),
            Some(format!("{md5}-10000"))
        );
        for bad in [
            "",
            &format!("W/\"{md5}\""),
            &format!("w/\"{md5}-2\""),
            &format!("\"{md5}"),
            &format!("{md5}-0"),
            &format!("{md5}-02"),
            &format!("{md5}-10001"),
            &format!("{md5}-abc"),
            "not-hex",
        ] {
            assert_eq!(normalize_strong_etag(bad), None, "expected None for {bad}");
        }
    }
}
