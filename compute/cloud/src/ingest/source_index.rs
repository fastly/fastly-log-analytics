use super::{raw_key_minute, raw_prefix, scope, storage::Store};
use crate::{admin::Record, http, shell::Runtime};
use compute_common::crypto::sha256_hex;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum SourceIndexError {
    Pending,
    BaseMismatch,
    Stale,
    Other(String),
}

impl From<&str> for SourceIndexError {
    fn from(message: &str) -> Self {
        Self::Other(message.to_owned())
    }
}

impl From<String> for SourceIndexError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl std::fmt::Display for SourceIndexError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pending => formatter.write_str("source_index_pending"),
            Self::BaseMismatch => formatter.write_str("source_index_base_mismatch"),
            Self::Stale => formatter.write_str("source_index_stale"),
            Self::Other(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for SourceIndexError {}

pub(crate) const LIMIT: usize = 512 * 1024;
const INLINE_LEAF_MAX_BYTES: usize = 8_192;
const INLINE_HOUR_MAX_BYTES: usize = 32_768;
const INLINE_DAY_MAX_BYTES: usize = 36_864;
const PREPARING: &str = "ingest:source_index_preparing";
const GROUPS_PER_STEP: usize = 24;
const FIELD: &str = "raw_sources";
const WORK_VCPU_MS: u64 = 120;
const REQUEST_LIMIT: usize = 2 * LIMIT;
const CACHE_TTL: Duration = Duration::from_secs(3600);
const CACHE_OPS_RESERVE: u32 = 4;

#[derive(Serialize, Deserialize)]
struct Request {
    maintenance: String,
    service_id: String,
    region: String,
    bucket: String,
    prefix: String,
    plan_id: String,
    attempt: u32,
    base_generation: Option<String>,
    base_identity: String,
    #[serde(default)]
    root: Value,
    keys: Vec<String>,
    stop_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    log_retention_days: Option<u32>,
}

struct HashWriter(Sha256);

impl std::io::Write for HashWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.update(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn json_sha256<T: Serialize + ?Sized>(value: &T) -> Result<String, SourceIndexError> {
    let mut writer = HashWriter(Sha256::new());
    serde_json::to_writer(&mut writer, value).map_err(|e| e.to_string())?;
    Ok(hex::encode(writer.0.finalize()))
}

fn root_identity(root: &Value) -> Result<String, SourceIndexError> {
    json_sha256(root)
}

pub(super) fn prepare_remote<R: Runtime>(
    store: &Store<'_, R>,
    value: &Value,
    watermark: Option<&Record>,
    plan: &super::coordinator::Plan,
    reserve: u32,
    observed: impl FnOnce(&Result<Value, String>),
) -> Result<Value, SourceIndexError> {
    let remaining =
        super::coordinator::DRAIN_AT.saturating_sub(store.runtime.admin_elapsed(store.started));
    if store.runtime.admin_remaining_calls() < reserve + 3 || remaining < Duration::from_secs(2) {
        return Err(SourceIndexError::Pending);
    }
    let root = watermark
        .map(|record| record.value.clone())
        .unwrap_or(Value::Null);
    let request = Request {
        maintenance: "source_index".into(),
        service_id: store.service.service_id.clone(),
        region: store.service.fos_region.clone(),
        bucket: store.service.fos_bucket.clone(),
        prefix: scope(store.service),
        plan_id: plan.plan_id.clone(),
        attempt: plan.attempt,
        base_generation: watermark.map(|record| record.generation.clone()),
        base_identity: root_identity(&root)?,
        // Worker loads WATERMARK_KEY directly and verifies base_generation + base_identity;
        // omit the full watermark payload here so large watermarks never trip REQUEST_LIMIT.
        root: Value::Null,
        keys: plan.raw_keys.clone(),
        stop_ms: remaining.saturating_sub(Duration::from_secs(1)).as_millis() as u64,
        log_retention_days: Some(store.service.log_retention_days),
    };
    let body = serde_json::to_value(&request).map_err(|e| e.to_string())?;
    if super::coordinator::json_len_bytes(&body) > REQUEST_LIMIT {
        return Err("source_index_capacity".into());
    }
    let replies = store
        .runtime
        .worker_dispatch(&[(super::worker::PATH.into(), body)], remaining);
    let reply = replies
        .into_iter()
        .next()
        .unwrap_or_else(|| Err("source_index_pending".into()));
    observed(&reply);
    let reply = reply.map_err(|_| SourceIndexError::Pending)?;
    if reply["plan_id"] != request.plan_id
        || reply["attempt"] != request.attempt
        || reply["service_id"] != request.service_id
        || reply["bucket"] != request.bucket
        || reply["prefix"] != request.prefix
        || reply["base_generation"]
            != serde_json::to_value(&request.base_generation).map_err(|e| e.to_string())?
        || reply["base_identity"] != request.base_identity
    {
        return Err("source_index_reply_invalid".into());
    }
    match reply["status"].as_str() {
        Some("stale") if reply["noop_reason"] == "source_index_base_mismatch" => {
            return Err(SourceIndexError::BaseMismatch);
        }
        Some("pending" | "stale") => return Err(SourceIndexError::Pending),
        Some("ok") => {}
        Some("error") => return Err("source_index_worker_failed".into()),
        _ => return Err("source_index_reply_invalid".into()),
    }
    let mut indexed = value.clone();
    indexed[FIELD] = reply[FIELD].clone();
    roots(&indexed)?;
    Ok(indexed)
}

pub(crate) fn handle_authorized_worker<R: Runtime>(
    runtime: &R,
    request: &http::Request,
    started: Instant,
) -> http::Response {
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller("cron:source_index");
    }
    let deny = || http::Response::new(400, "Invalid request").private();
    if request.body.len() > REQUEST_LIMIT {
        return deny();
    }
    let Ok(input) = request.json::<Request>() else {
        return deny();
    };
    let prefix = format!("{}raw/request/", input.prefix);
    if input.maintenance != "source_index"
        || input.service_id.is_empty()
        || input.service_id.len() > 64
        || !input.service_id.bytes().all(|b| b.is_ascii_alphanumeric())
        || !crate::catalog::is_valid_fos_region(input.region.as_str())
        || !crate::admin::valid_bucket(&input.bucket)
        || !super::retention::safe_scope(&input.prefix)
        || input.plan_id.len() != 12
        || !input.plan_id.bytes().all(|b| b.is_ascii_hexdigit())
        || input.attempt == 0
        || input.keys.is_empty()
        || input.keys.len() > super::SWEEP_LISTS * super::LIST_PAGE
        || input.keys.iter().any(|key| {
            key.len() > 1024
                || !key.starts_with(&prefix)
                || !super::is_raw_key(key)
                || key.contains("//")
                || key.chars().any(char::is_control)
                || key.split('/').any(|part| part == "." || part == "..")
        })
        || input.keys.windows(2).any(|pair| pair[0] >= pair[1])
        || input.stop_ms == 0
        || input.stop_ms > super::coordinator::DRAIN_AT.as_millis() as u64
        || input.log_retention_days.is_some_and(|days| days > 3_650)
        || (!input.root.is_null()
            && root_identity(&input.root).ok().as_deref() != Some(input.base_identity.as_str()))
    {
        return deny();
    }
    let before = runtime.admin_remaining_calls();
    let result = (|| -> Result<Value, SourceIndexError> {
        let mut current = runtime.admin_get(super::WATERMARK_KEY)?;
        let matches_base = |record: &Option<Record>| -> Result<bool, SourceIndexError> {
            let generation = record.as_ref().map(|r| &r.generation);
            let root = record
                .as_ref()
                .map(|r| r.value.clone())
                .unwrap_or(Value::Null);
            Ok(generation == input.base_generation.as_ref()
                && root_identity(&root)? == input.base_identity)
        };
        if !matches_base(&current)? {
            let mut refreshed = None;
            if runtime.admin_remaining_calls() > 2 {
                if let Ok(Some(token)) = runtime.secret("fastly_token") {
                    if !token.is_empty() {
                        if let Ok(fresh) = runtime.admin_get_fresh_with_local(
                            super::WATERMARK_KEY,
                            &token,
                            Some(current),
                        ) {
                            refreshed = Some(fresh);
                        }
                    }
                }
            }
            let Some(fresh) = refreshed else {
                return Err(SourceIndexError::BaseMismatch);
            };
            current = fresh;
            if !matches_base(&current)? {
                return Err(SourceIndexError::BaseMismatch);
            }
        }
        let root = current
            .as_ref()
            .map(|record| record.value.clone())
            .unwrap_or(Value::Null);
        let plan = runtime.admin_get(super::PLAN_KEY)?;
        if plan.as_ref().is_none_or(|record| {
            record.value["plan_id"] != input.plan_id
                || record.value["attempt"] != input.attempt
                || !record.value["abandoning"].is_null()
                || record.value["raw_keys"] != json!(input.keys)
        }) {
            return Err(SourceIndexError::Stale);
        }
        let service = super::worker::worker_service(
            &input.service_id,
            &input.region,
            &input.bucket,
            &input.prefix,
        )?;
        let (access_key, secret_key) =
            crate::admin::fos_credentials(runtime, &service).ok_or("missing_fos_credentials")?;
        let store = Store {
            runtime,
            service: &service,
            access_key,
            secret_key,
            started,
            vcpu_start: 0,
        };
        prepare(
            &store,
            &root,
            &input.plan_id,
            &input.keys,
            2,
            Duration::from_millis(input.stop_ms),
            input.attempt == 1,
            input.log_retention_days,
        )
    })();
    let mut reply = json!({
        "plan_id": input.plan_id, "attempt": input.attempt,
        "service_id": input.service_id, "bucket": input.bucket, "prefix": input.prefix,
        "base_generation": input.base_generation, "base_identity": input.base_identity,
        "calls": before.saturating_sub(runtime.admin_remaining_calls()),
        "kv_ops": runtime.kv_ops(),
        "duration_ms": started.elapsed().as_millis() as u64,
        "heap_mib": runtime.heap_mib(),
    });
    match result {
        Ok(indexed) => {
            reply["status"] = "ok".into();
            reply[FIELD] = indexed[FIELD].clone();
        }
        Err(SourceIndexError::Pending) => reply["status"] = "pending".into(),
        Err(err @ SourceIndexError::BaseMismatch) => {
            reply["status"] = "stale".into();
            reply["noop_reason"] = err.to_string().into();
        }
        Err(SourceIndexError::Stale) => reply["status"] = "stale".into(),
        Err(_) => reply["status"] = "error".into(),
    }
    if let Some(usage) = runtime.usage_agg() {
        reply["usage"] = usage
            .drain_rows(&crate::auth::settings::UsageLogging::default())
            .into();
    }
    let metrics = crate::telemetry::execution::ExecutionMetrics::snapshot(runtime, started);
    reply["vcpu_ms"] = metrics.vcpu_ms.into();
    reply["execution_metrics"] = json!(metrics);
    http::Response::json(200, &reply)
}

type Directory = BTreeMap<i64, HourNode>;
type Days = BTreeMap<i64, DayNode>;
type Hour = BTreeMap<i64, Vec<Page>>;

#[derive(Clone, Serialize)]
#[serde(untagged)]
enum DayNode {
    Key(String),
    Inline(Directory),
}

#[derive(Clone, Serialize)]
#[serde(untagged)]
enum HourNode {
    Key(String),
    Inline(Hour),
}

fn deserialize_key_or_i64_map<'de, D, V, T>(
    deserializer: D,
    on_key: fn(String) -> T,
    on_map: fn(BTreeMap<i64, V>) -> T,
) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    V: Deserialize<'de>,
{
    struct KeyOrMap<V, T>(
        std::marker::PhantomData<V>,
        fn(String) -> T,
        fn(BTreeMap<i64, V>) -> T,
    );

    impl<'de, V, T> serde::de::Visitor<'de> for KeyOrMap<V, T>
    where
        V: Deserialize<'de>,
    {
        type Value = T;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a receipt key string or an integer-keyed map")
        }

        fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
            Ok((self.1)(value.to_owned()))
        }

        fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Self::Value, E> {
            Ok((self.1)(value))
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut out = BTreeMap::new();
            while let Some((k, v)) = map.next_entry::<String, V>()? {
                let parsed = k.parse::<i64>().map_err(serde::de::Error::custom)?;
                out.insert(parsed, v);
            }
            Ok((self.2)(out))
        }
    }

    deserializer.deserialize_any(KeyOrMap(std::marker::PhantomData, on_key, on_map))
}

impl<'de> Deserialize<'de> for DayNode {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_key_or_i64_map(deserializer, Self::Key, Self::Inline)
    }
}

impl<'de> Deserialize<'de> for HourNode {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_key_or_i64_map(deserializer, Self::Key, Self::Inline)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PageKey {
    through: String,
    key: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PageInline {
    through: String,
    keys: BTreeSet<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum Page {
    Key(PageKey),
    Inline(PageInline),
}

impl Page {
    fn through(&self) -> &str {
        match self {
            Self::Key(p) => &p.through,
            Self::Inline(p) => &p.through,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Preparing {
    identity: String,
    days: Days,
    done: usize,
}

fn roots(root: &Value) -> Result<Days, String> {
    if root[FIELD].is_null() {
        return Ok(Days::new());
    }
    Deserialize::deserialize(&root[FIELD]).map_err(|_| "source_index_invalid".into())
}

pub(crate) fn validate_raw_sources(
    value: &Value,
    scope_prefix: &str,
    source_prefix: &str,
    safe_source: impl Fn(&str, &str) -> bool,
) -> Result<(), String> {
    let days: Days =
        Deserialize::deserialize(value).map_err(|_| "source_index_invalid".to_owned())?;
    let raw = format!("{scope_prefix}raw/request/");
    let validate_page = |page: &Page| -> Result<(), String> {
        match page {
            Page::Key(PageKey { through, key }) => {
                if !(safe_source(key, source_prefix)
                    && through.starts_with(&raw)
                    && super::retention::safe_key(through, scope_prefix))
                {
                    return Err("source_index_invalid".into());
                }
            }
            Page::Inline(PageInline { through, keys }) => {
                if keys.is_empty()
                    || keys.last().map(String::as_str) != Some(through.as_str())
                    || !keys.iter().all(|k| {
                        k.starts_with(&raw)
                            && super::is_raw_key(k)
                            && super::retention::safe_key(k, scope_prefix)
                    })
                {
                    return Err("source_index_invalid".into());
                }
            }
        }
        Ok(())
    };
    let validate_hour = |node: &HourNode| -> Result<(), String> {
        match node {
            HourNode::Key(key) => {
                if !safe_source(key, source_prefix) {
                    return Err("source_index_invalid".into());
                }
            }
            HourNode::Inline(minutes) => {
                for pages in minutes.values() {
                    for page in pages {
                        validate_page(page)?;
                    }
                }
            }
        }
        Ok(())
    };
    for node in days.values() {
        match node {
            DayNode::Key(key) => {
                if !safe_source(key, source_prefix) {
                    return Err("source_index_invalid".into());
                }
            }
            DayNode::Inline(dir) => {
                for hour in dir.values() {
                    validate_hour(hour)?;
                }
            }
        }
    }
    Ok(())
}

fn source_cache_key(service: &crate::admin::Service, key: &str) -> String {
    let digest =
        sha256_hex(format!("{}\0{}\0{key}", service.service_id, service.fos_bucket).as_bytes());
    format!("fla:src-idx:v1:{digest}")
}

fn source_cache_surrogate(service_id: &str) -> String {
    format!("fla-src-idx-{service_id}")
}

fn read_object<T: DeserializeOwned, R: Runtime>(
    store: &Store<'_, R>,
    key: &str,
    use_cache: bool,
) -> Result<T, String> {
    let prefix = format!("{}processed/_sources/", scope(store.service));
    if !key.starts_with(&prefix) {
        return Err("source_index_scope".into());
    }
    let cache_key = (use_cache && store.service.data_reset.is_none())
        .then(|| source_cache_key(store.service, key));
    if let Some(cache_key) = cache_key.as_deref() {
        if crate::shell::cache_ops_remaining(store.runtime) > CACHE_OPS_RESERVE {
            if let Ok(Some((body, _))) = store.runtime.core_cache_lookup(cache_key) {
                if body.len() <= LIMIT {
                    if let Ok(value) = serde_json::from_slice::<T>(&body) {
                        return Ok(value);
                    }
                }
            }
        }
    }
    let bytes = store
        .get_direct(key, LIMIT)?
        .ok_or("source_index_not_visible")?;
    let value: T = serde_json::from_slice(&bytes).map_err(|_| "source_index_invalid".to_owned())?;
    if let Some(cache_key) = cache_key.as_deref() {
        if crate::shell::cache_ops_remaining(store.runtime) > CACHE_OPS_RESERVE {
            let surrogate = source_cache_surrogate(&store.service.service_id);
            let _ = store.runtime.core_cache_put(
                cache_key,
                &[surrogate.as_str()],
                CACHE_TTL,
                bytes,
                Vec::new(),
            );
        }
    }
    Ok(value)
}

fn read<T: DeserializeOwned, R: Runtime>(store: &Store<'_, R>, key: &str) -> Result<T, String> {
    read_object(store, key, false)
}

fn read_cached<T: DeserializeOwned, R: Runtime>(
    store: &Store<'_, R>,
    key: &str,
) -> Result<T, String> {
    read_object(store, key, true)
}

fn put_json_bytes<R: Runtime>(store: &Store<'_, R>, body: Vec<u8>) -> Result<String, String> {
    if body.len() > LIMIT {
        return Err("source_index_capacity".into());
    }
    let digest = sha256_hex(&body);
    let key = format!("{}processed/_sources/{digest}.json", scope(store.service));
    store.put_verified(&key, body)?;
    Ok(key)
}

fn put<T: Serialize, R: Runtime>(store: &Store<'_, R>, value: &T) -> Result<String, String> {
    let body = serde_json::to_vec(value).map_err(|e| e.to_string())?;
    put_json_bytes(store, body)
}

fn resolve_day<R: Runtime>(
    store: &Store<'_, R>,
    node: Option<&DayNode>,
    use_cache: bool,
) -> Result<Directory, String> {
    match node {
        None => Ok(Directory::new()),
        Some(DayNode::Inline(dir)) => Ok(dir.clone()),
        Some(DayNode::Key(key)) => read_object(store, key, use_cache),
    }
}

fn resolve_hour<R: Runtime>(
    store: &Store<'_, R>,
    node: Option<&HourNode>,
    use_cache: bool,
) -> Result<Hour, String> {
    match node {
        None => Ok(Hour::new()),
        Some(HourNode::Inline(hour)) => Ok(hour.clone()),
        Some(HourNode::Key(key)) => read_object(store, key, use_cache),
    }
}

fn store_page<R: Runtime>(store: &Store<'_, R>, entries: BTreeSet<String>) -> Result<Page, String> {
    let through = entries.last().cloned().ok_or("source_index_capacity")?;
    let body = serde_json::to_vec(&entries).map_err(|e| e.to_string())?;
    if body.len() <= INLINE_LEAF_MAX_BYTES {
        Ok(Page::Inline(PageInline {
            through,
            keys: entries,
        }))
    } else {
        Ok(Page::Key(PageKey {
            through,
            key: put_json_bytes(store, body)?,
        }))
    }
}

fn seal_hour<R: Runtime>(store: &Store<'_, R>, mut hour: Hour) -> Result<String, String> {
    let mut body = serde_json::to_vec(&hour).map_err(|e| e.to_string())?;
    while body.len() > LIMIT {
        let largest = hour
            .iter()
            .flat_map(|(minute, pages)| {
                pages
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, page)| match page {
                        Page::Inline(PageInline { keys, .. }) => {
                            let est: usize = keys.iter().map(|k| k.len() + 3).sum();
                            Some((est, *minute, idx))
                        }
                        Page::Key(_) => None,
                    })
            })
            .max_by_key(|(est, _, _)| *est);
        let Some((_, minute, idx)) = largest else {
            return Err("source_index_capacity".into());
        };
        let slot = &mut hour.get_mut(&minute).unwrap()[idx];
        let Page::Inline(PageInline { through, keys }) = slot else {
            unreachable!()
        };
        let key = put(store, keys)?;
        *slot = Page::Key(PageKey {
            through: through.clone(),
            key,
        });
        body = serde_json::to_vec(&hour).map_err(|e| e.to_string())?;
    }
    put_json_bytes(store, body)
}

fn store_hour<R: Runtime>(
    store: &Store<'_, R>,
    hour: Hour,
    allow_inline: bool,
) -> Result<HourNode, String> {
    if allow_inline {
        let body = serde_json::to_vec(&hour).map_err(|e| e.to_string())?;
        if body.len() <= INLINE_HOUR_MAX_BYTES {
            return Ok(HourNode::Inline(hour));
        }
        if body.len() <= LIMIT {
            return Ok(HourNode::Key(put_json_bytes(store, body)?));
        }
    }
    Ok(HourNode::Key(seal_hour(store, hour)?))
}

fn seal_inline_hours<R: Runtime>(
    store: &Store<'_, R>,
    dir: &mut Directory,
    keep_hour: Option<i64>,
) -> Result<(), String> {
    let to_seal: Vec<i64> = dir
        .iter()
        .filter(|(hour, node)| Some(**hour) != keep_hour && matches!(node, HourNode::Inline(_)))
        .map(|(hour, _)| *hour)
        .collect();
    for hour in to_seal {
        if let Some(HourNode::Inline(index)) = dir.remove(&hour) {
            dir.insert(hour, HourNode::Key(seal_hour(store, index)?));
        }
    }
    Ok(())
}

fn store_day<R: Runtime>(
    store: &Store<'_, R>,
    mut dir: Directory,
    keep_hour: Option<i64>,
    allow_inline: bool,
) -> Result<DayNode, String> {
    seal_inline_hours(store, &mut dir, allow_inline.then_some(keep_hour).flatten())?;
    if allow_inline {
        let body = serde_json::to_vec(&dir).map_err(|e| e.to_string())?;
        if body.len() <= INLINE_DAY_MAX_BYTES {
            return Ok(DayNode::Inline(dir));
        }
        if let Some(hour) = keep_hour {
            if matches!(dir.get(&hour), Some(HourNode::Inline(_))) {
                if let Some(HourNode::Inline(index)) = dir.remove(&hour) {
                    dir.insert(hour, HourNode::Key(seal_hour(store, index)?));
                }
                let body = serde_json::to_vec(&dir).map_err(|e| e.to_string())?;
                if body.len() <= INLINE_DAY_MAX_BYTES {
                    return Ok(DayNode::Inline(dir));
                }
                return Ok(DayNode::Key(put_json_bytes(store, body)?));
            }
        }
        return Ok(DayNode::Key(put_json_bytes(store, body)?));
    }
    Ok(DayNode::Key(put(store, &dir)?))
}

fn partition(key: &str, prefix: &str) -> Option<(i64, i64, i64)> {
    let minute = raw_key_minute(key, prefix)?;
    Some((
        minute - minute.rem_euclid(86_400),
        minute - minute.rem_euclid(3600),
        minute,
    ))
}

/// Checks a bounded prefix of a LIST page. An unreadable receipt is never an absent receipt.
/// The caller must persist progress only through the returned checked count.
pub fn covered<R: Runtime>(
    store: &Store<'_, R>,
    root: &Value,
    keys: &[String],
    reserve: u32,
) -> Result<(BTreeSet<String>, usize), String> {
    let days = roots(root)?;
    let prefix = raw_prefix(store.service);
    let mut day_cache: BTreeMap<i64, Directory> = BTreeMap::new();
    let mut hour_cache: BTreeMap<i64, Hour> = BTreeMap::new();
    let mut leaves: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut known = BTreeSet::new();
    let mut checked = 0;
    for key in keys {
        if store.runtime.admin_remaining_calls() < reserve + 3 || !store.within_wall() {
            break;
        }
        let Some((day, hour, minute)) = partition(key, &prefix) else {
            checked += 1;
            continue;
        };
        if (!day_cache.contains_key(&day) && day_cache.len() == 4)
            || (!hour_cache.contains_key(&hour) && hour_cache.len() == 4)
        {
            break;
        }
        if let std::collections::btree_map::Entry::Vacant(entry) = day_cache.entry(day) {
            entry.insert(resolve_day(store, days.get(&day), true)?);
        }
        if let std::collections::btree_map::Entry::Vacant(entry) = hour_cache.entry(hour) {
            entry.insert(resolve_hour(store, day_cache[&day].get(&hour), true)?);
        }
        if let Some(pages) = hour_cache[&hour].get(&minute) {
            if let Some(page) = pages.iter().find(|page| key.as_str() <= page.through()) {
                let hit = match page {
                    Page::Inline(PageInline { keys, .. }) => keys.contains(key),
                    Page::Key(PageKey { key: page_key, .. }) => {
                        if !leaves.contains_key(page_key) {
                            // Bound retained decoded pages as well as network calls.
                            if leaves.len() == 4 {
                                break;
                            }
                            leaves.insert(page_key.clone(), read_cached(store, page_key)?);
                        }
                        leaves[page_key].contains(key)
                    }
                };
                if hit {
                    known.insert(key.clone());
                }
            }
        }
        checked += 1;
    }
    Ok((known, checked))
}

/// Immutable receipts are published by the ingestion watermark CAS, together with the catalog.
/// A separate checkpoint makes larger batches resumable without holding a maintenance lease.
fn prepare<R: Runtime>(
    store: &Store<'_, R>,
    root: &Value,
    batch: &str,
    keys: &[String],
    reserve: u32,
    stop: Duration,
    first_attempt: bool,
    retention_days: Option<u32>,
) -> Result<Value, SourceIndexError> {
    if store.runtime.admin_remaining_calls() <= reserve + 2 {
        return Err(SourceIndexError::Pending);
    }
    let initial = roots(root)?;
    let identity = json_sha256(&(
        &store.service.service_id,
        &store.service.fos_bucket,
        scope(store.service),
        batch,
        &initial,
        keys,
    ))?;
    let (mut record, saved) = if first_attempt {
        (None, None)
    } else {
        let record = store.runtime.admin_get(PREPARING)?;
        let saved: Option<Preparing> = record
            .as_ref()
            .map(|r| Deserialize::deserialize(&r.value))
            .transpose()
            .map_err(|_| "source_index_preparation_invalid")?;
        (Some(record), saved)
    };
    let mut work = saved
        .filter(|saved| saved.identity == identity)
        .unwrap_or(Preparing {
            identity,
            days: initial,
            done: 0,
        });
    let prefix = raw_prefix(store.service);
    let vcpu_start = store.runtime.vcpu_ms();
    let mut groups = 0;
    let mut day_cache: BTreeMap<i64, Directory> = BTreeMap::new();
    let mut hour_cache: BTreeMap<i64, Hour> = BTreeMap::new();
    while work.done < keys.len() {
        let key = &keys[work.done];
        let Some((day, hour, minute)) = partition(key, &prefix) else {
            work.done += 1;
            continue;
        };
        let new_day = !day_cache.contains_key(&day);
        let new_hour = !hour_cache.contains_key(&hour);
        let reads = if new_day {
            match work.days.get(&day) {
                Some(DayNode::Key(_)) => 3,
                Some(DayNode::Inline(dir)) => match dir.get(&hour) {
                    Some(HourNode::Key(_)) => 2,
                    Some(HourNode::Inline(h)) => u32::from(
                        h.get(&minute)
                            .is_some_and(|ps| ps.iter().any(|p| matches!(p, Page::Key(_)))),
                    ),
                    None => 0,
                },
                None => 0,
            }
        } else if new_hour {
            match day_cache[&day].get(&hour) {
                Some(HourNode::Key(_)) => 2,
                Some(HourNode::Inline(h)) => u32::from(
                    h.get(&minute)
                        .is_some_and(|ps| ps.iter().any(|p| matches!(p, Page::Key(_)))),
                ),
                None => 0,
            }
        } else {
            u32::from(
                hour_cache[&hour]
                    .get(&minute)
                    .is_some_and(|ps| ps.iter().any(|p| matches!(p, Page::Key(_)))),
            )
        };
        let extra_seal = usize::from(
            work.days
                .iter()
                .any(|(d, node)| *d != day && matches!(node, DayNode::Inline(_))),
        ) * 2
            + usize::from(day_cache.get(&day).is_some_and(|dir| {
                dir.iter()
                    .any(|(h, node)| *h != hour && matches!(node, HourNode::Inline(_)))
            }));
        let flush = day_cache.len()
            + hour_cache.len()
            + usize::from(new_day)
            + usize::from(new_hour)
            + extra_seal;
        if groups == GROUPS_PER_STEP
            || (new_day && day_cache.len() == 2)
            || (new_hour && hour_cache.len() == 2)
            || store.runtime.admin_remaining_calls()
                < reserve + flush as u32 + reads + 3 + u32::from(first_attempt)
            || !store.within_wall()
            || store.runtime.admin_elapsed(store.started) >= stop
            || store.runtime.vcpu_ms().saturating_sub(vcpu_start) >= WORK_VCPU_MS
        {
            break;
        }
        if new_day {
            day_cache.insert(day, resolve_day(store, work.days.get(&day), false)?);
        }
        if new_hour {
            hour_cache.insert(
                hour,
                resolve_hour(store, day_cache[&day].get(&hour), false)?,
            );
        }
        let pages = hour_cache
            .get_mut(&hour)
            .unwrap()
            .entry(minute)
            .or_default();
        let at = pages
            .iter()
            .position(|page| key.as_str() <= page.through())
            .unwrap_or_else(|| pages.len().saturating_sub(1));
        let mut entries: BTreeSet<String> = match pages.get(at) {
            Some(Page::Inline(PageInline { keys, .. })) => keys.clone(),
            Some(Page::Key(PageKey { key: page_key, .. })) => read(store, page_key)?,
            None => BTreeSet::new(),
        };
        let end = keys[work.done..]
            .iter()
            .take_while(|candidate| {
                partition(candidate, &prefix) == Some((day, hour, minute))
                    && (pages.is_empty()
                        || at + 1 == pages.len()
                        || candidate.as_str() <= pages[at].through())
            })
            .count()
            + work.done;
        entries.extend(keys[work.done..end].iter().cloned());
        let mut replacement = Vec::new();
        let bytes = serde_json::to_vec(&entries).map_err(|e| e.to_string())?;
        if bytes.len() > LIMIT {
            let mut first = entries;
            let middle = first
                .iter()
                .nth(first.len() / 2)
                .cloned()
                .ok_or("source_index_capacity")?;
            let second = first.split_off(&middle);
            for entries in [first, second] {
                replacement.push(store_page(store, entries)?);
            }
        } else {
            let through = entries.last().cloned().ok_or("source_index_capacity")?;
            if bytes.len() <= INLINE_LEAF_MAX_BYTES {
                replacement.push(Page::Inline(PageInline {
                    through,
                    keys: entries,
                }));
            } else {
                replacement.push(Page::Key(PageKey {
                    through,
                    key: put_json_bytes(store, bytes)?,
                }));
            }
        }
        if pages.is_empty() {
            pages.extend(replacement);
        } else {
            pages.splice(at..=at, replacement);
        }
        work.done = end;
        groups += 1;
    }
    let latest_day = work.days.keys().chain(day_cache.keys()).copied().max();
    let latest_hour = latest_day.and_then(|day| {
        day_cache
            .get(&day)
            .into_iter()
            .flat_map(|dir| dir.keys().copied())
            .chain(
                hour_cache
                    .keys()
                    .copied()
                    .filter(|hour| hour - hour.rem_euclid(86_400) == day),
            )
            .max()
    });
    for (hour, index) in hour_cache {
        let day = hour - hour.rem_euclid(86_400);
        let allow_inline = Some(day) == latest_day && Some(hour) == latest_hour;
        let node = store_hour(store, index, allow_inline)?;
        day_cache.get_mut(&day).unwrap().insert(hour, node);
    }
    for (day, index) in day_cache {
        let allow_inline = Some(day) == latest_day;
        let node = store_day(store, index, latest_hour, allow_inline)?;
        work.days.insert(day, node);
    }
    let stale_inline_days: Vec<i64> = work
        .days
        .iter()
        .filter(|(day, node)| Some(**day) != latest_day && matches!(node, DayNode::Inline(_)))
        .map(|(day, _)| *day)
        .collect();
    for day in stale_inline_days {
        if let Some(DayNode::Inline(dir)) = work.days.remove(&day) {
            let node = store_day(store, dir, None, false)?;
            work.days.insert(day, node);
        }
    }
    if work.done < keys.len() {
        let encoded = serde_json::to_value(&work).map_err(|e| e.to_string())?;
        if super::coordinator::json_len_bytes(&encoded) > LIMIT {
            return Err("source_index_capacity".into());
        }
        let existing = match record.take() {
            Some(existing) => existing,
            None => store.runtime.admin_get(PREPARING)?,
        };
        if !store.runtime.admin_cas(
            PREPARING,
            existing.as_ref().map(|record| record.generation.as_str()),
            &encoded,
        )? {
            return Err(SourceIndexError::Pending);
        }
    }
    if work.done < keys.len() {
        return Err(SourceIndexError::Pending);
    }
    if let Some(retention_days) = retention_days.filter(|&d| d > 0) {
        let now = store.runtime.now() as i64;
        let retain_s = (i64::from(retention_days.max(1)) + 2) * 86_400;
        let cutoff_day = (now - retain_s).div_euclid(86_400) * 86_400;
        let batch_days: BTreeSet<i64> = keys
            .iter()
            .filter_map(|k| partition(k, &prefix).map(|(day, _, _)| day))
            .collect();
        work.days
            .retain(|day, _| *day >= cutoff_day || batch_days.contains(day));
    }
    let mut value = root.clone();
    value[FIELD] = serde_json::to_value(work.days).map_err(|e| e.to_string())?;
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::SourceIndexError;

    #[test]
    fn source_index_error_preserves_wire_strings() {
        assert_eq!(
            SourceIndexError::Pending.to_string(),
            "source_index_pending"
        );
        assert_eq!(
            SourceIndexError::BaseMismatch.to_string(),
            "source_index_base_mismatch"
        );
        assert_eq!(SourceIndexError::Stale.to_string(), "source_index_stale");
    }

    #[test]
    fn root_identity_matches_buffered_sha256() {
        let root = serde_json::json!({"days": {"2026-12-20": ["a", "b"]}, "v": 1});
        let expected = compute_common::crypto::sha256_hex(&serde_json::to_vec(&root).unwrap());
        assert_eq!(super::root_identity(&root).unwrap(), expected);
        assert_eq!(
            SourceIndexError::from("source_index_capacity").to_string(),
            "source_index_capacity"
        );
    }

    #[test]
    fn worker_reuses_initial_watermark_in_fresh_with_local_on_base_mismatch() {
        use crate::{admin::Record, http, setup::SetupStores, shell::Runtime};
        use serde_json::{json, Value};
        use std::cell::RefCell;

        type FreshWithLocalCall = (String, String, Option<Option<(String, Value)>>);

        struct FakeRuntime {
            watermark: Option<Record>,
            fresh_result: Result<Option<Record>, String>,
            fresh_calls: RefCell<Vec<String>>,
            fresh_with_local_calls: RefCell<Vec<FreshWithLocalCall>>,
        }
        impl SetupStores for FakeRuntime {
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
        impl Runtime for FakeRuntime {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                Ok((name == "fastly_token").then(|| "tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn now(&self) -> u64 {
                0
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                unreachable!()
            }
            fn versions(&self) -> Result<Value, String> {
                unreachable!()
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_remaining_calls(&self) -> u32 {
                10
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                if key == crate::ingest::WATERMARK_KEY {
                    Ok(self.watermark.clone())
                } else {
                    Ok(None)
                }
            }
            fn admin_get_fresh(&self, key: &str, _: &str) -> Result<Option<Record>, String> {
                self.fresh_calls.borrow_mut().push(key.to_owned());
                panic!("source_index worker must call admin_get_fresh_with_local");
            }
            fn admin_get_fresh_with_local(
                &self,
                key: &str,
                token: &str,
                local: Option<Option<Record>>,
            ) -> Result<Option<Record>, String> {
                self.fresh_with_local_calls.borrow_mut().push((
                    key.to_owned(),
                    token.to_owned(),
                    local.map(|opt| opt.map(|r| (r.generation, r.value))),
                ));
                self.fresh_result.clone()
            }
        }

        let stale = Record {
            generation: "1".into(),
            value: json!({"v": 1}),
        };
        let target = Record {
            generation: "2".into(),
            value: json!({"v": 2}),
        };
        let body = serde_json::to_vec(&json!({
            "maintenance": "source_index",
            "service_id": "svc1",
            "region": "us-east-1",
            "bucket": "fos-abcdefghijklmnopqrst12-logs",
            "prefix": "",
            "plan_id": "0123456789ab",
            "attempt": 1,
            "base_generation": "2",
            "base_identity": super::root_identity(&target.value).unwrap(),
            "root": null,
            "keys": ["raw/request/2026-12-20/00/00/a.zst"],
            "stop_ms": 1_000,
        }))
        .unwrap();
        let req = http::Request {
            body,
            ..Default::default()
        };

        for (fresh_result, expected_reason) in [
            (Ok(Some(stale.clone())), Some("source_index_base_mismatch")),
            (Ok(Some(target)), None),
            (
                Err("network_error".to_owned()),
                Some("source_index_base_mismatch"),
            ),
        ] {
            let rt = FakeRuntime {
                watermark: Some(stale.clone()),
                fresh_result,
                fresh_calls: Default::default(),
                fresh_with_local_calls: Default::default(),
            };
            let response = super::handle_authorized_worker(&rt, &req, std::time::Instant::now());
            assert_eq!(response.status, 200);
            let reply: Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(reply["status"], "stale");
            assert_eq!(reply["noop_reason"].as_str(), expected_reason);
            assert!(rt.fresh_calls.borrow().is_empty());
            assert_eq!(
                *rt.fresh_with_local_calls.borrow(),
                vec![(
                    crate::ingest::WATERMARK_KEY.to_owned(),
                    "tok".to_owned(),
                    Some(Some((stale.generation.clone(), stale.value.clone()))),
                )]
            );
        }
    }

    #[test]
    fn prepare_and_covered_optimize_preparing_and_source_cache() {
        use crate::{
            admin::{DataReset, FosRequest, FosResponse, Record, ResetPhase},
            ingest::storage::Store,
            setup::SetupStores,
            shell::{CoreCacheEntry, CoreCacheError, Runtime, CACHE_OP_BUDGET},
        };
        use md5::{Digest as _, Md5};
        use serde_json::{json, Value};
        use std::{
            cell::{Cell, RefCell},
            collections::BTreeMap,
            time::{Duration, Instant},
        };

        type CacheEntry = (Vec<u8>, Vec<String>);

        #[derive(Default)]
        struct TestRt {
            kv: RefCell<BTreeMap<String, Record>>,
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            cache: RefCell<BTreeMap<String, CacheEntry>>,
            get_keys: RefCell<Vec<String>>,
            cas_calls: RefCell<Vec<(String, Option<String>)>>,
            fos_puts: Cell<u32>,
            fos_gets: Cell<u32>,
            cache_lookups: Cell<u32>,
            cache_puts: Cell<u32>,
            cache_ops: Cell<u32>,
        }
        impl SetupStores for TestRt {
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
        impl Runtime for TestRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("tok".into()))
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
                32
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.get_keys.borrow_mut().push(key.to_owned());
                Ok(self.kv.borrow().get(key).cloned())
            }
            fn admin_cas(
                &self,
                key: &str,
                gen: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                self.cas_calls
                    .borrow_mut()
                    .push((key.to_owned(), gen.map(str::to_owned)));
                self.kv.borrow_mut().insert(
                    key.to_owned(),
                    Record {
                        generation: "10".into(),
                        value: value.clone(),
                    },
                );
                Ok(true)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let key = request.key.trim_start_matches('/');
                if request.method == "PUT" {
                    self.fos_puts.set(self.fos_puts.get() + 1);
                    self.objects
                        .borrow_mut()
                        .insert(key.to_owned(), request.body);
                    return Ok(FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                self.fos_gets.set(self.fos_gets.get() + 1);
                match self.objects.borrow().get(key) {
                    Some(body) => Ok(FosResponse {
                        status: 200,
                        body: body.clone(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                    None => Ok(FosResponse {
                        status: 404,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                }
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                let etag = if request.method == "PUT" {
                    Some(hex::encode(Md5::digest(&request.body)))
                } else {
                    None
                };
                self.admin_fos(request).map(|resp| (resp, etag))
            }
            fn cache_ops(&self) -> u32 {
                self.cache_ops.get()
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                self.cache_ops.set(self.cache_ops.get() + 1);
                self.cache_lookups.set(self.cache_lookups.get() + 1);
                Ok(self
                    .cache
                    .borrow()
                    .get(key)
                    .map(|(body, _)| (body.clone(), Vec::new())))
            }
            fn core_cache_put(
                &self,
                key: &str,
                surrogate_keys: &[&str],
                _ttl: Duration,
                body: Vec<u8>,
                _meta: Vec<u8>,
            ) -> Result<(), CoreCacheError> {
                self.cache_ops.set(self.cache_ops.get() + 1);
                self.cache_puts.set(self.cache_puts.get() + 1);
                self.cache.borrow_mut().insert(
                    key.to_owned(),
                    (
                        body,
                        surrogate_keys.iter().map(|s| (*s).to_owned()).collect(),
                    ),
                );
                Ok(())
            }
        }

        let service = crate::ingest::worker::worker_service(
            "svc1",
            "us-east-1",
            "fos-abcdefghijklmnopqrst12-logs",
            "",
        )
        .unwrap();
        fn make_store<'a>(rt: &'a TestRt, svc: &'a crate::admin::Service) -> Store<'a, TestRt> {
            Store {
                runtime: rt,
                service: svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            }
        }
        let key_one =
            vec!["raw/request/year=2027/month=01/day=15/hour=08/minute=00/a.zst".to_owned()];

        // 1. first_attempt=true 1-step commit skips PREPARING read/write and keeps active day/hour/leaf inline (0 FOS PUTs).
        let rt = TestRt::default();
        let root = super::prepare(
            &make_store(&rt, &service),
            &json!({}),
            "0123456789ab",
            &key_one,
            2,
            Duration::from_secs(10),
            true,
            Some(30),
        )
        .unwrap();
        assert!(rt.get_keys.borrow().is_empty());
        assert!(rt.cas_calls.borrow().is_empty());
        assert_eq!(rt.fos_puts.get(), 0);
        assert_eq!(rt.fos_gets.get(), 0);

        // Inline covered() does zero FOS GETs and zero Core Cache ops.
        let (known, checked) =
            super::covered(&make_store(&rt, &service), &root, &key_one, 2).unwrap();
        assert_eq!(checked, 1);
        assert!(known.contains(&key_one[0]));
        assert_eq!(rt.fos_gets.get(), 0);
        assert_eq!(rt.cache_lookups.get(), 0);
        assert_eq!(rt.cache_puts.get(), 0);

        // Same-day hour rollover seals only the previous hour (1 PUT); new hour + day stay inline.
        let key_h09 =
            vec!["raw/request/year=2027/month=01/day=15/hour=09/minute=00/b.zst".to_owned()];
        let root_h09 = super::prepare(
            &make_store(&rt, &service),
            &root,
            "0123456789ac",
            &key_h09,
            2,
            Duration::from_secs(10),
            true,
            Some(30),
        )
        .unwrap();
        assert_eq!(rt.fos_puts.get(), 1);
        assert_eq!(rt.fos_gets.get(), 0);
        let (known, checked) =
            super::covered(&make_store(&rt, &service), &root_h09, &key_h09, 2).unwrap();
        assert_eq!(checked, 1);
        assert!(known.contains(&key_h09[0]));
        assert_eq!(rt.fos_gets.get(), 0);

        // Day rollover seals previous day's open hour + previous day (2 PUTs).
        let key_d16 =
            vec!["raw/request/year=2027/month=01/day=16/hour=00/minute=00/c.zst".to_owned()];
        let root_d16 = super::prepare(
            &make_store(&rt, &service),
            &root_h09,
            "0123456789ad",
            &key_d16,
            2,
            Duration::from_secs(10),
            true,
            Some(30),
        )
        .unwrap();
        assert_eq!(rt.fos_puts.get(), 3);
        assert_eq!(rt.fos_gets.get(), 0);
        let (known, checked) =
            super::covered(&make_store(&rt, &service), &root_d16, &key_one, 2).unwrap();
        assert_eq!(checked, 1);
        assert!(known.contains(&key_one[0]));
        assert_eq!(rt.fos_gets.get(), 2); // day + sealed hour (leaf remained inline inside hour)

        // 2. first_attempt=true paused commit (> GROUPS_PER_STEP) lazily reads PREPARING generation.
        let many_keys: Vec<String> = (0..=super::GROUPS_PER_STEP)
            .map(|m| format!("raw/request/year=2027/month=01/day=15/hour=08/minute={m:02}/a.zst"))
            .collect();
        let rt_pause = TestRt::default();
        rt_pause.kv.borrow_mut().insert(
            super::PREPARING.to_owned(),
            Record {
                generation: "9".into(),
                value: json!({"identity": "other", "days": {}, "done": 0}),
            },
        );
        assert_eq!(
            super::prepare(
                &make_store(&rt_pause, &service),
                &json!({}),
                "0123456789ab",
                &many_keys,
                2,
                Duration::from_secs(10),
                true,
                Some(30),
            )
            .err(),
            Some(SourceIndexError::Pending)
        );
        assert_eq!(
            *rt_pause.get_keys.borrow(),
            vec![super::PREPARING.to_owned()]
        );
        assert_eq!(
            *rt_pause.cas_calls.borrow(),
            vec![(super::PREPARING.to_owned(), Some("9".to_owned()))]
        );

        // 3. first_attempt=false always reads PREPARING up front.
        let rt_retry = TestRt::default();
        super::prepare(
            &make_store(&rt_retry, &service),
            &json!({}),
            "0123456789ab",
            &key_one,
            2,
            Duration::from_secs(10),
            false,
            Some(30),
        )
        .unwrap();
        assert_eq!(
            *rt_retry.get_keys.borrow(),
            vec![super::PREPARING.to_owned()]
        );

        // 4. Oversized minute leaf + sealed day/hour spill to FOS; covered caches immutable objects,
        // recovers from corrupt entries, and respects reset/budget guards.
        let rt_spill = TestRt::default();
        let big_keys: Vec<String> = (0..130)
            .map(|i| {
                format!("raw/request/year=2027/month=01/day=15/hour=08/minute=00/obj-{i:03}.zst")
            })
            .collect();
        let root_big = super::prepare(
            &make_store(&rt_spill, &service),
            &json!({}),
            "0123456789ae",
            &big_keys,
            2,
            Duration::from_secs(10),
            true,
            Some(30),
        )
        .unwrap();
        let root_sealed = super::prepare(
            &make_store(&rt_spill, &service),
            &root_big,
            "0123456789af",
            &key_d16,
            2,
            Duration::from_secs(10),
            true,
            Some(30),
        )
        .unwrap();
        assert_eq!(rt_spill.fos_puts.get(), 3); // leaf + hour + day

        let probe = &big_keys[..1];
        let (known, checked) =
            super::covered(&make_store(&rt_spill, &service), &root_sealed, probe, 2).unwrap();
        assert_eq!(checked, 1);
        assert!(known.contains(&probe[0]));
        assert_eq!(rt_spill.fos_gets.get(), 3);
        assert_eq!(rt_spill.cache_puts.get(), 3);
        assert!(rt_spill.cache.borrow().iter().all(|(k, (_, surrogates))| {
            k.starts_with("fla:src-idx:v1:") && surrogates == &["fla-src-idx-svc1"]
        }));

        let (known, checked) =
            super::covered(&make_store(&rt_spill, &service), &root_sealed, probe, 2).unwrap();
        assert_eq!(checked, 1);
        assert!(known.contains(&probe[0]));
        assert_eq!(rt_spill.fos_gets.get(), 3);

        let first_cache_key = rt_spill.cache.borrow().keys().next().unwrap().clone();
        rt_spill
            .cache
            .borrow_mut()
            .get_mut(&first_cache_key)
            .unwrap()
            .0 = b"{corrupt".to_vec();
        let (known, checked) =
            super::covered(&make_store(&rt_spill, &service), &root_sealed, probe, 2).unwrap();
        assert_eq!(checked, 1);
        assert!(known.contains(&probe[0]));
        assert_eq!(rt_spill.fos_gets.get(), 4);
        assert!(
            serde_json::from_slice::<Value>(&rt_spill.cache.borrow()[&first_cache_key].0).is_ok()
        );

        let mut reset_service = service.clone();
        reset_service.data_reset = Some(DataReset {
            job_id: "job1".into(),
            reset_at: 1,
            phase: ResetPhase::Cleanup,
            started_at: 1,
            actor: "admin".into(),
            rum_held: false,
        });
        let lookups_before = rt_spill.cache_lookups.get();
        let puts_before = rt_spill.cache_puts.get();
        let (known, checked) = super::covered(
            &make_store(&rt_spill, &reset_service),
            &root_sealed,
            probe,
            2,
        )
        .unwrap();
        assert_eq!(checked, 1);
        assert!(known.contains(&probe[0]));
        assert_eq!(rt_spill.fos_gets.get(), 7);
        assert_eq!(rt_spill.cache_lookups.get(), lookups_before);
        assert_eq!(rt_spill.cache_puts.get(), puts_before);

        rt_spill
            .cache_ops
            .set(CACHE_OP_BUDGET - super::CACHE_OPS_RESERVE);
        let lookups_before = rt_spill.cache_lookups.get();
        let puts_before = rt_spill.cache_puts.get();
        let (known, checked) =
            super::covered(&make_store(&rt_spill, &service), &root_sealed, probe, 2).unwrap();
        assert_eq!(checked, 1);
        assert!(known.contains(&probe[0]));
        assert_eq!(rt_spill.fos_gets.get(), 10);
        assert_eq!(rt_spill.cache_lookups.get(), lookups_before);
        assert_eq!(rt_spill.cache_puts.get(), puts_before);

        // 5. validate_raw_sources accepts key + inline shapes and rejects invalid inline keys.
        let safe = |k: &str, p: &str| k.starts_with(p) && !k.contains("..");
        assert!(super::validate_raw_sources(
            &root_d16["raw_sources"],
            "",
            "processed/_sources/",
            safe
        )
        .is_ok());
        assert!(super::validate_raw_sources(
            &root_sealed["raw_sources"],
            "",
            "processed/_sources/",
            safe
        )
        .is_ok());
        assert!(super::validate_raw_sources(
            &json!({"0": "processed/_sources/4.json"}),
            "",
            "processed/_sources/",
            safe
        )
        .is_ok());
        assert!(super::validate_raw_sources(
            &json!({"1800000000": {"1800000000": {"1800000000": [{"through": "raw/other/a.zst", "keys": ["raw/other/a.zst"]}]}}}),
            "",
            "processed/_sources/",
            safe
        )
        .is_err());
        assert!(super::validate_raw_sources(
            &json!({"1800000000": {"1800000000": "other/bad.json"}}),
            "",
            "processed/_sources/",
            safe
        )
        .is_err());
        assert!(super::validate_raw_sources(
            &json!({"1800000000": {"1800000000": {"1800000000": [{"through": "raw/request/year=2027/month=01/day=15/hour=08/minute=00/z.zst", "keys": ["raw/request/year=2027/month=01/day=15/hour=08/minute=00/a.zst"]}]}}}),
            "",
            "processed/_sources/",
            safe
        )
        .is_err());
        assert!(super::validate_raw_sources(
            &json!({"1800000000": {"1800000000": {"1800000000": [{"through": "raw/request/year=2027/month=01/day=15/hour=08/minute=00/a.zst", "key": "processed/_sources/a.json", "keys": ["raw/other/evil.zst"]}]}}}),
            "",
            "processed/_sources/",
            safe
        )
        .is_err());

        // 6. Expired days prune strictly past `max(retention_days, 1) + 2` days; recent,
        // batch-touched, retention=0, and None keep all days intact.
        let rt_prune = TestRt::default();
        rt_prune
            .objects
            .borrow_mut()
            .insert("processed/_sources/expired.json".into(), b"{}".to_vec());
        let today = (rt_prune.now() as i64).div_euclid(86_400) * 86_400;
        let expired_day = today - 5 * 86_400;
        let boundary_day = today - 4 * 86_400;
        let recent_day = today - 86_400;
        let seeded = json!({
            "raw_sources": {
                expired_day.to_string(): "processed/_sources/expired.json",
                boundary_day.to_string(): "processed/_sources/boundary.json",
                recent_day.to_string(): "processed/_sources/recent.json",
            }
        });
        let pruned = super::prepare(
            &make_store(&rt_prune, &service),
            &seeded,
            "0123456789b0",
            &key_one,
            2,
            Duration::from_secs(10),
            true,
            Some(2),
        )
        .unwrap();
        let days = pruned["raw_sources"].as_object().unwrap();
        assert!(!days.contains_key(&expired_day.to_string()));
        assert!(days.contains_key(&boundary_day.to_string()));
        assert!(days.contains_key(&recent_day.to_string()));
        assert!(days.contains_key(&today.to_string()));

        for keep_all in [Some(0), None] {
            let kept = super::prepare(
                &make_store(&rt_prune, &service),
                &seeded,
                "0123456789b1",
                &key_one,
                2,
                Duration::from_secs(10),
                true,
                keep_all,
            )
            .unwrap();
            assert!(kept["raw_sources"]
                .as_object()
                .unwrap()
                .contains_key(&expired_day.to_string()));
        }

        let old_batch_key =
            vec!["raw/request/year=2027/month=01/day=10/hour=00/minute=00/late.zst".to_owned()];
        let kept_batch = super::prepare(
            &make_store(&rt_prune, &service),
            &seeded,
            "0123456789b2",
            &old_batch_key,
            2,
            Duration::from_secs(10),
            true,
            Some(2),
        )
        .unwrap();
        assert!(kept_batch["raw_sources"]
            .as_object()
            .unwrap()
            .contains_key(&expired_day.to_string()));
    }
}
