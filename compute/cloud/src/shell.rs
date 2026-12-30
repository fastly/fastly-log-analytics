use crate::{
    auth::{self, AuthConfig, AuthService, Error as AuthError, Invite, Role, SignedIn, User},
    capabilities_generated::{CapabilityProfile, CLOUD_CAPABILITIES},
    http::{Request, Response},
    setup::{missing_entries, SetupStores},
    site::{self, Asset},
    state::StateStore,
};
use serde::Deserialize;
use serde_json::{json, Value};

pub type CoreCacheEntry = (Vec<u8>, Vec<u8>);

fn capability_json(profile: CapabilityProfile) -> Value {
    json!({
        "edition": profile.edition,
        "auth_mode": profile.auth_mode,
        "alerts": profile.alerts,
        "operational_logs": profile.operational_logs,
        "postgres_metadata_storage": profile.postgres_metadata_storage,
        "ngwaf_workspaces": profile.ngwaf_workspaces,
        "sqlite_debug_profiler": profile.sqlite_debug_profiler,
        "fos_multi_service_restore": profile.fos_multi_service_restore,
        "heartbeat_required": profile.heartbeat_required,
        "browser_parquet_cache": profile.browser_parquet_cache,
        "realtime_error_sse": profile.realtime_error_sse,
        "quarantine_line_evidence": profile.quarantine_line_evidence,
        "query_engine": profile.query_engine,
        "inprocess_ingest_scheduler": profile.inprocess_ingest_scheduler,
        "cdn_proxy_provisioning": profile.cdn_proxy_provisioning,
        "native_service_reconcile": profile.native_service_reconcile,
        "min_log_period_seconds": profile.min_log_period_seconds,
        "analytics_rollup_first": profile.analytics_rollup_first,
        "invitable_roles": profile.invitable_roles,
    })
}

/// Core Cache lookups, replaces and purges one execution may make. Fastly enforces an
/// undocumented per-execution transaction limit, after which every later backend send fails
/// with `LIMIT_EXCEEDED`; `FastlyRuntime` refuses operations past this bound instead.
pub const CACHE_OP_BUDGET: u32 = 64;

/// Core Cache operations this execution may still make.
pub fn cache_ops_remaining(runtime: &impl Runtime) -> u32 {
    CACHE_OP_BUDGET.saturating_sub(runtime.cache_ops())
}

/// Edge KV Store operations one execution may make. Fastly's 32-call backend-request limit
/// covers outbound HTTP requests, not native edge KV Store calls (which have their own Class A/B
/// quotas and 1 write/sec/item limit), so edge KV ops use a separate bounded counter here.
pub const KV_OP_BUDGET: u32 = 96;

/// Edge KV Store operations this execution may still make.
pub fn kv_ops_remaining(runtime: &impl Runtime) -> u32 {
    KV_OP_BUDGET.saturating_sub(runtime.kv_ops())
}

fn trace_id_from_parent(value: Option<&str>) -> Option<String> {
    let value = value?;
    let parts: Vec<&str> = value.split('-').collect();
    (parts.len() == 4
        && parts[0] == "00"
        && parts[1].len() == 32
        && parts[2].len() == 16
        && parts[3].len() == 2
        && parts[1].chars().all(|c| c.is_ascii_hexdigit())
        && parts[2].chars().all(|c| c.is_ascii_hexdigit())
        && parts[3].chars().all(|c| c.is_ascii_hexdigit())
        && parts[1].chars().any(|c| c != '0')
        && parts[2].chars().any(|c| c != '0'))
    .then(|| parts[1].to_owned())
}

/// How long a POP may serve a cacheable KV read (such as `svc:<id>`) written from another POP.
pub const KV_READ_CACHE_TTL_S: u64 = 300;

/// KV keys whose values only change on explicit admin config transitions and can be cached across
/// requests in Core Cache (invalidated on write). Mutable per-tick keys like `cron:state` and
/// cross-POP/cross-service coordination keys (`ingest:plan`, `ingest:watermark`, `ingest:backfill`)
/// must not be included.
pub fn is_cacheable_kv_key(key: &str) -> bool {
    key == "settings:operational_logs"
        || key == "admin:install"
        || key == "bot_sources:config"
        || (key.starts_with("svc:") && key.len() > 4)
        || (key.starts_with("views:") && key.len() > 6)
}

pub fn kv_core_cache_purge_tag(key: &str) -> Option<String> {
    is_cacheable_kv_key(key).then(|| format!("fla-kv-{key}"))
}

/// Whether `admin_get_fresh` may skip its redundant local `KVStore::lookup` after a REST GET 200
/// on a coordinated key. True only when this request already wrote `key`, the REST generation is
/// not known dead, REST `_kv_written_ms` meets `min_expected_ts`, and `coord.last_written_value`
/// matches (or REST is strictly newer).
pub fn can_skip_local_kv_lookup(
    expected_ts: Option<u64>,
    min_expected_ts: Option<u64>,
    api_record: &crate::admin::Record,
    coord: Option<&crate::admin::transport::KvCoordState>,
) -> bool {
    if expected_ts.is_none() {
        return false;
    }
    let Some(min_ts) = min_expected_ts.filter(|&ts| ts > 0) else {
        return false;
    };
    let Some(coord) = coord else {
        return false;
    };
    if coord.is_dead(&api_record.generation) {
        return false;
    }
    let api_ts = api_record.value["_kv_written_ms"].as_u64().unwrap_or(0);
    if api_ts < min_ts {
        return false;
    }
    let Some(written) = coord.last_written_value.as_ref() else {
        return false;
    };
    api_ts > min_ts || *written == api_record.value
}

#[derive(Debug, PartialEq, Eq)]
pub enum CoreCacheError {
    ReplaceFailed,
    PurgeRateLimited,
    Unsupported,
    Failed(String),
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct KvPage {
    pub keys: Vec<String>,
    pub next_cursor: Option<String>,
}

impl KvPage {
    pub fn from_sorted_keys(
        all_keys: impl IntoIterator<Item = String>,
        prefix: &str,
        cursor: Option<&str>,
        limit: u32,
    ) -> Self {
        let (keys, next_cursor) =
            compute_common::stores::kv_page_from_keys(all_keys, prefix, cursor, limit);
        Self { keys, next_cursor }
    }
}

/// The longest searchable leading part of `prefix`; the caller filters the rest client-side.
pub fn kv_list_stem(prefix: &str) -> &str {
    compute_common::stores::kv_list_stem(prefix)
}

/// Narrows a stem listing to `prefix`. Keys are sorted, so a key past the prefix range ends paging.
pub fn kv_filter_stem_page(prefix: &str, keys: Vec<String>, next: Option<String>) -> KvPage {
    let (keys, next_cursor) = compute_common::stores::kv_filter_stem_page(keys, next, prefix);
    KvPage { keys, next_cursor }
}

pub struct VcpuSpan {
    vcpu_ms: u64,
    kv_ops: u32,
    kv_class_a: u32,
    kv_class_b: u32,
    cache_lookups: u32,
    cache_replaces: u32,
    purges: u32,
}

impl VcpuSpan {
    pub fn start(runtime: &impl Runtime) -> Self {
        Self {
            vcpu_ms: runtime.vcpu_ms(),
            kv_ops: runtime.kv_ops(),
            kv_class_a: runtime.kv_class_a_ops(),
            kv_class_b: runtime.kv_class_b_ops(),
            cache_lookups: runtime.cache_lookups(),
            cache_replaces: runtime.cache_replaces(),
            purges: runtime.purges(),
        }
    }
    pub fn elapsed(&self, runtime: &impl Runtime) -> u64 {
        runtime.vcpu_ms().saturating_sub(self.vcpu_ms)
    }
    pub fn kv_ops(&self, runtime: &impl Runtime) -> u32 {
        runtime.kv_ops().saturating_sub(self.kv_ops)
    }
    pub fn kv_class_a_ops(&self, runtime: &impl Runtime) -> u32 {
        runtime.kv_class_a_ops().saturating_sub(self.kv_class_a)
    }
    pub fn kv_class_b_ops(&self, runtime: &impl Runtime) -> u32 {
        runtime.kv_class_b_ops().saturating_sub(self.kv_class_b)
    }
    pub fn cache_lookups(&self, runtime: &impl Runtime) -> u32 {
        runtime.cache_lookups().saturating_sub(self.cache_lookups)
    }
    pub fn cache_replaces(&self, runtime: &impl Runtime) -> u32 {
        runtime.cache_replaces().saturating_sub(self.cache_replaces)
    }
    pub fn purges(&self, runtime: &impl Runtime) -> u32 {
        runtime.purges().saturating_sub(self.purges)
    }
}

/// A speculative batch read whose answer this call did not read; read the key again when it is
/// needed. A runtime that sent the read resumes it then instead of sending another.
pub const PREFETCH_UNREAD: &str = "prefetch_unread";

/// Canonical worker-dispatch authorization failure returned when worker relaying is unconfigured or disallowed.
pub const WORKER_DISPATCH_FORBIDDEN: &str = "worker_dispatch_forbidden";

/// Returns `true` when `worker_dispatch` refused a call due to policy or missing worker config.
pub fn is_worker_dispatch_forbidden(err: &str) -> bool {
    err == WORKER_DISPATCH_FORBIDDEN
}

pub trait AdminStateStore {
    fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String>;
    fn admin_cas(&self, key: &str, generation: Option<&str>, value: &Value)
        -> Result<bool, String>;
}

pub trait RandomSource {
    fn random(&self) -> Result<[u8; 32], String>;
}

pub trait Clock {
    fn now(&self) -> u64;
}

pub trait Runtime: SetupStores {
    fn config(&self, name: &str) -> Result<Option<String>, String>;
    fn secret(&self, name: &str) -> Result<Option<String>, String>;
    fn random(&self) -> Result<[u8; 32], String>;
    fn now(&self) -> u64;
    fn checks(&self, front_rl: bool) -> Result<Value, String>;
    fn versions(&self) -> Result<Value, String>;
    fn compute_service_id(&self) -> Option<String>;
    fn compute_service_version(&self) -> Option<String>;
    fn admin_get(&self, _key: &str) -> Result<Option<crate::admin::Record>, String> {
        Err("control_plane_unavailable".into())
    }
    /// Bypass local read caches without requiring a control-plane API call.
    fn admin_get_direct(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
        self.admin_get(key)
    }
    /// Look up multiple keys, concurrently where the runtime supports async KV lookups; results
    /// keep request order. The default calls [`Self::admin_get`] sequentially.
    fn admin_get_many(&self, keys: &[&str]) -> Vec<Result<Option<crate::admin::Record>, String>> {
        keys.iter().map(|key| self.admin_get(key)).collect()
    }
    /// Read an outbox key's NDJSON body without wrapping it in a JSON `Value` tree.
    fn admin_get_raw(&self, key: &str) -> Result<Option<crate::admin::RawRecord>, String> {
        Ok(self.admin_get(key)?.and_then(|record| {
            record.value["ndjson"]
                .as_str()
                .map(|body| crate::admin::RawRecord {
                    generation: record.generation,
                    body: body.to_owned(),
                })
        }))
    }
    /// Batched variant of [`Self::admin_get_raw`]; results keep request order.
    fn admin_get_raw_many(
        &self,
        keys: &[&str],
    ) -> Vec<Result<Option<crate::admin::RawRecord>, String>> {
        keys.iter().map(|key| self.admin_get_raw(key)).collect()
    }
    /// Conditional CAS for raw NDJSON outbox values, avoiding JSON string escaping.
    fn admin_cas_raw(
        &self,
        key: &str,
        generation: Option<&str>,
        body: &str,
    ) -> Result<bool, String> {
        self.admin_cas(key, generation, &json!({ "ndjson": body }))
    }
    fn admin_get_fresh(
        &self,
        key: &str,
        _token: &str,
    ) -> Result<Option<crate::admin::Record>, String> {
        self.admin_get(key)
    }
    /// Like [`Runtime::admin_get_fresh`], reusing an already-fetched local KV lookup result
    /// (`Some(record_opt)`) so callers avoid issuing a duplicate `kv.lookup`.
    fn admin_get_fresh_with_local(
        &self,
        key: &str,
        token: &str,
        _local: Option<Option<crate::admin::Record>>,
    ) -> Result<Option<crate::admin::Record>, String> {
        self.admin_get_fresh(key, token)
    }
    fn mark_kv_stale(&self, _key: &str, _generation: &str) {}
    fn admin_cas(
        &self,
        _key: &str,
        _generation: Option<&str>,
        _value: &Value,
    ) -> Result<bool, String> {
        Err("control_plane_unavailable".into())
    }
    /// Like [`Runtime::admin_cas`], also returning the authoritative new generation when the
    /// backend reports one (such as a KV REST PUT `generation` header).
    fn admin_cas_gen(
        &self,
        key: &str,
        generation: Option<&str>,
        value: &Value,
    ) -> Result<(bool, Option<String>), String> {
        self.admin_cas(key, generation, value)
            .map(|committed| (committed, None))
    }
    fn admin_delete_fresh(&self, _key: &str, _token: &str) -> Result<(), String> {
        Err("control_plane_unavailable".into())
    }
    fn admin_api(
        &self,
        _request: crate::admin::ApiRequest<'_>,
    ) -> Result<crate::admin::ApiResponse, String> {
        Err("control_plane_unavailable".into())
    }
    fn admin_api_raw(
        &self,
        _request: crate::admin::ApiRawRequest<'_>,
    ) -> Result<crate::admin::ApiResponse, String> {
        Err("control_plane_unavailable".into())
    }
    fn scorer_package(&self) -> Option<Vec<u8>> {
        crate::admin::scoring::EMBEDDED_SCORER_PACKAGE.map(|bytes| bytes.to_vec())
    }
    fn admin_fos(
        &self,
        _request: crate::admin::FosRequest<'_>,
    ) -> Result<crate::admin::FosResponse, String> {
        Err("control_plane_unavailable".into())
    }
    fn admin_cdn_get(
        &self,
        _service_id: &str,
        _key: &str,
        _cdn_key: &str,
        _max_bytes: usize,
        _timeout: std::time::Duration,
    ) -> Result<crate::admin::FosResponse, String> {
        Err("control_plane_unavailable".into())
    }
    #[allow(clippy::too_many_arguments)]
    fn admin_cdn_read(
        &self,
        service_id: &str,
        key: &str,
        cdn_key: &str,
        max_bytes: usize,
        timeout: std::time::Duration,
        range: Option<(u64, u64)>,
    ) -> Result<crate::admin::FosResponse, String> {
        if range.is_some() {
            return Err("cdn_range_unavailable".into());
        }
        self.admin_cdn_get(service_id, key, cdn_key, max_bytes, timeout)
    }
    /// [`Self::admin_cdn_get`] of the first `(key, max_bytes)`, within `timeout`. The rest
    /// answer [`PREFETCH_UNREAD`]; a runtime with concurrency first sends them, one backend call
    /// each, and leaves their answers unread until a later [`Self::admin_cdn_read`] of the key,
    /// so no speculative header or body wait can hold this read.
    fn admin_cdn_get_many(
        &self,
        service_id: &str,
        keys: &[(String, usize)],
        cdn_key: &str,
        timeout: std::time::Duration,
    ) -> Vec<Result<crate::admin::FosResponse, String>> {
        keys.iter()
            .enumerate()
            .map(|(index, (key, max))| {
                if index == 0 {
                    self.admin_cdn_get(service_id, key, cdn_key, *max, timeout)
                } else {
                    Err(PREFETCH_UNREAD.to_owned())
                }
            })
            .collect()
    }
    /// Records speculative reads sent by [`Self::admin_cdn_get_many`] and never read.
    fn release_unread(&self) {}
    /// Speculative reads of `service_id` sent and charged but not read yet, by object key, with
    /// the response limit each was sent for. A later read of the key resumes it without
    /// another backend call.
    fn admin_unread(&self, _service_id: &str) -> std::collections::BTreeMap<String, usize> {
        Default::default()
    }
    /// Whether [`Self::admin_fos_many`] sends its requests concurrently; speculative reads use
    /// it only then.
    fn admin_fos_concurrent(&self) -> bool {
        false
    }
    /// Sends every request, concurrently where the runtime can, charging one backend call each;
    /// results keep request order. The default sends them one after another.
    fn admin_fos_many(
        &self,
        requests: Vec<crate::admin::FosRequest<'_>>,
    ) -> Vec<Result<crate::admin::FosResponse, String>> {
        requests
            .into_iter()
            .map(|request| self.admin_fos(request))
            .collect()
    }
    fn admin_remaining_calls(&self) -> u32 {
        32
    }
    fn usage_agg(&self) -> Option<&crate::telemetry::usage::UsageAgg> {
        None
    }
    fn set_telemetry_budget(&self, _on: bool) {}
    fn api_log(&self) -> Option<&crate::telemetry::api::ApiLog> {
        None
    }
    fn admin_elapsed(&self, started: std::time::Instant) -> std::time::Duration {
        started.elapsed()
    }
    fn admin_wait(&self, millis: u64) {
        std::thread::sleep(std::time::Duration::from_millis(millis));
    }
    fn admin_event(&self, _event: Value) {}
    fn core_cache_replace(
        &self,
        _key: &str,
        _surrogate_keys: &[&str],
        _ttl: std::time::Duration,
        _update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
    ) -> Result<(), CoreCacheError> {
        Err(CoreCacheError::Unsupported)
    }
    /// Overwrites a cache entry without reading or returning the previous value.
    fn core_cache_put(
        &self,
        key: &str,
        surrogate_keys: &[&str],
        ttl: std::time::Duration,
        body: Vec<u8>,
        meta: Vec<u8>,
    ) -> Result<(), CoreCacheError> {
        self.core_cache_replace(key, surrogate_keys, ttl, &|_| (body.clone(), meta.clone()))
    }
    fn core_cache_lookup(&self, _key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
        Err(CoreCacheError::Unsupported)
    }
    fn core_cache_purge(&self, _surrogate: &str) -> Result<(), CoreCacheError> {
        Err(CoreCacheError::Unsupported)
    }
    fn admin_charge_call(&self) -> Result<(), String> {
        Ok(())
    }
    /// Core Cache operations made so far in this execution.
    fn cache_ops(&self) -> u32 {
        0
    }
    fn kv_ops(&self) -> u32 {
        0
    }
    fn kv_class_a_ops(&self) -> u32 {
        0
    }
    fn kv_class_b_ops(&self) -> u32 {
        0
    }
    fn secret_reads(&self) -> u32 {
        0
    }
    fn cache_lookups(&self) -> u32 {
        0
    }
    fn cache_replaces(&self) -> u32 {
        0
    }
    fn purges(&self) -> u32 {
        0
    }
    /// Requests sent to the peer worker so far in this execution; each is a billed execution.
    fn worker_requests(&self) -> u32 {
        0
    }
    fn execution_backend_calls(&self) -> Option<u32> {
        None
    }
    fn execution_vcpu_ms(&self) -> Option<u64> {
        None
    }
    /// Fastly-billed Compute usage of the app and worker services over `[from, to]` (unix s).
    fn compute_billing(&self, _from: u64, _to: u64) -> Result<Value, String> {
        Err("compute_billing_unavailable".into())
    }
    /// Fastly Stats `requests` and `edge_requests` per UTC day for the logged service over `[from, to]` (unix s).
    fn logged_traffic(&self, _service_id: &str, _from: u64, _to: u64) -> Result<Value, String> {
        Err("logged_traffic_unavailable".into())
    }
    /// Fastly Stats hourly buckets `[{start_time, <field>...}]` of `fields` for `service_id` over `[from, to)` (unix s).
    fn service_stats(
        &self,
        _service_id: &str,
        _from: u64,
        _to: u64,
        _fields: &[&str],
    ) -> Result<Value, String> {
        Err("service_stats_unavailable".into())
    }
    fn kv_list(&self, _prefix: &str, _cursor: Option<&str>, _limit: u32) -> Result<KvPage, String> {
        Err("unsupported".into())
    }
    fn kv_delete(&self, _key: &str) -> Result<(), String> {
        Err("unsupported".into())
    }
    /// One bounded delete request to the peer worker service.
    fn worker_delete(&self, _body: &Value) -> Result<Value, String> {
        Err("worker_unavailable".into())
    }
    /// Sends every `(path, body)` POST to the peer worker concurrently, charging one call each up
    /// front, and waits at most `deadline` for all of them. Results keep request order; a request
    /// that has not answered by then is `Err("worker_deadline")`.
    fn worker_dispatch(
        &self,
        requests: &[(String, Value)],
        _deadline: std::time::Duration,
    ) -> Vec<Result<Value, String>> {
        requests
            .iter()
            .map(|_| Err("worker_unavailable".into()))
            .collect()
    }
    /// Like `admin_fos`, also returning the response `ETag` header when there is one.
    fn admin_fos_etag(
        &self,
        request: crate::admin::FosRequest<'_>,
    ) -> Result<(crate::admin::FosResponse, Option<String>), String> {
        self.admin_fos(request).map(|response| (response, None))
    }
    /// Like [`Self::admin_fos_etag`], sending every request concurrently where the runtime
    /// allows; results keep request order. The default calls [`Self::admin_fos_etag`]
    /// sequentially.
    fn admin_fos_etag_many(
        &self,
        requests: Vec<crate::admin::FosRequest<'_>>,
    ) -> Vec<Result<(crate::admin::FosResponse, Option<String>), String>> {
        requests
            .into_iter()
            .map(|request| self.admin_fos_etag(request))
            .collect()
    }
    fn vcpu_ms(&self) -> u64 {
        0
    }
    /// The sandbox's current memory use in MiB, when the runtime reports it.
    fn heap_mib(&self) -> Option<u32> {
        None
    }
    fn linear_memory_high_water_bytes(&self) -> Option<u64> {
        None
    }
    fn pop(&self) -> Option<String> {
        None
    }
    fn on_log_shield(&self) -> bool {
        false
    }
    /// Starts the next clock turn now, for a turn that stopped with work left: `GET path` on the
    /// front with the CDN key and `x-fla-continue: depth`, which the front passes past its cache.
    /// Runtimes without a front do nothing.
    fn continue_clock(&self, _path: &str, _depth: u32) -> Result<(), String> {
        Ok(())
    }
    fn setup_missing(&self, _control_plane: bool) -> Result<Vec<crate::setup::MissingEntry>, String>
    where
        Self: Sized,
    {
        missing_entries(self)
    }
    fn realtime_api(
        &self,
        _path: &str,
        _token: &str,
        _timeout: std::time::Duration,
    ) -> Result<(u16, Value), String> {
        Err("rt_unavailable".into())
    }
}

impl<T: Runtime + ?Sized> AdminStateStore for T {
    fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
        Runtime::admin_get(self, key)
    }

    fn admin_cas(
        &self,
        key: &str,
        generation: Option<&str>,
        value: &Value,
    ) -> Result<bool, String> {
        Runtime::admin_cas(self, key, generation, value)
    }
}

impl<T: Runtime + ?Sized> RandomSource for T {
    fn random(&self) -> Result<[u8; 32], String> {
        Runtime::random(self)
    }
}

impl<T: Runtime + ?Sized> Clock for T {
    fn now(&self) -> u64 {
        Runtime::now(self)
    }
}

#[derive(Default)]
struct Trace {
    actor: Option<String>,
    debug_calls_allowed: bool,
    rows: Vec<Value>,
    dropped: u64,
    truncation_reason: Option<&'static str>,
}

/// Consecutive self-continued clock turns before the probes take over again, so a job that keeps
/// reporting work left can't chain executions without end (3 continuations = 4 turns = 8 front
/// POP visits across edge+shield, staying within Fastly's loop-detection limit).
pub const MAX_CLOCK_CONTINUATIONS: u32 = 3;

/// The depth the continuation of a clock request carries (its `x-fla-continue` plus one), or
/// `None` once the chain reaches [`MAX_CLOCK_CONTINUATIONS`].
/// Defense-in-depth: only honor `x-fla-continue` when the front VCL authenticated the request and
/// stamped `x-fla-tick-pass: 1`, so a spoofed header can never suppress clock self-continuation.
fn next_continuation(request: &Request) -> Option<u32> {
    let depth = if request.header("x-fla-tick-pass") == Some("1") {
        request
            .header("x-fla-continue")
            .and_then(|value| value.trim().parse::<u32>().ok())
            .unwrap_or(0)
    } else {
        0
    };
    (depth < MAX_CLOCK_CONTINUATIONS).then_some(depth + 1)
}

pub struct Shell<'a, R: Runtime, S: StateStore> {
    runtime: &'a R,
    state: &'a S,
    assets: &'a [Asset],
    trace: std::cell::RefCell<Trace>,
    timings: std::cell::RefCell<Vec<(&'static str, std::time::Duration)>>,
    catalog_stats: std::cell::Cell<Option<crate::ingest::catalog::discovery::WalkStats>>,
    active_service_cache: std::cell::RefCell<Option<Option<crate::admin::Service>>>,
}

pub fn unauthenticated_probe_status(
    runtime: &impl Runtime,
    peer_probe: impl FnOnce() -> Result<u16, String>,
) -> Result<u16, String> {
    let local = Shell::new(runtime, &crate::state::MemoryStore::default(), &[])
        .handle(&Request {
            method: "GET".into(),
            path: "/".into(),
            ..Default::default()
        })
        .status;
    if local != 403 {
        return Ok(local);
    }
    peer_probe()
}

impl<'a, R: Runtime, S: StateStore> Shell<'a, R, S> {
    pub fn new(runtime: &'a R, state: &'a S, assets: &'a [Asset]) -> Self {
        Self {
            runtime,
            state,
            assets,
            trace: Default::default(),
            timings: Default::default(),
            catalog_stats: Default::default(),
            active_service_cache: Default::default(),
        }
    }

    fn active_service(&self) -> Option<crate::admin::Service> {
        if let Some(cached) = self.active_service_cache.borrow().clone() {
            return cached;
        }
        let loaded = crate::admin::active_service(self.runtime).ok().flatten();
        *self.active_service_cache.borrow_mut() = Some(loaded.clone());
        loaded
    }

    fn timed<T>(&self, phase: &'static str, run: impl FnOnce() -> T) -> T {
        let started = std::time::Instant::now();
        let value = run();
        self.timings.borrow_mut().push((phase, started.elapsed()));
        value
    }

    fn front_authorized(&self, request: &Request) -> bool {
        let front_key = match self.runtime.secret("front_key") {
            Ok(Some(key)) if !key.is_empty() => key,
            _ => return false,
        };
        let supplied = request.header("x-fla-front-key").unwrap_or("");
        compute_common::crypto::constant_time_secret_eq(supplied, &front_key)
    }

    fn clock_response(&self, path: &str) -> Response {
        let ttl = crate::admin::clock_ttl_s(self.runtime, path);
        Response::new(200, r#"{"ok":true}"#)
            .header("content-type", "application/json")
            .header("cache-control", format!("public, max-age={ttl}"))
            .header("x-fla-tick-ttl", ttl.to_string())
    }

    /// After a clock turn: when it left work (the record still wants a run and no lease is held),
    /// start the next turn now instead of waiting for a probe to reach the shield. A failed
    /// continuation is logged by the runtime and the next probe starts the turn, as before.
    fn continue_clock(&self, request: &Request, path: &str) {
        let Some(depth) = next_continuation(request) else {
            return;
        };
        if crate::admin::schedule::clock_continue_wanted(self.runtime, path) {
            // The runtime logs each attempt with its outcome (`clock.continue`); on failure the
            // next probe starts the turn, as it did before continuations.
            let _outcome = self.runtime.continue_clock(path, depth);
        }
    }

    /// The response a front-authorized clock probe (`GET /_tick` or `/_flush`) gets before its
    /// work runs, so the health check never waits on a long job. `None` for anything else,
    /// which `handle` answers as usual.
    pub fn clock_ack(&self, request: &Request) -> Option<Response> {
        let path = request.path.split('?').next().unwrap_or_default();
        (request.method == "GET"
            && matches!(path, "/_tick" | "/_flush")
            && self.front_authorized(request)
            && !crate::admin::clock_forbidden(self.runtime))
        .then(|| self.clock_response(path))
    }

    /// Claims a due clock turn in Core Cache *before* building the `200 OK` ack so the front
    /// health check receives `x-fla-tick-ttl: 5` instead of `1` while the turn runs.
    pub fn prepare_clock(
        &self,
        request: &Request,
    ) -> Option<(Response, crate::admin::PreparedClock)> {
        let path = request.path.split('?').next().unwrap_or_default();
        if !(request.method == "GET"
            && matches!(path, "/_tick" | "/_flush")
            && self.front_authorized(request)
            && !crate::admin::clock_forbidden(self.runtime))
        {
            return None;
        }
        let prepared = crate::admin::prepare_clock_turn(self.runtime, path).ok()?;
        Some((self.clock_response(path), prepared))
    }

    pub fn finish_clock(
        &self,
        request: &Request,
        prepared: crate::admin::PreparedClock,
    ) -> Response {
        let path = request.path.split('?').next().unwrap_or_default();
        let response = match crate::admin::finish_clock_turn(self.runtime, prepared) {
            Ok((ran, _)) => {
                if ran {
                    self.continue_clock(request, path);
                }
                self.clock_response(path)
            }
            Err(reason) => auth_error(storage(reason), &request.path),
        };
        self.runtime.release_unread();
        response
    }

    pub fn handle(&self, request: &Request) -> Response {
        self.trace.take();
        self.catalog_stats.set(None);
        self.active_service_cache.take();
        if !self.front_authorized(request) {
            return error(403, "Front authentication required");
        }
        let started = std::time::Instant::now();
        let vcpu = VcpuSpan::start(self.runtime);
        let mut response = match self.route(request) {
            Ok(response) => response,
            Err(failure) => auth_error(failure, &request.path),
        };
        if matches!(response.status, 401 | 403) {
            if request.cookie("fla_cdn").is_some() {
                response = response.cookie(auth::clear_cdn_cookie());
            }
            if request.cookie(auth::HOST_CDN_COOKIE_NAME).is_some() {
                response = response.cookie(auth::clear_host_cdn_cookie());
            }
        }
        let response = self.record_request(request, response, started, vcpu);
        let mut timing = vec![("app", started.elapsed())];
        timing.append(&mut self.timings.borrow_mut());
        let response = response.server_timing(&timing);
        match self.catalog_stats.take() {
            Some(stats) => response.append_server_timing(&stats.format_server_timing()),
            None => response,
        }
    }

    fn record_request(
        &self,
        request: &Request,
        mut response: Response,
        started: std::time::Instant,
        vcpu: VcpuSpan,
    ) -> Response {
        use crate::telemetry::{
            api::{self, drain_runtime_rows_with_page_load_id},
            flush_request_buffer, write_log, LogBuffer, WritableLogKind,
        };
        let path = request.path.split('?').next().unwrap_or(&request.path);
        if !(path.starts_with("/api/") || path.starts_with("/auth/")) {
            return response;
        }
        let unauthenticated_failure =
            self.trace.borrow().actor.is_none() && matches!(response.status, 401 | 403 | 404);
        if unauthenticated_failure {
            return response;
        }
        let vcpu_ms = vcpu.elapsed(self.runtime);
        let duration_ms = started.elapsed().as_millis() as u64;
        let trace = self.trace.take();
        let page_load_id = api::sanitize_page_load_id(request.header("x-page-load-id"));
        let harness = trace
            .actor
            .as_ref()
            .and_then(|_| api::sanitize_harness_label(request.header("x-fla-harness")));
        if let Some(label) = harness.as_deref() {
            if let Some(usage) = self.runtime.usage_agg() {
                usage.mark_harness(label);
            }
        }
        if trace.actor.is_some() {
            response = response.header("x-fla-vcpu-ms", vcpu_ms.to_string());
        }
        let wants_debug_response = trace.actor.is_some()
            && trace.debug_calls_allowed
            && request.header("x-debug-responses") == Some("1");
        if wants_debug_response {
            if let Some(trace_id) = trace_id_from_parent(request.header("traceparent")) {
                response = response.header("x-fla-trace-id", trace_id);
            }
        }
        let normalized = api::normalize_path(path);
        let compute_row = !api::is_exempt(&request.method, &normalized, response.status)
            && !api::folds_into_beacon(
                &request.method,
                &normalized,
                response.status,
                request.header("x-fla-fold-telemetry"),
            );
        self.runtime.release_unread();
        let runtime_rows = self.runtime.usage_agg().is_some_and(|u| !u.is_empty())
            || self.runtime.api_log().is_some_and(|l| !l.is_empty());
        if !compute_row && trace.rows.is_empty() && trace.dropped == 0 && !runtime_rows {
            return response;
        }
        self.runtime.set_telemetry_budget(true);
        let sid = self
            .active_service()
            .map_or_else(|| "global".to_owned(), |service| service.service_id);
        let request_id = self
            .runtime
            .random()
            .map_or_else(|_| "request".to_owned(), |bytes| hex::encode(&bytes[..8]));
        let buffer = LogBuffer::new(&sid, &request_id);
        if compute_row {
            let mut row = json!({
                "source": "compute_api", "method": request.method, "path": normalized,
                "status_code": response.status, "duration_ms": duration_ms,
                "vcpu_ms": vcpu_ms, "actor": trace.actor,
                "kv_ops": self.runtime.kv_ops(),
                "cache_lookups": self.runtime.cache_lookups(),
                // Avoid the "secret" substring so telemetry::redact preserves this counter.
                "secstore_reads": self.runtime.secret_reads(),
            });
            if let Some(reason) = trace.truncation_reason {
                row["truncation_reason"] = json!(reason);
            }
            let mut details = serde_json::Map::new();
            if let Some(label) = harness.as_deref() {
                details.insert("harness".into(), json!(label));
            }
            if let Some(id) = page_load_id.as_deref() {
                details.insert("page_load_id".into(), json!(id));
            }
            if !details.is_empty() {
                row["details_json"] = json!(Value::Object(details).to_string());
            }
            write_log(self.runtime, &buffer, WritableLogKind::ApiTelemetry, row);
        }
        for mut row in trace.rows {
            row["actor"] = json!(trace.actor);
            write_log(self.runtime, &buffer, WritableLogKind::ApiTelemetry, row);
        }
        for _ in 0..trace.dropped {
            buffer.note_dropped();
        }
        let debug_calls =
            drain_runtime_rows_with_page_load_id(self.runtime, &buffer, page_load_id.as_deref());
        if wants_debug_response && !debug_calls.is_empty() {
            if let Ok(encoded) = serde_json::to_string(&debug_calls) {
                response = response.header("x-fla-debug-calls", encoded);
            }
        }
        let outcome = flush_request_buffer(self.runtime, &buffer);
        self.runtime.set_telemetry_budget(false);
        if let Some((name, value)) = outcome.header() {
            response = response.header(name, value);
        }
        if let Some(error) = outcome.outbox_error {
            self.runtime
                .admin_event(json!({"event": "log.outbox_error", "error": error}));
        }
        response
    }

    fn beacon(&self, request: &Request) -> Response {
        use crate::telemetry::api::{self, BeaconError, BEACON_MAX_BYTES};
        if request.body.len() > BEACON_MAX_BYTES {
            return error(413, "Beacon too large");
        }
        if !crate::telemetry::dev_telemetry_available(self.runtime) {
            return Response::new(204, Vec::new()).private();
        }
        let page_load_id = request.header("x-page-load-id");
        // Folded file reads are request accounting, so they are kept even with query telemetry off.
        let harness = api::sanitize_harness_label(request.header("x-fla-harness"));
        let mut rows: Vec<Value> =
            api::folded_file_row(&request.body, page_load_id, harness.as_deref())
                .into_iter()
                .collect();
        let reads = api::direct_reads(&request.body);
        if api::operational_settings(self.runtime).browser_query_telemetry {
            match api::sanitize_beacon_with_page_load_id(&request.body, page_load_id) {
                Ok(row) if reads.is_empty() || api::has_query_fields(&row) => rows.push(row),
                Ok(_) => {}
                Err(BeaconError::TooLarge) => return error(413, "Beacon too large"),
                Err(BeaconError::Invalid) => return error(400, "Invalid beacon"),
            }
        }
        if (rows.is_empty() && reads.is_empty())
            || !crate::telemetry::effective_dev_telemetry(self.runtime)
        {
            return Response::new(204, Vec::new()).private();
        }
        let session = request.cookie("fla_session").unwrap_or_default();
        let session_key = &compute_common::crypto::sha256_hex(session.as_bytes())[..16];
        let mut trace = self.trace.borrow_mut();
        if api::beacon_allowed(self.runtime, session_key, self.runtime.now()) {
            trace.rows.extend(rows);
            if let Some(usage) = self.runtime.usage_agg() {
                for (dataset, cache, count, bytes) in reads {
                    usage.record_browser_reads(dataset, cache, count, bytes);
                }
            }
        } else {
            trace.dropped += (rows.len() + reads.len()) as u64;
        }
        Response::new(204, Vec::new()).private()
    }

    fn route(&self, request: &Request) -> Result<Response, AuthError> {
        let path = request
            .path
            .split('?')
            .next()
            .unwrap_or(&request.path)
            .trim_end_matches('/');
        let clean_unauth_route = path
            .strip_suffix(".html")
            .or_else(|| path.strip_suffix(".txt"))
            .unwrap_or(path);
        if matches!(request.method.as_str(), "GET" | "HEAD")
            && (crate::routes_generated::UNAUTHENTICATED_STATIC_ROUTES
                .contains(&clean_unauth_route)
                || matches!(path, "/fastly.svg" | "/favicon.ico")
                || path.starts_with("/_next/")
                || path.starts_with("/duckdb/")
                || path.starts_with("/geo/")
                || path.starts_with("/maplibre-gl-")
                || (crate::routes_generated::UNAUTHENTICATED_STATIC_ROUTES
                    .iter()
                    .any(|r| {
                        path.strip_prefix(r)
                            .is_some_and(|rest| rest.starts_with("/__next."))
                    })
                    && path.ends_with(".txt")))
        {
            return Ok(self.static_response(request));
        }
        if request.method == "GET" && path == "/healthz" {
            return Ok(json_response(
                json!({"healthy": missing_entries(self.runtime).map_err(storage)?.is_empty()}),
            ));
        }
        if request.method == "GET" && path == "/version" {
            return Ok(json_response(json!({"build_sha": env!("FLA_BUILD_SHA")})));
        }
        if request.method == "GET" && path == "/_tick" {
            if request.path.split('?').next() != Some("/_tick") {
                return Err(AuthError::Forbidden);
            }
            return match crate::admin::record_tick(self.runtime, "clock", "clock") {
                Ok(_) => {
                    self.continue_clock(request, "/_tick");
                    Ok(self.clock_response("/_tick"))
                }
                Err(crate::admin::TickError::WorkerForbidden) => Err(AuthError::Forbidden),
                Err(reason) => Err(storage(reason.to_string())),
            };
        }
        if request.method == "GET" && path == "/_flush" {
            if request.path.split('?').next() != Some("/_flush") {
                return Err(AuthError::Forbidden);
            }
            return match crate::admin::record_flush(self.runtime) {
                Ok(_) => {
                    self.continue_clock(request, "/_flush");
                    Ok(self.clock_response("/_flush"))
                }
                Err(crate::admin::FlushError::WorkerForbidden) => Err(AuthError::Forbidden),
                Err(reason) => Err(storage(reason.to_string())),
            };
        }
        let control_plane = is_control_plane_route(path);
        let missing = self.runtime.setup_missing(control_plane).map_err(storage)?;
        let setup_page = is_setup_page(path);
        if !missing.is_empty() {
            if request.method == "GET" && path == "/api/setup" {
                let missing: Vec<Value> = missing
                    .iter()
                    .map(|entry| {
                        json!({
                            "store": entry.store, "name": entry.name, "command": entry.command,
                        })
                    })
                    .collect();
                return Ok(json_response(
                    json!({"complete":false,"accepted":false,"missing":missing}),
                ));
            }
            if matches!(request.method.as_str(), "GET" | "HEAD")
                && (setup_page
                    || path.starts_with("/_next/")
                    || matches!(path, "/favicon.ico" | "/fastly.svg"))
            {
                let response = self.static_response(request);
                return Ok(if setup_page {
                    response.private()
                } else {
                    response
                });
            }
            return Ok(if path.starts_with("/api/") {
                error(503, "Complete store setup first")
            } else {
                Response::redirect("/setup")
            });
        }
        let auth_started = std::time::Instant::now();
        let config = self.auth_config(!control_plane)?;
        let auth = AuthService::new(self.state, &config);
        let ip = request
            .header("fastly-client-ip")
            .ok_or(AuthError::InvalidInput)?;
        if ip.parse::<std::net::IpAddr>().is_err() {
            return Err(AuthError::InvalidInput);
        }
        let now = self.runtime.now();
        let front_rl = request.header("x-fla-front-rl") == Some("1");
        let setup_grant = request.cookie("fla_setup");
        let setup_grant = setup_grant.as_deref();
        if request.method != "GET" && request.method != "HEAD" {
            if request.header("origin") != Some(config.origin.as_str()) {
                return Err(AuthError::Forbidden);
            }
            if request
                .header("content-type")
                .is_none_or(|value| value.split(';').next() != Some("application/json"))
            {
                return Err(AuthError::InvalidInput);
            }
        }
        let is_auth = path == "/api/setup/accept" || path.starts_with("/api/auth/");
        let is_auth_page = setup_page || legacy_auth_redirect(&request.path, path).is_some();
        if !front_rl && (is_auth_page || path.starts_with("/api/") || path.starts_with("/auth/")) {
            auth.check_rate_limit(ip, is_auth && path.ends_with("/options"), now)?;
        }
        let outcome = self.auth_route(&auth, request, path, setup_grant, ip, now);
        if let Some(result) = outcome {
            return match result {
                Err(failure) if is_signin_failure(&failure) => {
                    if path == "/api/auth/register/options"
                        && matches!(failure, AuthError::Unauthorized | AuthError::SetupClosed)
                        && setup_grant.is_none()
                        && !has_nonempty_invite_token(&request.body)
                    {
                        return Err(failure);
                    }
                    let clear_setup = path == "/api/auth/register/options"
                        && matches!(failure, AuthError::Unauthorized | AuthError::SetupClosed)
                        && setup_grant.is_some();
                    if !front_rl {
                        auth.record_failure(
                            ip,
                            auth_endpoint(path),
                            "authentication_failure",
                            now,
                        )?;
                    }
                    let mut resp = auth_error(failure, path).header("x-fla-auth-fail", "1");
                    if clear_setup {
                        resp = resp.cookie(auth::clear_setup_cookie());
                    }
                    Ok(resp)
                }
                other => other,
            };
        }
        let had_session_cookie = request.cookie("fla_session").is_some();
        let mut session_expired = false;
        let checks_route =
            path == "/api/admin/system-checks" && matches!(request.method.as_str(), "GET" | "POST");
        let had_checks_setup_cookie = checks_route && setup_grant.is_some();
        let result: Result<Response, AuthError> = (|| {
            let authenticated = request
                .cookie("fla_session")
                .and_then(|cookie| match auth.authenticate_full(&cookie, now) {
                    Ok(triple) => Some(Ok(triple)),
                    Err(AuthError::SessionExpired) => {
                        session_expired = true;
                        None
                    }
                    Err(AuthError::Unauthorized) => None,
                    Err(other) => Some(Err(other)),
                })
                .transpose()?;
            self.timings
                .borrow_mut()
                .push(("auth", auth_started.elapsed()));
            let auth_epoch = authenticated.as_ref().map_or(0, |(_, _, epoch)| *epoch);
            let auth_settings = authenticated
                .as_ref()
                .map(|(_, settings, _)| settings.clone());
            let user = authenticated.map(|(user, _, _)| user);
            let debug_calls_allowed = if request.header("x-debug-responses") == Some("1") {
                user.as_ref()
                    .zip(auth_settings.as_ref())
                    .is_some_and(|(user, settings)| {
                        auth::settings::allows_debug_role(
                            &settings.api_call_debug_visibility,
                            user.role,
                        )
                    })
            } else {
                false
            };
            {
                let mut trace = self.trace.borrow_mut();
                trace.actor = user.as_ref().map(|user| user.id.clone());
                trace.debug_calls_allowed = debug_calls_allowed;
            }
            if request.method == "POST" && path == "/api/telemetry/query" {
                user.as_ref().ok_or(AuthError::Unauthorized)?;
                return Ok(self.beacon(request));
            }
            if path == "/api/admin/system-checks"
                && matches!(request.method.as_str(), "GET" | "POST")
            {
                match &user {
                    Some(user) if user.role == Role::Admin => (),
                    Some(_) => return Err(AuthError::Forbidden),
                    None => {
                        auth.check_setup_grant(setup_grant.ok_or(AuthError::Unauthorized)?, now)?
                    }
                }
                return Ok(json_response(
                    self.runtime.checks(front_rl).map_err(storage)?,
                ));
            }
            if path == "/api/bootstrap/shared" && request.method == "GET" {
                let user = user.as_ref().ok_or(AuthError::Unauthorized)?;
                return self.bootstrap_shared_response(user, request);
            }
            if matches!(
                path,
                "/api/services" | "/api/log-fields/catalog" | "/api/rum/versions"
            ) && request.method == "GET"
            {
                let user = user.as_ref().ok_or(AuthError::Unauthorized)?;
                let response = crate::admin::handle(self.runtime, &user.id, request);
                if path == "/api/services" {
                    let mut response = if user.role != Role::Admin {
                        redact_services(response)
                    } else {
                        response
                    };
                    if response.status == 200 {
                        if is_fresh_query(request) {
                            response = response.header("cache-control", "private, no-store");
                        } else if let Some(sid) = crate::admin::installed_service_id(self.runtime) {
                            response = response
                                .header("cache-control", "private, max-age=30")
                                .header(
                                    "surrogate-control",
                                    "max-age=300, stale-while-revalidate=60",
                                )
                                .header("surrogate-key", format!("fla-config-{sid}"));
                        }
                    }
                    return Ok(crate::http::with_etag(request, response));
                }
                if response.status == 200 {
                    let response = response
                        .header("cache-control", catalog_cache_control(request))
                        .header(
                            "surrogate-control",
                            "max-age=3600, stale-while-revalidate=300, stale-if-error=3600",
                        )
                        .header("surrogate-key", "fla-html");
                    return Ok(response);
                }
                return Ok(response);
            }
            if path == "/api/bot-sources/classifier" && request.method == "GET" {
                user.as_ref().ok_or(AuthError::Unauthorized)?;
                return Ok(
                    match crate::admin::bot_sources::handle(self.runtime, request) {
                        Ok(response) => {
                            if response.status == 200 {
                                let response = if is_fresh_query(request) {
                                    response.header("cache-control", "private, no-store")
                                } else {
                                    response
                                        .header("cache-control", "private, max-age=300")
                                        .header(
                                            "surrogate-control",
                                            "max-age=1800, stale-while-revalidate=60",
                                        )
                                        .header("surrogate-key", "fla-bot-classifier")
                                };
                                crate::http::with_etag(request, response)
                            } else {
                                response
                            }
                        }
                        Err(error) => Response::json(
                            error.status,
                            &json!({
                                "detail": {"error": error.code, "message": error.code},
                                "error": error.code,
                            }),
                        ),
                    },
                );
            }
            if matches!(path, "/api/realtime/seed" | "/api/realtime/tick")
                && request.method == "GET"
            {
                let _user = user.as_ref().ok_or(AuthError::Unauthorized)?;
                let raw_cursor = if path == "/api/realtime/tick" {
                    request.query_param("cursor")
                } else {
                    None
                };
                let cursor = if path == "/api/realtime/tick" {
                    match raw_cursor.as_deref() {
                        Some(raw) => match raw.parse::<u64>() {
                            Ok(value) => value,
                            Err(_) => return Ok(error(400, "Invalid cursor.")),
                        },
                        None => 0,
                    }
                } else {
                    0
                };
                let requested_sid = request.query_param("service_id").or_else(|| {
                    request
                        .header("x-service-id")
                        .filter(|value| !value.is_empty())
                        .map(str::to_owned)
                });
                let active = crate::admin::active_service(self.runtime).map_err(storage)?;
                let active_sid = active.as_ref().map(|service| service.service_id.clone());
                let payload = match (active, path) {
                    (None, _) if requested_sid.is_some() => {
                        return Ok(error(404, "Service not found."));
                    }
                    (None, "/api/realtime/seed") => json!({"ticks": [], "cursor": 0}),
                    (None, _) => json!({
                        "tick": crate::realtime::gap_tick_payload(now),
                        "cursor": cursor,
                    }),
                    (Some(service), _)
                        if requested_sid
                            .as_deref()
                            .is_some_and(|sid| sid != service.service_id) =>
                    {
                        return Ok(error(404, "Service not found."));
                    }
                    (Some(service), "/api/realtime/seed") => {
                        crate::realtime::seed_response(self.runtime, &service, now)
                    }
                    (Some(service), _) => {
                        crate::realtime::tick_response(self.runtime, &service, cursor, now)
                    }
                };
                let is_error_tick = crate::realtime::is_error_tick_response(&payload);
                let mut response = json_response(payload);
                if !is_fresh_query(request) {
                    if let Some(sid) = active_sid {
                        if path == "/api/realtime/seed" {
                            response = response
                                .header("cache-control", "private, max-age=15")
                                .header("surrogate-control", "max-age=15")
                                .header("surrogate-key", format!("fla-rt-{sid}"));
                        } else if !is_error_tick
                            && raw_cursor.as_deref().is_some_and(|raw| {
                                !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit())
                            })
                        {
                            response = response
                                .header("cache-control", "private, max-age=1")
                                .header("surrogate-control", "max-age=1")
                                .header("surrogate-key", format!("fla-rt-{sid}"));
                        }
                    }
                }
                return Ok(response);
            }
            if path == "/api/mcp" {
                let user = user.as_ref().ok_or(AuthError::Unauthorized)?;
                if request.method != "POST" {
                    return Err(AuthError::NotFound);
                }
                let service = crate::admin::active_service(self.runtime).map_err(storage)?;
                let active_sid = service.as_ref().map(|s| s.service_id.as_str());
                return Ok(crate::mcp::handle(
                    self.runtime,
                    user.role,
                    active_sid,
                    request,
                ));
            }
            if path == "/api/views" || path.starts_with("/api/views/") {
                let user = user.as_ref().ok_or(AuthError::Unauthorized)?;
                if !matches!(request.method.as_str(), "GET" | "POST" | "DELETE") {
                    return Err(AuthError::NotFound);
                }
                if matches!(request.method.as_str(), "POST" | "DELETE") {
                    authorize_admin(user.role)?;
                }
                let service = crate::admin::active_service(self.runtime).map_err(storage)?;
                let Some(service) = service else {
                    return Ok(error(409, "No active service is provisioned."));
                };
                let response =
                    crate::views::handle(self.runtime, &service.service_id, user.role, request)?;
                if matches!(request.method.as_str(), "POST" | "PUT" | "DELETE")
                    && (200..300).contains(&response.status)
                {
                    crate::admin::dr::sync_best_effort(self.runtime, &service);
                    let views_tag = format!("fla-views-{}", service.service_id);
                    let boot_tag = crate::admin::bootstrap_surrogate(&service.service_id);
                    crate::admin::purge_front_surrogates_best_effort(
                        self.runtime,
                        Some(&service.fastly_token_ref),
                        &[views_tag.as_str(), boot_tag.as_str()],
                    );
                }
                if request.method == "GET" && path.starts_with("/api/views/") {
                    let response = if response.status == 200
                        && user.role != Role::AnalystNoPii
                        && !is_fresh_query(request)
                    {
                        response
                            .header("cache-control", "private, max-age=30")
                            .header(
                                "surrogate-control",
                                "max-age=300, stale-while-revalidate=60",
                            )
                            .header("surrogate-key", format!("fla-views-{}", service.service_id))
                    } else {
                        response
                    };
                    return Ok(crate::http::with_etag(request, response));
                }
                return Ok(response);
            }
            let admin_page = is_admin_page_path(path);
            let service_admin_api = is_service_admin_api(path);
            if path.starts_with("/api/admin/")
                || path.starts_with("/api/provision/")
                || service_admin_api
                || admin_page
            {
                if admin_page && matches!(request.method.as_str(), "GET" | "HEAD") && user.is_none()
                {
                    let redirect = Response::redirect("/share-login");
                    return Ok(if had_session_cookie {
                        clear_session_and_cdn_cookies(redirect)
                    } else {
                        redirect
                    });
                }
                let user = user.as_ref().ok_or(AuthError::Unauthorized)?;
                authorize_admin(user.role)?;
                if admin_page && matches!(request.method.as_str(), "GET" | "HEAD") {
                    return Ok(self.static_response(request).private());
                }
                return self.admin_route(&auth, user, request, path, ip, now);
            }
            if matches!(path, "/setup" | "/setup.html" | "/setup.txt")
                && matches!(request.method.as_str(), "GET" | "HEAD")
                && auth.setup_complete()?
            {
                return Ok(Response::redirect("/admin"));
            }
            if request.method == "GET" && path == "/api/logs/live" {
                let user = user.as_ref().ok_or(AuthError::Unauthorized)?;
                authorize_admin(user.role)?;
                let query = crate::http::query_of(&request.path);
                let param = |name: &str| crate::http::query_value(query, name);
                let Some(kinds_raw) = param("kinds") else {
                    return Ok(error(400, "Missing kinds parameter."));
                };
                let kinds = match crate::telemetry::parse_outbox_kinds(&kinds_raw) {
                    Ok(kinds) => kinds,
                    Err(msg) => return Ok(error(400, msg)),
                };
                let Some(service) = crate::admin::active_service(self.runtime).map_err(storage)?
                else {
                    return Ok(error(409, "No active service is provisioned."));
                };
                let slim =
                    param("slim").is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
                let page = crate::telemetry::read_live_multi_with_slim(
                    self.runtime,
                    &service.service_id,
                    &kinds,
                    param("since").and_then(|v| v.parse().ok()),
                    param("limit").and_then(|v| v.parse().ok()),
                    param("cursor").as_deref(),
                    slim,
                );
                return Ok(match page {
                    Ok(page) => {
                        if let Some(reason) = page.truncation_reason {
                            self.trace.borrow_mut().truncation_reason = Some(reason);
                        }
                        let mut body = json!({
                            "rows_by_kind": page.rows_by_kind,
                            "next_cursor": page.next_cursor,
                            "truncated": page.truncated,
                        });
                        if let Some(reason) = page.truncation_reason {
                            body["truncation_reason"] = json!(reason);
                        }
                        json_response(body)
                    }
                    Err(crate::telemetry::LiveReadError::SourceChanged) => {
                        error(409, "Live log source changed.")
                    }
                    Err(_) => error(503, "Live log read failed."),
                });
            }
            if request.method == "GET" && path.starts_with("/api/logs/") && path.ends_with("/live")
            {
                let user = user.as_ref().ok_or(AuthError::Unauthorized)?;
                authorize_admin(user.role)?;
                let kind = path
                    .strip_prefix("/api/logs/")
                    .and_then(|rest| rest.strip_suffix("/live"))
                    .and_then(crate::telemetry::LogKind::parse);
                let Some(kind) = kind else {
                    return Ok(error(404, "Unknown log kind."));
                };
                let Some(service) = crate::admin::active_service(self.runtime).map_err(storage)?
                else {
                    return Ok(error(409, "No active service is provisioned."));
                };
                let query = crate::http::query_of(&request.path);
                let param = |name: &str| crate::http::query_value(query, name);
                let slim =
                    param("slim").is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
                let page = crate::telemetry::read_live_with_slim(
                    self.runtime,
                    &service.service_id,
                    kind,
                    param("since").and_then(|v| v.parse().ok()),
                    param("limit").and_then(|v| v.parse().ok()),
                    param("cursor").as_deref(),
                    slim,
                );
                return Ok(match page {
                    Ok(page) => {
                        if let Some(reason) = page.truncation_reason {
                            self.trace.borrow_mut().truncation_reason = Some(reason);
                        }
                        let mut body = json!({
                            "rows": page.rows,
                            "next_cursor": page.next_cursor,
                            "truncated": page.truncated,
                        });
                        if let Some(reason) = page.truncation_reason {
                            body["truncation_reason"] = json!(reason);
                        }
                        json_response(body)
                    }
                    Err(crate::telemetry::LiveReadError::SourceChanged) => {
                        error(409, "Live log source changed.")
                    }
                    Err(_) => error(503, "Live log read failed."),
                });
            }
            if matches!(
                path,
                "/api/log-extents"
                    | "/api/files"
                    | "/api/file"
                    | "/api/ingest/events"
                    | "/api/security/ngwaf-bots"
            ) && (request.method == "GET" || request.method == "HEAD" && path == "/api/file")
            {
                let user = user.as_ref().ok_or(AuthError::Unauthorized)?;
                if path == "/api/file" && user.role == Role::AnalystNoPii {
                    return Err(AuthError::Forbidden);
                }
                let service = crate::admin::active_service(self.runtime).map_err(storage)?;
                let Some(service) = service else {
                    return Ok(if path == "/api/log-extents" {
                        let response = json_response(
                            json!({"configured":false,"earliest":null,"latest":null,"earliest_log_at":null,"latest_log_at":null}),
                        );
                        let response = if is_fresh_query(request) {
                            response.header("cache-control", "private, no-store")
                        } else {
                            response.header("cache-control", "private, max-age=15")
                        };
                        crate::http::with_etag(request, response)
                    } else {
                        error(409, "No active service is provisioned.")
                    });
                };
                let query = crate::http::query_of(&request.path);
                let wanted = |name: &str| crate::http::query_value(query, name);
                use crate::ingest::api;
                let operational = match path {
                    "/api/files" => wanted("dataset").is_some_and(|d| d.starts_with("ops")),
                    "/api/file" => api::file_key(&service, query)
                        .is_some_and(|k| api::is_ops_key(&service, &k)),
                    _ => false,
                };
                if operational {
                    authorize_admin(user.role)?;
                }
                let started = std::time::Instant::now();
                let mut response = match path {
                    "/api/ingest/events" => {
                        match crate::ingest::catalog::events(self.runtime, &service, query) {
                            Ok(body) => Response::new(200, body)
                                .header("content-type", "text/event-stream")
                                .header("x-accel-buffering", "no")
                                .private(),
                            Err(_) => error(503, "Ingestion catalog is unavailable."),
                        }
                    }
                    "/api/files" => {
                        let (result, stats) = self.timed("list", || {
                            api::files_with_stats(self.runtime, &service, query, started)
                        });
                        self.catalog_stats.set(stats);
                        let unforked_complete = result.as_ref().is_ok_and(|value| {
                            value["complete"].as_bool() == Some(true)
                                && value.get("next_cursor").is_none_or(Value::is_null)
                                && value.get("forks").is_none_or(Value::is_null)
                        });
                        let is_fork_or_cursor_response = result.as_ref().is_ok_and(|value| {
                            value["complete"].is_boolean()
                                && (wanted("cursor").is_some()
                                    || value.get("forks").is_some_and(Value::is_array))
                        });

                        let first_page_complete = unforked_complete
                            && wanted("cursor").is_none()
                            && wanted("since_generation").is_none()
                            && !is_fresh_query(request);
                        let dataset = wanted("dataset")
                            .filter(|v| !v.is_empty())
                            .unwrap_or_else(|| "request".into());
                        let view = wanted("view").filter(|v| !v.is_empty());
                        let ops_cache_kind = (first_page_complete && wanted("fork").is_none())
                            .then(|| dataset.strip_prefix("ops:").map(str::to_owned))
                            .flatten();
                        // Browser-only: bundle/compaction commits only purge local Core Cache,
                        // not the front CDN edge, so never emit Surrogate-Control/Surrogate-Key.
                        // `dataset=request` always sends `fork=1`, so allow it when the response
                        // is a single complete un-forked page or a valid fork/cursor snapshot.
                        let private_browser_cache = wanted("since_generation").is_none()
                            && !is_fresh_query(request)
                            && ((first_page_complete
                                && matches!(
                                    dataset.as_str(),
                                    "rum" | "cmcd_summary" | "session_segments"
                                )
                                && wanted("fork").is_none()
                                && matches!(
                                    view.as_deref(),
                                    None | Some("raw") | Some("summary")
                                ))
                                || (dataset == "request"
                                    && matches!(
                                        view.as_deref(),
                                        None | Some("raw") | Some("summary")
                                    )
                                    && (first_page_complete || is_fork_or_cursor_response)));
                        let mut response = api_json(result);
                        if let Some(kind) = ops_cache_kind {
                            response = response
                                .header("cache-control", "private, max-age=60")
                                .header("surrogate-control", "max-age=60")
                                .header("surrogate-key", format!("fla-fos-ops-{kind}"));
                        } else if private_browser_cache {
                            response = response.header("cache-control", "private, max-age=30");
                        }
                        response
                    }
                    "/api/file" => {
                        match self.timed("resolve", || {
                            api::file(self.runtime, &service, query, request.header("range"))
                        }) {
                            Ok(mut upstream) => {
                                upstream.head_only = request.method == "HEAD";
                                let content_type =
                                    if wanted("key").is_some_and(|key| key.ends_with(".bf")) {
                                        "application/octet-stream"
                                    } else {
                                        "application/vnd.apache.parquet"
                                    };
                                Response::streamed(upstream)
                                    .header("content-type", content_type)
                                    .header("cache-control", "private, max-age=31536000, immutable")
                                    .header("vary", "Cookie")
                            }
                            Err((status, detail)) => error(status, detail),
                        }
                    }
                    "/api/security/ngwaf-bots" => {
                        let parse_ts = |name: &str| {
                            wanted(name).and_then(|raw| {
                                raw.parse::<i64>().ok().or_else(|| {
                                    time::OffsetDateTime::parse(
                                        &raw,
                                        &time::format_description::well_known::Rfc3339,
                                    )
                                    .ok()
                                    .map(|dt| dt.unix_timestamp())
                                })
                            })
                        };
                        let to_s = parse_ts("to").unwrap_or(now as i64);
                        let from_s = parse_ts("from").unwrap_or(to_s - 3600);
                        let bucket_s = wanted("bucket_seconds")
                            .and_then(|v| v.parse::<i64>().ok())
                            .unwrap_or(60)
                            .max(60);
                        let result = match crate::admin::fos_credentials(self.runtime, &service) {
                            Some((access_key, secret_key)) => {
                                let store = crate::ingest::storage::Store {
                                    runtime: self.runtime,
                                    service: &service,
                                    access_key,
                                    secret_key,
                                    started,
                                    vcpu_start: 0,
                                };
                                crate::ingest::ngwaf_bots::query_range(
                                    &store, from_s, to_s, bucket_s,
                                )
                                .map_err(|_| (503, "NGWAF bot summary is unavailable."))
                            }
                            None => Err((503, "Storage credentials unavailable.")),
                        };
                        let mut response = api_json(result);
                        if response.status == 200 && !is_fresh_query(request) {
                            let today_start = (now as i64) - (now as i64).rem_euclid(86_400);
                            let recent = to_s > today_start.saturating_sub(86_400);
                            let (browser_max_age, edge_max_age) =
                                if recent { (60, 300) } else { (300, 3600) };
                            response = response
                                .header(
                                    "cache-control",
                                    format!("private, max-age={browser_max_age}"),
                                )
                                .header("surrogate-control", format!("max-age={edge_max_age}"))
                                .header(
                                    "surrogate-key",
                                    format!("fla-ngwaf-bots-{}", service.service_id),
                                );
                        }
                        response
                    }
                    _ => {
                        let response = api_json(api::extents_with_fresh(
                            self.runtime,
                            &service,
                            started,
                            is_fresh_query(request),
                        ));
                        if response.status == 200 {
                            if is_fresh_query(request) {
                                response.header("cache-control", "private, no-store")
                            } else {
                                response
                                    .header("cache-control", "private, max-age=15")
                                    .header(
                                        "surrogate-control",
                                        "max-age=30, stale-while-revalidate=15",
                                    )
                                    .header(
                                        "surrogate-key",
                                        crate::admin::status_surrogate(&service.service_id),
                                    )
                            }
                        } else {
                            response
                        }
                    }
                };
                if response.status < 400 && response.cookies().is_empty() {
                    for cookie in
                        self.cdn_cookies_for(request, &service, user.role, auth_epoch, now)
                    {
                        response = response.cookie(cookie);
                    }
                }
                if path == "/api/log-extents" {
                    response = crate::http::with_etag(request, response);
                }
                return Ok(response);
            }
            if request.method == "GET"
                && matches!(
                    path,
                    "/api/sync-status" | "/api/cron-runs" | "/api/header-badge"
                )
            {
                let user = user.as_ref().ok_or(AuthError::Unauthorized)?;
                // The header badge is the analyst-safe slice of sync-status, without cron or audit history.
                if path != "/api/header-badge" {
                    authorize_admin(user.role)?;
                }
                if path == "/api/header-badge" {
                    let fresh = is_fresh_query(request);
                    let (body, from_cache) = self.cached_header_badge_with_fresh(fresh);
                    let mut response = Response::new(200, body)
                        .header("content-type", "application/json")
                        .private();
                    if fresh {
                        response = response.header("cache-control", "private, no-store");
                    } else {
                        response = response.header("cache-control", "private, max-age=15");
                        if let Some(sid) = crate::admin::installed_service_id(self.runtime) {
                            response = response
                                .header(
                                    "surrogate-control",
                                    "max-age=30, stale-while-revalidate=15",
                                )
                                .header("surrogate-key", crate::admin::status_surrogate(&sid));
                        }
                    }
                    let response = if from_cache {
                        response
                    } else {
                        response.compress_hint()
                    };
                    return Ok(crate::http::with_etag(request, response));
                }
                let fresh = if path == "/api/sync-status" {
                    let query = crate::http::query_of(&request.path);
                    crate::http::query_value(query, "fresh")
                        .map(|value| value.parse::<bool>().map_err(|_| AuthError::InvalidInput))
                        .transpose()?
                        .unwrap_or(false)
                } else {
                    false
                };
                let name = path.trim_start_matches("/api/");
                let sid = crate::admin::installed_service_id(self.runtime);
                let skip_edge_cache = fresh || is_fresh_query(request);
                let with_admin_status_cache = |resp: Response| -> Response {
                    if skip_edge_cache {
                        return resp.header("cache-control", "private, no-store");
                    }
                    let Some(sid) = sid.as_deref() else {
                        return resp;
                    };
                    resp.header("cache-control", "private, max-age=15")
                        .header("surrogate-control", "max-age=30, stale-while-revalidate=15")
                        .header("surrogate-key", crate::admin::status_surrogate(sid))
                };
                let cache_key = sid
                    .as_deref()
                    .map(|sid| crate::admin::status_cache_key(name, sid));
                if !fresh {
                    if let Some(key) = &cache_key {
                        if let Ok(Some((body, _))) = self.runtime.core_cache_lookup(key) {
                            return Ok(with_admin_status_cache(
                                Response::new(200, body)
                                    .header("content-type", "application/json")
                                    .private(),
                            ));
                        }
                    }
                }
                let payload = match path {
                    "/api/sync-status" => self.sync_status(fresh),
                    _ => self.cron_runs(),
                };
                let has_cron_error = payload
                    .get("cron_state_error")
                    .is_some_and(|value| !value.is_null());
                if let (Some(key), Some(sid)) = (&cache_key, &sid) {
                    let body = payload.to_string().into_bytes();
                    if !has_cron_error {
                        let surrogate = crate::admin::status_surrogate(sid);
                        let _ = self.runtime.core_cache_put(
                            key,
                            &[surrogate.as_str()],
                            crate::admin::STATUS_CACHE_TTL,
                            body.clone(),
                            Vec::new(),
                        );
                    }
                    return Ok(with_admin_status_cache(
                        Response::new(200, body)
                            .header("content-type", "application/json")
                            .private()
                            .compress_hint(),
                    ));
                }
                return Ok(with_admin_status_cache(json_response(payload)));
            }
            if path == "/api/cron-runs/trigger" && request.method == "POST" {
                let user = user.as_ref().ok_or(AuthError::Unauthorized)?;
                authorize_admin(user.role)?;
                let _: Empty = parse(request)?;
                let result = match crate::admin::record_tick(self.runtime, "manual", &user.id) {
                    Ok(val) => val,
                    Err(crate::admin::TickError::WorkerForbidden) => {
                        return Err(AuthError::Forbidden)
                    }
                    Err(crate::admin::TickError::Busy) => {
                        return Ok(error(
                            409,
                            "A scheduled cron run is in progress. Try again in a minute.",
                        ))
                    }
                    Err(crate::admin::TickError::ServiceNotConfigured) => {
                        return Ok(error(
                            409,
                            "No active service is provisioned. Provision a service in Admin before triggering a cron run.",
                        ))
                    }
                    Err(reason) => return Err(storage(reason.to_string())),
                };
                return Ok(json_response(result));
            }
            if path.starts_with("/api/") {
                if user.is_none() {
                    return Err(AuthError::Unauthorized);
                }
                return Ok(error(404, "Not found"));
            }
            if request.method != "GET" && request.method != "HEAD" {
                return Ok(error(405, "Method not allowed").header("allow", "GET, HEAD"));
            }
            let response = self.static_response(request);
            Ok(if setup_page || path.starts_with("/auth/") {
                response.private()
            } else {
                response
            })
        })();
        match result {
            Err(AuthError::Unauthorized) if had_session_cookie || had_checks_setup_cookie => {
                let record_fail = had_checks_setup_cookie || !session_expired;
                if record_fail && !front_rl {
                    let endpoint = if had_checks_setup_cookie && !had_session_cookie {
                        "system_checks"
                    } else {
                        "session"
                    };
                    auth.record_failure(ip, endpoint, "authentication_failure", now)?;
                }
                let mut response = auth_error(AuthError::Unauthorized, &request.path);
                if record_fail {
                    response = response.header("x-fla-auth-fail", "1");
                }
                if had_session_cookie {
                    response = clear_session_and_cdn_cookies(response);
                }
                if had_checks_setup_cookie {
                    response = response.cookie(auth::clear_setup_cookie());
                }
                Ok(response)
            }
            other => other,
        }
    }

    fn cdn_cookies_for(
        &self,
        request: &Request,
        service: &crate::admin::Service,
        role: Role,
        auth_epoch: u64,
        now: u64,
    ) -> Vec<String> {
        let Some(session) = request.cookie("fla_session") else {
            return Vec::new();
        };
        self.cdn_cookies_for_session(request, &session, service, role, auth_epoch, now)
    }

    fn cdn_cookies_for_session(
        &self,
        request: &Request,
        session: &str,
        service: &crate::admin::Service,
        role: Role,
        auth_epoch: u64,
        now: u64,
    ) -> Vec<String> {
        if role == Role::AnalystNoPii {
            let has_cdn = request
                .cookie(auth::HOST_CDN_COOKIE_NAME)
                .is_some_and(|v| !v.is_empty())
                || request.cookie("fla_cdn").is_some_and(|v| !v.is_empty());
            return if has_cdn {
                vec![auth::clear_cdn_cookie(), auth::clear_host_cdn_cookie()]
            } else {
                Vec::new()
            };
        }
        let Some(cdn_key) = self
            .runtime
            .secret("cdn_key")
            .ok()
            .flatten()
            .filter(|k| !k.is_empty())
        else {
            return Vec::new();
        };
        let scope = crate::ingest::scope(service);
        let existing = request
            .cookie(auth::HOST_CDN_COOKIE_NAME)
            .filter(|v| !v.is_empty())
            .or_else(|| request.cookie("fla_cdn").filter(|v| !v.is_empty()));
        if let Some(existing) = existing {
            if auth::cdn_cookie_valid(
                &existing,
                &service.service_id,
                &scope,
                role,
                session,
                auth_epoch,
                now,
                &cdn_key,
            ) {
                return Vec::new();
            }
        }
        let is_https = self
            .runtime
            .config("public_base_url")
            .ok()
            .flatten()
            .is_some_and(|u| u.starts_with("https://"));
        match auth::issue_cdn_cookies(
            &service.service_id,
            &scope,
            role,
            session,
            auth_epoch,
            now,
            &cdn_key,
        ) {
            Some((fla_cdn, host_fla_cdn)) if is_https => vec![fla_cdn, host_fla_cdn],
            Some((fla_cdn, _)) => vec![fla_cdn],
            None => Vec::new(),
        }
    }

    fn sync_front_auth_epoch(&self, epoch: u64) {
        let (Ok(Some(front_sid)), Ok(Some(dict_id)), Ok(Some(token))) = (
            self.runtime.config("front_service_id"),
            self.runtime.config("front_auth_dictionary_id"),
            self.runtime.secret("fastly_token"),
        ) else {
            return;
        };
        if front_sid.is_empty() || dict_id.is_empty() || token.is_empty() {
            return;
        }
        let path = format!("/service/{front_sid}/dictionary/{dict_id}/item/auth_epoch");
        let epoch_str = epoch.to_string();
        let mut synced = false;
        let mut last_error: Option<String> = None;
        for _ in 0..2 {
            let pushed = self.runtime.admin_api(crate::admin::ApiRequest {
                method: "PUT",
                path: &path,
                query: "",
                token: &token,
                body: Some(json!({
                    "item_key": "auth_epoch",
                    "item_value": &epoch_str,
                })),
                timeout: std::time::Duration::from_secs(5),
            });
            match pushed {
                Ok(resp) if (200..300).contains(&resp.status) => {
                    synced = true;
                    break;
                }
                Ok(resp) if (400..500).contains(&resp.status) && resp.status != 429 => {
                    last_error = Some(format!("status_{}", resp.status));
                    break;
                }
                Ok(resp) => {
                    last_error = Some(format!("status_{}", resp.status));
                }
                Err(err) => {
                    last_error = Some(err);
                }
            }
        }
        if !synced {
            self.runtime.admin_event(json!({
                "event": "auth.epoch_sync_failed",
                "auth_epoch": epoch,
                "error": last_error.unwrap_or_else(|| "unknown".into()),
            }));
        }
    }

    fn cached_header_badge(&self) -> (Vec<u8>, bool) {
        self.cached_header_badge_with_fresh(false)
    }

    fn cached_header_badge_with_fresh(&self, fresh: bool) -> (Vec<u8>, bool) {
        let sid = crate::admin::installed_service_id(self.runtime);
        let cache_key = sid
            .as_deref()
            .map(|sid| crate::admin::status_cache_key("header-badge", sid));
        if !fresh {
            if let Some(key) = &cache_key {
                if let Ok(Some((body, _))) = self.runtime.core_cache_lookup(key) {
                    return (body, true);
                }
            }
        }
        let payload = self.header_badge(fresh);
        let body = payload.to_string().into_bytes();
        if let (Some(key), Some(sid)) = (&cache_key, &sid) {
            let surrogate = crate::admin::status_surrogate(sid);
            let _ = self.runtime.core_cache_put(
                key,
                &[surrogate.as_str()],
                crate::admin::STATUS_CACHE_TTL,
                body.clone(),
                Vec::new(),
            );
        }
        (body, false)
    }

    fn header_badge(&self, fresh: bool) -> Value {
        let service = crate::admin::active_service(self.runtime).ok().flatten();
        let configured = service.is_some();
        let extents = service.as_ref().and_then(|service| {
            crate::ingest::api::extents_with_fresh(
                self.runtime,
                service,
                std::time::Instant::now(),
                fresh,
            )
            .ok()
        });
        let snapshot = crate::admin::header_badge_snapshot(self.runtime, service.as_ref());
        let (last_tick_at, _) = crate::admin::tick_timestamps_for(self.runtime, snapshot.last_tick);
        let edge = |name: &str| extents.as_ref().map(|value| value[name].clone());
        let latest_log_at = edge("latest_log_at");
        let total_rows = edge("total_rows").unwrap_or(Value::Null);
        let total_rows_partial = edge("total_rows_partial").unwrap_or(Value::Bool(false));
        let last_sync_at = [
            last_tick_at.as_deref(),
            snapshot.last_ingest_at.as_deref(),
            snapshot.latest_run_finished_at.as_deref(),
        ]
        .into_iter()
        .flatten()
        .max()
        .map(str::to_owned);
        let rum = match configured
            .then(|| crate::ingest::rum_extents(self.runtime).ok().flatten())
            .flatten()
        {
            Some(mut ext) => {
                let merged_sync = [
                    ext["last_sync_at"].as_str(),
                    snapshot.last_rum_sync_at.as_deref(),
                ]
                .into_iter()
                .flatten()
                .max()
                .map(str::to_owned);
                if let Some(sync_at) = merged_sync {
                    ext["last_sync_at"] = sync_at.into();
                }
                ext
            }
            None if configured
                && service.as_ref().is_some_and(|svc| svc.rum.enabled)
                && snapshot.last_rum_sync_at.is_some() =>
            {
                json!({
                    "latest_log_at": Value::Null,
                    "total_rows": 0,
                    "last_sync_at": snapshot.last_rum_sync_at,
                })
            }
            None => Value::Null,
        };
        let request = configured.then(|| {
            json!({
                "latest_log_at": latest_log_at,
                "total_rows": total_rows,
                "total_rows_partial": total_rows_partial,
                "last_sync_at": last_sync_at,
            })
        });
        let bundle_health = snapshot
            .bundle_health_status
            .map(|status| json!({ "status": status }))
            .unwrap_or(Value::Null);
        let mut badge = json!({
            "configured": configured,
            "request": request,
            "rum": rum,
            "bundle_health": bundle_health,
        });
        if snapshot.cron_state_error.is_some() {
            badge["cron_state_status"] = json!("error");
        }
        badge
    }

    fn sync_status(&self, fresh: bool) -> Value {
        let (configured, rum_enabled, ngwaf_workspace_id, storage_mode, extents) =
            match crate::admin::active_service(self.runtime) {
                Ok(Some(service)) => (
                    true,
                    service.rum.enabled,
                    service.ngwaf_workspace_id.clone(),
                    Some(
                        if matches!(service.capture, crate::admin::Capture::Terraform) {
                            "terraform"
                        } else {
                            "cloud"
                        },
                    ),
                    crate::ingest::api::extents_with_fresh(
                        self.runtime,
                        &service,
                        std::time::Instant::now(),
                        fresh,
                    )
                    .ok(),
                ),
                _ => (false, false, None, None, None),
            };
        let snapshot = crate::admin::cron_audit_snapshot(self.runtime);
        let clock_interval_s = snapshot.clock_interval_s();
        let last_rum_sync_at = snapshot.last_rum_sync_at;
        let cron_runs = snapshot.runs;
        let audit_logs = crate::admin::service_history(snapshot.service_audit);
        let (last_tick_at, next_tick_at) =
            crate::admin::tick_timestamps_for(self.runtime, snapshot.last_tick);
        let edge = |name: &str| extents.as_ref().map(|value| value[name].clone());
        let latest_log_at = edge("latest_log_at");
        let total_rows = edge("total_rows").unwrap_or(Value::Null);
        let total_rows_partial = edge("total_rows_partial").unwrap_or(Value::Bool(false));
        let last_sync_at = [
            last_tick_at.as_deref(),
            snapshot.last_ingest_at.as_deref(),
            cron_runs.first().map(|r| r.finished_at.as_str()),
        ]
        .into_iter()
        .flatten()
        .max()
        .map(str::to_owned);
        let rum = match configured
            .then(|| crate::ingest::rum_extents(self.runtime).ok().flatten())
            .flatten()
        {
            Some(mut ext) => {
                let merged_sync = [ext["last_sync_at"].as_str(), last_rum_sync_at.as_deref()]
                    .into_iter()
                    .flatten()
                    .max()
                    .map(str::to_owned);
                if let Some(sync_at) = merged_sync {
                    ext["last_sync_at"] = sync_at.into();
                }
                ext
            }
            None if configured && rum_enabled && last_rum_sync_at.is_some() => json!({
                "latest_log_at": Value::Null,
                "total_rows": 0,
                "last_sync_at": last_rum_sync_at,
            }),
            None => Value::Null,
        };
        let request = configured.then(|| {
            json!({
                "latest_log_at": latest_log_at,
                "total_rows": total_rows,
                "total_rows_partial": total_rows_partial,
                "last_sync_at": last_sync_at,
            })
        });
        json!({
            "configured":configured,"busy":false,"ngwaf_workspace_id":ngwaf_workspace_id,
            "earliest_log_at":edge("earliest_log_at"),"latest_log_at":latest_log_at,
            "local_rows":total_rows,"request":request,"rum":rum,"storage_mode":storage_mode,
            "latest_ingested_file_at":snapshot.last_ingest_at,"latest_available_file_at":null,
            "duckdb_size_bytes":null,"duckdb_exists":null,"active_run":null,
            "last_tick_at":last_tick_at,"next_tick_at":next_tick_at,"clock_interval_s":clock_interval_s,
            "cron_runs":cron_runs,"audit_logs":audit_logs,"bundle_health":snapshot.bundle_health,
            "cron_state_error":snapshot.cron_state_error,
        })
    }

    fn cron_runs(&self) -> Value {
        let snapshot = crate::admin::cron_audit_snapshot(self.runtime);
        let clock_interval_s = snapshot.clock_interval_s();
        let service_id = snapshot.service_id;
        let (last_tick_at, next_tick_at) =
            crate::admin::tick_timestamps_for(self.runtime, snapshot.last_tick);
        json!({
            "configured": service_id.is_some(),
            "service_id": service_id,
            "last_tick_at": last_tick_at,
            "next_tick_at": next_tick_at,
            "clock_interval_s": clock_interval_s,
            "clock": snapshot.clock,
            "last_ingest_at": snapshot.last_ingest_at,
            "runs": snapshot.runs,
            "schedules": snapshot.schedules,
            "bundle_health": snapshot.bundle_health,
            "cron_state_error": snapshot.cron_state_error,
        })
    }

    fn auth_config(&self, with_setup_hash: bool) -> Result<AuthConfig, AuthError> {
        let origin = self
            .runtime
            .config("public_base_url")
            .map_err(storage)?
            .ok_or(AuthError::Storage)?;
        let session_key = self
            .runtime
            .secret("session_key")
            .map_err(storage)?
            .ok_or(AuthError::Storage)?;
        let hash = if with_setup_hash {
            self.runtime.secret("admin_setup_hash").map_err(storage)?
        } else {
            None
        };
        AuthConfig::from_hash(&origin, session_key.into_bytes(), hash)
    }

    #[cfg(test)]
    fn session_body(&self, user: Option<Value>) -> Value {
        self.session_body_with_debug(user, None)
    }

    fn session_body_with_debug(
        &self,
        user: Option<Value>,
        debug: Option<(bool, bool, String, String)>,
    ) -> Value {
        let service_id = self
            .runtime
            .compute_service_id()
            .filter(|id| !id.is_empty());
        let version = self
            .runtime
            .compute_service_version()
            .and_then(|version| version.trim().parse::<u64>().ok());
        match debug {
            Some((debug_queries, debug_api_calls, query_vis, api_vis)) => json!({
                "user": user,
                "compute_service_id": service_id,
                "compute_service_version": version,
                "debug_queries": debug_queries,
                "debug_api_calls": debug_api_calls,
                "query_debug_visibility": query_vis,
                "api_call_debug_visibility": api_vis,
                "dev_telemetry_available": crate::telemetry::dev_telemetry_available(self.runtime),
                // An unreadable service shows the built-in cards only; it must not sign anyone out.
                "custom_dashboard_cards": crate::admin::active_service(self.runtime)
                    .ok()
                    .flatten()
                    .map_or_else(|| json!([]), |service| {
                        crate::catalog::dashboard_cards(&service.log_fields)
                    }),
            }),
            None => json!({
                "user": user,
                "compute_service_id": service_id,
                "compute_service_version": version,
            }),
        }
    }

    fn load_bootstrap_shared(
        &self,
        user: &User,
        request: &Request,
        use_cache: bool,
    ) -> Result<Result<(Value, Option<String>), Response>, AuthError> {
        let requested = request
            .query_param("service_id")
            .or_else(|| request.header("x-service-id").map(str::to_owned));
        let installed_sid = self.active_service().map(|service| service.service_id);
        let cache_target = installed_sid
            .as_deref()
            .filter(|sid| requested.is_none() || requested.as_deref() == Some(*sid))
            .map(|sid| {
                (
                    sid.to_owned(),
                    crate::admin::bootstrap_cache_key(sid, user.role.variant()),
                )
            });
        if use_cache {
            if let Some((sid, cache_key)) = &cache_target {
                if cache_ops_remaining(self.runtime) > 2 {
                    if let Ok(Some((body, _))) = self.runtime.core_cache_lookup(cache_key) {
                        if let Ok(shared) = serde_json::from_slice::<Value>(&body) {
                            return Ok(Ok((shared, Some(sid.clone()))));
                        }
                    }
                }
            }
        }

        let mut base_headers = request.headers.clone();
        base_headers.insert("content-type".into(), "application/json".into());
        let service_response = crate::admin::services_for_bootstrap(self.runtime);
        let service_response = if user.role == Role::Admin {
            service_response
        } else {
            redact_services(service_response)
        };
        if service_response.status != 200 {
            return Ok(Err(service_response));
        }
        let service_body: Value =
            serde_json::from_slice(&service_response.body).map_err(|_| AuthError::Storage)?;
        let mut services = service_body["services"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        for service in &mut services {
            if let Some(object) = service.as_object_mut() {
                let cmcd_enabled = object
                    .get("cmcd")
                    .and_then(|cmcd| cmcd.get("enabled"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                object.insert("cmcd_enabled".into(), json!(cmcd_enabled));
            }
        }
        let active = services
            .iter()
            .find(|service| requested.as_deref() == service["service_id"].as_str())
            .or_else(|| services.first());
        let active_id = active
            .and_then(|service| service["service_id"].as_str())
            .map(str::to_owned);
        let active_fields = active
            .and_then(|service| service["active_log_field_ids"].as_array().cloned())
            .unwrap_or_default();

        let catalog = if let Some(service_id) = active_id.as_deref() {
            let mut catalog_path = String::from("/api/log-fields/catalog");
            catalog_path.push_str("?service_id=");
            catalog_path.push_str(service_id);
            let catalog_request = Request {
                method: "GET".into(),
                path: catalog_path,
                headers: base_headers,
                body: Vec::new(),
            };
            let catalog_response = crate::admin::handle(self.runtime, &user.id, &catalog_request);
            if catalog_response.status != 200 {
                return Ok(Err(catalog_response));
            }
            Some(
                serde_json::from_slice::<Value>(&catalog_response.body)
                    .map_err(|_| AuthError::Storage)?,
            )
        } else {
            None
        };
        let views = active_id
            .as_deref()
            .map(|service_id| {
                crate::views::list_for_role(
                    self.runtime,
                    service_id,
                    user.role,
                    crate::views::MAX_VIEWS,
                )
            })
            .transpose()?
            .unwrap_or_default();

        let ngwaf_configured = active
            .and_then(|service| {
                service["ngwaf_workspace_id"]
                    .as_str()
                    .map(|w| !w.trim().is_empty())
                    .or_else(|| service["ngwaf_configured"].as_bool())
            })
            .unwrap_or(false);

        let shared = json!({
            "services": services,
            "active_service_id": active_id,
            "active_log_field_ids": active_fields,
            "log_fields_catalog": catalog,
            "views": views,
            "ngwaf_configured": ngwaf_configured,
        });
        let cached_sid = cache_target.as_ref().map(|(sid, _)| sid.clone());
        if let Some((sid, cache_key)) = cache_target {
            if cache_ops_remaining(self.runtime) > 2 {
                if let Ok(bytes) = serde_json::to_vec(&shared) {
                    let boot_tag = crate::admin::bootstrap_surrogate(&sid);
                    let install_tag = kv_core_cache_purge_tag("admin:install");
                    let svc_tag = kv_core_cache_purge_tag(&format!("svc:{sid}"));
                    let views_tag = kv_core_cache_purge_tag(&format!("views:{sid}"));
                    let mut tags = vec![boot_tag.as_str()];
                    if let Some(tag) = install_tag.as_deref() {
                        tags.push(tag);
                    }
                    if let Some(tag) = svc_tag.as_deref() {
                        tags.push(tag);
                    }
                    if let Some(tag) = views_tag.as_deref() {
                        tags.push(tag);
                    }
                    let _ = self.runtime.core_cache_put(
                        &cache_key,
                        &tags,
                        crate::admin::BOOTSTRAP_CACHE_TTL,
                        bytes,
                        Vec::new(),
                    );
                }
            }
        }
        Ok(Ok((shared, cached_sid)))
    }

    fn bootstrap_shared_response(
        &self,
        user: &User,
        request: &Request,
    ) -> Result<Response, AuthError> {
        let fresh = is_fresh_query(request);
        let (shared, cached_sid) = match self.load_bootstrap_shared(user, request, !fresh)? {
            Ok(loaded) => loaded,
            Err(response) => return Ok(response),
        };
        let mut response = json_response(json!({
            "runtime_mode": "cloud",
            "services": shared["services"],
            "active_service_id": shared["active_service_id"],
            "active_log_field_ids": shared["active_log_field_ids"],
            "views": shared["views"],
            "build_sha": env!("FLA_BUILD_SHA"),
            "ngwaf_configured": shared["ngwaf_configured"],
            "fastly_bots_available": true,
            "capabilities": capability_json(CLOUD_CAPABILITIES),
        }));
        if fresh {
            response = response.header("cache-control", "private, no-store");
        } else if user.role != Role::AnalystNoPii {
            if let Some(sid) = cached_sid.filter(|_| !shared["active_service_id"].is_null()) {
                response = response
                    .header("cache-control", "private, max-age=30")
                    .header(
                        "surrogate-control",
                        "max-age=300, stale-while-revalidate=60",
                    )
                    .header("surrogate-key", crate::admin::bootstrap_surrogate(&sid));
            } else {
                response = response.header("cache-control", "private, no-cache");
            }
        } else {
            response = response.header("cache-control", "private, no-cache");
        }
        Ok(crate::http::with_etag(request, response))
    }

    fn bootstrap_response(
        &self,
        auth: &AuthService<'_, S>,
        request: &Request,
        now: u64,
    ) -> Result<Response, AuthError> {
        let anonymous = || {
            json_response(json!({
                "runtime_mode": "cloud",
                "user": null,
                "services": [],
                "active_service_id": null,
                "active_log_field_ids": [],
                "log_fields_catalog": null,
                "views": [],
                "build_sha": env!("FLA_BUILD_SHA"),
                "ngwaf_configured": false,
                "fastly_bots_available": true,
                "settings": {
                    "needs_login": true,
                    "is_remote_analyst": false,
                    "mask_ips": false,
                    "initializing": false
                },
                "debug_state": {
                    "debug_responses_enabled": true,
                    "query_debug_visibility": "disabled",
                    "api_call_debug_visibility": "disabled"
                },
                "capabilities": capability_json(CLOUD_CAPABILITIES)
            }))
        };
        let (user, settings, stale_session) = match request.cookie("fla_session") {
            Some(cookie) => match auth.authenticate_with_settings(&cookie, now) {
                Ok((user, settings)) => (Some(user), Some(settings), false),
                Err(AuthError::Unauthorized | AuthError::SessionExpired) => (None, None, true),
                Err(other) => return Err(other),
            },
            None => (None, None, false),
        };
        let Some((user, settings)) = user.zip(settings) else {
            let mut response = anonymous().header("cache-control", "private, no-cache");
            if stale_session {
                response = clear_session_and_cdn_cookies(response);
            }
            return Ok(crate::http::with_etag(request, response));
        };

        let assemble = |shared: &Value| -> Response {
            let header_badge = if matches!(user.role, Role::Analyst | Role::AnalystNoPii) {
                let (body, _) = self.cached_header_badge();
                let badge: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                Some(json!({
                    "request": badge["request"],
                    "rum": badge["rum"],
                }))
            } else {
                None
            };
            let mut response = json_response(json!({
                "runtime_mode": "cloud",
                "user": user_json(&user),
                "services": shared["services"],
                "active_service_id": shared["active_service_id"],
                "active_log_field_ids": shared["active_log_field_ids"],
                "log_fields_catalog": shared["log_fields_catalog"],
                "views": shared["views"],
                "header_badge": header_badge,
                "build_sha": env!("FLA_BUILD_SHA"),
                "ngwaf_configured": shared["ngwaf_configured"],
                "fastly_bots_available": true,
                "settings": {
                    "needs_login": false,
                    "is_remote_analyst": matches!(user.role, Role::Analyst | Role::AnalystNoPii),
                    "analyst_name": if matches!(user.role, Role::Analyst | Role::AnalystNoPii) { Some(&user.display_name) } else { None },
                    "mask_ips": user.role == Role::AnalystNoPii,
                    "initializing": false
                },
                "debug_state": {
                    "debug_responses_enabled": true,
                    "query_debug_visibility": settings.query_debug_visibility,
                    "api_call_debug_visibility": settings.api_call_debug_visibility
                },
                "capabilities": capability_json(CLOUD_CAPABILITIES)
            }))
            .header("cache-control", "private, no-cache");
            if let Some(service) = self.active_service() {
                let auth_epoch = auth.auth_epoch().unwrap_or(0);
                for cookie in self.cdn_cookies_for(request, &service, user.role, auth_epoch, now) {
                    response = response.cookie(cookie);
                }
            }
            crate::http::with_etag(request, response)
        };
        let (shared, _) = match self.load_bootstrap_shared(&user, request, true)? {
            Ok(loaded) => loaded,
            Err(response) => return Ok(response),
        };
        Ok(assemble(&shared))
    }

    fn auth_route(
        &self,
        auth: &AuthService<'_, S>,
        request: &Request,
        path: &str,
        grant: Option<&str>,
        ip: &str,
        now: u64,
    ) -> Option<Result<Response, AuthError>> {
        Some((|| match (request.method.as_str(), path) {
            ("GET", "/api/setup") => {
                let mut stale_setup = false;
                let accepted = match grant {
                    Some(token) => match auth.check_setup_grant(token, now) {
                        Ok(()) => true,
                        Err(AuthError::Unauthorized) => {
                            stale_setup = true;
                            false
                        }
                        Err(other) => return Err(other),
                    },
                    None => false,
                };
                let mut response = json_response(json!({
                    "complete":auth.setup_complete()?,
                    "accepted":accepted,
                    "missing":[],
                }));
                if stale_setup {
                    response = response.cookie(auth::clear_setup_cookie());
                }
                Ok(response)
            }
            ("GET", "/api/auth/session") => {
                let mut stale_session = false;
                let (user, debug) = match request.cookie("fla_session") {
                    Some(cookie) => match auth.authenticate_with_settings(&cookie, now) {
                        Ok((user, settings)) => {
                            let debug_queries = auth::settings::allows_debug_role(
                                &settings.query_debug_visibility,
                                user.role,
                            );
                            let debug_api_calls = auth::settings::allows_debug_role(
                                &settings.api_call_debug_visibility,
                                user.role,
                            );
                            (
                                Some(user_json(&user)),
                                Some((
                                    debug_queries,
                                    debug_api_calls,
                                    settings.query_debug_visibility,
                                    settings.api_call_debug_visibility,
                                )),
                            )
                        }
                        Err(AuthError::Unauthorized | AuthError::SessionExpired) => {
                            stale_session = true;
                            (None, None)
                        }
                        Err(other) => return Err(other),
                    },
                    None => (None, None),
                };
                let mut response = json_response(self.session_body_with_debug(user, debug));
                if stale_session {
                    response = clear_session_and_cdn_cookies(response);
                }
                Ok(response)
            }
            ("GET", "/api/bootstrap") => self.bootstrap_response(auth, request, now),
            ("POST", "/api/setup/accept") => {
                let body: SetupAccept = parse(request)?;
                let token = auth.accept_setup(
                    &body.code,
                    ip,
                    now,
                    self.runtime.random().map_err(storage)?,
                )?;
                Ok(json_response(json!({"accepted":true})).cookie(auth::setup_cookie(&token)))
            }
            ("POST", "/api/auth/register/options") => {
                let body: Register = parse(request)?;
                let options = auth.registration_options(
                    grant,
                    body.invite_token.as_deref(),
                    &body.display_name,
                    ip,
                    now,
                    self.runtime.random().map_err(storage)?,
                )?;
                Ok(json_response(
                    serde_json::to_value(options).map_err(|_| AuthError::Storage)?,
                ))
            }
            ("POST", "/api/auth/register/verify") | ("POST", "/api/auth/login/verify") => {
                let body: Verify = parse(request)?;
                let signed = if path == "/api/auth/register/verify" {
                    auth.finish_registration(&body.challenge_id, &body.credential, ip, now)?
                } else {
                    auth.finish_login(&body.challenge_id, &body.credential, ip, now)?
                };
                let role = signed.user.role;
                let session_cookie = signed.cookie.clone();
                let mut resp = signed_in_response(signed);
                if let Ok(Some(service)) = crate::admin::active_service(self.runtime) {
                    let auth_epoch = auth.auth_epoch().unwrap_or(0);
                    for cookie in self.cdn_cookies_for_session(
                        request,
                        &session_cookie,
                        &service,
                        role,
                        auth_epoch,
                        now,
                    ) {
                        resp = resp.cookie(cookie);
                    }
                }
                if path == "/api/auth/register/verify" && request.cookie("fla_setup").is_some() {
                    resp = resp.cookie(auth::clear_setup_cookie());
                }
                Ok(resp)
            }
            ("POST", "/api/auth/login/options") => {
                let _: Empty = parse(request)?;
                let options =
                    auth.login_options(ip, now, self.runtime.random().map_err(storage)?)?;
                Ok(json_response(
                    serde_json::to_value(options).map_err(|_| AuthError::Storage)?,
                ))
            }
            ("POST", "/api/auth/logout") => {
                let _: Empty = parse(request)?;
                if let Some(cookie) = request.cookie("fla_session") {
                    if let Some(epoch) = auth.logout(&cookie, ip, now)? {
                        self.sync_front_auth_epoch(epoch);
                    }
                }
                Ok(clear_session_and_cdn_cookies(
                    json_response(json!({"ok":true})).header("clear-site-data", "\"cache\""),
                ))
            }
            _ => Err(AuthError::NotFound),
        })())
        .filter(|result| !matches!(result, Err(AuthError::NotFound)))
    }

    fn admin_route(
        &self,
        auth: &AuthService<'_, S>,
        actor: &User,
        request: &Request,
        path: &str,
        ip: &str,
        now: u64,
    ) -> Result<Response, AuthError> {
        if path == "/api/admin/bot-sources"
            || path == "/api/admin/bot-sources/refresh"
            || path == "/api/admin/bots/refresh"
            || path.starts_with("/api/admin/bot-sources/")
        {
            return Ok(
                match crate::admin::bot_sources::handle(self.runtime, request) {
                    Ok(response) => response,
                    Err(error) => Response::json(
                        error.status,
                        &json!({
                            "detail": {"error": error.code, "message": error.code},
                            "error": error.code,
                        }),
                    ),
                },
            );
        }
        if path == "/api/admin/operational-logging"
            || path.starts_with("/api/admin/logs/")
            || path.starts_with("/api/admin/usage/")
        {
            let outcome = crate::admin::logs::handle(self.runtime, &actor.id, request);
            if let Some((action, target)) = &outcome.audit {
                auth.record_admin_action(&actor.id, action, target, ip, now)?;
            }
            return Ok(outcome.response);
        }
        if path.starts_with("/api/admin/provision/")
            || path.starts_with("/api/provision/")
            || path.starts_with("/api/admin/services")
            || is_service_admin_api(path)
            || path.starts_with("/api/admin/jobs/")
            || path.starts_with("/api/admin/log-fields/")
        {
            let (response, audit) = crate::admin::handle_audited(self.runtime, &actor.id, request);
            if let Some((action, target)) = audit {
                auth.record_admin_action(&actor.id, action, &target, ip, now)?;
            }
            return Ok(response);
        }
        match (request.method.as_str(), path) {
            ("GET", "/api/admin/users") => {
                let users: Vec<_> = auth.users(&actor.id)?.iter().map(user_json).collect();
                Ok(json_response(json!({"users":users})))
            }
            ("GET", "/api/admin/invites") => {
                let (users, invites) = auth.directory(&actor.id)?;
                let invites: Result<Vec<_>, _> = invites
                    .iter()
                    .map(|invite| {
                        let last_login_at = invite
                            .user_id
                            .as_ref()
                            .and_then(|id| users.iter().find(|user| &user.id == id))
                            .and_then(|user| user.last_login_at);
                        invite_json(invite, last_login_at)
                    })
                    .collect();
                Ok(json_response(json!({"invites":invites?})))
            }
            ("POST", "/api/admin/invites") => {
                let body: InviteCreate = parse(request)?;
                let (invite, token) = auth.create_invite(
                    &actor.id,
                    &body.display_name,
                    body.role,
                    ip,
                    now,
                    self.runtime.random().map_err(storage)?,
                )?;
                Ok(json_response(
                    json!({"invite":invite_json(&invite, None)?,"token":token}),
                ))
            }
            ("GET", "/api/admin/versions") => {
                Ok(json_response(self.runtime.versions().map_err(storage)?))
            }
            ("GET", "/api/admin/usage-logging") => Ok(json_response(
                serde_json::to_value(auth.usage_logging(&actor.id)?)
                    .map_err(|_| AuthError::Storage)?,
            )),
            ("PATCH", "/api/admin/usage-logging") => Ok(json_response(
                serde_json::to_value(auth.set_usage_logging(
                    &actor.id,
                    parse(request)?,
                    ip,
                    now,
                )?)
                .map_err(|_| AuthError::Storage)?,
            )),
            (
                "GET",
                "/api/admin/ingested-files" | "/api/admin/raw-tree" | "/api/admin/storage-tree",
            ) => {
                let Some(service) = crate::admin::active_service(self.runtime).map_err(storage)?
                else {
                    return Ok(error(409, "No active service is provisioned."));
                };
                let query = crate::http::query_of(&request.path);
                let started = std::time::Instant::now();
                use crate::ingest::api;
                Ok(api_json(match path {
                    "/api/admin/ingested-files" => {
                        api::ingested_files(self.runtime, &service, query, started)
                    }
                    "/api/admin/raw-tree" => {
                        api::tree(self.runtime, &service, query, started, true)
                    }
                    _ => api::tree(self.runtime, &service, query, started, false),
                }))
            }
            ("GET" | "POST", "/api/admin/quarantine" | "/api/admin/quarantine/purge") => {
                let Some(service) = crate::admin::active_service(self.runtime).map_err(storage)?
                else {
                    return Ok(error(409, "No active service is provisioned."));
                };
                let started = std::time::Instant::now();
                use crate::ingest::api;
                match (request.method.as_str(), path) {
                    ("GET", "/api/admin/quarantine") => {
                        let query = crate::http::query_of(&request.path);
                        Ok(api_json(api::quarantine(self.runtime, &service, query)))
                    }
                    ("POST", "/api/admin/quarantine/purge") => {
                        use crate::telemetry::{flush_request_buffer, LogBuffer};
                        let buffer = LogBuffer::new(&service.service_id, "quarantine-purge");
                        let result = api::quarantine_purge(
                            self.runtime,
                            &service,
                            &actor.id,
                            &request.body,
                            &buffer,
                            started,
                        );
                        self.runtime.set_telemetry_budget(true);
                        flush_request_buffer(self.runtime, &buffer);
                        self.runtime.set_telemetry_budget(false);
                        let result = match result {
                            Ok(purge) => {
                                if let Some(target) = &purge.audit {
                                    auth.record_admin_action(
                                        &actor.id,
                                        "quarantine_purged",
                                        target,
                                        ip,
                                        now,
                                    )?;
                                }
                                Ok(purge.body)
                            }
                            Err(failure) => Err(failure),
                        };
                        Ok(api_json(result))
                    }
                    _ => Ok(error(405, "Method not allowed")),
                }
            }
            ("GET", "/api/admin/audit-logs") => {
                let entries =
                    crate::admin::service_history(crate::admin::service_audit(self.runtime));
                Ok(json_response(json!({"entries": entries})))
            }
            _ => {
                let parts: Vec<_> = path.split('/').filter(|part| !part.is_empty()).collect();
                match (request.method.as_str(), parts.as_slice()) {
                    ("PATCH", ["api", "admin", "users", target]) => {
                        let body: RoleChange = parse(request)?;
                        let (user, epoch) = auth.set_role(&actor.id, target, body.role, ip, now)?;
                        self.sync_front_auth_epoch(epoch);
                        Ok(json_response(user_json(&user)))
                    }
                    ("POST", ["api", "admin", "users", target, "revoke"]) => {
                        let _: Empty = parse(request)?;
                        let epoch = auth.revoke_user(&actor.id, target, ip, now)?;
                        self.sync_front_auth_epoch(epoch);
                        Ok(json_response(json!({"ok":true})))
                    }
                    (
                        "POST",
                        ["api", "admin", "users", target, "passkeys", credential, "revoke"],
                    ) => {
                        let _: Empty = parse(request)?;
                        let epoch =
                            auth.revoke_credential(&actor.id, target, credential, ip, now)?;
                        self.sync_front_auth_epoch(epoch);
                        Ok(json_response(json!({"ok":true})))
                    }
                    ("POST", ["api", "admin", "invites", target, "revoke"]) => {
                        let _: Empty = parse(request)?;
                        auth.revoke_invite(&actor.id, target, ip, now)?;
                        Ok(json_response(json!({"ok":true})))
                    }
                    _ => Ok(error(404, "Not found")),
                }
            }
        }
    }

    fn static_response(&self, request: &Request) -> Response {
        let path = request.path.split('?').next().unwrap_or(&request.path);
        if site::resolve(self.assets, path).is_none() {
            if let Some(target) = legacy_auth_redirect(&request.path, path) {
                return Response::redirect(&target);
            }
        }
        let (asset, status) = match site::resolve(self.assets, path) {
            Some(asset) => (Some(asset), 200),
            None => (site::resolve(self.assets, "/404.html"), 404),
        };
        match asset {
            Some(asset) => {
                let Some((body, encoding)) = asset.negotiate(request.header("accept-encoding"))
                else {
                    println!(
                        "{}",
                        json!({"event":"static.not_acceptable","level":"warn","path":asset.path})
                    );
                    return error(406, "No acceptable content encoding")
                        .header("vary", "Accept-Encoding");
                };
                let mut response = Response::static_bytes(status, body)
                    .header("content-type", asset.content_type)
                    .header("cache-control", asset.cache_control())
                    .header("surrogate-key", asset.surrogate_key());
                if asset.varies_by_encoding() {
                    response = response.header("vary", "Accept-Encoding");
                }
                if let Some(encoding) = encoding {
                    response = response.header("content-encoding", encoding);
                }
                response
            }
            None => error(404, "Not found"),
        }
    }
}

fn storage(reason: String) -> AuthError {
    println!(
        "{}",
        json!({"event":"runtime.error","level":"error","reason":reason})
    );
    AuthError::Storage
}

fn authorize_admin(role: Role) -> Result<(), AuthError> {
    if role == Role::Admin {
        Ok(())
    } else {
        Err(AuthError::Forbidden)
    }
}

fn json_response(value: Value) -> Response {
    Response::json(200, &value)
}

fn catalog_cache_control_for(query_v: Option<&str>, build_sha: &str) -> &'static str {
    if !build_sha.is_empty() && build_sha != "uncommitted" && query_v == Some(build_sha) {
        "private, max-age=31536000, immutable"
    } else {
        "private, max-age=3600"
    }
}

fn catalog_cache_control(request: &Request) -> &'static str {
    catalog_cache_control_for(request.query_param("v").as_deref(), env!("FLA_BUILD_SHA"))
}

fn is_fresh_query(request: &Request) -> bool {
    request
        .query_param("fresh")
        .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1")
}

fn api_json(result: crate::ingest::api::Api) -> Response {
    match result {
        Ok(value) => json_response(value),
        Err((status, detail)) => error(status, detail),
    }
}

/// Status for an upstream answer to a streamed body: success, range and validator answers pass
/// through, a missing object is a 404 and anything else a 502. `None` passes the upstream on.
pub fn upstream_failure(status: u16) -> Option<Response> {
    match status {
        200 | 206 | 304 | 416 => None,
        404 => Some(error(404, "File not found")),
        _ => Some(error(502, "File read failed")),
    }
}

/// Headers copied from a streamed body's upstream answer.
pub const UPSTREAM_HEADERS: [&str; 5] = [
    "content-length",
    "content-range",
    "accept-ranges",
    "etag",
    "last-modified",
];

/// Reads a streamed body in full and serves its `Range` itself: the native stand-in for the
/// SDK's streaming send, which the native runtimes don't have.
pub fn fetch_upstream<R: Runtime>(runtime: &R, upstream: &crate::http::Upstream) -> Response {
    let fetched = runtime.admin_cdn_get(
        &upstream.service_id,
        &upstream.key,
        &upstream.cdn_key,
        usize::MAX - 1,
        std::time::Duration::from_secs(30),
    );
    let body = match fetched {
        Ok(answer) => match upstream_failure(answer.status) {
            None => answer.body,
            Some(failure) => return failure,
        },
        Err(_) => return error(502, "File read failed"),
    };
    let total = body.len() as u64;
    let range = upstream.range.as_deref().map(|r| byte_range(r, total));
    let mut response = match range {
        Some(Some(Some((first, last)))) => {
            Response::new(206, body[first as usize..=last as usize].to_vec())
                .header("content-range", format!("bytes {first}-{last}/{total}"))
        }
        Some(Some(None)) => {
            Response::new(416, Vec::new()).header("content-range", format!("bytes */{total}"))
        }
        _ => Response::new(200, body),
    };
    let length = response.body.len().to_string();
    response = response
        .header("accept-ranges", "bytes")
        .header("content-length", length)
        .header("x-fla-cdn-cache", "MISS");
    if upstream.head_only {
        response.body.clear();
    }
    response
}

/// A single `bytes=` range of a `total`-byte body: `None` when the header isn't one (served
/// whole), `Some(None)` when unsatisfiable, else the inclusive first and last byte.
fn byte_range(header: &str, total: u64) -> Option<Option<(u64, u64)>> {
    let spec = header.trim().strip_prefix("bytes=")?;
    if spec.contains(',') {
        return None;
    }
    let (first, last) = spec.split_once('-')?;
    let (first, last) = match (first.trim(), last.trim()) {
        ("", suffix) => {
            let suffix: u64 = suffix.parse().ok()?;
            if suffix == 0 {
                return Some(None);
            }
            (total.saturating_sub(suffix), total.checked_sub(1))
        }
        (first, "") => (first.parse().ok()?, total.checked_sub(1)),
        (first, last) => {
            let (first, last): (u64, u64) = (first.parse().ok()?, last.parse().ok()?);
            if last < first {
                return None;
            }
            (first, total.checked_sub(1).map(|end| end.min(last)))
        }
    };
    Some(last.filter(|last| first <= *last).map(|last| (first, last)))
}

/// `response` with any streamed body read in place, for the native runtimes.
pub fn resolve_upstream<R: Runtime>(runtime: &R, mut response: Response) -> Response {
    let Some(upstream) = response.upstream.take() else {
        return response;
    };
    let fetched = fetch_upstream(runtime, &upstream);
    if !matches!(fetched.status, 200 | 206 | 304 | 416) {
        return fetched;
    }
    response.status = fetched.status;
    response.body = fetched.body;
    response.headers.extend(fetched.headers);
    for cookie in fetched.set_cookies {
        response = response.cookie(cookie);
    }
    response
}

fn error(status: u16, detail: &str) -> Response {
    let mut response = json_response(json!({"detail":detail}));
    response.status = status;
    response
}

fn auth_error(failure: AuthError, path: &str) -> Response {
    let path = path.split('?').next().unwrap_or(path);
    let setup = path.trim_end_matches('/') == "/api/setup/accept";
    match failure {
        AuthError::Unauthorized if setup => error(
            401,
            "That setup code was not accepted. Use the latest code printed by admin-reset. If you just generated it, wait about a minute or longer for it to reach this app before trying the same code once more. Generating another code restarts propagation.",
        ),
        AuthError::RateLimited { retry_after } if setup => error(
            429,
            "Too many wrong setup codes were tried, so setup is paused. Wait for the time in the Retry-After header, then enter the code again.",
        )
        .header("retry-after", retry_after.to_string()),
        AuthError::SetupClosed if setup => error(
            401,
            "This setup code has expired, already been used, or been disabled. If you just generated a replacement, wait about a minute or longer for it to reach this app before trying once more. Otherwise, run make admin-reset from the repository root to get a new code valid for 15 minutes.",
        ),
        AuthError::Forbidden => error(403, "Forbidden"),
        AuthError::Conflict => error(409, "The entry changed; reload and try again"),
        AuthError::NotFound => error(404, "Not found"),
        AuthError::InvalidInput => error(422, "Invalid request"),
        AuthError::Storage => error(503, "Store or API unavailable"),
        AuthError::Internal => error(500, "Internal authentication error"),
        AuthError::RateLimited { retry_after } => {
            error(429, "Too many attempts").header("retry-after", retry_after.to_string())
        }
        _ => error(401, "Sign-in could not be completed"),
    }
}

pub use crate::routes_generated::ANALYTICS_SITE_ROUTES;

fn is_service_admin_api(path: &str) -> bool {
    path.starts_with("/api/services/")
        && (path.contains("/scoring/") || path.ends_with("/terraform/preview"))
}

fn is_control_plane_route(path: &str) -> bool {
    path.starts_with("/api/admin/provision/")
        || path.starts_with("/api/provision/")
        || path.starts_with("/api/admin/services")
        || is_service_admin_api(path)
        || path.starts_with("/api/admin/jobs/")
        || path.starts_with("/api/admin/log-fields/")
        || path.starts_with("/api/admin/logs/")
        || path.starts_with("/api/admin/usage/")
        || path.starts_with("/api/admin/users/")
        || path.starts_with("/api/cron-runs")
        || matches!(
            path,
            "/api/services"
                | "/api/log-fields/catalog"
                | "/api/admin/audit-logs"
                | "/api/admin/operational-logging"
        )
}

pub fn is_admin_page_path(path: &str) -> bool {
    let clean = path.split('?').next().unwrap_or(path).trim_end_matches('/');
    let base = clean
        .strip_suffix(".html")
        .or_else(|| clean.strip_suffix(".txt"))
        .unwrap_or(clean);
    crate::routes_generated::ADMIN_PAGE_ROOTS
        .iter()
        .any(|root| {
            base == *root
                || base
                    .strip_prefix(*root)
                    .is_some_and(|rest| rest.starts_with('/'))
        })
}

fn is_setup_page(path: &str) -> bool {
    let base = path
        .strip_suffix(".html")
        .or_else(|| path.strip_suffix(".txt"))
        .unwrap_or(path);
    crate::routes_generated::SETUP_PAGE_ROUTES.contains(&base)
}

fn legacy_auth_redirect(request_path: &str, path: &str) -> Option<String> {
    let query = crate::http::query_of(request_path);
    let base = path
        .strip_suffix(".html")
        .or_else(|| path.strip_suffix(".txt"))
        .unwrap_or(path);
    if crate::routes_generated::LEGACY_AUTH_REDIRECT_ROUTES.contains(&base) {
        Some(if query.is_empty() {
            "/share-login".to_owned()
        } else {
            format!("/share-login?{query}")
        })
    } else {
        None
    }
}

fn has_nonempty_invite_token(body: &[u8]) -> bool {
    serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|v| {
            v.get("invite_token")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|_| ())
        })
        .is_some()
}

fn is_signin_failure(error: &AuthError) -> bool {
    matches!(
        error,
        AuthError::Unauthorized
            | AuthError::SetupClosed
            | AuthError::InvalidCredential
            | AuthError::CounterRegression
            | AuthError::ChallengeExpired
    )
}

fn auth_endpoint(path: &str) -> &'static str {
    match path {
        "/api/setup/accept" => "setup",
        "/api/auth/register/verify" => "register_verify",
        "/api/auth/login/verify" => "login_verify",
        _ => "auth",
    }
}

fn user_json(user: &User) -> Value {
    let passkeys: Vec<_> = user
        .credentials
        .iter()
        .filter(|credential| !credential.revoked)
        .map(|credential| json!({"id":credential.id}))
        .collect();
    json!({"id":user.id,"display_name":user.display_name,"role":user.role,"revoked":user.revoked,"passkeys":passkeys,
        "created_at":crate::admin::rfc3339_from_secs(user.created_at),
        "last_login_at":user.last_login_at.map(crate::admin::rfc3339_from_secs)})
}

fn invite_json(invite: &Invite, last_login_at: Option<u64>) -> Result<Value, AuthError> {
    let expires = time::OffsetDateTime::from_unix_timestamp(
        i64::try_from(invite.expires_at).map_err(|_| AuthError::Storage)?,
    )
    .map_err(|_| AuthError::Storage)?
    .format(&time::format_description::well_known::Rfc3339)
    .map_err(|_| AuthError::Storage)?;
    Ok(
        json!({"id":invite.id,"display_name":invite.display_name,"role":invite.role,"expires_at":expires,"revoked":invite.revoked,"used":invite.used,
            "accepted_at":invite.accepted_at.map(crate::admin::rfc3339_from_secs),"user_id":invite.user_id,
            "last_login_at":last_login_at.map(crate::admin::rfc3339_from_secs)}),
    )
}

fn clear_session_and_cdn_cookies(response: Response) -> Response {
    response
        .cookie(auth::logout_cookie())
        .cookie(auth::clear_cdn_cookie())
        .cookie(auth::clear_host_cdn_cookie())
}

fn signed_in_response(signed: SignedIn) -> Response {
    json_response(json!({"user":user_json(&signed.user)}))
        .cookie(auth::cookie_header(&signed.cookie))
}

fn parse<T: serde::de::DeserializeOwned>(request: &Request) -> Result<T, AuthError> {
    if request.body.len() > 65536 {
        return Err(AuthError::InvalidInput);
    }
    request.json().map_err(|_| AuthError::InvalidInput)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetupAccept {
    code: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Register {
    display_name: String,
    invite_token: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Verify {
    challenge_id: String,
    credential: auth::BrowserCredential,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InviteCreate {
    display_name: String,
    role: Role,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RoleChange {
    role: Role,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Empty {}

/// Non-admin callers get only the fields the shell needs, never storage or
/// Secret Store reference names.
fn redact_services(mut response: Response) -> Response {
    const KEEP: [&str; 8] = [
        "service_id",
        "name",
        "status",
        "logging_enabled",
        "created_at",
        "updated_at",
        "active_log_field_ids",
        "edge_only",
    ];
    if response.status != 200 {
        return response;
    }
    let Ok(mut body) = serde_json::from_slice::<Value>(&response.body) else {
        return Response::new(500, "{\"error\":\"internal\"}");
    };
    let catalog = crate::catalog::get_catalog_for_api(None);
    if let Some(services) = body["services"].as_array_mut() {
        for service in services {
            if let Some(object) = service.as_object_mut() {
                let log_fields = object.get("log_fields").map(|fields| {
                    let custom_fields: Vec<Value> = fields["custom_fields"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|field| field["enabled"] != false)
                        .map(|field| {
                            let mut field = crate::catalog::normalize_custom_field(field);
                            if let Some(field) = field.as_object_mut() {
                                field.retain(|key, _| {
                                    [
                                        "name",
                                        "label",
                                        "description",
                                        "duckdb_type",
                                        "sql_type",
                                        "value_type",
                                        "filterable",
                                        "enabled",
                                        "show_in_dashboard",
                                        "show_in_logs",
                                    ]
                                    .contains(&key.as_str())
                                });
                            }
                            field
                        })
                        .collect();
                    let valid_groups = crate::catalog::loggable_group_ids();
                    let groups: Vec<&Value> = fields["groups"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|group| group.as_str().is_some_and(|id| valid_groups.contains(&id)))
                        .collect();
                    let overrides: serde_json::Map<String, Value> = fields["field_overrides"]
                        .as_object()
                        .into_iter()
                        .flatten()
                        .filter(|(id, value)| {
                            value.is_boolean()
                                && catalog
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                                    .any(|field| field["id"].as_str() == Some(id.as_str()))
                        })
                        .map(|(id, value)| (id.clone(), value.clone()))
                        .collect();
                    json!({
                        "groups": groups,
                        "field_overrides": overrides,
                        "custom_fields": custom_fields,
                    })
                });
                let rum_enabled = json!(object
                    .get("rum_enabled")
                    .and_then(Value::as_bool)
                    .unwrap_or(false));
                let faro_version = json!(object.get("faro_version").and_then(Value::as_str));
                let cmcd_enabled = object
                    .get("cmcd")
                    .and_then(|cmcd| cmcd.get("enabled"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let scoring_enabled = object
                    .get("scoring")
                    .and_then(|scoring| scoring.get("enabled"))
                    .and_then(Value::as_bool)
                    .or_else(|| object.get("scoring_enabled").and_then(Value::as_bool))
                    .unwrap_or(false);
                let ngwaf_configured = object
                    .get("ngwaf_workspace_id")
                    .and_then(Value::as_str)
                    .is_some_and(|w| !w.trim().is_empty());
                object.retain(|key, _| KEEP.contains(&key.as_str()));
                if let Some(fields) = log_fields {
                    object.insert("log_fields".into(), fields);
                }
                object.insert("rum_enabled".into(), rum_enabled.clone());
                object.insert(
                    "rum".into(),
                    json!({"enabled":rum_enabled,"faro_version":faro_version}),
                );
                object.insert("faro_version".into(), faro_version);
                object.insert("cmcd".into(), json!({"enabled":cmcd_enabled}));
                object.insert("scoring".into(), json!({"enabled":scoring_enabled}));
                object.insert("ngwaf_configured".into(), json!(ngwaf_configured));
            }
        }
    }
    response.body = body.to_string().into_bytes();
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::MemoryStore;
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    #[test]
    fn a_clock_turn_continues_one_level_deeper_up_to_the_cap() {
        let tick = |continue_header: Option<&str>| Request {
            method: "GET".into(),
            path: "/_tick".into(),
            headers: continue_header
                .map(|v| {
                    BTreeMap::from([
                        ("x-fla-tick-pass".into(), "1".into()),
                        ("x-fla-continue".into(), v.into()),
                    ])
                })
                .unwrap_or_default(),
            body: vec![],
        };
        assert_eq!(next_continuation(&tick(None)), Some(1));
        assert_eq!(
            next_continuation(&tick(Some("2"))),
            Some(MAX_CLOCK_CONTINUATIONS)
        );
        assert_eq!(next_continuation(&tick(Some("3"))), None);
        // Spoofed x-fla-continue without front-verified x-fla-tick-pass: 1 is ignored.
        let spoofed = Request {
            method: "GET".into(),
            path: "/_tick".into(),
            headers: BTreeMap::from([("x-fla-continue".into(), "3".into())]),
            body: vec![],
        };
        assert_eq!(next_continuation(&spoofed), Some(1));
    }

    #[test]
    fn share_listings_report_creation_acceptance_and_login_times() {
        let user = User {
            id: "u".into(),
            display_name: "Guest".into(),
            role: Role::Analyst,
            credentials: vec![],
            revoked: false,
            created_by: "admin".into(),
            created_at: 1_700_000_000,
            last_login_at: Some(1_700_000_600),
        };
        let value = user_json(&user);
        assert_eq!(value["created_at"], "2023-11-14T22:13:20Z");
        assert_eq!(value["last_login_at"], "2023-11-14T22:23:20Z");
        let never = User {
            last_login_at: None,
            ..user
        };
        assert!(user_json(&never)["last_login_at"].is_null());

        let invite = Invite {
            id: "i".into(),
            display_name: "Guest".into(),
            role: Role::Analyst,
            expires_at: 1_700_100_000,
            revoked: false,
            used: true,
            created_by: "admin".into(),
            accepted_at: Some(1_700_000_000),
            user_id: Some("u".into()),
        };
        let value = invite_json(&invite, Some(1_700_000_600)).unwrap();
        assert_eq!(value["accepted_at"], "2023-11-14T22:13:20Z");
        assert_eq!(value["user_id"], "u");
        assert_eq!(value["last_login_at"], "2023-11-14T22:23:20Z");
        let pending = Invite {
            used: false,
            accepted_at: None,
            user_id: None,
            ..invite
        };
        let value = invite_json(&pending, None).unwrap();
        for field in ["accepted_at", "user_id", "last_login_at"] {
            assert!(value[field].is_null(), "{field}");
        }
    }

    #[test]
    fn analyst_services_keep_safe_field_metadata_without_management_secrets() {
        let response = redact_services(json_response(serde_json::json!({"services":[{
            "service_id":"fixture-service", "name":"Fixture", "fastly_token":"PRIVATE_TOKEN",
            "fos_secret":"PRIVATE_STORAGE", "generation":"PRIVATE_GENERATION",
            "rum_enabled":true, "faro_version":"1.0.0",
            "cmcd":{"enabled":true,"secret":"PRIVATE_CMCD"},
            "scoring":{"enabled":true,"secret":"PRIVATE_SCORER"},
            "log_fields":{"groups":["A",{"secret":"PRIVATE_GROUP"}],"field_overrides":{"url":true,"secret":"PRIVATE_OVERRIDE"},
                "custom_fields":[{"name":"tenant","duckdb_type":"DOUBLE","enabled":true,
                    "vcl_log_expression":"PRIVATE_EXPRESSION"},
                    {"name":"probe_len","parquet_type":"Int64","vcl":"PRIVATE_SHORTHAND"},
                    {"name":"disabled","enabled":false}]}
        }]})));
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        let service = &body["services"][0];
        assert_eq!(service["log_fields"]["custom_fields"][0]["name"], "tenant");
        let fields = service["log_fields"]["custom_fields"].as_array().unwrap();
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[1]["duckdb_type"], "BIGINT");
        assert_eq!(fields[1]["value_type"], "numeric");
        assert_eq!(service["rum"]["enabled"], true);
        assert_eq!(service["cmcd"]["enabled"], true);
        assert_eq!(service["scoring"]["enabled"], true);
        assert_eq!(service["log_fields"]["groups"], json!(["A"]));
        assert_eq!(
            service["log_fields"]["field_overrides"],
            json!({"url":true})
        );
        assert_eq!(service["faro_version"], "1.0.0");
        assert_eq!(service["ngwaf_configured"], false);
        assert!(!body.to_string().contains("PRIVATE_"));

        let ngwaf_redacted = redact_services(json_response(serde_json::json!({"services":[{
            "service_id":"fixture-service", "name":"Fixture", "ngwaf_workspace_id":"ws-123"
        }]})));
        let ngwaf_body: Value = serde_json::from_slice(&ngwaf_redacted.body).unwrap();
        assert_eq!(ngwaf_body["services"][0]["ngwaf_configured"], true);
        assert!(ngwaf_body["services"][0]
            .get("ngwaf_workspace_id")
            .is_none());
    }

    #[test]
    fn kv_prefix_queries_drop_unsearchable_characters() {
        assert_eq!(kv_list_stem("ingest:deleteq:"), "ingest");
        assert_eq!(kv_list_stem("logq_svc_"), "logq_svc_");
        assert_eq!(kv_list_stem("plain_prefix-1"), "plain_prefix-1");
        assert_eq!(kv_list_stem(""), "");
    }

    #[test]
    fn kv_stem_pages_filter_to_prefix_and_stop_past_range() {
        let keys = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let page = kv_filter_stem_page(
            "ingest:deleteq:",
            keys(&["ingest:deleteq:a", "ingest:deleteq:b", "ingest:plan"]),
            Some("cursor".into()),
        );
        assert_eq!(page.keys, keys(&["ingest:deleteq:a", "ingest:deleteq:b"]));
        assert_eq!(page.next_cursor, None);
        let before = kv_filter_stem_page(
            "logs:flush_txn:",
            keys(&["logs:cursor:a", "logs:cursor:b"]),
            Some("logs:cursor:b".into()),
        );
        assert!(before.keys.is_empty());
        assert_eq!(before.next_cursor.as_deref(), Some("logs:cursor:b"));
    }

    struct Platform {
        config: BTreeMap<String, String>,
        secrets: BTreeMap<String, String>,
        complete: bool,
        service_id: Option<String>,
        service_version: Option<String>,
        records: RefCell<BTreeMap<String, crate::admin::Record>>,
    }

    impl SetupStores for Platform {
        fn config_present(&self, _: &str) -> Result<bool, String> {
            Ok(self.complete)
        }
        fn secret_present(&self, _: &str) -> Result<bool, String> {
            Ok(self.complete)
        }
        fn state_linked(&self) -> Result<bool, String> {
            Ok(true)
        }
    }

    impl Runtime for Platform {
        fn config(&self, name: &str) -> Result<Option<String>, String> {
            Ok(self.config.get(name).cloned())
        }
        fn secret(&self, name: &str) -> Result<Option<String>, String> {
            Ok(self.secrets.get(name).cloned())
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([9; 32])
        }
        fn now(&self) -> u64 {
            100
        }
        fn checks(&self, _: bool) -> Result<Value, String> {
            panic!("checks must not run before code acceptance")
        }
        fn versions(&self) -> Result<Value, String> {
            panic!("versions must require admin")
        }
        fn compute_service_id(&self) -> Option<String> {
            self.service_id.clone()
        }
        fn compute_service_version(&self) -> Option<String> {
            self.service_version.clone()
        }
        fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
            Ok(self.records.borrow().get(key).cloned())
        }
    }

    #[derive(Default)]
    struct MemRuntime {
        cache: std::cell::RefCell<BTreeMap<String, (CoreCacheEntry, Vec<String>)>>,
        kv: std::cell::RefCell<BTreeMap<String, String>>,
        budget: crate::admin::BackendBudget,
        replace_timeout: bool,
        purge_limited: bool,
        vcpu: std::cell::Cell<u64>,
        pop: Option<String>,
        shield: bool,
        store_calls: std::cell::Cell<u32>,
        kv_ops: std::cell::Cell<u32>,
        now_s: u64,
        continued: std::cell::RefCell<Vec<(String, u32)>>,
    }

    impl SetupStores for MemRuntime {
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

    #[test]
    fn runtime_blanket_implements_view_capabilities() {
        fn assert_capabilities<T: AdminStateStore + RandomSource + Clock + ?Sized>() {}

        assert_capabilities::<MemRuntime>();
    }

    impl Runtime for MemRuntime {
        fn config(&self, name: &str) -> Result<Option<String>, String> {
            Ok((name == "dev_telemetry").then(|| "1".into()))
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            self.now_s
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
            self.budget.remaining()
        }
        fn kv_ops(&self) -> u32 {
            self.kv_ops.get()
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            let used = self.kv_ops.get();
            if used >= KV_OP_BUDGET {
                return Err("kv_op_budget_exhausted".into());
            }
            self.kv_ops.set(used + 1);
            if self.replace_timeout {
                return Err("handoff_failed".into());
            }
            let mut kv = self.kv.borrow_mut();
            if generation.is_some() || kv.contains_key(key) {
                return Ok(false);
            }
            kv.insert(key.into(), value.to_string());
            Ok(true)
        }
        fn core_cache_replace(
            &self,
            key: &str,
            surrogate_keys: &[&str],
            _ttl: std::time::Duration,
            update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            if self.replace_timeout {
                return Err(CoreCacheError::ReplaceFailed);
            }
            let mut cache = self.cache.borrow_mut();
            let existing = cache.get(key).map(|(entry, _)| entry.clone());
            let keys = surrogate_keys.iter().map(|k| k.to_string()).collect();
            cache.insert(key.into(), (update(existing), keys));
            Ok(())
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            Ok(self.cache.borrow().get(key).map(|(entry, _)| entry.clone()))
        }
        fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
            if self.purge_limited {
                return Err(CoreCacheError::PurgeRateLimited);
            }
            self.cache
                .borrow_mut()
                .retain(|_, (_, keys)| !keys.iter().any(|k| k == surrogate));
            Ok(())
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            let used = self.kv_ops.get();
            if used >= KV_OP_BUDGET {
                return Err("kv_op_budget_exhausted".into());
            }
            self.kv_ops.set(used + 1);
            self.store_calls.set(self.store_calls.get() + 1);
            let kv = self.kv.borrow();
            Ok(KvPage::from_sorted_keys(
                kv.keys().cloned(),
                prefix,
                cursor,
                limit,
            ))
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            let used = self.kv_ops.get();
            if used >= KV_OP_BUDGET {
                return Err("kv_op_budget_exhausted".into());
            }
            self.kv_ops.set(used + 1);
            self.store_calls.set(self.store_calls.get() + 1);
            self.kv.borrow_mut().remove(key);
            Ok(())
        }
        fn vcpu_ms(&self) -> u64 {
            self.vcpu.get()
        }
        fn pop(&self) -> Option<String> {
            self.pop.clone()
        }
        fn on_log_shield(&self) -> bool {
            self.shield
        }
        fn continue_clock(&self, path: &str, depth: u32) -> Result<(), String> {
            self.continued.borrow_mut().push((path.into(), depth));
            Ok(())
        }
    }

    #[test]
    fn a_finished_turn_with_work_left_on_the_shield_starts_the_next_turn() {
        let now = 1_800_000_000;
        let tick = Request {
            method: "GET".into(),
            path: "/_tick".into(),
            headers: BTreeMap::from([
                ("x-fla-tick-pass".into(), "1".into()),
                ("x-fla-continue".into(), "2".into()),
            ]),
            body: vec![],
        };
        let seed = |rt: &MemRuntime, record: crate::admin::schedule::Sched| {
            rt.cache.borrow_mut().insert(
                crate::admin::schedule::SCHED_KEY.into(),
                (
                    (serde_json::to_vec(&record).unwrap(), Vec::new()),
                    Vec::new(),
                ),
            );
        };
        let store = MemoryStore::default();

        let rt = MemRuntime {
            shield: true,
            now_s: now,
            ..MemRuntime::default()
        };
        Shell::new(&rt, &store, &[]).continue_clock(&tick, "/_tick");
        assert!(
            rt.continued.borrow().is_empty(),
            "no clock record, nothing to continue"
        );
        // A stale record still wants a run: continue one level deeper.
        seed(&rt, crate::admin::schedule::Sched::default());
        Shell::new(&rt, &store, &[]).continue_clock(&tick, "/_tick");
        assert_eq!(*rt.continued.borrow(), vec![("/_tick".to_owned(), 3)]);

        let fresh = MemRuntime {
            shield: true,
            now_s: now,
            ..MemRuntime::default()
        };
        seed(
            &fresh,
            crate::admin::schedule::Sched {
                refreshed_at: now,
                ..Default::default()
            },
        );
        Shell::new(&fresh, &store, &[]).continue_clock(&tick, "/_tick");
        assert!(fresh.continued.borrow().is_empty(), "nothing due");

        let edge = MemRuntime {
            shield: false,
            now_s: now,
            ..MemRuntime::default()
        };
        seed(&edge, crate::admin::schedule::Sched::default());
        Shell::new(&edge, &store, &[]).continue_clock(&tick, "/_tick");
        assert!(
            edge.continued.borrow().is_empty(),
            "only the shield runs turns"
        );
    }

    #[test]
    fn failed_cleanup_handoff_preserves_inline_queues_without_overwriting_existing_work() {
        let rt = MemRuntime::default();
        let queues: Vec<(String, Value)> = vec![
            (
                "ingest:deleteq:request".into(),
                json!({"run_id":"request","inflight_keys":["request.json"]}),
            ),
            (
                "ingest:deleteq:rum".into(),
                json!({"run_id":"rum","stream":"rum","inflight_keys":["rum.json"]}),
            ),
        ];
        let progress = json!({"run_id":"rum","stream":"rum","inflight_keys":[]});
        rt.kv
            .borrow_mut()
            .insert(queues[1].0.clone(), progress.to_string());
        crate::admin::preserve_inline_deleteqs(&rt, &queues).unwrap();
        assert_eq!(rt.kv.borrow()[&queues[0].0], queues[0].1.to_string());
        assert_eq!(rt.kv.borrow()[&queues[1].0], progress.to_string());
        let failed = MemRuntime {
            replace_timeout: true,
            ..Default::default()
        };
        assert_eq!(
            crate::admin::preserve_inline_deleteqs(&failed, &queues),
            Err("handoff_failed".into())
        );
        for _ in 0..28 {
            failed.budget.charge().unwrap();
        }
        assert_eq!(
            crate::admin::preserve_inline_deleteqs(&failed, &queues),
            Err("deleteq_handoff_budget_exhausted".into())
        );
    }

    #[test]
    fn core_cache_replace_applies_update_and_reports_lost_waits() {
        let rt = MemRuntime::default();
        let ttl = std::time::Duration::from_secs(60);
        let append = |old: Option<CoreCacheEntry>| {
            let (mut body, _) = old.unwrap_or_default();
            body.extend_from_slice(b"x");
            (body, b"meta".to_vec())
        };
        rt.core_cache_replace("k", &["s"], ttl, &append).unwrap();
        rt.core_cache_replace("k", &["s"], ttl, &append).unwrap();
        assert_eq!(
            rt.core_cache_lookup("k").unwrap(),
            Some((b"xx".to_vec(), b"meta".to_vec()))
        );
        assert_eq!(rt.core_cache_lookup("absent").unwrap(), None);
        rt.core_cache_purge("s").unwrap();
        assert_eq!(rt.core_cache_lookup("k").unwrap(), None);

        let lost = MemRuntime {
            replace_timeout: true,
            purge_limited: true,
            ..Default::default()
        };
        assert_eq!(
            lost.core_cache_replace("k", &[], ttl, &append),
            Err(CoreCacheError::ReplaceFailed)
        );
        assert_eq!(
            lost.core_cache_purge("s"),
            Err(CoreCacheError::PurgeRateLimited)
        );
    }

    #[test]
    fn runtime_defaults_are_unsupported_noops() {
        let rt = platform(true);
        let ttl = std::time::Duration::from_secs(1);
        assert!(matches!(
            rt.core_cache_replace("k", &[], ttl, &|_| Default::default()),
            Err(CoreCacheError::Unsupported)
        ));
        assert!(rt.kv_list("", None, 1).is_err());
        assert!(rt.kv_delete("k").is_err());
        assert_eq!(
            (rt.vcpu_ms(), rt.pop(), rt.on_log_shield()),
            (0, None, false)
        );
    }

    #[test]
    fn kv_list_pages_in_key_order_and_sees_mid_pagination_writes() {
        let rt = MemRuntime::default();
        for k in ["p:a", "p:c", "p:e", "q:z"] {
            rt.kv.borrow_mut().insert(k.into(), "1".into());
        }
        let first = rt.kv_list("p:", None, 2).unwrap();
        assert_eq!(first.keys, ["p:a", "p:c"]);
        rt.kv.borrow_mut().insert("p:d".into(), "1".into());
        let second = rt.kv_list("p:", first.next_cursor.as_deref(), 2).unwrap();
        assert_eq!(second.keys, ["p:d", "p:e"]);
        assert_eq!(second.next_cursor, None);
        rt.kv_delete("p:d").unwrap();
        assert!(!rt.kv.borrow().contains_key("p:d"));
    }

    #[test]
    fn kv_list_and_delete_charge_kv_budget_without_consuming_backend_budget() {
        let rt = MemRuntime::default();
        for _ in 0..32 {
            rt.budget.charge().unwrap();
        }
        rt.kv_ops.set(KV_OP_BUDGET - 2);
        rt.kv_list("", None, 1).unwrap();
        rt.kv_delete("k").unwrap();
        assert_eq!(rt.store_calls.get(), 2);
        assert_eq!(rt.budget.used(), 32);
        assert_eq!(
            rt.kv_list("", None, 1).unwrap_err(),
            "kv_op_budget_exhausted"
        );
        assert_eq!(rt.kv_delete("k").unwrap_err(), "kv_op_budget_exhausted");
        assert_eq!(rt.store_calls.get(), 2);
    }

    #[test]
    fn vcpu_span_is_a_saturating_delta_and_identity_values_pass_through() {
        let rt = MemRuntime {
            pop: Some("IAD".into()),
            shield: true,
            ..Default::default()
        };
        rt.vcpu.set(40);
        let span = VcpuSpan::start(&rt);
        rt.vcpu.set(55);
        assert_eq!(span.elapsed(&rt), 15);
        rt.vcpu.set(10);
        assert_eq!(span.elapsed(&rt), 0);
        assert_eq!(rt.pop().as_deref(), Some("IAD"));
        assert!(rt.on_log_shield());
    }

    fn platform(complete: bool) -> Platform {
        Platform {
            config: BTreeMap::from([
                ("public_base_url".into(), "https://example.invalid".into()),
                ("fla_service_id".into(), "fixtureOwner".into()),
            ]),
            secrets: BTreeMap::from([
                ("front_key".into(), "front-test-key-never-real".into()),
                ("session_key".into(), "s".repeat(48)),
                (
                    "admin_setup_hash".into(),
                    json!({"sha256":crate::auth::hash("setup-test"),"expires_at":1000}).to_string(),
                ),
            ]),
            complete,
            service_id: None,
            service_version: None,
            records: RefCell::new(BTreeMap::new()),
        }
    }

    fn seed_bootstrap_service(platform: &Platform) {
        let records = &mut platform.records.borrow_mut();
        records.insert(
            "admin:install".into(),
            crate::admin::Record {
                generation: "1".into(),
                value: json!({
                    "service_id":"fixtureService",
                    "job_id":null,
                    "fence":0
                }),
            },
        );
        records.insert(
            "svc:fixtureService".into(),
            crate::admin::Record {
                generation: "1".into(),
                value: json!({
                    "service_id":"fixtureService",
                    "name":"Fixture",
                    "status":"ready",
                    "created_at":1,
                    "updated_at":2,
                    "config_version":1,
                    "logging_enabled":true,
                    "logging_endpoint_name":"FLA Cloud Logs",
                    "log_period":60,
                    "sample_rate":100,
                    "edge_only":false,
                    "custom_condition":"",
                    "fos_bucket":"fixture-bucket",
                    "fos_prefix":"logs",
                    "fos_region":"us-east-1",
                    "fos_endpoint":"us-east-1.object.fastlystorage.app",
                    "log_fields":{
                        "groups":["A"],
                        "field_overrides":{},
                        "custom_fields":[{
                            "name":"tenant",
                            "duckdb_type":"VARCHAR",
                            "enabled":true,
                            "show_in_dashboard":true,
                            "vcl_log_expression":"PRIVATE_EXPRESSION"
                        }]
                    },
                    "field_limits":{},
                    "fastly_token_ref":"fastly_token.PRIVATE_TOKEN",
                    "fos_access_key_ref":"fos_ak.PRIVATE_ACCESS",
                    "fos_secret_key_ref":"fos_sk.PRIVATE_SECRET",
                    "owner":"fixtureOwner",
                    "bucket_adopted":false,
                    "bucket_checked":false,
                    "last_activated_version":null,
                    "last_reconcile":null,
                    "pending_job_id":null
                }),
            },
        );
    }

    fn seed_bootstrap_views(platform: &Platform) {
        platform.records.borrow_mut().insert(
            "views:fixtureService".into(),
            crate::admin::Record {
                generation: "1".into(),
                value: json!({
                    "views":[{
                        "id":"benign",
                        "service_id":"fixtureService",
                        "name":"Successful requests",
                        "filters_json":"{\"filters\":[{\"column\":\"status\",\"mode\":\"include\",\"value\":\"200\"}]}",
                        "created_at":"2026-11-20T00:00:00Z"
                    },{
                        "id":"pii",
                        "service_id":"fixtureService",
                        "name":"One client",
                        "filters_json":"{\"filters\":[{\"column\":\"client_ip\",\"mode\":\"include\",\"value\":\"198.51.100.7\"}]}",
                        "created_at":"2026-11-20T00:00:00Z"
                    }],
                    "updated_at":100
                }),
            },
        );
    }

    fn bootstrap_request(path: &str, cookie: Option<&str>) -> Request {
        let mut headers = BTreeMap::from([
            ("x-fla-front-key".into(), "front-test-key-never-real".into()),
            ("fastly-client-ip".into(), "192.0.2.1".into()),
            ("x-fla-front-rl".into(), "1".into()),
        ]);
        if let Some(cookie) = cookie {
            headers.insert("cookie".into(), cookie.into());
        }
        Request {
            method: "GET".into(),
            path: path.into(),
            headers,
            ..Default::default()
        }
    }

    fn signed_bootstrap_state(role: Role) -> (MemoryStore, String) {
        let user = User {
            id: format!("user-{}", role.variant()),
            display_name: "Bootstrap User".into(),
            role,
            credentials: vec![crate::auth::Credential {
                id: "credential".into(),
                public_key: vec![1],
                sign_count: 0,
                revoked: false,
            }],
            revoked: false,
            created_by: "setup".into(),
            created_at: 1,
            last_login_at: None,
        };
        let auth_state = crate::auth::AuthState {
            users: BTreeMap::from([(user.id.clone(), user.clone())]),
            usage_logging: crate::auth::settings::UsageLogging {
                query_debug_visibility: "both".into(),
                api_call_debug_visibility: "admins".into(),
                ..Default::default()
            },
            ..Default::default()
        };
        let state = MemoryStore::default();
        state
            .compare_and_swap(None, &auth_state)
            .expect("seed auth state");
        let cookie = compute_common::crypto::seal_json(
            b"ssssssssssssssssssssssssssssssssssssssssssssssss",
            &json!({
                "sub":user.id,
                "role":role,
                "policy_version":0,
                "exp":100 + crate::auth::SESSION_TTL,
                "iat":100,
                "jti":"bootstrap-test"
            }),
        )
        .expect("session cookie");
        (state, cookie)
    }

    #[test]
    fn bootstrap_reports_signed_out_and_stale_sessions_as_anonymous_successes() {
        let platform = platform(true);
        let state = MemoryStore::default();
        let shell = Shell::new(&platform, &state, &[]);

        for cookie in [None, Some("fla_session=expired; fla_cdn=stale")] {
            let response = shell.handle(&bootstrap_request("/api/bootstrap", cookie));
            assert_eq!(response.status, 200);
            let body: Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(body["runtime_mode"], "cloud");
            assert_eq!(body["user"], Value::Null);
            assert_eq!(body["services"], json!([]));
            assert_eq!(body["active_service_id"], Value::Null);
            assert_eq!(body["settings"]["needs_login"], true);
            assert_eq!(body["debug_state"]["debug_responses_enabled"], true);
            assert_eq!(
                body["capabilities"],
                json!({
                    "edition": "cloud",
                    "auth_mode": "passkey",
                    "alerts": false,
                    "operational_logs": false,
                    "postgres_metadata_storage": false,
                    "ngwaf_workspaces": true,
                    "sqlite_debug_profiler": false,
                    "fos_multi_service_restore": false,
                    "heartbeat_required": false,
                    "browser_parquet_cache": true,
                    "realtime_error_sse": false,
                    "quarantine_line_evidence": false,
                    "query_engine": "duckdb_wasm",
                    "inprocess_ingest_scheduler": false,
                    "cdn_proxy_provisioning": false,
                    "native_service_reconcile": true,
                    "min_log_period_seconds": 60,
                    "analytics_rollup_first": true,
                    "invitable_roles": ["admin", "analyst", "analyst_masked"]
                })
            );
            if cookie.is_some() {
                assert_eq!(response.cookies().len(), 3);
            }
        }
    }

    #[test]
    fn bootstrap_returns_signed_in_service_catalog_views_and_settings() {
        let platform = platform(true);
        seed_bootstrap_service(&platform);
        seed_bootstrap_views(&platform);
        let (state, cookie) = signed_bootstrap_state(Role::Admin);
        let shell = Shell::new(&platform, &state, &[]);
        let response = shell.handle(&bootstrap_request(
            "/api/bootstrap",
            Some(&format!("fla_session={cookie}")),
        ));
        assert_eq!(response.status, 200);
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(body["services"][0]["service_id"], "fixtureService");
        assert_eq!(body["services"][0]["cmcd_enabled"], false);
        assert_eq!(body["active_service_id"], "fixtureService");
        assert!(!body["active_log_field_ids"].as_array().unwrap().is_empty());
        assert!(!body["log_fields_catalog"]["fields"]
            .as_array()
            .unwrap()
            .is_empty());
        assert_eq!(body["views"].as_array().unwrap().len(), 2);
        assert_eq!(body["settings"]["needs_login"], false);
        assert_eq!(body["settings"]["analyst_name"], Value::Null);
        assert_eq!(body["ngwaf_configured"], false);
        assert_eq!(body["fastly_bots_available"], true);
        assert_eq!(
            body["capabilities"],
            json!({
                "edition": "cloud",
                "auth_mode": "passkey",
                "alerts": false,
                "operational_logs": false,
                "postgres_metadata_storage": false,
                "ngwaf_workspaces": true,
                "sqlite_debug_profiler": false,
                "fos_multi_service_restore": false,
                "heartbeat_required": false,
                "browser_parquet_cache": true,
                "realtime_error_sse": false,
                "quarantine_line_evidence": false,
                "query_engine": "duckdb_wasm",
                "inprocess_ingest_scheduler": false,
                "cdn_proxy_provisioning": false,
                "native_service_reconcile": true,
                "min_log_period_seconds": 60,
                "analytics_rollup_first": true,
                "invitable_roles": ["admin", "analyst", "analyst_masked"]
            })
        );
        assert_eq!(
            body["debug_state"],
            json!({
                "debug_responses_enabled": true,
                "query_debug_visibility":"both",
                "api_call_debug_visibility":"admins"
            })
        );
    }

    #[test]
    fn bootstrap_redacts_analyst_services_and_filters_no_pii_views() {
        struct CachedPlatform {
            inner: Platform,
            cache: RefCell<BTreeMap<String, (CoreCacheEntry, Vec<String>)>>,
            get_keys: RefCell<Vec<String>>,
            lookup_keys: RefCell<Vec<String>>,
            cache_puts: std::cell::Cell<u32>,
        }
        impl SetupStores for CachedPlatform {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for CachedPlatform {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Runtime::random(&self.inner)
            }
            fn now(&self) -> u64 {
                Runtime::now(&self.inner)
            }
            fn checks(&self, deep: bool) -> Result<Value, String> {
                self.inner.checks(deep)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                self.get_keys.borrow_mut().push(key.into());
                Runtime::admin_get(&self.inner, key)
            }
            fn core_cache_replace(
                &self,
                key: &str,
                surrogate_keys: &[&str],
                _ttl: std::time::Duration,
                update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
            ) -> Result<(), CoreCacheError> {
                self.cache_puts.set(self.cache_puts.get() + 1);
                let mut cache = self.cache.borrow_mut();
                let existing = cache.get(key).map(|(entry, _)| entry.clone());
                let keys = surrogate_keys.iter().map(|k| k.to_string()).collect();
                cache.insert(key.into(), (update(existing), keys));
                Ok(())
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                self.lookup_keys.borrow_mut().push(key.into());
                Ok(self.cache.borrow().get(key).map(|(entry, _)| entry.clone()))
            }
        }

        let inner = platform(true);
        seed_bootstrap_service(&inner);
        seed_bootstrap_views(&inner);
        let platform = CachedPlatform {
            inner,
            cache: RefCell::new(BTreeMap::new()),
            get_keys: RefCell::new(Vec::new()),
            lookup_keys: RefCell::new(Vec::new()),
            cache_puts: std::cell::Cell::new(0),
        };
        let badge_key = crate::admin::status_cache_key("header-badge", "fixtureService");
        let shell_cases = [(Role::Analyst, 2, true), (Role::AnalystNoPii, 1, false)];
        let mut first_gets = 0usize;

        for (role, expected_views, expect_miss) in shell_cases {
            platform.get_keys.borrow_mut().clear();
            platform.lookup_keys.borrow_mut().clear();
            platform.cache_puts.set(0);
            let (state, cookie) = signed_bootstrap_state(role);
            let shell = Shell::new(&platform, &state, &[]);
            let response = shell.handle(&bootstrap_request(
                "/api/bootstrap",
                Some(&format!("fla_session={cookie}")),
            ));
            assert_eq!(response.status, 200);
            let body: Value = serde_json::from_slice(&response.body).unwrap();
            let service = &body["services"][0];
            assert_eq!(body["user"]["role"], role.variant());
            assert_eq!(body["views"].as_array().unwrap().len(), expected_views);
            assert!(service.get("fastly_token_ref").is_none());
            assert!(service.get("fos_bucket").is_none());
            assert_eq!(service["service_id"], "fixtureService");
            assert_eq!(service["cmcd"]["enabled"], false);
            assert_eq!(service["cmcd_enabled"], false);
            assert_eq!(service["ngwaf_configured"], false);
            assert_eq!(body["settings"]["analyst_name"], "Bootstrap User");
            assert!(body["header_badge"].is_object());
            assert!(body["header_badge"].get("configured").is_none());
            assert!(body["header_badge"].get("request").is_some());
            assert!(body["header_badge"].get("rum").is_some());
            assert!(!service["active_log_field_ids"]
                .as_array()
                .unwrap()
                .is_empty());
            assert!(!body.to_string().contains("PRIVATE_"));
            let gets = platform.get_keys.borrow();
            assert_eq!(
                platform
                    .lookup_keys
                    .borrow()
                    .iter()
                    .filter(|k| *k == &badge_key)
                    .count(),
                1
            );
            if expect_miss {
                first_gets = gets.len();
                assert_eq!(platform.cache_puts.get(), 3);
                for key in [
                    crate::ingest::WATERMARK_KEY,
                    "cron:state",
                    "ingest:rum:watermark",
                ] {
                    assert!(gets.iter().any(|k| k == key), "miss should read {key}");
                }
                let cache = platform.cache.borrow();
                let ((cached_body, _), surrogates) = cache.get(&badge_key).unwrap();
                assert_eq!(
                    surrogates,
                    &vec![crate::admin::status_surrogate("fixtureService")]
                );
                let cached_json: Value = serde_json::from_slice(cached_body).unwrap();
                assert_eq!(cached_json["configured"], true);
                let extents_key = crate::admin::status_cache_key("log-extents", "fixtureService");
                assert_eq!(
                    cache.get(&extents_key).unwrap().1,
                    vec![crate::admin::status_surrogate("fixtureService")]
                );
                let boot_key = crate::admin::bootstrap_cache_key("fixtureService", role.variant());
                assert_eq!(
                    cache.get(&boot_key).unwrap().1,
                    vec![
                        crate::admin::bootstrap_surrogate("fixtureService"),
                        "fla-kv-admin:install".to_owned(),
                        "fla-kv-svc:fixtureService".to_owned(),
                        "fla-kv-views:fixtureService".to_owned(),
                    ]
                );
            } else {
                assert_eq!(platform.cache_puts.get(), 1);
                for key in [
                    crate::ingest::WATERMARK_KEY,
                    "cron:state",
                    "ingest:rum:watermark",
                ] {
                    assert!(!gets.iter().any(|k| k == key), "hit must skip {key}");
                }
                assert!(
                    first_gets.saturating_sub(gets.len()) >= 3,
                    "expected cache hit to save at least 3 KV reads: miss={first_gets}, hit={}",
                    gets.len()
                );
            }
        }
    }

    #[test]
    fn bootstrap_caches_per_role_and_isolates_user_fields() {
        struct CacheRt {
            inner: Platform,
            cache: RefCell<BTreeMap<String, (CoreCacheEntry, Vec<String>)>>,
            get_keys: RefCell<Vec<String>>,
            cache_puts: std::cell::Cell<u32>,
        }
        impl crate::setup::SetupStores for CacheRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for CacheRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Runtime::random(&self.inner)
            }
            fn now(&self) -> u64 {
                Runtime::now(&self.inner)
            }
            fn checks(&self, front_rl: bool) -> Result<Value, String> {
                self.inner.checks(front_rl)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                self.get_keys.borrow_mut().push(key.into());
                Runtime::admin_get(&self.inner, key)
            }
            fn core_cache_replace(
                &self,
                key: &str,
                surrogate_keys: &[&str],
                _ttl: std::time::Duration,
                update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
            ) -> Result<(), CoreCacheError> {
                self.cache_puts.set(self.cache_puts.get() + 1);
                let mut cache = self.cache.borrow_mut();
                let existing = cache.get(key).map(|(entry, _)| entry.clone());
                let tags = surrogate_keys.iter().map(|k| k.to_string()).collect();
                cache.insert(key.into(), (update(existing), tags));
                Ok(())
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                Ok(self.cache.borrow().get(key).map(|(entry, _)| entry.clone()))
            }
        }

        let inner = platform(true);
        seed_bootstrap_service(&inner);
        seed_bootstrap_views(&inner);
        let rt = CacheRt {
            inner,
            cache: RefCell::new(BTreeMap::new()),
            get_keys: RefCell::new(Vec::new()),
            cache_puts: std::cell::Cell::new(0),
        };

        let (state_a, cookie_a) = signed_bootstrap_state(Role::Admin);
        let shell_a = Shell::new(&rt, &state_a, &[]);
        let res_a = shell_a.handle(&bootstrap_request(
            "/api/bootstrap",
            Some(&format!("fla_session={cookie_a}")),
        ));
        assert_eq!(res_a.status, 200);
        assert_eq!(rt.cache_puts.get(), 1);
        let body_a: Value = serde_json::from_slice(&res_a.body).unwrap();
        assert_eq!(body_a["user"]["display_name"], "Bootstrap User");
        let admin_key = crate::admin::bootstrap_cache_key("fixtureService", Role::Admin.variant());
        {
            let cache = rt.cache.borrow();
            let ((bytes, _), tags) = cache.get(&admin_key).unwrap();
            let cached: Value = serde_json::from_slice(bytes).unwrap();
            assert!(cached.get("user").is_none());
            assert!(cached.get("debug_state").is_none());
            assert!(cached.get("settings").is_none());
            assert_eq!(
                tags,
                &vec![
                    crate::admin::bootstrap_surrogate("fixtureService"),
                    "fla-kv-admin:install".to_owned(),
                    "fla-kv-svc:fixtureService".to_owned(),
                    "fla-kv-views:fixtureService".to_owned(),
                ]
            );
        }

        rt.get_keys.borrow_mut().clear();
        rt.cache_puts.set(0);
        let user_b = User {
            id: "other-admin".into(),
            display_name: "Second Admin".into(),
            role: Role::Admin,
            credentials: vec![crate::auth::Credential {
                id: "cred-b".into(),
                public_key: vec![2],
                sign_count: 0,
                revoked: false,
            }],
            revoked: false,
            created_by: "setup".into(),
            created_at: 2,
            last_login_at: None,
        };
        let state_b = MemoryStore::default();
        state_b
            .compare_and_swap(
                None,
                &crate::auth::AuthState {
                    users: BTreeMap::from([(user_b.id.clone(), user_b.clone())]),
                    usage_logging: crate::auth::settings::UsageLogging {
                        query_debug_visibility: "enabled".into(),
                        api_call_debug_visibility: "admins".into(),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .expect("seed second admin");
        let cookie_b = compute_common::crypto::seal_json(
            b"ssssssssssssssssssssssssssssssssssssssssssssssss",
            &json!({
                "sub": user_b.id,
                "role": Role::Admin,
                "policy_version": 0,
                "exp": 100 + crate::auth::SESSION_TTL,
                "iat": 100,
                "jti": "bootstrap-test-b"
            }),
        )
        .expect("second session cookie");
        let shell_b = Shell::new(&rt, &state_b, &[]);
        let res_b = shell_b.handle(&bootstrap_request(
            "/api/bootstrap",
            Some(&format!("fla_session={cookie_b}")),
        ));
        assert_eq!(res_b.status, 200);
        assert_eq!(rt.cache_puts.get(), 0);
        assert!(rt
            .get_keys
            .borrow()
            .iter()
            .all(|k| k != "views:fixtureService"));
        assert!(
            rt.get_keys
                .borrow()
                .iter()
                .filter(|k| *k == "svc:fixtureService")
                .count()
                <= 1
        );
        assert!(
            rt.get_keys
                .borrow()
                .iter()
                .filter(|k| *k == "admin:install")
                .count()
                <= 1
        );
        let body_b: Value = serde_json::from_slice(&res_b.body).unwrap();
        assert_eq!(body_b["user"]["id"], "other-admin");
        assert_eq!(body_b["user"]["display_name"], "Second Admin");
        assert_eq!(body_b["debug_state"]["query_debug_visibility"], "enabled");
        assert_eq!(body_b["active_service_id"], "fixtureService");

        rt.cache_puts.set(0);
        let res_unknown = shell_b.handle(&bootstrap_request(
            "/api/bootstrap?service_id=unknownService",
            Some(&format!("fla_session={cookie_b}")),
        ));
        assert_eq!(res_unknown.status, 200);
        assert_eq!(rt.cache_puts.get(), 0);
        assert!(rt
            .cache
            .borrow()
            .keys()
            .all(|k| !k.contains("unknownService")));

        rt.cache_puts.set(0);
        let (state_c, cookie_c) = signed_bootstrap_state(Role::Analyst);
        let shell_c = Shell::new(&rt, &state_c, &[]);
        let res_c = shell_c.handle(&bootstrap_request(
            "/api/bootstrap",
            Some(&format!("fla_session={cookie_c}")),
        ));
        assert_eq!(res_c.status, 200);
        let body_c: Value = serde_json::from_slice(&res_c.body).unwrap();
        assert!(body_c["services"][0].get("fastly_token_ref").is_none());
        let analyst_key =
            crate::admin::bootstrap_cache_key("fixtureService", Role::Analyst.variant());
        assert!(rt.cache.borrow().contains_key(&analyst_key));
    }

    #[test]
    fn responses_carry_server_timing_with_app_auth_and_list_phases() {
        let mut platform = platform(true);
        platform
            .secrets
            .insert("fos_ak.PRIVATE_ACCESS".into(), "test-ak-sentinel".into());
        platform
            .secrets
            .insert("fos_sk.PRIVATE_SECRET".into(), "test-sk-sentinel".into());
        seed_bootstrap_service(&platform);
        let (state, cookie) = signed_bootstrap_state(Role::Admin);
        let shell = Shell::new(&platform, &state, &[]);
        let metric = |value: &str, name: &str| {
            value.split(", ").any(|entry| {
                entry
                    .strip_prefix(name)
                    .and_then(|rest| rest.strip_prefix(";dur="))
                    .is_some_and(|dur| dur.parse::<f64>().is_ok_and(|ms| ms >= 0.0))
            })
        };

        let files = shell.handle(&bootstrap_request(
            concat!(
                "/api/files",
                "?dataset=request&start=2026-11-01T00:00:00Z&end=2026-11-01T01:00:00Z"
            ),
            Some(&format!("fla_session={cookie}")),
        ));
        let timing = files.headers.get("server-timing").expect("server-timing");
        assert!(timing.starts_with("app;dur="), "{timing}");
        for name in ["app", "auth", "list"] {
            assert!(metric(timing, name), "missing {name} in {timing}");
        }

        let asset = shell.handle(&bootstrap_request("/fastly.svg", None));
        let timing = asset.headers.get("server-timing").expect("server-timing");
        assert!(metric(timing, "app"), "{timing}");
        assert!(!timing.contains("auth;") && !timing.contains("list;"));

        let catalog_files = shell.handle(&bootstrap_request(
            concat!(
                "/api/files",
                "?dataset=request&from=2026-11-01T00:00:00Z&to=2026-11-01T01:00:00Z"
            ),
            Some(&format!("fla_session={cookie}")),
        ));
        let timing = catalog_files
            .headers
            .get("server-timing")
            .expect("server-timing");
        assert!(timing.starts_with("app;dur="), "{timing}");
        assert!(
            timing.contains(
                "cat_fs;desc=0, cat_db;desc=0, cat_hb;desc=0, cat_blk;desc=0, cat_stop;desc=done, cat_fk;desc=0, cat_n;desc=0"
            ),
            "{timing}"
        );
        assert!(!timing.contains("fixtureService"), "{timing}");
        assert!(!timing.contains("fixture-bucket"), "{timing}");
        assert!(!timing.contains("test-ak-sentinel"), "{timing}");
        assert!(!timing.contains("test-sk-sentinel"), "{timing}");
        assert!(!timing.contains("processed/"), "{timing}");
    }

    #[test]
    fn bootstrap_selects_the_requested_active_service_or_falls_back_to_first() {
        let platform = platform(true);
        seed_bootstrap_service(&platform);
        let (state, cookie) = signed_bootstrap_state(Role::Admin);
        let shell = Shell::new(&platform, &state, &[]);

        for selected in ["fixtureService", "unknownService"] {
            let mut request =
                bootstrap_request("/api/bootstrap", Some(&format!("fla_session={cookie}")));
            request
                .headers
                .insert("x-service-id".into(), selected.into());
            let response = shell.handle(&request);
            assert_eq!(response.status, 200);
            let body: Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(body["active_service_id"], "fixtureService");
        }
    }

    #[test]
    fn bootstrap_reports_the_build_sha() {
        let platform = platform(true);
        let state = MemoryStore::default();
        let shell = Shell::new(&platform, &state, &[]);
        let response = shell.handle(&bootstrap_request("/api/bootstrap", None));
        assert_eq!(response.status, 200);
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        assert!(!body["build_sha"].as_str().unwrap().is_empty());
    }

    #[test]
    fn session_reports_compute_identity_for_signed_in_and_out_users() {
        let state = MemoryStore::default();
        let user = Some(json!({"id":"admin"}));
        for (id, version, want_id, want_version) in [
            (Some("svc123"), Some("42"), json!("svc123"), json!(42)),
            (None, None, Value::Null, Value::Null),
            (Some("svc123"), Some("latest"), json!("svc123"), Value::Null),
            (Some(""), Some("-1"), Value::Null, Value::Null),
        ] {
            let mut platform = platform(true);
            platform.service_id = id.map(Into::into);
            platform.service_version = version.map(Into::into);
            let shell = Shell::new(&platform, &state, &[]);
            for user in [None, user.clone()] {
                let body = shell.session_body(user.clone());
                assert_eq!(body["user"], user.clone().unwrap_or(Value::Null));
                assert_eq!(body["compute_service_id"], want_id);
                assert_eq!(body["compute_service_version"], want_version);
            }
        }
    }

    #[test]
    fn signed_in_session_lists_custom_dashboard_cards() {
        let state = MemoryStore::default();
        let platform = platform(true);
        let shell = Shell::new(&platform, &state, &[]);
        let body = shell.session_body_with_debug(
            Some(json!({"id":"admin"})),
            Some((false, false, "admin".into(), "admin".into())),
        );
        assert_eq!(body["custom_dashboard_cards"], json!([]));
        assert!(shell
            .session_body(None)
            .get("custom_dashboard_cards")
            .is_none());
    }

    #[test]
    fn signed_out_session_route_includes_compute_identity() {
        let state = MemoryStore::default();
        let mut platform = platform(true);
        platform.service_id = Some("svc123".into());
        platform.service_version = Some("7".into());
        let shell = Shell::new(&platform, &state, &[]);
        let request = Request {
            method: "GET".into(),
            path: "/api/auth/session".into(),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "192.0.2.1".into()),
            ]),
            ..Default::default()
        };
        let response = shell.handle(&request);
        assert_eq!(response.status, 200);
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(
            body,
            json!({"user":null,"compute_service_id":"svc123","compute_service_version":7})
        );
    }

    #[test]
    fn setup_code_rejections_explain_recovery_without_signin_redirects() {
        use crate::auth::{AuthState, SetupState};
        use crate::state::StateStore;

        for (code, failures, expires_at, explanation) in [
            ("outdated-code", 0, 1000, "latest code"),
            ("setup-test", 0, 100, "expired"),
        ] {
            let mut platform = platform(true);
            platform.secrets.insert(
                "admin_setup_hash".into(),
                json!({"sha256":crate::auth::hash("setup-test"),"expires_at":expires_at})
                    .to_string(),
            );
            let state = MemoryStore::default();
            let initial = AuthState {
                setup: SetupState {
                    hash_generation: crate::auth::hash("setup-test"),
                    failures,
                    ..Default::default()
                },
                ..Default::default()
            };
            assert!(state.compare_and_swap(None, &initial).unwrap());
            let shell = Shell::new(&platform, &state, &[]);
            let mut request = Request {
                method: "POST".into(),
                path: "/api/setup/accept".into(),
                headers: BTreeMap::from([
                    ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                    ("fastly-client-ip".into(), "192.0.2.1".into()),
                    ("origin".into(), "https://example.invalid".into()),
                    ("content-type".into(), "application/json".into()),
                    ("x-fla-front-rl".into(), "1".into()),
                ]),
                body: serde_json::to_vec(&json!({"code":code})).unwrap(),
            };
            let response = shell.handle(&request);
            assert_eq!(response.status, 401);
            assert!(!response.headers.contains_key("location"));
            let body: Value = serde_json::from_slice(&response.body).unwrap();
            assert!(
                body["detail"].as_str().unwrap().contains(explanation),
                "{body}"
            );
            assert!(body["detail"].as_str().unwrap().contains("minute"));
            if failures == 0 && expires_at > 100 {
                assert_eq!(
                    response.headers.get("x-fla-auth-fail").map(String::as_str),
                    Some("1")
                );
                request.body = serde_json::to_vec(&json!({"code":"setup-test"})).unwrap();
                assert_eq!(shell.handle(&request).status, 200);
            } else {
                assert!(body["detail"]
                    .as_str()
                    .unwrap()
                    .contains("make admin-reset"));
                assert!(body["detail"].as_str().unwrap().contains("15 minutes"));
            }
        }
    }

    #[test]
    fn setup_lockout_pauses_setup_with_retry_after_then_reopens() {
        use crate::auth::{AuthState, SetupState};
        use crate::state::StateStore;

        let mut platform = platform(true);
        platform.secrets.insert(
            "admin_setup_hash".into(),
            json!({"sha256":crate::auth::hash("setup-test"),"expires_at":u64::MAX}).to_string(),
        );
        let state = MemoryStore::default();
        let initial = AuthState {
            setup: SetupState {
                hash_generation: crate::auth::hash("setup-test"),
                locked_until: u64::MAX - 1,
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(state.compare_and_swap(None, &initial).unwrap());
        let shell = Shell::new(&platform, &state, &[]);
        let request = Request {
            method: "POST".into(),
            path: "/api/setup/accept".into(),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "192.0.2.1".into()),
                ("origin".into(), "https://example.invalid".into()),
                ("content-type".into(), "application/json".into()),
                ("x-fla-front-rl".into(), "1".into()),
            ]),
            body: serde_json::to_vec(&json!({"code":"setup-test"})).unwrap(),
        };
        let response = shell.handle(&request);
        assert_eq!(response.status, 429);
        assert!(response.headers.contains_key("retry-after"));
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        assert!(
            body["detail"]
                .as_str()
                .unwrap()
                .contains("wrong setup codes"),
            "{body}"
        );
        let mut reopened = state.load().unwrap();
        reopened.state.setup.locked_until = 0;
        assert!(state
            .compare_and_swap(reopened.generation.as_deref(), &reopened.state)
            .unwrap());
        assert_eq!(shell.handle(&request).status, 200);
    }

    #[test]
    fn direct_compute_rejects_every_route_even_with_spoofed_ip() {
        let platform = platform(true);
        let state = MemoryStore::default();
        let shell = Shell::new(&platform, &state, &[]);
        for path in [
            "/",
            "/setup",
            "/healthz",
            "/version",
            "/api/setup",
            "/_next/static/main.js",
            "/_tick",
            "/_flush",
        ] {
            let mut request = Request {
                method: "GET".into(),
                path: path.into(),
                ..Default::default()
            };
            request
                .headers
                .insert("fastly-client-ip".into(), "127.0.0.1".into());
            assert_eq!(shell.handle(&request).status, 403, "{path}");
        }
    }

    #[test]
    fn unauthenticated_probe_verifies_local_front_gate_and_single_hop_peer_status() {
        let platform = platform(true);
        assert_eq!(unauthenticated_probe_status(&platform, || Ok(403)), Ok(403));
        assert_eq!(unauthenticated_probe_status(&platform, || Ok(200)), Ok(200));
        assert_eq!(
            unauthenticated_probe_status(&platform, || Err("peer_probe_unavailable".into())),
            Err("peer_probe_unavailable".into())
        );
    }

    #[test]
    fn incomplete_install_only_returns_missing_instructions() {
        let platform = platform(false);
        let state = MemoryStore::default();
        let shell = Shell::new(&platform, &state, &[]);
        let mut request = Request {
            method: "GET".into(),
            path: "/api/setup".into(),
            ..Default::default()
        };
        request
            .headers
            .insert("x-fla-front-key".into(), "front-test-key-never-real".into());
        request
            .headers
            .insert("fastly-client-ip".into(), "192.0.2.1".into());
        let response = shell.handle(&request);
        assert_eq!(response.status, 200);
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(body["accepted"], false);
        assert!(!body["missing"].as_array().unwrap().is_empty());
        let text = String::from_utf8(response.body).unwrap();
        assert!(!text.contains("front-test-key-never-real"));
        assert!(!text.contains(&"s".repeat(48)));
    }

    #[test]
    fn public_information_assets_do_not_require_setup_or_session_bootstrap() {
        let assets = [
            Asset {
                path: "/how-it-works.html",
                content_type: "text/html",
                identity: Some(b"how-it-works"),
                gzip: None,
                br: None,
            },
            Asset {
                path: "/how-it-works.txt",
                content_type: "text/plain",
                identity: Some(b"how-it-works-rsc"),
                gzip: None,
                br: None,
            },
            Asset {
                path: "/usage.html",
                content_type: "text/html",
                identity: Some(b"usage"),
                gzip: None,
                br: None,
            },
            Asset {
                path: "/usage.txt",
                content_type: "text/plain",
                identity: Some(b"usage-rsc"),
                gzip: None,
                br: None,
            },
            Asset {
                path: "/usage/__next.usage.__PAGE__.txt",
                content_type: "text/plain",
                identity: Some(b"usage-segment"),
                gzip: None,
                br: None,
            },
            Asset {
                path: "/_next/static/public.js",
                content_type: "application/javascript",
                identity: Some(b"public-script"),
                gzip: None,
                br: None,
            },
            Asset {
                path: "/fastly.svg",
                content_type: "image/svg+xml",
                identity: Some(b"<svg/>"),
                gzip: None,
                br: None,
            },
        ];
        let state = MemoryStore::default();
        for complete in [false, true] {
            let mut platform = platform(complete);
            platform.config.clear();
            platform.secrets.retain(|name, _| name == "front_key");
            let shell = Shell::new(&platform, &state, &assets);
            for path in [
                "/how-it-works",
                "/how-it-works/",
                "/how-it-works.html",
                "/how-it-works.txt",
                "/usage",
                "/usage.html",
                "/usage.txt",
                "/usage/__next.usage.__PAGE__.txt",
                "/_next/static/public.js",
                "/fastly.svg",
            ] {
                for method in ["GET", "HEAD"] {
                    let mut request = Request {
                        method: method.into(),
                        path: path.into(),
                        headers: BTreeMap::from([
                            ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                            ("cookie".into(), "fla_session=invalid-session".into()),
                        ]),
                        ..Default::default()
                    };
                    let response = shell.handle(&request);
                    assert_eq!(response.status, 200, "{complete} {method} {path}");
                    assert!(!response.headers.contains_key("set-cookie"));
                    request.headers.remove("x-fla-front-key");
                    assert_eq!(shell.handle(&request).status, 403, "{method} {path}");
                }
            }
            let private = Request {
                method: "GET".into(),
                path: "/usage/private".into(),
                headers: BTreeMap::from([(
                    "x-fla-front-key".into(),
                    "front-test-key-never-real".into(),
                )]),
                ..Default::default()
            };
            assert_ne!(shell.handle(&private).status, 200);
        }
    }

    #[test]
    fn setup_static_export_variants_and_logo_preserve_incomplete_and_post_setup_rules() {
        use crate::auth::{AuthState, SetupState};
        use crate::state::StateStore;

        let assets = [
            Asset {
                path: "/setup.html",
                content_type: "text/html; charset=utf-8",
                identity: Some(b"setup-html"),
                gzip: None,
                br: None,
            },
            Asset {
                path: "/setup.txt",
                content_type: "text/plain; charset=utf-8",
                identity: Some(b"setup-rsc"),
                gzip: None,
                br: None,
            },
            Asset {
                path: "/fastly.svg",
                content_type: "image/svg+xml",
                identity: Some(b"<svg/>"),
                gzip: None,
                br: None,
            },
        ];
        let incomplete_platform = platform(false);
        let state = MemoryStore::default();
        let incomplete_shell = Shell::new(&incomplete_platform, &state, &assets);
        for path in [
            "/setup",
            "/setup.html",
            "/setup.txt",
            "/fastly.svg",
            "/fastly.svg?v=1",
        ] {
            let request = Request {
                method: "GET".into(),
                path: path.into(),
                headers: BTreeMap::from([
                    ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                    ("fastly-client-ip".into(), "192.0.2.1".into()),
                ]),
                ..Default::default()
            };
            let response = incomplete_shell.handle(&request);
            assert_eq!(response.status, 200, "incomplete {path}");
            if !path.starts_with("/fastly.svg") {
                assert_eq!(
                    response.headers.get("cache-control").map(String::as_str),
                    Some("private, no-store"),
                    "incomplete cache-control {path}"
                );
            }
        }

        let ready_platform = platform(true);
        let ready_shell = Shell::new(&ready_platform, &state, &assets);
        for path in ["/setup", "/setup.html", "/setup.txt"] {
            let request = Request {
                method: "GET".into(),
                path: path.into(),
                headers: BTreeMap::from([
                    ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                    ("fastly-client-ip".into(), "192.0.2.1".into()),
                    ("x-fla-front-rl".into(), "1".into()),
                ]),
                ..Default::default()
            };
            let response = ready_shell.handle(&request);
            assert_eq!(response.status, 200, "pre-setup {path}");
            assert_eq!(
                response.headers.get("cache-control").map(String::as_str),
                Some("private, no-store"),
                "pre-setup cache-control {path}"
            );
        }

        let mut completed = AuthState {
            setup: SetupState {
                hash_generation: crate::auth::hash("setup-test"),
                spent: true,
                ..Default::default()
            },
            ..Default::default()
        };
        completed.users.insert(
            "admin".into(),
            User {
                id: "admin".into(),
                display_name: "Admin".into(),
                role: Role::Admin,
                credentials: vec![],
                revoked: false,
                created_by: "setup".into(),
                created_at: 99,
                last_login_at: None,
            },
        );
        assert!(state.compare_and_swap(None, &completed).unwrap());
        for path in ["/setup", "/setup.html", "/setup.txt"] {
            let request = Request {
                method: "GET".into(),
                path: path.into(),
                headers: BTreeMap::from([
                    ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                    ("fastly-client-ip".into(), "192.0.2.1".into()),
                    ("x-fla-front-rl".into(), "1".into()),
                ]),
                ..Default::default()
            };
            let response = ready_shell.handle(&request);
            assert_eq!(response.status, 303, "post-setup {path}");
            assert_eq!(
                response.headers.get("location").map(String::as_str),
                Some("/admin"),
                "post-setup redirect {path}"
            );
        }
    }

    #[test]
    fn system_checks_require_a_setup_grant_and_private_api_responses() {
        let platform = platform(true);
        let state = MemoryStore::default();
        let shell = Shell::new(&platform, &state, &[]);
        let mut request = Request {
            method: "GET".into(),
            path: "/api/admin/system-checks".into(),
            ..Default::default()
        };
        request
            .headers
            .insert("x-fla-front-key".into(), "front-test-key-never-real".into());
        request
            .headers
            .insert("fastly-client-ip".into(), "192.0.2.1".into());
        let response = shell.handle(&request);
        assert_eq!(response.status, 401);
        assert_eq!(
            response.headers.get("cache-control").unwrap(),
            "private, no-store"
        );
    }

    #[test]
    fn signed_out_admin_navigation_uses_html_auth_flow_not_json_api_errors() {
        use crate::auth::{AuthState, SetupState};
        use crate::state::StateStore;

        let platform = platform(true);
        for complete in [false, true] {
            let state = MemoryStore::default();
            if complete {
                let mut initial = AuthState {
                    setup: SetupState {
                        hash_generation: crate::auth::hash("setup-test"),
                        spent: true,
                        ..Default::default()
                    },
                    ..Default::default()
                };
                initial.users.insert(
                    "admin".into(),
                    User {
                        id: "admin".into(),
                        display_name: "Existing admin".into(),
                        role: Role::Admin,
                        credentials: vec![],
                        revoked: false,
                        created_by: "setup".into(),
                        created_at: 99,
                        last_login_at: None,
                    },
                );
                assert!(state.compare_and_swap(None, &initial).unwrap());
            }
            let assets = [
                Asset {
                    path: "/admin.html",
                    content_type: "text/html; charset=utf-8",
                    identity: Some(b"admin"),
                    gzip: None,
                    br: None,
                },
                Asset {
                    path: "/admin.txt",
                    content_type: "text/plain; charset=utf-8",
                    identity: Some(b"admin-rsc"),
                    gzip: None,
                    br: None,
                },
                Asset {
                    path: "/logs.html",
                    content_type: "text/html; charset=utf-8",
                    identity: Some(b"logs"),
                    gzip: None,
                    br: None,
                },
            ];
            let shell = Shell::new(&platform, &state, &assets);
            for path in [
                "/admin",
                "/admin.html",
                "/admin.txt",
                "/logs",
                "/logs?tab=cron",
                "/api/admin/users",
            ] {
                for method in ["GET", "HEAD"] {
                    let request = Request {
                        method: method.into(),
                        path: path.into(),
                        headers: BTreeMap::from([
                            ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                            ("fastly-client-ip".into(), "192.0.2.1".into()),
                            ("cookie".into(), "fla_session=expired-or-invalid".into()),
                        ]),
                        ..Default::default()
                    };
                    let response = shell.handle(&request);
                    if path.starts_with("/api/") {
                        if method == "GET" {
                            assert_eq!(response.status, 401);
                        }
                    } else {
                        assert_eq!(response.status, 303, "{method} {path}, complete={complete}");
                        assert_eq!(
                            response.headers.get("location").map(String::as_str),
                            Some("/share-login")
                        );
                    }
                    assert_eq!(
                        response.headers.get("cache-control").map(String::as_str),
                        Some("private, no-store")
                    );
                }
            }
        }
    }

    #[test]
    fn fallback_rate_limit_on_options_does_not_perform_redundant_store_load() {
        use crate::state::{StateError, VersionedState};
        use std::cell::Cell;

        struct CountingStore {
            inner: MemoryStore,
            loads: Cell<u32>,
        }
        impl StateStore for CountingStore {
            fn load(&self) -> Result<VersionedState, StateError> {
                self.loads.set(self.loads.get() + 1);
                self.inner.load()
            }
            fn load_user(&self, id: &str) -> Result<Option<User>, StateError> {
                self.inner.load_user(id)
            }
            fn compare_and_swap(
                &self,
                generation: Option<&str>,
                next: &auth::AuthState,
            ) -> Result<bool, StateError> {
                self.inner.compare_and_swap(generation, next)
            }
        }

        let platform = platform(true);
        let state = CountingStore {
            inner: MemoryStore::default(),
            loads: Cell::new(0),
        };
        let shell = Shell::new(&platform, &state, &[]);
        let request = Request {
            method: "POST".into(),
            path: "/api/auth/login/options".into(),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "192.0.2.1".into()),
                ("origin".into(), "https://example.invalid".into()),
                ("content-type".into(), "application/json".into()),
                ("x-fla-front-rl".into(), "0".into()),
            ]),
            body: b"{}".to_vec(),
        };
        let response = shell.handle(&request);
        assert_eq!(response.status, 200);
        assert_eq!(state.loads.get(), 2);
    }

    #[test]
    fn worker_compute_service_rejects_tick_while_coordinator_accepts_it() {
        let state = MemoryStore::default();
        let mut platform = platform(true);
        platform
            .config
            .insert("fla_service_id".into(), "svc-coordinator".into());
        platform
            .config
            .insert("worker_service_id".into(), "svc-worker".into());

        let tick_request = Request {
            method: "GET".into(),
            path: "/_tick".into(),
            headers: BTreeMap::from([(
                "x-fla-front-key".into(),
                "front-test-key-never-real".into(),
            )]),
            ..Default::default()
        };

        platform.service_id = Some("svc-worker".into());
        let worker_shell = Shell::new(&platform, &state, &[]);
        assert!(worker_shell.clock_ack(&tick_request).is_none());
        assert_eq!(worker_shell.handle(&tick_request).status, 403);

        platform.service_id = Some("svc-coordinator".into());
        let coord_shell = Shell::new(&platform, &state, &[]);
        let ack = coord_shell.clock_ack(&tick_request).expect("early 200");
        assert_eq!(ack.status, 200);
        assert_eq!(
            ack.headers.get("cache-control").map(String::as_str),
            Some("public, max-age=1")
        );
        assert!(!ack.headers.contains_key("vary"));
        for (method, path, key) in [
            ("GET", "/_tick", "wrong-key"),
            ("POST", "/_tick", "front-test-key-never-real"),
            ("GET", "/_tick/x", "front-test-key-never-real"),
            ("GET", "/api/sync-status", "front-test-key-never-real"),
        ] {
            let request = Request {
                method: method.into(),
                path: path.into(),
                headers: BTreeMap::from([("x-fla-front-key".into(), key.into())]),
                ..Default::default()
            };
            assert!(coord_shell.clock_ack(&request).is_none(), "{method} {path}");
        }
        let resp = coord_shell.handle(&tick_request);
        assert_eq!(resp.status, 200);
        assert_eq!(
            resp.headers.get("cache-control").map(String::as_str),
            Some("public, max-age=1")
        );

        let flush_request = Request {
            path: "/_flush".into(),
            ..tick_request
        };
        platform.service_id = Some("svc-worker".into());
        let worker_shell = Shell::new(&platform, &state, &[]);
        assert_eq!(worker_shell.handle(&flush_request).status, 403);
        platform.service_id = Some("svc-coordinator".into());
        let coord_shell = Shell::new(&platform, &state, &[]);
        assert!(coord_shell.clock_ack(&flush_request).is_some());
        let resp = coord_shell.handle(&flush_request);
        assert_eq!(resp.status, 200);
        assert_eq!(
            resp.headers.get("cache-control").map(String::as_str),
            Some("public, max-age=1")
        );
    }

    #[test]
    fn duckdb_wasm_serves_stored_encodings_and_refuses_identity_loudly() {
        let assets = [Asset {
            path: "/duckdb/1.0.0/duckdb-eh.wasm",
            content_type: "application/wasm",
            identity: None,
            gzip: Some(b"gz-wasm"),
            br: Some(b"br-wasm"),
        }];
        let state = MemoryStore::default();
        let platform = platform(false);
        let shell = Shell::new(&platform, &state, &assets);
        let request = |accept: Option<&str>| {
            let mut headers = BTreeMap::from([(
                "x-fla-front-key".to_owned(),
                "front-test-key-never-real".to_owned(),
            )]);
            if let Some(accept) = accept {
                headers.insert("accept-encoding".into(), accept.into());
            }
            Request {
                method: "GET".into(),
                path: "/duckdb/1.0.0/duckdb-eh.wasm".into(),
                headers,
                ..Default::default()
            }
        };

        for (accept, encoding, body) in [
            ("br", "br", &b"br-wasm"[..]),
            ("gzip", "gzip", &b"gz-wasm"[..]),
        ] {
            let response = shell.handle(&request(Some(accept)));
            assert_eq!(response.status, 200);
            assert_eq!(
                response.headers.get("content-type").map(String::as_str),
                Some("application/wasm")
            );
            assert_eq!(
                response.headers.get("content-encoding").map(String::as_str),
                Some(encoding)
            );
            assert_eq!(
                response.headers.get("vary").map(String::as_str),
                Some("Accept-Encoding")
            );
            assert!(response.body.is_empty());
            assert_eq!(response.body_bytes(), body);
        }

        let refused = shell.handle(&request(None));
        assert_eq!(refused.status, 406);
        assert!(!refused.headers.contains_key("content-encoding"));
        assert_eq!(
            refused.headers.get("vary").map(String::as_str),
            Some("Accept-Encoding")
        );
    }

    #[test]
    fn kv_cache_allowlist_covers_stable_config_keys_and_excludes_mutable_coordination_keys() {
        for key in [
            "settings:operational_logs",
            "admin:install",
            "bot_sources:config",
            "svc:fixtureService",
            "views:fixtureService",
        ] {
            assert!(is_cacheable_kv_key(key), "expected {key} to be cacheable");
        }
        for key in [
            "svc:",
            "views:",
            "cron:state",
            "ingest:plan",
            "ingest:plan:rum",
            "ingest:watermark",
            "ingest:watermark:rum",
            "ingest:backfill",
        ] {
            assert!(
                !is_cacheable_kv_key(key),
                "expected {key} to remain uncached"
            );
        }
    }

    #[test]
    fn kv_core_cache_purge_tag_covers_all_cacheable_keys() {
        for key in [
            "settings:operational_logs",
            "admin:install",
            "bot_sources:config",
            "svc:fixtureService",
            "views:fixtureService",
        ] {
            assert_eq!(
                kv_core_cache_purge_tag(key).as_deref(),
                Some(format!("fla-kv-{key}").as_str())
            );
        }
        for key in [
            "svc:",
            "views:",
            "cron:state",
            "ingest:watermark",
            "ingest:rum:watermark",
        ] {
            assert_eq!(kv_core_cache_purge_tag(key), None);
        }
    }

    #[test]
    fn can_skip_local_kv_lookup_guards_all_freshness_invariants() {
        use crate::admin::{transport::KvCoordState, Record};

        let written = json!({"phase": "done", "_kv_written_ms": 100});
        let mut coord = KvCoordState::default();
        coord.record_local_commit(100, written.clone());
        let matching = Record {
            generation: "2".into(),
            value: written.clone(),
        };
        let newer = Record {
            generation: "3".into(),
            value: json!({"phase": "next", "_kv_written_ms": 105}),
        };
        let older = Record {
            generation: "1".into(),
            value: json!({"phase": "old", "_kv_written_ms": 99}),
        };
        let same_ts_other = Record {
            generation: "2".into(),
            value: json!({"phase": "other", "_kv_written_ms": 100}),
        };

        assert!(can_skip_local_kv_lookup(
            Some(100),
            Some(100),
            &matching,
            Some(&coord),
        ));
        assert!(can_skip_local_kv_lookup(
            Some(100),
            Some(100),
            &newer,
            Some(&coord),
        ));
        assert!(!can_skip_local_kv_lookup(
            None,
            Some(100),
            &matching,
            Some(&coord),
        ));
        assert!(!can_skip_local_kv_lookup(
            Some(100),
            None,
            &matching,
            Some(&coord),
        ));
        assert!(!can_skip_local_kv_lookup(
            Some(100),
            Some(0),
            &matching,
            Some(&coord),
        ));
        assert!(!can_skip_local_kv_lookup(
            Some(100),
            Some(100),
            &matching,
            None,
        ));
        assert!(!can_skip_local_kv_lookup(
            Some(100),
            Some(100),
            &older,
            Some(&coord),
        ));
        assert!(!can_skip_local_kv_lookup(
            Some(100),
            Some(100),
            &same_ts_other,
            Some(&coord),
        ));

        let mut dead_coord = coord.clone();
        dead_coord.record_dead("2", 101);
        assert!(!can_skip_local_kv_lookup(
            Some(100),
            Some(100),
            &matching,
            Some(&dead_coord),
        ));

        let mut cleared_coord = coord;
        cleared_coord.last_written_value = None;
        assert!(!can_skip_local_kv_lookup(
            Some(100),
            Some(100),
            &matching,
            Some(&cleared_coord),
        ));
    }

    #[test]
    fn runtime_default_fresh_with_local_and_cas_gen_delegate() {
        struct ForwardingRuntime {
            fresh_calls: std::cell::RefCell<Vec<(String, String)>>,
            cas_calls: std::cell::RefCell<Vec<(String, Option<String>)>>,
        }
        impl SetupStores for ForwardingRuntime {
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
        impl Runtime for ForwardingRuntime {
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
            fn admin_get_fresh(
                &self,
                key: &str,
                token: &str,
            ) -> Result<Option<crate::admin::Record>, String> {
                self.fresh_calls
                    .borrow_mut()
                    .push((key.to_owned(), token.to_owned()));
                Ok(Some(crate::admin::Record {
                    generation: "7".into(),
                    value: json!({"ok": true}),
                }))
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                _value: &Value,
            ) -> Result<bool, String> {
                self.cas_calls
                    .borrow_mut()
                    .push((key.to_owned(), generation.map(str::to_owned)));
                Ok(true)
            }
        }

        let rt = ForwardingRuntime {
            fresh_calls: Default::default(),
            cas_calls: Default::default(),
        };
        let got = rt
            .admin_get_fresh_with_local("k", "tok", Some(None))
            .unwrap()
            .unwrap();
        assert_eq!(got.generation, "7");
        assert_eq!(got.value, json!({"ok": true}));
        assert_eq!(
            *rt.fresh_calls.borrow(),
            vec![("k".to_owned(), "tok".to_owned())]
        );
        let cas = rt.admin_cas_gen("k", Some("7"), &json!({"n": 1})).unwrap();
        assert_eq!(cas, (true, None));
        assert_eq!(
            *rt.cas_calls.borrow(),
            vec![("k".to_owned(), Some("7".to_owned()))]
        );
    }

    #[test]
    fn forged_or_expired_session_cookie_emits_auth_fail_clears_cookies_and_rate_limits_ipv6_subnet()
    {
        let platform = platform(true);
        let state = MemoryStore::default();
        let shell = Shell::new(&platform, &state, &[]);

        let cookieless = shell.handle(&Request {
            method: "GET".into(),
            path: "/api/files".into(),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "192.0.2.1".into()),
                ("x-fla-front-rl".into(), "0".into()),
            ]),
            ..Default::default()
        });
        assert_eq!(cookieless.status, 401);
        assert!(!cookieless.headers.contains_key("x-fla-auth-fail"));
        assert!(cookieless.cookies().is_empty());

        let stale_session = shell.handle(&Request {
            method: "GET".into(),
            path: "/api/auth/session".into(),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "192.0.2.1".into()),
                (
                    "cookie".into(),
                    "fla_session=expired; fla_cdn=stale; __Host-fla_cdn=stale".into(),
                ),
            ]),
            ..Default::default()
        });
        assert_eq!(stale_session.status, 200);
        assert!(!stale_session.headers.contains_key("x-fla-auth-fail"));
        let session_body: Value = serde_json::from_slice(&stale_session.body).unwrap();
        assert_eq!(session_body["user"], Value::Null);
        assert_eq!(stale_session.cookies().len(), 3);
        assert!(stale_session.cookies()[0].starts_with("fla_session=;"));
        assert!(stale_session.cookies()[1].starts_with("fla_cdn=;"));
        assert!(stale_session.cookies()[2].starts_with("__Host-fla_cdn=;"));

        for i in 0..10 {
            let ip = if i < 5 {
                "2001:db8:abcd:1234::1"
            } else {
                "2001:0db8:abcd:1234:ffff::2"
            };
            let forged = shell.handle(&Request {
                method: "GET".into(),
                path: "/api/files".into(),
                headers: BTreeMap::from([
                    ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                    ("fastly-client-ip".into(), ip.into()),
                    ("x-fla-front-rl".into(), "0".into()),
                    ("cookie".into(), "fla_session=forged".into()),
                ]),
                ..Default::default()
            });
            assert_eq!(forged.status, 401, "attempt {i}");
            assert_eq!(
                forged.headers.get("x-fla-auth-fail").map(String::as_str),
                Some("1")
            );
            assert_eq!(forged.cookies().len(), 3);
        }

        let blocked_api = shell.handle(&Request {
            method: "GET".into(),
            path: "/api/files".into(),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "2001:db8:abcd:1234::99".into()),
                ("x-fla-front-rl".into(), "0".into()),
                ("cookie".into(), "fla_session=forged".into()),
            ]),
            ..Default::default()
        });
        assert_eq!(blocked_api.status, 429);
        assert!(blocked_api.headers.contains_key("retry-after"));

        let blocked_signin = shell.handle(&Request {
            method: "GET".into(),
            path: "/sign-in".into(),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "2001:db8:abcd:1234::99".into()),
                ("x-fla-front-rl".into(), "0".into()),
            ]),
            ..Default::default()
        });
        assert_eq!(blocked_signin.status, 429);

        let neighbor_subnet = shell.handle(&Request {
            method: "GET".into(),
            path: "/api/files".into(),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "2001:db8:abcd:1235::1".into()),
                ("x-fla-front-rl".into(), "0".into()),
                ("cookie".into(), "fla_session=forged".into()),
            ]),
            ..Default::default()
        });
        assert_eq!(neighbor_subnet.status, 401);
    }

    #[test]
    fn valid_setup_cookie_is_preserved_on_unrelated_401_and_invalid_setup_cookie_is_cleared_on_checks_and_register(
    ) {
        let mut platform = platform(true);
        platform.secrets.insert(
            "admin_setup_hash".into(),
            json!({"sha256": crate::auth::hash("setup-test"), "expires_at": 1000}).to_string(),
        );
        let state = MemoryStore::default();
        let shell = Shell::new(&platform, &state, &[]);

        let accepted = shell.handle(&Request {
            method: "POST".into(),
            path: "/api/setup/accept".into(),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "192.0.2.1".into()),
                ("origin".into(), "https://example.invalid".into()),
                ("content-type".into(), "application/json".into()),
                ("x-fla-front-rl".into(), "1".into()),
            ]),
            body: serde_json::to_vec(&json!({"code": "setup-test"})).unwrap(),
        });
        assert_eq!(accepted.status, 200);
        let setup_cookie_kv = accepted.cookies()[0].split(';').next().unwrap().to_owned();

        let unrelated_401 = shell.handle(&Request {
            method: "GET".into(),
            path: "/api/files".into(),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "192.0.2.1".into()),
                ("x-fla-front-rl".into(), "1".into()),
                ("cookie".into(), setup_cookie_kv),
            ]),
            ..Default::default()
        });
        assert_eq!(unrelated_401.status, 401);
        assert!(!unrelated_401.headers.contains_key("x-fla-auth-fail"));
        assert!(unrelated_401.cookies().is_empty());

        let stale_get_setup = shell.handle(&Request {
            method: "GET".into(),
            path: "/api/setup".into(),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "192.0.2.1".into()),
                ("x-fla-front-rl".into(), "1".into()),
                ("cookie".into(), "fla_setup=forged".into()),
            ]),
            ..Default::default()
        });
        assert_eq!(stale_get_setup.status, 200);
        assert!(!stale_get_setup.headers.contains_key("x-fla-auth-fail"));
        assert!(stale_get_setup.cookies()[0].starts_with("fla_setup=;"));

        let forged_checks = shell.handle(&Request {
            method: "GET".into(),
            path: "/api/admin/system-checks".into(),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "192.0.2.1".into()),
                ("x-fla-front-rl".into(), "1".into()),
                ("cookie".into(), "fla_setup=forged".into()),
            ]),
            ..Default::default()
        });
        assert_eq!(forged_checks.status, 401);
        assert_eq!(
            forged_checks
                .headers
                .get("x-fla-auth-fail")
                .map(String::as_str),
            Some("1")
        );
        assert!(forged_checks.cookies()[0].starts_with("fla_setup=;"));

        let forged_register = shell.handle(&Request {
            method: "POST".into(),
            path: "/api/auth/register/options".into(),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "192.0.2.1".into()),
                ("origin".into(), "https://example.invalid".into()),
                ("content-type".into(), "application/json".into()),
                ("x-fla-front-rl".into(), "1".into()),
                ("cookie".into(), "fla_setup=forged".into()),
            ]),
            body: serde_json::to_vec(&json!({"display_name": "Admin"})).unwrap(),
        });
        assert_eq!(forged_register.status, 401);
        assert_eq!(
            forged_register
                .headers
                .get("x-fla-auth-fail")
                .map(String::as_str),
            Some("1")
        );
        assert!(forged_register.cookies()[0].starts_with("fla_setup=;"));
    }

    #[test]
    fn sync_front_auth_epoch_retries_http_429_and_emits_admin_event_on_exhaustion() {
        use crate::auth::{AuthState, SetupState};
        use crate::state::StateStore;

        struct EpochSyncRuntime {
            base: Platform,
            statuses: std::cell::RefCell<std::collections::VecDeque<u16>>,
            put_calls: std::cell::RefCell<Vec<(String, Value)>>,
            dict_epoch: std::cell::RefCell<Option<String>>,
            events: std::cell::RefCell<Vec<Value>>,
        }

        impl SetupStores for EpochSyncRuntime {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.base.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.base.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }

        impl Runtime for EpochSyncRuntime {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.base.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Runtime::random(&self.base)
            }
            fn now(&self) -> u64 {
                Runtime::now(&self.base)
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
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
            fn admin_api(
                &self,
                request: crate::admin::ApiRequest<'_>,
            ) -> Result<crate::admin::ApiResponse, String> {
                let body = request.body.clone().unwrap_or(Value::Null);
                self.put_calls
                    .borrow_mut()
                    .push((format!("{} {}", request.method, request.path), body.clone()));
                let status = self.statuses.borrow_mut().pop_front().unwrap_or(500);
                if (200..300).contains(&status) {
                    if let Some(val) = body["item_value"].as_str() {
                        *self.dict_epoch.borrow_mut() = Some(val.to_owned());
                    }
                }
                Ok(crate::admin::ApiResponse {
                    status,
                    body: json!({}),
                    retry_after: None,
                })
            }
            fn admin_event(&self, event: Value) {
                self.events.borrow_mut().push(event);
            }
        }

        let mut base = platform(true);
        base.config
            .insert("front_service_id".into(), "svcFront".into());
        base.config
            .insert("front_auth_dictionary_id".into(), "dictAuth".into());
        base.secrets
            .insert("fastly_token".into(), "fastly-tok-test".into());

        let rt = EpochSyncRuntime {
            base,
            statuses: std::cell::RefCell::new(std::collections::VecDeque::from([
                429, 200, 429, 503,
            ])),
            put_calls: std::cell::RefCell::new(Vec::new()),
            dict_epoch: std::cell::RefCell::new(None),
            events: std::cell::RefCell::new(Vec::new()),
        };

        let state = MemoryStore::default();
        let mut initial = AuthState {
            setup: SetupState {
                hash_generation: crate::auth::hash("setup-test"),
                spent: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let active_cred = || crate::auth::Credential {
            id: "cred-1".into(),
            public_key: vec![1, 2, 3],
            sign_count: 1,
            revoked: false,
        };
        initial.users.insert(
            "admin".into(),
            User {
                id: "admin".into(),
                display_name: "Admin".into(),
                role: Role::Admin,
                credentials: vec![active_cred()],
                revoked: false,
                created_by: "setup".into(),
                created_at: 50,
                last_login_at: None,
            },
        );
        initial.users.insert(
            "analyst1".into(),
            User {
                id: "analyst1".into(),
                display_name: "Analyst 1".into(),
                role: Role::Analyst,
                credentials: vec![active_cred()],
                revoked: false,
                created_by: "admin".into(),
                created_at: 60,
                last_login_at: None,
            },
        );
        initial.users.insert(
            "analyst2".into(),
            User {
                id: "analyst2".into(),
                display_name: "Analyst 2".into(),
                role: Role::Analyst,
                credentials: vec![active_cred()],
                revoked: false,
                created_by: "admin".into(),
                created_at: 61,
                last_login_at: None,
            },
        );
        assert!(state.compare_and_swap(None, &initial).unwrap());

        let session_tok = compute_common::crypto::seal_json(
            b"ssssssssssssssssssssssssssssssssssssssssssssssss",
            &json!({
                "sub": "admin",
                "role": "admin",
                "policy_version": 0,
                "exp": 1000,
                "iat": 100,
                "jti": "epoch-test-jti"
            }),
        )
        .unwrap();

        let shell = Shell::new(&rt, &state, &[]);
        let revoke_path = |target: &str| format!("/{}/users/{target}/revoke", "api/admin");

        // 1. 429 -> 200 retries PUT .../item/auth_epoch twice and updates dictionary to "1"
        let revoke1 = shell.handle(&Request {
            method: "POST".into(),
            path: revoke_path("analyst1"),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "192.0.2.1".into()),
                ("origin".into(), "https://example.invalid".into()),
                ("content-type".into(), "application/json".into()),
                ("cookie".into(), format!("fla_session={session_tok}")),
            ]),
            body: b"{}".to_vec(),
        });
        assert_eq!(revoke1.status, 200);
        assert_eq!(rt.put_calls.borrow().len(), 2);
        assert_eq!(
            rt.put_calls.borrow()[0].0,
            "PUT /service/svcFront/dictionary/dictAuth/item/auth_epoch"
        );
        assert_eq!(rt.dict_epoch.borrow().as_deref(), Some("1"));
        assert!(rt.events.borrow().is_empty());

        // 2. 429 -> 503 exhausts both attempts, keeps HTTP 200, and emits admin_event
        let revoke2 = shell.handle(&Request {
            method: "POST".into(),
            path: revoke_path("analyst2"),
            headers: BTreeMap::from([
                ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                ("fastly-client-ip".into(), "192.0.2.1".into()),
                ("origin".into(), "https://example.invalid".into()),
                ("content-type".into(), "application/json".into()),
                ("cookie".into(), format!("fla_session={session_tok}")),
            ]),
            body: b"{}".to_vec(),
        });
        assert_eq!(revoke2.status, 200);
        assert_eq!(rt.put_calls.borrow().len(), 4);
        assert_eq!(rt.dict_epoch.borrow().as_deref(), Some("1"));
        assert_eq!(rt.events.borrow().len(), 1);
        assert_eq!(rt.events.borrow()[0]["event"], "auth.epoch_sync_failed");
    }

    #[test]
    fn logout_syncs_front_auth_epoch_only_when_newly_revoked() {
        use crate::auth::{AuthState, SetupState};
        use crate::state::StateStore;

        struct LogoutEpochRuntime {
            base: Platform,
            put_calls: std::cell::RefCell<Vec<(String, Value)>>,
        }

        impl SetupStores for LogoutEpochRuntime {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.base.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.base.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }

        impl Runtime for LogoutEpochRuntime {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.base.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Runtime::random(&self.base)
            }
            fn now(&self) -> u64 {
                Runtime::now(&self.base)
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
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
            fn admin_api(
                &self,
                request: crate::admin::ApiRequest<'_>,
            ) -> Result<crate::admin::ApiResponse, String> {
                self.put_calls.borrow_mut().push((
                    format!("{} {}", request.method, request.path),
                    request.body.clone().unwrap_or(Value::Null),
                ));
                Ok(crate::admin::ApiResponse {
                    status: 200,
                    body: json!({}),
                    retry_after: None,
                })
            }
        }

        let mut base = platform(true);
        base.config
            .insert("front_service_id".into(), "svcFront".into());
        base.config
            .insert("front_auth_dictionary_id".into(), "dictAuth".into());
        base.secrets
            .insert("fastly_token".into(), "fastly-tok-test".into());
        let rt = LogoutEpochRuntime {
            base,
            put_calls: std::cell::RefCell::new(Vec::new()),
        };

        let state = MemoryStore::default();
        let mut initial = AuthState {
            setup: SetupState {
                hash_generation: crate::auth::hash("setup-test"),
                spent: true,
                ..Default::default()
            },
            ..Default::default()
        };
        initial.users.insert(
            "analyst1".into(),
            User {
                id: "analyst1".into(),
                display_name: "Analyst 1".into(),
                role: Role::Analyst,
                credentials: vec![crate::auth::Credential {
                    id: "cred-1".into(),
                    public_key: vec![1, 2, 3],
                    sign_count: 1,
                    revoked: false,
                }],
                revoked: false,
                created_by: "admin".into(),
                created_at: 60,
                last_login_at: None,
            },
        );
        assert!(state.compare_and_swap(None, &initial).unwrap());

        let valid_tok = compute_common::crypto::seal_json(
            b"ssssssssssssssssssssssssssssssssssssssssssssssss",
            &json!({
                "sub": "analyst1",
                "role": "analyst",
                "policy_version": 0,
                "exp": 1000,
                "iat": 100,
                "jti": "logout-epoch-jti"
            }),
        )
        .unwrap();

        let shell = Shell::new(&rt, &state, &[]);
        let logout_req = |cookie: Option<String>| Request {
            method: "POST".into(),
            path: "/api/auth/logout".into(),
            headers: {
                let mut h = BTreeMap::from([
                    ("x-fla-front-key".into(), "front-test-key-never-real".into()),
                    ("fastly-client-ip".into(), "192.0.2.1".into()),
                    ("origin".into(), "https://example.invalid".into()),
                    ("content-type".into(), "application/json".into()),
                ]);
                if let Some(c) = cookie {
                    h.insert("cookie".into(), format!("fla_session={c}"));
                }
                h
            },
            body: b"{}".to_vec(),
        };

        // Invalid / missing cookies do NOT increment epoch or call sync_front_auth_epoch
        assert_eq!(shell.handle(&logout_req(None)).status, 200);
        assert_eq!(
            shell
                .handle(&logout_req(Some("forged.garbage".into())))
                .status,
            200
        );
        assert_eq!(state.load().unwrap().state.auth_epoch, 0);
        assert!(rt.put_calls.borrow().is_empty());

        // First valid logout increments auth_epoch and syncs front dictionary
        let valid_logout = shell.handle(&logout_req(Some(valid_tok.clone())));
        assert_eq!(valid_logout.status, 200);
        assert_eq!(
            valid_logout
                .headers
                .get("clear-site-data")
                .map(String::as_str),
            Some("\"cache\"")
        );
        assert_eq!(state.load().unwrap().state.auth_epoch, 1);
        assert_eq!(rt.put_calls.borrow().len(), 1);
        assert_eq!(rt.put_calls.borrow()[0].1["item_value"], "1");

        // Duplicate logout with already-revoked cookie does NOT increment or sync again
        assert_eq!(shell.handle(&logout_req(Some(valid_tok))).status, 200);
        assert_eq!(state.load().unwrap().state.auth_epoch, 1);
        assert_eq!(rt.put_calls.borrow().len(), 1);
    }

    #[test]
    fn analyst_no_pii_does_not_receive_fla_cdn_and_clears_stale_cdn() {
        let mut platform = platform(true);
        platform.secrets.insert("cdn_key".into(), "c".repeat(48));
        seed_bootstrap_service(&platform);
        {
            let mut records = platform.records.borrow_mut();
            let sid = "fixtureService12345678";
            let mut svc = records.remove("svc:fixtureService").expect("svc record");
            svc.value["service_id"] = json!(sid);
            records.insert(format!("svc:{sid}"), svc);
            let install = records.get_mut("admin:install").expect("install record");
            install.value["service_id"] = json!(sid);
        }

        let (analyst_state, analyst_cookie) = signed_bootstrap_state(Role::Analyst);
        let analyst_shell = Shell::new(&platform, &analyst_state, &[]);
        let res_analyst = analyst_shell.handle(&bootstrap_request(
            "/api/ingest/events",
            Some(&format!("fla_session={analyst_cookie}")),
        ));
        assert_eq!(res_analyst.status, 200);
        assert!(res_analyst
            .cookies()
            .iter()
            .any(|c| c.starts_with("fla_cdn=") && !c.starts_with("fla_cdn=;")));
        assert!(res_analyst
            .cookies()
            .iter()
            .any(|c| c.starts_with("__Host-fla_cdn=") && !c.starts_with("__Host-fla_cdn=;")));

        let (state, cookie) = signed_bootstrap_state(Role::AnalystNoPii);
        let shell = Shell::new(&platform, &state, &[]);

        let res_clean = shell.handle(&bootstrap_request(
            "/api/ingest/events",
            Some(&format!("fla_session={cookie}")),
        ));
        assert_eq!(res_clean.status, 200);
        assert!(res_clean.cookies().is_empty());

        let res_stale = shell.handle(&bootstrap_request(
            "/api/ingest/events",
            Some(&format!("fla_session={cookie}; fla_cdn=stale-val")),
        ));
        assert_eq!(res_stale.status, 200);
        assert!(res_stale
            .cookies()
            .iter()
            .any(|c| c.starts_with("fla_cdn=;") && c.contains("Max-Age=0")));
        assert!(res_stale
            .cookies()
            .iter()
            .any(|c| c.starts_with("__Host-fla_cdn=;") && c.contains("Max-Age=0")));
    }

    #[test]
    fn static_authenticated_catalogs_set_private_browser_max_age_only_on_200() {
        let platform = platform(true);
        seed_bootstrap_service(&platform);
        let (state, cookie) = signed_bootstrap_state(Role::Admin);
        let shell = Shell::new(&platform, &state, &[]);
        let cookie_header = format!("fla_session={cookie}");

        assert_eq!(
            catalog_cache_control_for(Some("abc123def"), "abc123def"),
            "private, max-age=31536000, immutable"
        );
        assert_eq!(
            catalog_cache_control_for(Some("wrong"), "abc123def"),
            "private, max-age=3600"
        );
        assert_eq!(
            catalog_cache_control_for(None, "abc123def"),
            "private, max-age=3600"
        );
        assert_eq!(
            catalog_cache_control_for(Some("uncommitted"), "uncommitted"),
            "private, max-age=3600"
        );

        for (path, expected_cc) in [
            ("/api/log-fields/catalog", "private, max-age=3600"),
            (
                "/api/log-fields/catalog?v=mismatch",
                "private, max-age=3600",
            ),
            ("/api/rum/versions", "private, max-age=3600"),
            ("/api/bot-sources/classifier", "private, max-age=300"),
        ] {
            let ok = shell.handle(&bootstrap_request(path, Some(&cookie_header)));
            assert_eq!(ok.status, 200, "{path}");
            assert_eq!(
                ok.headers.get("cache-control").map(String::as_str),
                Some(expected_cc),
                "{path}"
            );
            assert_eq!(
                ok.headers.get("vary").map(String::as_str),
                Some("Cookie"),
                "{path}"
            );
            if path.starts_with("/api/log-fields/catalog") || path.starts_with("/api/rum/versions")
            {
                assert_eq!(
                    ok.headers.get("surrogate-control").map(String::as_str),
                    Some("max-age=3600, stale-while-revalidate=300, stale-if-error=3600"),
                    "{path}"
                );
                assert_eq!(
                    ok.headers.get("surrogate-key").map(String::as_str),
                    Some("fla-html"),
                    "{path}"
                );
            }

            let unauth = shell.handle(&bootstrap_request(path, None));
            assert_eq!(unauth.status, 401, "unauth {path}");
            assert_eq!(
                unauth.headers.get("cache-control").map(String::as_str),
                Some("private, no-store"),
                "unauth {path}"
            );
        }
    }

    #[test]
    fn bootstrap_and_status_routes_emit_etag_surrogate_headers_and_cdn_cookies() {
        let mut platform = platform(true);
        platform.secrets.insert("cdn_key".into(), "c".repeat(48));
        seed_bootstrap_service(&platform);
        {
            let mut records = platform.records.borrow_mut();
            let sid = "fixtureService12345678";
            let mut svc = records.remove("svc:fixtureService").expect("svc record");
            svc.value["service_id"] = json!(sid);
            records.insert(format!("svc:{sid}"), svc);
            let install = records.get_mut("admin:install").expect("install record");
            install.value["service_id"] = json!(sid);
        }

        let (admin_state, admin_cookie) = signed_bootstrap_state(Role::Admin);
        let admin_shell = Shell::new(&platform, &admin_state, &[]);
        let cookie_hdr = format!("fla_session={admin_cookie}");

        let boot = admin_shell.handle(&bootstrap_request("/api/bootstrap", Some(&cookie_hdr)));
        assert_eq!(boot.status, 200);
        assert_eq!(
            boot.headers.get("cache-control").map(String::as_str),
            Some("private, no-cache")
        );
        let boot_etag = boot.headers.get("etag").cloned().expect("bootstrap etag");
        assert!(boot
            .cookies()
            .iter()
            .any(|c| c.starts_with("fla_cdn=") && !c.starts_with("fla_cdn=;")));

        let mut boot_304_req = bootstrap_request("/api/bootstrap", Some(&cookie_hdr));
        boot_304_req
            .headers
            .insert("if-none-match".into(), boot_etag.clone());
        let boot_304 = admin_shell.handle(&boot_304_req);
        assert_eq!(boot_304.status, 304);
        assert!(boot_304.body.is_empty());
        assert_eq!(
            boot_304.headers.get("etag").map(String::as_str),
            Some(boot_etag.as_str())
        );

        let (masked_state, masked_cookie) = signed_bootstrap_state(Role::AnalystNoPii);
        let masked_shell = Shell::new(&platform, &masked_state, &[]);
        let masked_boot = masked_shell.handle(&bootstrap_request(
            "/api/bootstrap",
            Some(&format!("fla_session={masked_cookie}")),
        ));
        assert_eq!(masked_boot.status, 200);
        assert!(masked_boot.cookies().is_empty());

        let badge = admin_shell.handle(&bootstrap_request("/api/header-badge", Some(&cookie_hdr)));
        assert_eq!(badge.status, 200);
        assert_eq!(
            badge.headers.get("cache-control").map(String::as_str),
            Some("private, max-age=15")
        );
        assert_eq!(
            badge.headers.get("surrogate-control").map(String::as_str),
            Some("max-age=30, stale-while-revalidate=15")
        );
        assert_eq!(
            badge.headers.get("surrogate-key").map(String::as_str),
            Some("fla-status-fixtureService12345678")
        );
        let badge_fresh = admin_shell.handle(&bootstrap_request(
            "/api/header-badge?fresh=true",
            Some(&cookie_hdr),
        ));
        assert_eq!(badge_fresh.status, 200);
        assert_eq!(
            badge_fresh.headers.get("cache-control").map(String::as_str),
            Some("private, no-store")
        );
        assert!(!badge_fresh.headers.contains_key("surrogate-control"));
        assert!(!badge_fresh.headers.contains_key("surrogate-key"));
        let sync_status = admin_shell.handle(&bootstrap_request(
            "/api/sync-status?fresh=true",
            Some(&cookie_hdr),
        ));
        assert_eq!(sync_status.status, 200);
        let badge_json: Value = serde_json::from_slice(&badge_fresh.body).unwrap();
        let sync_json: Value = serde_json::from_slice(&sync_status.body).unwrap();
        let mut badge_keys: Vec<_> = badge_json.as_object().unwrap().keys().cloned().collect();
        badge_keys.sort();
        assert_eq!(
            badge_keys,
            ["bundle_health", "configured", "request", "rum"]
        );
        assert_eq!(badge_json["configured"], sync_json["configured"]);
        assert_eq!(badge_json["request"], sync_json["request"]);
        assert_eq!(badge_json["rum"], sync_json["rum"]);
        assert_eq!(
            badge_json["bundle_health"]["status"],
            sync_json["bundle_health"]["status"]
        );

        let services = admin_shell.handle(&bootstrap_request("/api/services", Some(&cookie_hdr)));
        assert_eq!(services.status, 200);
        assert_eq!(
            services.headers.get("cache-control").map(String::as_str),
            Some("private, max-age=30")
        );
        assert_eq!(
            services
                .headers
                .get("surrogate-control")
                .map(String::as_str),
            Some("max-age=300, stale-while-revalidate=60")
        );
        assert_eq!(
            services.headers.get("surrogate-key").map(String::as_str),
            Some("fla-config-fixtureService12345678")
        );
        let services_etag = services
            .headers
            .get("etag")
            .cloned()
            .expect("services etag");
        let mut services_304_req = bootstrap_request("/api/services", Some(&cookie_hdr));
        services_304_req
            .headers
            .insert("if-none-match".into(), services_etag);
        assert_eq!(admin_shell.handle(&services_304_req).status, 304);

        let services_fresh = admin_shell.handle(&bootstrap_request(
            "/api/services?fresh=true",
            Some(&cookie_hdr),
        ));
        assert_eq!(services_fresh.status, 200);
        assert_eq!(
            services_fresh
                .headers
                .get("cache-control")
                .map(String::as_str),
            Some("private, no-store")
        );
        assert!(!services_fresh.headers.contains_key("surrogate-control"));

        let views = admin_shell.handle(&bootstrap_request(
            "/api/views/fixtureService12345678",
            Some(&cookie_hdr),
        ));
        assert_eq!(views.status, 200);
        assert_eq!(
            views.headers.get("cache-control").map(String::as_str),
            Some("private, max-age=30")
        );
        assert_eq!(
            views.headers.get("surrogate-control").map(String::as_str),
            Some("max-age=300, stale-while-revalidate=60")
        );
        assert_eq!(
            views.headers.get("surrogate-key").map(String::as_str),
            Some("fla-views-fixtureService12345678")
        );
        let views_etag = views.headers.get("etag").cloned().expect("views etag");
        let mut views_304_req =
            bootstrap_request("/api/views/fixtureService12345678", Some(&cookie_hdr));
        views_304_req
            .headers
            .insert("if-none-match".into(), views_etag);
        assert_eq!(admin_shell.handle(&views_304_req).status, 304);

        let masked_views = masked_shell.handle(&bootstrap_request(
            "/api/views/fixtureService12345678",
            Some(&format!("fla_session={masked_cookie}")),
        ));
        assert_eq!(masked_views.status, 200);
        assert!(!masked_views.headers.contains_key("surrogate-control"));

        let classifier = admin_shell.handle(&bootstrap_request(
            "/api/bot-sources/classifier",
            Some(&cookie_hdr),
        ));
        assert_eq!(classifier.status, 200);
        assert_eq!(
            classifier.headers.get("cache-control").map(String::as_str),
            Some("private, max-age=300")
        );
        assert_eq!(
            classifier
                .headers
                .get("surrogate-control")
                .map(String::as_str),
            Some("max-age=1800, stale-while-revalidate=60")
        );
        assert_eq!(
            classifier.headers.get("surrogate-key").map(String::as_str),
            Some("fla-bot-classifier")
        );
        let classifier_etag = classifier
            .headers
            .get("etag")
            .cloned()
            .expect("classifier etag");
        let mut classifier_304_req =
            bootstrap_request("/api/bot-sources/classifier", Some(&cookie_hdr));
        classifier_304_req
            .headers
            .insert("if-none-match".into(), classifier_etag);
        assert_eq!(admin_shell.handle(&classifier_304_req).status, 304);

        for admin_path in ["/api/sync-status", "/api/cron-runs"] {
            let ok = admin_shell.handle(&bootstrap_request(admin_path, Some(&cookie_hdr)));
            assert_eq!(ok.status, 200, "{admin_path}");
            assert_eq!(
                ok.headers.get("cache-control").map(String::as_str),
                Some("private, max-age=15"),
                "{admin_path}"
            );
            assert_eq!(
                ok.headers.get("surrogate-control").map(String::as_str),
                Some("max-age=30, stale-while-revalidate=15"),
                "{admin_path}"
            );
            assert_eq!(
                ok.headers.get("surrogate-key").map(String::as_str),
                Some("fla-status-fixtureService12345678"),
                "{admin_path}"
            );
            let fresh_resp = admin_shell.handle(&bootstrap_request(
                &format!("{admin_path}?fresh=true"),
                Some(&cookie_hdr),
            ));
            assert_eq!(fresh_resp.status, 200, "{admin_path}?fresh");
            assert_eq!(
                fresh_resp.headers.get("cache-control").map(String::as_str),
                Some("private, no-store")
            );
            assert!(!fresh_resp.headers.contains_key("surrogate-control"));
        }

        struct FosListRt<'a>(&'a Platform);
        impl SetupStores for FosListRt<'_> {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.0.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.0.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.0.state_linked()
            }
        }
        impl Runtime for FosListRt<'_> {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.0.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.0.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Runtime::random(self.0)
            }
            fn now(&self) -> u64 {
                Runtime::now(self.0)
            }
            fn checks(&self, deep: bool) -> Result<Value, String> {
                self.0.checks(deep)
            }
            fn versions(&self) -> Result<Value, String> {
                self.0.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.0.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.0.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                Runtime::admin_get(self.0, key)
            }
            fn admin_fos(
                &self,
                _request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                Ok(crate::admin::FosResponse {
                    status: 200,
                    body: b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                        .to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
        }

        let mut fos_platform = self::platform(true);
        fos_platform
            .secrets
            .insert("cdn_key".into(), "c".repeat(48));
        fos_platform
            .secrets
            .insert("fos_ak.PRIVATE_ACCESS".into(), "ak-test".into());
        fos_platform
            .secrets
            .insert("fos_sk.PRIVATE_SECRET".into(), "sk-test".into());
        fos_platform
            .secrets
            .insert("fastly_token.PRIVATE_TOKEN".into(), "tok-test".into());
        seed_bootstrap_service(&fos_platform);
        {
            let mut records = fos_platform.records.borrow_mut();
            let sid = "fixtureService12345678";
            let mut svc = records.remove("svc:fixtureService").expect("svc record");
            svc.value["service_id"] = json!(sid);
            records.insert(format!("svc:{sid}"), svc);
            let install = records.get_mut("admin:install").expect("install record");
            install.value["service_id"] = json!(sid);
        }
        let fos_rt = FosListRt(&fos_platform);
        let fos_shell = Shell::new(&fos_rt, &admin_state, &[]);

        let now = Runtime::now(&fos_platform);
        let ngwaf_closed = fos_shell.handle(&bootstrap_request(
            "/api/security/ngwaf-bots?from=-90000&to=-86400",
            Some(&cookie_hdr),
        ));
        assert_eq!(ngwaf_closed.status, 200);
        assert_eq!(
            ngwaf_closed
                .headers
                .get("surrogate-control")
                .map(String::as_str),
            Some("max-age=3600")
        );
        assert_eq!(
            ngwaf_closed
                .headers
                .get("surrogate-key")
                .map(String::as_str),
            Some("fla-ngwaf-bots-fixtureService12345678")
        );

        let ngwaf_recent = fos_shell.handle(&bootstrap_request(
            &format!("/api/security/ngwaf-bots?from=0&to={now}"),
            Some(&cookie_hdr),
        ));
        assert_eq!(ngwaf_recent.status, 200);
        assert_eq!(
            ngwaf_recent
                .headers
                .get("surrogate-control")
                .map(String::as_str),
            Some("max-age=300")
        );
        assert_eq!(
            ngwaf_recent
                .headers
                .get("surrogate-key")
                .map(String::as_str),
            Some("fla-ngwaf-bots-fixtureService12345678")
        );

        let ops_ok = fos_shell.handle(&bootstrap_request(
            "/api/files?dataset=ops:api_telemetry&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z",
            Some(&cookie_hdr),
        ));
        assert_eq!(ops_ok.status, 200);
        assert_eq!(
            ops_ok.headers.get("surrogate-control").map(String::as_str),
            Some("max-age=60")
        );
        assert_eq!(
            ops_ok.headers.get("surrogate-key").map(String::as_str),
            Some("fla-fos-ops-api_telemetry")
        );

        for private_files in [
            "/api/files?dataset=rum&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z",
            "/api/files?dataset=rum&view=raw&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z",
            "/api/files?dataset=rum&view=summary&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z",
            "/api/files?dataset=cmcd_summary&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z",
            "/api/files?dataset=cmcd_summary&view=raw&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z",
            "/api/files?dataset=cmcd_summary&view=summary&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z",
            "/api/files?from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z",
            "/api/files?dataset=request&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z",
            "/api/files?dataset=request&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z&fork=1",
            "/api/files?dataset=request&view=raw&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z",
            "/api/files?dataset=request&view=raw&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z&fork=1",
            "/api/files?dataset=request&view=summary&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z",
            "/api/files?view=summary&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z",
            "/api/files?dataset=request&view=summary&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z&fork=1",
            "/api/files?view=summary&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z&fork=1",
        ] {
            let resp = fos_shell.handle(&bootstrap_request(private_files, Some(&cookie_hdr)));
            assert_eq!(resp.status, 200, "{private_files}");
            assert_eq!(
                resp.headers.get("cache-control").map(String::as_str),
                Some("private, max-age=30"),
                "{private_files}"
            );
            assert_eq!(
                resp.headers.get("vary").map(String::as_str),
                Some("Cookie"),
                "{private_files}"
            );
            assert!(
                !resp.headers.contains_key("surrogate-control"),
                "{private_files}"
            );
            assert!(
                !resp.headers.contains_key("surrogate-key"),
                "{private_files}"
            );
        }

        let multi_day_fork = fos_shell.handle(&bootstrap_request(
            "/api/files?dataset=request&view=raw&from=2026-10-20T00:00:00Z&to=2026-10-29T01:00:00Z&fork=1",
            Some(&cookie_hdr),
        ));
        assert_eq!(multi_day_fork.status, 200);
        assert_eq!(
            multi_day_fork
                .headers
                .get("cache-control")
                .map(String::as_str),
            Some("private, max-age=30")
        );
        assert!(!multi_day_fork.headers.contains_key("surrogate-control"));
        let fork_body: Value = serde_json::from_slice(&multi_day_fork.body).unwrap();
        if let Some(cursor) = fork_body["forks"]
            .as_array()
            .and_then(|forks| forks.first())
            .and_then(|f| f["cursor"].as_str().or_else(|| f.as_str()))
        {
            let encoded =
                percent_encoding::utf8_percent_encode(cursor, percent_encoding::NON_ALPHANUMERIC);
            let child = fos_shell.handle(&bootstrap_request(
                &format!(
                    "/api/files?dataset=request&view=raw&from=2026-10-20T00:00:00Z&to=2026-10-29T01:00:00Z&fork=1&cursor={encoded}"
                ),
                Some(&cookie_hdr),
            ));
            assert_eq!(child.status, 200);
            assert_eq!(
                child.headers.get("cache-control").map(String::as_str),
                Some("private, max-age=30")
            );
            assert!(!child.headers.contains_key("surrogate-control"));
        }

        for uncached_files in [
            "/api/files?dataset=request&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z&fresh=1",
            "/api/files?dataset=request&view=raw&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z&fresh=1",
            "/api/files?dataset=request&view=raw&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z&since_generation=1",
            "/api/files?dataset=request&view=summary&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z&fork=1&fresh=1",
            "/api/files?dataset=request&view=summary&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z&fresh=1",
            "/api/files?dataset=rum&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z&fresh=1",
            "/api/files?dataset=cmcd_summary&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z&fresh=1",
            "/api/files?dataset=cmcd_summary&view=summary&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z&fork=1",
            "/api/files?dataset=ops:api_telemetry&from=2026-10-29T00:00:00Z&to=2026-10-29T01:00:00Z&fork=1",
        ] {
            let resp = fos_shell.handle(&bootstrap_request(uncached_files, Some(&cookie_hdr)));
            assert_eq!(
                resp.headers.get("cache-control").map(String::as_str),
                Some("private, no-store"),
                "{uncached_files}"
            );
            assert!(
                !resp.headers.contains_key("surrogate-control"),
                "{uncached_files}"
            );
            assert!(
                !resp.headers.contains_key("surrogate-key"),
                "{uncached_files}"
            );
        }

        struct CatalogOverrideRt<'a> {
            inner: &'a Platform,
            watermark: Value,
            remaining_calls: u32,
            day_body: Option<Vec<u8>>,
        }
        impl SetupStores for CatalogOverrideRt<'_> {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for CatalogOverrideRt<'_> {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Runtime::random(self.inner)
            }
            fn now(&self) -> u64 {
                Runtime::now(self.inner)
            }
            fn checks(&self, deep: bool) -> Result<Value, String> {
                self.inner.checks(deep)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                if key == crate::ingest::WATERMARK_KEY {
                    return Ok(Some(crate::admin::Record {
                        generation: "1".into(),
                        value: self.watermark.clone(),
                    }));
                }
                Runtime::admin_get(self.inner, key)
            }
            fn admin_fos(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                if request.method == "GET" && request.key.contains("day-0.json") {
                    if let Some(body) = &self.day_body {
                        return Ok(crate::admin::FosResponse {
                            status: 200,
                            body: body.clone(),
                            cdn_cache: None,
                            retry_after: None,
                        });
                    }
                }
                Ok(crate::admin::FosResponse {
                    status: 404,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining_calls
            }
        }

        // `Platform::now()` is 100s; `compute_common::runtime::rfc3339` clamps negatives to epoch.
        let day0 = 20 * 86_400i64;
        let recent = vec![crate::ingest::catalog::Event {
            cursor: "1".into(),
            generation: 1,
            committed_at: None,
            manifest: None,
        }];
        let forked_head = crate::ingest::catalog::Head {
            version: crate::ingest::catalog::VERSION,
            generation: 1,
            days: (0..13i64)
                .map(|i| {
                    (
                        day0 - (12 - i) * 86_400,
                        format!("processed/_catalog/day-{i}.json"),
                    )
                })
                .collect(),
            recent: recent.clone(),
            ..Default::default()
        };
        let forked_rt = CatalogOverrideRt {
            inner: &fos_platform,
            watermark: json!({ "catalog": forked_head }),
            remaining_calls: 32,
            day_body: None,
        };
        let forked_shell = Shell::new(&forked_rt, &admin_state, &[]);
        let forked_url = format!(
            "/api/files?dataset=request&view=summary&from={}&to={}&fork=1",
            crate::ingest::rfc3339(day0 - 12 * 86_400),
            crate::ingest::rfc3339(day0 + 86_400),
        );
        let forked_resp = forked_shell.handle(&bootstrap_request(&forked_url, Some(&cookie_hdr)));
        assert_eq!(forked_resp.status, 200);
        let forked_body: Value = serde_json::from_slice(&forked_resp.body).unwrap();
        assert_eq!(forked_body["complete"], false);
        assert!(forked_body["forks"]
            .as_array()
            .is_some_and(|f| !f.is_empty()));
        assert_eq!(
            forked_resp.headers.get("cache-control").map(String::as_str),
            Some("private, max-age=30")
        );
        assert!(!forked_resp.headers.contains_key("surrogate-control"));
        assert!(!forked_resp.headers.contains_key("surrogate-key"));

        let single_day_head = crate::ingest::catalog::Head {
            version: crate::ingest::catalog::VERSION,
            generation: 1,
            days: std::collections::BTreeMap::from([(
                day0,
                "processed/_catalog/day-0.json".into(),
            )]),
            recent,
            ..Default::default()
        };
        let incomplete_rt = CatalogOverrideRt {
            inner: &fos_platform,
            watermark: json!({ "catalog": single_day_head }),
            remaining_calls: 3,
            day_body: None,
        };
        let incomplete_shell = Shell::new(&incomplete_rt, &admin_state, &[]);
        let single_url = format!(
            "/api/files?dataset=request&view=summary&from={}&to={}&fork=1",
            crate::ingest::rfc3339(day0),
            crate::ingest::rfc3339(day0 + 3600),
        );
        let incomplete_resp =
            incomplete_shell.handle(&bootstrap_request(&single_url, Some(&cookie_hdr)));
        assert_eq!(incomplete_resp.status, 200);
        let incomplete_body: Value = serde_json::from_slice(&incomplete_resp.body).unwrap();
        assert_eq!(incomplete_body["complete"], false);
        let cursor = incomplete_body["next_cursor"].as_str().unwrap();
        assert_eq!(
            incomplete_resp
                .headers
                .get("cache-control")
                .map(String::as_str),
            Some("private, no-store")
        );
        assert!(!incomplete_resp.headers.contains_key("surrogate-control"));
        assert!(!incomplete_resp.headers.contains_key("surrogate-key"));

        let empty_day = serde_json::to_vec(&crate::ingest::catalog::Day {
            version: crate::ingest::catalog::VERSION,
            service_id: Some("fixtureService12345678".into()),
            ..Default::default()
        })
        .unwrap();
        let cursor_rt = CatalogOverrideRt {
            inner: &fos_platform,
            watermark: json!({ "catalog": single_day_head }),
            remaining_calls: 32,
            day_body: Some(empty_day),
        };
        let cursor_shell = Shell::new(&cursor_rt, &admin_state, &[]);
        let cursor_q = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("cursor", cursor)
            .finish();
        let cursor_url = format!("{single_url}&{cursor_q}");
        let cursor_resp = cursor_shell.handle(&bootstrap_request(&cursor_url, Some(&cookie_hdr)));
        assert_eq!(cursor_resp.status, 200);
        let cursor_body: Value = serde_json::from_slice(&cursor_resp.body).unwrap();
        assert_eq!(cursor_body["complete"], true);
        assert!(cursor_body["next_cursor"].is_null());
        assert_eq!(
            cursor_resp.headers.get("cache-control").map(String::as_str),
            Some("private, max-age=30")
        );
        assert!(!cursor_resp.headers.contains_key("surrogate-control"));
        assert!(!cursor_resp.headers.contains_key("surrogate-key"));
    }

    #[test]
    fn bootstrap_shared_omits_private_fields_and_realtime_tick_caches_valid_cursor() {
        struct PurgeAndTickRt {
            inner: Platform,
            purged: RefCell<Vec<String>>,
            rt_status: u16,
            rt_body: Value,
        }
        impl SetupStores for PurgeAndTickRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for PurgeAndTickRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                if name == "front_service_id" {
                    return Ok(Some("frontSvc123".into()));
                }
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Runtime::random(&self.inner)
            }
            fn now(&self) -> u64 {
                Runtime::now(&self.inner)
            }
            fn checks(&self, deep: bool) -> Result<Value, String> {
                self.inner.checks(deep)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                Runtime::admin_get(&self.inner, key)
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                let mut records = self.inner.records.borrow_mut();
                if records.get(key).map(|r| r.generation.as_str()) != generation {
                    return Ok(false);
                }
                records.insert(
                    key.to_owned(),
                    crate::admin::Record {
                        value: value.clone(),
                        generation: "2".into(),
                    },
                );
                Ok(true)
            }
            fn admin_api(
                &self,
                request: crate::admin::ApiRequest<'_>,
            ) -> Result<crate::admin::ApiResponse, String> {
                if request.method == "POST" {
                    self.purged.borrow_mut().push(request.path.to_owned());
                }
                Ok(crate::admin::ApiResponse {
                    status: 200,
                    body: json!({"status": "ok"}),
                    retry_after: None,
                })
            }
            fn realtime_api(
                &self,
                _path: &str,
                _token: &str,
                _timeout: std::time::Duration,
            ) -> Result<(u16, Value), String> {
                Ok((self.rt_status, self.rt_body.clone()))
            }
        }

        let sid = "fixtureService12345678";
        let make_platform = || {
            let mut p = self::platform(true);
            p.secrets
                .insert("fastly_token.PRIVATE_TOKEN".into(), "tok-test".into());
            seed_bootstrap_service(&p);
            let mut records = p.records.borrow_mut();
            let mut svc = records.remove("svc:fixtureService").expect("svc record");
            svc.value["service_id"] = json!(sid);
            records.insert(format!("svc:{sid}"), svc);
            records.get_mut("admin:install").expect("install").value["service_id"] = json!(sid);
            drop(records);
            p
        };

        let rt = PurgeAndTickRt {
            inner: make_platform(),
            purged: RefCell::new(Vec::new()),
            rt_status: 200,
            rt_body: json!({
                "Timestamp": 1700000101,
                "AggregateDelay": 0,
                "Data": [{"aggregated": {"requests": 10, "status_2xx": 10, "hits": 8, "miss": 2}}]
            }),
        };
        let (admin_state, admin_cookie) = signed_bootstrap_state(Role::Admin);
        let admin_shell = Shell::new(&rt, &admin_state, &[]);
        let cookie_hdr = format!("fla_session={admin_cookie}");

        let unauth = admin_shell.handle(&bootstrap_request("/api/bootstrap/shared", None));
        assert_eq!(unauth.status, 401);
        assert_eq!(
            unauth.headers.get("cache-control").map(String::as_str),
            Some("private, no-store")
        );

        let shared = admin_shell.handle(&bootstrap_request(
            "/api/bootstrap/shared",
            Some(&cookie_hdr),
        ));
        assert_eq!(shared.status, 200);
        assert!(shared.cookies().is_empty());
        assert_eq!(
            shared.headers.get("cache-control").map(String::as_str),
            Some("private, max-age=30")
        );
        assert_eq!(
            shared.headers.get("surrogate-control").map(String::as_str),
            Some("max-age=300, stale-while-revalidate=60")
        );
        assert_eq!(
            shared.headers.get("surrogate-key").map(String::as_str),
            Some("fla-bootstrap-fixtureService12345678")
        );
        let body: Value = serde_json::from_slice(&shared.body).expect("shared json");
        for expected in [
            "services",
            "active_service_id",
            "active_log_field_ids",
            "views",
            "ngwaf_configured",
            "runtime_mode",
            "build_sha",
            "fastly_bots_available",
            "capabilities",
        ] {
            assert!(body.get(expected).is_some(), "missing {expected}");
        }
        for forbidden in [
            "log_fields_catalog",
            "user",
            "settings",
            "debug_state",
            "header_badge",
        ] {
            assert!(body.get(forbidden).is_none(), "leaked {forbidden}");
        }
        let etag = shared.headers.get("etag").cloned().expect("shared etag");
        let mut req_304 = bootstrap_request("/api/bootstrap/shared", Some(&cookie_hdr));
        req_304.headers.insert("if-none-match".into(), etag);
        assert_eq!(admin_shell.handle(&req_304).status, 304);

        let fresh = admin_shell.handle(&bootstrap_request(
            "/api/bootstrap/shared?fresh=1",
            Some(&cookie_hdr),
        ));
        assert_eq!(fresh.status, 200);
        assert_eq!(
            fresh.headers.get("cache-control").map(String::as_str),
            Some("private, no-store")
        );
        assert!(!fresh.headers.contains_key("surrogate-control"));

        let (masked_state, masked_cookie) = signed_bootstrap_state(Role::AnalystNoPii);
        let masked_shell = Shell::new(&rt, &masked_state, &[]);
        let masked = masked_shell.handle(&bootstrap_request(
            "/api/bootstrap/shared",
            Some(&format!("fla_session={masked_cookie}")),
        ));
        assert_eq!(masked.status, 200);
        assert!(!masked.headers.contains_key("surrogate-control"));
        assert!(!masked.headers.contains_key("surrogate-key"));

        // View mutation triggers best-effort front purge of views + bootstrap tags.
        let mut save_view = bootstrap_request("/api/views", Some(&cookie_hdr));
        save_view.method = "POST".into();
        save_view
            .headers
            .insert("content-type".into(), "application/json".into());
        save_view
            .headers
            .insert("origin".into(), "https://example.invalid".into());
        save_view.body = serde_json::to_vec(&json!({
            "service_id": sid,
            "name": "Test view",
            "filters_json": "{}",
        }))
        .unwrap();
        let saved = admin_shell.handle(&save_view);
        assert_eq!(saved.status, 201);
        let purged = rt.purged.borrow().clone();
        assert!(purged.contains(&format!("/service/frontSvc123/purge/fla-views-{sid}")));
        assert!(purged.contains(&format!("/service/frontSvc123/purge/fla-bootstrap-{sid}")));

        // Realtime seed uses the fla-rt tag so ingest status purges do not invalidate it.
        let seed = admin_shell.handle(&bootstrap_request("/api/realtime/seed", Some(&cookie_hdr)));
        assert_eq!(seed.status, 200);
        assert_eq!(
            seed.headers.get("cache-control").map(String::as_str),
            Some("private, max-age=15")
        );
        assert_eq!(
            seed.headers.get("surrogate-control").map(String::as_str),
            Some("max-age=15")
        );
        assert_eq!(
            seed.headers.get("surrogate-key").map(String::as_str),
            Some("fla-rt-fixtureService12345678")
        );

        // Realtime tick emits 1s surrogate headers only with valid cursor and non-error payload.
        let tick = admin_shell.handle(&bootstrap_request(
            "/api/realtime/tick?cursor=1700000100",
            Some(&cookie_hdr),
        ));
        assert_eq!(tick.status, 200);
        assert_eq!(
            tick.headers.get("cache-control").map(String::as_str),
            Some("private, max-age=1")
        );
        assert_eq!(
            tick.headers.get("surrogate-control").map(String::as_str),
            Some("max-age=1")
        );
        assert_eq!(
            tick.headers.get("surrogate-key").map(String::as_str),
            Some("fla-rt-fixtureService12345678")
        );
        for uncached_tick in [
            "/api/realtime/tick",
            "/api/realtime/tick?cursor=1700000100&fresh=true",
        ] {
            let resp = admin_shell.handle(&bootstrap_request(uncached_tick, Some(&cookie_hdr)));
            assert_eq!(resp.status, 200, "{uncached_tick}");
            assert!(!resp.headers.contains_key("surrogate-control"));
        }

        let err_rt = PurgeAndTickRt {
            inner: make_platform(),
            purged: RefCell::new(Vec::new()),
            rt_status: 500,
            rt_body: json!({"error": "upstream"}),
        };
        let err_shell = Shell::new(&err_rt, &admin_state, &[]);
        let err_tick = err_shell.handle(&bootstrap_request(
            "/api/realtime/tick?cursor=1700000100",
            Some(&cookie_hdr),
        ));
        assert_eq!(err_tick.status, 200);
        assert!(!err_tick.headers.contains_key("surrogate-control"));
        assert!(!err_tick.headers.contains_key("surrogate-key"));
    }

    #[test]
    fn prepare_clock_claims_lease_before_ack_and_avoids_double_wake_on_shield() {
        struct ShieldPlatform {
            inner: Platform,
            cache: RefCell<BTreeMap<String, CoreCacheEntry>>,
        }
        impl SetupStores for ShieldPlatform {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for ShieldPlatform {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Runtime::random(&self.inner)
            }
            fn now(&self) -> u64 {
                Runtime::now(&self.inner)
            }
            fn checks(&self, deep: bool) -> Result<Value, String> {
                self.inner.checks(deep)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                Runtime::admin_get(&self.inner, key)
            }
            fn on_log_shield(&self) -> bool {
                true
            }
            fn core_cache_replace(
                &self,
                key: &str,
                _surrogate_keys: &[&str],
                _ttl: std::time::Duration,
                update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
            ) -> Result<(), CoreCacheError> {
                let mut cache = self.cache.borrow_mut();
                let existing = cache.get(key).cloned();
                cache.insert(key.into(), update(existing));
                Ok(())
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                Ok(self.cache.borrow().get(key).cloned())
            }
        }

        let state = MemoryStore::default();
        let mut inner = platform(true);
        inner
            .config
            .insert("fla_service_id".into(), "svc-coordinator".into());
        let shield_platform = ShieldPlatform {
            inner,
            cache: RefCell::new(BTreeMap::new()),
        };

        let shell = Shell::new(&shield_platform, &state, &[]);
        let tick_request = Request {
            method: "GET".into(),
            path: "/_tick".into(),
            headers: BTreeMap::from([(
                "x-fla-front-key".into(),
                "front-test-key-never-real".into(),
            )]),
            ..Default::default()
        };

        let (ack, prepared) = shell.prepare_clock(&tick_request).expect("claimed ack");
        assert_eq!(ack.status, 200);
        assert_eq!(
            ack.headers.get("x-fla-tick-ttl").map(String::as_str),
            Some("5"),
            "claiming before ack must advertise the 5s lease TTL instead of 1s"
        );
        let sched =
            crate::admin::schedule::peek(&shield_platform, crate::admin::schedule::SCHED_KEY)
                .expect("sched cached");
        assert!(sched.lease_until > Runtime::now(&shield_platform));

        let done = shell.finish_clock(&tick_request, prepared);
        assert_eq!(done.status, 200);
        let sched_after =
            crate::admin::schedule::peek(&shield_platform, crate::admin::schedule::SCHED_KEY)
                .expect("sched after release");
        assert_eq!(sched_after.lease_until, 0);

        let (idle_ack, idle_prepared) = shell.prepare_clock(&tick_request).expect("idle ack");
        assert!(matches!(idle_prepared, crate::admin::PreparedClock::Idle));
        assert_ne!(
            idle_ack.headers.get("x-fla-tick-ttl").map(String::as_str),
            Some("1")
        );
        let idle_done = shell.finish_clock(&tick_request, idle_prepared);
        assert_eq!(idle_done.status, 200);
    }

    #[test]
    fn multi_kind_live_route_enforces_auth_validates_kinds_and_matches_single_kind_headers() {
        struct LiveShellRt {
            inner: Platform,
            gets: std::cell::Cell<u32>,
        }
        impl SetupStores for LiveShellRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for LiveShellRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Runtime::random(&self.inner)
            }
            fn now(&self) -> u64 {
                100
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn kv_ops(&self) -> u32 {
                self.gets.get()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                if key.starts_with("logq_") {
                    self.gets.set(self.gets.get() + 1);
                }
                Runtime::admin_get(&self.inner, key)
            }
            fn kv_list(
                &self,
                prefix: &str,
                cursor: Option<&str>,
                limit: u32,
            ) -> Result<KvPage, String> {
                self.gets.set(self.gets.get() + 1);
                Ok(KvPage::from_sorted_keys(
                    self.inner.records.borrow().keys().cloned(),
                    prefix,
                    cursor,
                    limit,
                ))
            }
        }

        let sid = "fixtureService12345678";
        let p = platform(true);
        seed_bootstrap_service(&p);
        {
            let mut records = p.records.borrow_mut();
            let mut svc = records.remove("svc:fixtureService").expect("svc record");
            svc.value["service_id"] = json!(sid);
            records.insert(format!("svc:{sid}"), svc);
            records.get_mut("admin:install").expect("install").value["service_id"] = json!(sid);
            let since_ms = 1_700_000_750_000i64;
            let key = crate::telemetry::outbox_key(sid, 1_700_000_700, None);
            records.insert(
                key,
                crate::admin::Record {
                    value: json!({
                        "ndjson": format!(
                            "{}\n{}\n",
                            json!({
                                "kind": "cron_runs",
                                "timestamp": since_ms,
                                "event_id": "c1",
                                "cron_kind": "request_ingest",
                                "details_json": json!({
                                    "worker_vcpu_ms": 12,
                                    "worker_executions_metrics": [{"shard": "0"}]
                                }).to_string()
                            }),
                            json!({
                                "kind": "ingest_files",
                                "timestamp": since_ms,
                                "event_id": "i1",
                                "details_json": json!({
                                    "worker_executions_metrics": [{"keep": true}]
                                }).to_string()
                            })
                        )
                    }),
                    generation: "1".into(),
                },
            );
        }
        let rt = LiveShellRt {
            inner: p,
            gets: std::cell::Cell::new(0),
        };
        let (admin_state, admin_cookie) = signed_bootstrap_state(Role::Admin);
        let admin_shell = Shell::new(&rt, &admin_state, &[]);
        let admin_hdr = format!("fla_session={admin_cookie}");

        let unauth = admin_shell.handle(&bootstrap_request(
            "/api/logs/live?kinds=cron_runs,ingest_files",
            None,
        ));
        assert_eq!(unauth.status, 401);

        let (analyst_state, analyst_cookie) = signed_bootstrap_state(Role::Analyst);
        let analyst_shell = Shell::new(&rt, &analyst_state, &[]);
        let analyst_hdr = format!("fla_session={analyst_cookie}");
        let forbidden = analyst_shell.handle(&bootstrap_request(
            "/api/logs/live?kinds=cron_runs,ingest_files",
            Some(&analyst_hdr),
        ));
        assert_eq!(forbidden.status, 403);

        for bad_path in [
            "/api/logs/live",
            "/api/logs/live?kinds=",
            "/api/logs/live?kinds=cron_runs,",
            "/api/logs/live?kinds=cron_runs,bogus",
            "/api/logs/live?kinds=fos_usage",
            "/api/logs/live?kinds=cron_runs,fos_usage",
        ] {
            let resp = admin_shell.handle(&bootstrap_request(bad_path, Some(&admin_hdr)));
            assert_eq!(resp.status, 400, "{bad_path}");
            assert_eq!(
                resp.headers.get("cache-control").map(String::as_str),
                Some("private, no-store")
            );
        }

        let single = admin_shell.handle(&bootstrap_request(
            "/api/logs/cron_runs/live?since=1700000750000&limit=50&cursor=source-v1",
            Some(&admin_hdr),
        ));
        assert_eq!(single.status, 200);

        rt.gets.set(0);
        let multi = admin_shell.handle(&bootstrap_request(
            "/api/logs/live?kinds=cron_runs%2Cingest_files&since=1700000750000&limit=50&cursor=source-v1",
            Some(&admin_hdr),
        ));
        assert_eq!(multi.status, 200);
        assert_eq!(rt.gets.get(), 2);
        for hdr in [
            "cache-control",
            "vary",
            "surrogate-control",
            "surrogate-key",
        ] {
            assert_eq!(
                multi.headers.get(hdr),
                single.headers.get(hdr),
                "header {hdr}"
            );
        }
        let body: Value = serde_json::from_slice(&multi.body).expect("multi live json");
        assert_eq!(body["rows_by_kind"]["cron_runs"][0]["event_id"], "c1");
        assert_eq!(body["rows_by_kind"]["ingest_files"][0]["event_id"], "i1");
        assert!(body["next_cursor"].is_null());
        assert_eq!(body["truncated"], false);
        assert!(body["rows_by_kind"]["cron_runs"][0]["details_json"]
            .as_str()
            .unwrap()
            .contains("worker_executions_metrics"));

        let single_slim = admin_shell.handle(&bootstrap_request(
            "/api/logs/cron_runs/live?since=1700000750000&limit=50&cursor=source-v1&slim=1",
            Some(&admin_hdr),
        ));
        assert_eq!(single_slim.status, 200);
        let single_slim_body: Value =
            serde_json::from_slice(&single_slim.body).expect("single slim json");
        assert_eq!(
            serde_json::from_str::<Value>(
                single_slim_body["rows"][0]["details_json"]
                    .as_str()
                    .unwrap()
            )
            .unwrap(),
            json!({"worker_vcpu_ms": 12})
        );

        let multi_slim = admin_shell.handle(&bootstrap_request(
            "/api/logs/live?kinds=cron_runs%2Cingest_files&since=1700000750000&limit=50&cursor=source-v1&slim=1",
            Some(&admin_hdr),
        ));
        assert_eq!(multi_slim.status, 200);
        let multi_slim_body: Value =
            serde_json::from_slice(&multi_slim.body).expect("multi slim json");
        assert_eq!(
            serde_json::from_str::<Value>(
                multi_slim_body["rows_by_kind"]["cron_runs"][0]["details_json"]
                    .as_str()
                    .unwrap()
            )
            .unwrap(),
            json!({"worker_vcpu_ms": 12})
        );
        assert!(
            multi_slim_body["rows_by_kind"]["ingest_files"][0]["details_json"]
                .as_str()
                .unwrap()
                .contains("worker_executions_metrics")
        );
    }

    #[test]
    fn beacon_short_circuits_before_settings_lookup_when_dev_telemetry_unavailable() {
        struct BeaconRt {
            base: MemRuntime,
            dev_telemetry: &'static str,
            settings_reads: std::cell::Cell<u32>,
        }
        impl crate::setup::SetupStores for BeaconRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.base.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.base.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for BeaconRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                Ok((name == "dev_telemetry").then(|| self.dev_telemetry.into()))
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Runtime::random(&self.base)
            }
            fn now(&self) -> u64 {
                Runtime::now(&self.base)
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
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                if key == "settings:operational_logs" {
                    self.settings_reads.set(self.settings_reads.get() + 1);
                    return Ok(Some(crate::admin::Record {
                        generation: "1".into(),
                        value: json!({"browser_query_telemetry": true}),
                    }));
                }
                Ok(None)
            }
        }

        let state = MemoryStore::default();
        let off_rt = BeaconRt {
            base: MemRuntime::default(),
            dev_telemetry: "0",
            settings_reads: std::cell::Cell::new(0),
        };
        let off_shell = Shell::new(&off_rt, &state, &[]);
        let invalid = Request {
            method: "POST".into(),
            path: "/api/telemetry/query".into(),
            body: b"not-json".to_vec(),
            ..Default::default()
        };
        assert_eq!(off_shell.beacon(&invalid).status, 204);
        assert_eq!(off_rt.settings_reads.get(), 0);

        let oversized = Request {
            method: "POST".into(),
            path: "/api/telemetry/query".into(),
            body: vec![b'x'; crate::telemetry::api::BEACON_MAX_BYTES + 1],
            ..Default::default()
        };
        assert_eq!(off_shell.beacon(&oversized).status, 413);
        assert_eq!(off_rt.settings_reads.get(), 0);

        let on_rt = BeaconRt {
            base: MemRuntime::default(),
            dev_telemetry: "1",
            settings_reads: std::cell::Cell::new(0),
        };
        let on_shell = Shell::new(&on_rt, &state, &[]);
        assert_eq!(on_shell.beacon(&invalid).status, 400);
        assert_eq!(on_rt.settings_reads.get(), 1);
    }

    #[test]
    fn bootstrap_skips_live_faro_lookup_while_services_route_stays_live_and_uses_300s_ttl() {
        struct AttachedRt {
            inner: Platform,
            cache_ttls: RefCell<BTreeMap<String, std::time::Duration>>,
            api_paths: RefCell<Vec<String>>,
        }
        impl SetupStores for AttachedRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for AttachedRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Runtime::random(&self.inner)
            }
            fn now(&self) -> u64 {
                Runtime::now(&self.inner)
            }
            fn checks(&self, front_rl: bool) -> Result<Value, String> {
                self.inner.checks(front_rl)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                Runtime::admin_get(&self.inner, key)
            }
            fn core_cache_replace(
                &self,
                key: &str,
                _surrogate_keys: &[&str],
                ttl: std::time::Duration,
                _update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
            ) -> Result<(), CoreCacheError> {
                self.cache_ttls.borrow_mut().insert(key.into(), ttl);
                Ok(())
            }
            fn core_cache_lookup(
                &self,
                _key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                Ok(None)
            }
            fn admin_api(
                &self,
                req: crate::admin::ApiRequest<'_>,
            ) -> Result<crate::admin::ApiResponse, String> {
                self.api_paths.borrow_mut().push(req.path.to_owned());
                let body = if req.path == "/service/fixtureService/version" {
                    json!([{"number": 3, "active": true}])
                } else if req.path == "/service/fixtureService/version/3/snippet" {
                    json!([{"name": "rum_fetch", "content": "set bereq.url = \"/rum/faro-web-sdk-v2.18.0.iife.js\";"}])
                } else {
                    json!([])
                };
                Ok(crate::admin::ApiResponse {
                    status: 200,
                    body,
                    retry_after: None,
                })
            }
        }

        let mut inner = platform(true);
        inner
            .secrets
            .insert("fastly_token.PRIVATE_TOKEN".into(), "tok-test".into());
        seed_bootstrap_service(&inner);
        {
            let mut records = inner.records.borrow_mut();
            let svc = records.get_mut("svc:fixtureService").expect("svc");
            svc.value["capture"] = json!("attached");
            svc.value["rum"] = json!({"enabled": true, "faro_version": "2.17.0"});
        }
        let rt = AttachedRt {
            inner,
            cache_ttls: RefCell::new(BTreeMap::new()),
            api_paths: RefCell::new(Vec::new()),
        };
        let (state, cookie) = signed_bootstrap_state(Role::Admin);
        let shell = Shell::new(&rt, &state, &[]);
        let cookie_hdr = format!("fla_session={cookie}");

        let boot = shell.handle(&bootstrap_request("/api/bootstrap", Some(&cookie_hdr)));
        assert_eq!(boot.status, 200);
        assert!(
            rt.api_paths.borrow().is_empty(),
            "bootstrap must not call Fastly Control API: {:?}",
            rt.api_paths.borrow()
        );
        let boot_body: Value = serde_json::from_slice(&boot.body).unwrap();
        assert_eq!(boot_body["services"][0]["faro_version"], "2.17.0");
        assert_eq!(boot_body["services"][0]["rum"]["faro_version"], "2.17.0");

        let boot_key = crate::admin::bootstrap_cache_key("fixtureService", Role::Admin.variant());
        assert_eq!(
            rt.cache_ttls.borrow().get(&boot_key).copied(),
            Some(std::time::Duration::from_secs(300))
        );

        let shared = shell.handle(&bootstrap_request(
            "/api/bootstrap/shared",
            Some(&cookie_hdr),
        ));
        assert_eq!(shared.status, 200);
        assert!(
            rt.api_paths.borrow().is_empty(),
            "bootstrap/shared must not call Fastly Control API: {:?}",
            rt.api_paths.borrow()
        );

        let services = shell.handle(&bootstrap_request("/api/services", Some(&cookie_hdr)));
        assert_eq!(services.status, 200);
        assert_eq!(
            rt.api_paths.borrow().as_slice(),
            [
                "/service/fixtureService/version",
                "/service/fixtureService/version/3/snippet",
            ]
        );
        let services_body: Value = serde_json::from_slice(&services.body).unwrap();
        assert_eq!(services_body["services"][0]["faro_version"], "2.18.0");
        assert_eq!(
            services_body["services"][0]["rum"]["faro_version"],
            "2.18.0"
        );
    }
}
