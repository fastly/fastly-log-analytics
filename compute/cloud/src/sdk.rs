use crate::{
    admin::transport::{
        classify_kv_rest_cas, KvCoordState, KvRestCasOutcome, FASTLY_API_TIMEOUT, FOS_TIMEOUT,
        PEER_TIMEOUT, REQUEST_PROBE_TIMEOUT, STATE_CAS_TIMEOUT, STATE_CONFIRMATION_TIMEOUT,
    },
    checks::{self, CheckApi, CheckProbe, Environment},
    setup::SetupStores,
    shell::{CoreCacheEntry, CoreCacheError, KvPage, Runtime},
    telemetry::usage::{fetch_platform_entity_metrics, fetch_platform_metrics},
};
use base64::Engine as _;
use fastly::{ConfigStore, KVStore, Request, SecretStore};
use serde_json::{json, Value};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    io::Read,
    rc::Rc,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

const SECRET_BUNDLE_KEY: &str = "flp_bundle";
const CONFIG_BUNDLE_KEY: &str = "fla_config_bundle";
const MAX_RAW_SECRET_READS: u32 = 24;

#[derive(Default)]
struct ReqKvMemo {
    entries: RefCell<BTreeMap<String, Option<crate::admin::Record>>>,
}

impl ReqKvMemo {
    fn get(&self, key: &str) -> Option<Option<crate::admin::Record>> {
        self.entries.borrow().get(key).cloned()
    }

    fn insert(&self, key: &str, record: Option<crate::admin::Record>) {
        if !crate::shell::is_cacheable_kv_key(key) {
            self.entries.borrow_mut().insert(key.into(), record);
        }
    }

    fn invalidate(&self, key: &str) {
        self.entries.borrow_mut().remove(key);
    }

    fn get_with(
        &self,
        key: &str,
        fetch: impl FnOnce() -> Result<Option<crate::admin::Record>, String>,
    ) -> Result<Option<crate::admin::Record>, String> {
        if !crate::shell::is_cacheable_kv_key(key) {
            if let Some(cached) = self.get(key) {
                return Ok(cached);
            }
        }
        let record = fetch()?;
        self.insert(key, record.clone());
        Ok(record)
    }

    fn bypass_with<T>(&self, key: &str, fetch: impl FnOnce() -> T) -> T {
        self.invalidate(key);
        fetch()
    }
}

fn resolve_admin_get_many<'a>(
    keys: &[&'a str],
    mut lookup_cacheable: impl FnMut(&str) -> Option<Option<crate::admin::Record>>,
    req_memo: &ReqKvMemo,
    fetch_batch: impl FnOnce(
        &[&'a str],
        &mut Vec<Option<Result<Option<crate::admin::Record>, String>>>,
        &[usize],
    ),
) -> Vec<Result<Option<crate::admin::Record>, String>> {
    if keys.is_empty() {
        return Vec::new();
    }
    let mut results: Vec<Option<Result<Option<crate::admin::Record>, String>>> =
        vec![None; keys.len()];
    let mut pending = Vec::with_capacity(keys.len());
    let mut non_cacheable_dups: BTreeMap<&'a str, (usize, Vec<usize>)> = BTreeMap::new();
    for (idx, &key) in keys.iter().enumerate() {
        if crate::shell::is_cacheable_kv_key(key) {
            if let Some(cached) = lookup_cacheable(key) {
                results[idx] = Some(Ok(cached));
                continue;
            }
        } else if let Some(cached) = req_memo.get(key) {
            results[idx] = Some(Ok(cached));
            continue;
        } else if let Some((_, dups)) = non_cacheable_dups.get_mut(key) {
            dups.push(idx);
            continue;
        } else {
            non_cacheable_dups.insert(key, (idx, Vec::new()));
        }
        pending.push(idx);
    }
    if !pending.is_empty() {
        fetch_batch(keys, &mut results, &pending);
        for &idx in &pending {
            let key = keys[idx];
            if !crate::shell::is_cacheable_kv_key(key) {
                if let Some(Ok(record)) = &results[idx] {
                    req_memo.insert(key, record.clone());
                }
            }
        }
        for (first_idx, dups) in non_cacheable_dups.into_values() {
            if !dups.is_empty() {
                let value = results[first_idx].clone();
                for dup_idx in dups {
                    results[dup_idx] = value.clone();
                }
            }
        }
    }
    results
        .into_iter()
        .map(|slot| slot.unwrap_or_else(|| Err("admin_state_lookup_failed".into())))
        .collect()
}

#[derive(Clone, Default)]
pub struct CacheOpsCounters {
    ops: Rc<std::cell::Cell<u32>>,
    lookups: Rc<std::cell::Cell<u32>>,
    replaces: Rc<std::cell::Cell<u32>>,
}

impl CacheOpsCounters {
    fn charge(&self, kind: &std::cell::Cell<u32>) -> bool {
        let used = self.ops.get();
        if used >= crate::shell::CACHE_OP_BUDGET {
            return false;
        }
        self.ops.set(used.saturating_add(1));
        kind.set(kind.get().saturating_add(1));
        true
    }

    pub fn charge_lookup(&self) -> bool {
        self.charge(&self.lookups)
    }

    pub fn charge_replace(&self) -> bool {
        self.charge(&self.replaces)
    }
}

pub struct FastlyRuntime {
    config: Option<ConfigStore>,
    secrets: SecretStore,
    kv: Option<KVStore>,
    pub(crate) budget: crate::admin::BackendBudget,
    config_cache: RefCell<BTreeMap<String, Option<String>>>,
    config_bundle_loaded: std::cell::Cell<bool>,
    secret_cache: RefCell<BTreeMap<String, Option<String>>>,
    secret_presence: RefCell<Option<BTreeSet<String>>>,
    secret_reads: std::cell::Cell<u32>,
    bundle_loaded: std::cell::Cell<bool>,
    bundle_from_edge: std::cell::Cell<bool>,
    bundle_map: RefCell<BTreeMap<String, String>>,
    kv_cache: RefCell<BTreeMap<String, Option<crate::admin::Record>>>,
    req_kv_memo: ReqKvMemo,
    kv_coord_mem: RefCell<BTreeMap<String, Option<KvCoordState>>>,
    admin_writes: RefCell<BTreeMap<String, u64>>,
    usage: crate::telemetry::usage::UsageAgg,
    api_log: crate::telemetry::api::ApiLog,
    cache_ops: Rc<std::cell::Cell<u32>>,
    kv_ops: Rc<std::cell::Cell<u32>>,
    kv_class_a: std::cell::Cell<u32>,
    kv_class_b: std::cell::Cell<u32>,
    cache_lookups: Rc<std::cell::Cell<u32>>,
    cache_replaces: Rc<std::cell::Cell<u32>>,
    purges: std::cell::Cell<u32>,
    worker_sent: std::cell::Cell<u32>,
    /// Speculative CDN reads sent by [`Runtime::admin_cdn_get_many`] whose answers are not read
    /// yet, by `<service>/<key>`, with their send time and the response limit reserved.
    unread: RefCell<BTreeMap<String, (Instant, fastly::http::request::PendingRequest, usize)>>,
}

impl FastlyRuntime {
    pub fn backend_budget(&self) -> crate::admin::BackendBudget {
        self.budget.clone()
    }
    pub fn kv_ops_counter(&self) -> Rc<std::cell::Cell<u32>> {
        self.kv_ops.clone()
    }
    pub fn cache_ops_counters(&self) -> CacheOpsCounters {
        CacheOpsCounters {
            ops: self.cache_ops.clone(),
            lookups: self.cache_lookups.clone(),
            replaces: self.cache_replaces.clone(),
        }
    }
    pub fn open() -> Result<Self, String> {
        let secrets = SecretStore::open("fla_secrets").map_err(|_| "secret_store_unavailable")?;
        let config = match ConfigStore::try_open("fla_config") {
            Ok(store) => Some(store),
            Err(_) => {
                println!(
                    "{}",
                    json!({"event":"store.open.error","store":"Config","level":"error"})
                );
                None
            }
        };
        let kv = KVStore::open("fla_state").map_err(|_| "kv_store_unavailable")?;
        Ok(Self {
            config,
            secrets,
            kv,
            budget: crate::admin::BackendBudget::default(),
            config_cache: RefCell::new(BTreeMap::new()),
            config_bundle_loaded: Default::default(),
            secret_cache: RefCell::new(BTreeMap::new()),
            secret_presence: RefCell::new(None),
            secret_reads: Default::default(),
            bundle_loaded: Default::default(),
            bundle_from_edge: Default::default(),
            bundle_map: RefCell::new(BTreeMap::new()),
            kv_cache: RefCell::new(BTreeMap::new()),
            req_kv_memo: ReqKvMemo::default(),
            kv_coord_mem: RefCell::new(BTreeMap::new()),
            admin_writes: RefCell::new(BTreeMap::new()),
            usage: Default::default(),
            api_log: Default::default(),
            cache_ops: Default::default(),
            kv_ops: Default::default(),
            kv_class_a: Default::default(),
            kv_class_b: Default::default(),
            cache_lookups: Default::default(),
            cache_replaces: Default::default(),
            purges: Default::default(),
            worker_sent: Default::default(),
            unread: Default::default(),
        })
    }

    fn ensure_config_bundle_loaded(&self) -> Result<(), String> {
        if self.config_bundle_loaded.get() {
            return Ok(());
        }
        self.config_bundle_loaded.set(true);
        let Some(store) = &self.config else {
            return Ok(());
        };
        if let Some(raw) = store
            .try_get(CONFIG_BUNDLE_KEY)
            .map_err(|_| String::from("config_lookup_failed"))?
        {
            crate::setup::cache_config_bundle(&mut self.config_cache.borrow_mut(), &raw);
        }
        Ok(())
    }

    fn read_raw_secret(&self, name: &str) -> Result<Option<String>, String> {
        let used = self.secret_reads.get();
        if used >= MAX_RAW_SECRET_READS {
            return Err("secret_read_budget_exhausted".into());
        }
        self.secret_reads.set(used + 1);
        self.secrets
            .try_get(name)
            .map_err(|_| "secret_lookup_failed")?
            .map(|value| {
                String::from_utf8(value.plaintext().to_vec())
                    .map_err(|_| String::from("secret_encoding_invalid"))
            })
            .transpose()
    }

    fn ensure_secret_bundle_loaded(&self) -> Result<(), String> {
        if self.bundle_loaded.get() {
            return Ok(());
        }
        self.bundle_loaded.set(true);
        if let Some(raw) = self.read_raw_secret(SECRET_BUNDLE_KEY)? {
            if let Ok(map) = serde_json::from_str::<BTreeMap<String, String>>(&raw) {
                self.bundle_from_edge.set(true);
                *self.bundle_map.borrow_mut() = map;
            }
        }
        Ok(())
    }

    fn charge_cache_op(&self) -> Result<(), CoreCacheError> {
        let used = self.cache_ops.get();
        if used >= crate::shell::CACHE_OP_BUDGET {
            return Err(CoreCacheError::Failed("cache_op_budget_exhausted".into()));
        }
        self.cache_ops.set(used + 1);
        Ok(())
    }

    fn charge_kv_op(&self, is_class_a: bool) -> Result<(), String> {
        let used = self.kv_ops.get();
        if used >= crate::shell::KV_OP_BUDGET {
            return Err("kv_op_budget_exhausted".into());
        }
        self.kv_ops.set(used.saturating_add(1));
        self.record_kv_class(is_class_a);
        Ok(())
    }

    fn record_kv_class(&self, is_class_a: bool) {
        let counter = if is_class_a {
            &self.kv_class_a
        } else {
            &self.kv_class_b
        };
        counter.set(counter.get().saturating_add(1));
    }

    fn charge_kv_class_a(&self) -> Result<(), String> {
        self.charge_kv_op(true)
    }

    fn charge_kv_class_b(&self) -> Result<(), String> {
        self.charge_kv_op(false)
    }

    fn is_cacheable_kv_key(key: &str) -> bool {
        crate::shell::is_cacheable_kv_key(key)
    }

    fn is_coordinated_kv_key(key: &str) -> bool {
        !Self::is_cacheable_kv_key(key)
            && !key.starts_with("ingest:deleteq:")
            && !key.starts_with("ingest:quarantine:")
    }

    fn kv_coord_cache_key(key: &str) -> String {
        format!("fla:kvcoord:v1:{key}")
    }

    fn kv_coord_get(&self, key: &str) -> Option<KvCoordState> {
        if !Self::is_coordinated_kv_key(key) {
            return None;
        }
        if let Some(cached) = self.kv_coord_mem.borrow().get(key).cloned() {
            return cached;
        }
        if !kv_coord_cache_allowed(self.cache_ops.get()) {
            return None;
        }
        let cache_key = Self::kv_coord_cache_key(key);
        let (body, meta) = match self.core_cache_lookup(&cache_key) {
            Ok(Some(entry)) => entry,
            Ok(None) => {
                self.kv_coord_mem.borrow_mut().insert(key.to_owned(), None);
                return None;
            }
            Err(_) => return None,
        };
        if meta != b"coord" {
            self.kv_coord_mem.borrow_mut().insert(key.to_owned(), None);
            return None;
        }
        let Ok(state) = serde_json::from_slice::<KvCoordState>(&body) else {
            self.kv_coord_mem.borrow_mut().insert(key.to_owned(), None);
            return None;
        };
        self.kv_coord_mem
            .borrow_mut()
            .insert(key.to_owned(), Some(state.clone()));
        Some(state)
    }

    fn kv_coord_put(&self, key: &str, state: &KvCoordState) {
        if !Self::is_coordinated_kv_key(key) {
            return;
        }
        self.kv_coord_mem
            .borrow_mut()
            .insert(key.to_owned(), Some(state.clone()));
        if !kv_coord_cache_allowed(self.cache_ops.get()) {
            return;
        }
        let Ok(body) = serde_json::to_vec(state) else {
            return;
        };
        let cache_key = Self::kv_coord_cache_key(key);
        let _ = self.core_cache_put(
            &cache_key,
            &["fla-kvcoord"],
            std::time::Duration::from_secs(600),
            body,
            b"coord".to_vec(),
        );
    }

    fn kv_rest_token(&self) -> Option<String> {
        if let Ok(Some(token)) = self
            .secret("fastly_token")
            .map(|opt| opt.filter(|t| !t.is_empty()))
        {
            return Some(token);
        }
        self.bundle_map
            .borrow()
            .iter()
            .find(|(k, v)| k.starts_with("fastly_token.") && !v.is_empty())
            .map(|(_, v)| v.clone())
    }

    fn kv_core_cache_key(key: &str) -> String {
        format!("fla:kvcache:v1:{key}")
    }

    fn kv_core_cache_get(&self, key: &str) -> Option<Option<crate::admin::Record>> {
        if self.cache_ops.get() + 8 >= crate::shell::CACHE_OP_BUDGET {
            return None;
        }
        let cache_key = Self::kv_core_cache_key(key);
        let Ok(Some((body, meta))) = self.core_cache_lookup(&cache_key) else {
            return None;
        };
        if meta == b"miss" {
            return Some(None);
        }
        if meta != b"hit" {
            return None;
        }
        serde_json::from_slice(&body).ok().map(Some)
    }

    fn kv_core_cache_purge_tag(key: &str) -> Option<String> {
        crate::shell::kv_core_cache_purge_tag(key)
    }

    fn kv_core_cache_put(&self, key: &str, record: Option<&crate::admin::Record>) {
        if self.cache_ops.get() + 8 >= crate::shell::CACHE_OP_BUDGET {
            return;
        }
        let (body, meta) = match record {
            Some(record) => {
                let Ok(body) = serde_json::to_vec(record) else {
                    return;
                };
                (body, b"hit".to_vec())
            }
            None => (Vec::new(), b"miss".to_vec()),
        };
        let cache_key = Self::kv_core_cache_key(key);
        let extra_tag = Self::kv_core_cache_purge_tag(key);
        let tags: [&str; 2];
        let surrogate_keys: &[&str] = if let Some(ref tag) = extra_tag {
            tags = ["fla-kvcache", tag.as_str()];
            &tags
        } else {
            &["fla-kvcache"]
        };
        let _ = self.core_cache_put(
            &cache_key,
            surrogate_keys,
            std::time::Duration::from_secs(crate::shell::KV_READ_CACHE_TTL_S),
            body,
            meta,
        );
    }

    fn kv_core_cache_invalidate(&self, key: &str) {
        self.kv_cache.borrow_mut().remove(key);
        self.req_kv_memo.invalidate(key);
        if !Self::is_cacheable_kv_key(key)
            || self.cache_ops.get() + 8 >= crate::shell::CACHE_OP_BUDGET
        {
            return;
        }
        let cache_key = Self::kv_core_cache_key(key);
        let _ = self.core_cache_put(
            &cache_key,
            &["fla-kvcache"],
            std::time::Duration::from_secs(5),
            Vec::new(),
            b"gone".to_vec(),
        );
        if let Some(tag) = Self::kv_core_cache_purge_tag(key) {
            let _ = self.core_cache_purge(&tag);
        }
    }

    fn required(&self, key: &str) -> Result<String, String> {
        self.config(key)?
            .filter(|value| !value.is_empty())
            .ok_or_else(|| format!("missing_config:{key}"))
    }

    /// The clock's last tick: the IAD schedule record's effective seen timestamp on the shield,
    /// else the durable last run, and whether it came from the record.
    fn read_tick(&self) -> (Option<u64>, bool) {
        if let Some(seen) = crate::admin::schedule::check_seen(self) {
            return (Some(seen), true);
        }
        let durable = self
            .admin_get("cron:state")
            .ok()
            .flatten()
            .and_then(|record| record.value["last_tick"].as_u64());
        (durable, false)
    }

    fn admin_get_fresh_with_local(
        &self,
        key: &str,
        token: &str,
        prefetched_local: Option<Option<crate::admin::Record>>,
    ) -> Result<Option<crate::admin::Record>, String> {
        self.req_kv_memo.invalidate(key);
        self.budget.charge()?;
        self.kv_ops.set(self.kv_ops.get().saturating_add(1));
        self.record_kv_class(false);
        let store = self.required("kv_store_id")?;
        let coordinated = Self::is_coordinated_kv_key(key);
        let coord = coordinated.then(|| self.kv_coord_get(key)).flatten();
        let compact = crate::admin::transport::is_compaction_state(key);
        // The API can keep serving the rejected generation despite no-cache.
        // Start with the alternate escaped path on recovery, and probe remaining path variants
        // if an alternate returns 404 or a coordinated GET returns a known-dead generation.
        let alternate =
            crate::admin::transport::should_use_alternate_kv_path(coordinated, coord.as_ref());
        let variants = crate::admin::transport::kv_rest_path_variants(key, alternate);
        let (first_variant, first_encoded) = &variants[0];
        let path = format!("/resources/stores/kv/{store}/keys/{first_encoded}");
        let parse_gen = |resp: &fastly::Response| -> Option<String> {
            resp.get_header_str("generation")
                .and_then(|raw| raw.parse::<u64>().ok())
                .map(|n| n.to_string())
        };
        let started = Instant::now();
        let mut response = bounded_send_with_timeout(
            Request::get(format!("https://api.fastly.com{path}"))
                .with_header("fastly-key", token)
                .with_header("cache-control", "no-cache, no-store, max-age=0")
                .with_header("pragma", "no-cache")
                .with_pass(true),
            "api_fastly",
            STATE_CONFIRMATION_TIMEOUT,
        )?;
        let mut status = response.get_status().as_u16();
        let first_gen = parse_gen(&response);
        let first_is_dead = first_gen
            .as_deref()
            .filter(|_| status == 200 && coordinated)
            .map(|g| coord.as_ref().is_some_and(|c| c.is_dead(g)));
        let expected_ts = self.admin_writes.borrow().get(key).copied();
        self.admin_event(json!({
            "event": "admin.state.confirm",
            "alternate_path": *first_variant == "alternate",
            "path_variant": *first_variant,
            "is_dead": first_is_dead,
            "level": if status == 200 { "info" } else { "error" },
            "status": status,
            "duration_ms": started.elapsed().as_millis(),
            "coordination_key": coordination_key_label(key),
            "generation": response.get_header_str("generation"),
            "expected_written_ms": expected_ts,
            "api_cache": response.get_header_str("x-cache"),
            "api_pop": response.get_header_str("x-served-by"),
            "runtime_service_id": std::env::var("FASTLY_SERVICE_ID").ok(),
            "runtime_service_version": std::env::var("FASTLY_SERVICE_VERSION").ok(),
        }));
        let min_expected_ts = expected_ts
            .into_iter()
            .chain(coord.as_ref().map(|c| c.last_write_ms).filter(|&ts| ts > 0))
            .max();
        let has_prefetched_local = prefetched_local.is_some();
        let mut local_slot = prefetched_local;
        let mut read_local_kv = || -> Option<crate::admin::Record> {
            if let Some(prefetched) = local_slot.take() {
                return prefetched;
            }
            let kv = self.kv.as_ref()?;
            if self.charge_kv_class_b().is_err() {
                return None;
            }
            let mut local = kv.lookup(key).ok()?;
            let generation = local.current_generation().to_string();
            let value = bounded_json_with_limit(local.take_body(), KV_VALUE_MAX_BYTES).ok()?;
            Some(crate::admin::Record { generation, value })
        };
        let mut have_200 = status == 200 && first_gen.is_some();
        let mut retry_reason = if status == 404 && alternate {
            Some("alternate_404")
        } else if first_gen.as_deref().is_some_and(|g| {
            crate::admin::transport::should_retry_kv_rest_on_dead_gen(
                coordinated,
                coord.as_ref(),
                status,
                g,
            )
        }) {
            Some("dead_generation")
        } else {
            None
        };
        if let Some(mut reason) = retry_reason.take() {
            for (variant_label, variant_encoded) in variants.iter().skip(1) {
                if self.budget.remaining() <= 1 {
                    break;
                }
                let retry_path = format!("/resources/stores/kv/{store}/keys/{variant_encoded}");
                let retry_started = Instant::now();
                self.budget.charge()?;
                self.kv_ops.set(self.kv_ops.get().saturating_add(1));
                self.record_kv_class(false);
                let retry_resp = match bounded_send_with_timeout(
                    Request::get(format!("https://api.fastly.com{retry_path}"))
                        .with_header("fastly-key", token)
                        .with_header("cache-control", "no-cache, no-store, max-age=0")
                        .with_header("pragma", "no-cache")
                        .with_pass(true),
                    "api_fastly",
                    STATE_CONFIRMATION_TIMEOUT,
                ) {
                    Ok(resp) => resp,
                    Err(err) if have_200 => {
                        let mut event = json!({
                            "event": "admin.state.confirm",
                            "alternate_path": *variant_label == "alternate",
                            "path_variant": *variant_label,
                            "is_dead": Value::Null,
                            "level": "warn",
                            "status": Value::Null,
                            "error": err,
                            "duration_ms": retry_started.elapsed().as_millis(),
                            "coordination_key": coordination_key_label(key),
                            "expected_written_ms": expected_ts,
                            "runtime_service_id": std::env::var("FASTLY_SERVICE_ID").ok(),
                            "runtime_service_version": std::env::var("FASTLY_SERVICE_VERSION").ok(),
                        });
                        if reason == "dead_generation" {
                            event["retry_after_dead_generation"] = json!(true);
                        } else {
                            event["retry_after_alternate_404"] = json!(true);
                        }
                        self.admin_event(event);
                        break;
                    }
                    Err(err) => return Err(err),
                };
                let retry_status = retry_resp.get_status().as_u16();
                let retry_gen = parse_gen(&retry_resp);
                let retry_is_dead = retry_gen
                    .as_deref()
                    .filter(|_| retry_status == 200 && coordinated)
                    .map(|g| coord.as_ref().is_some_and(|c| c.is_dead(g)));
                let mut event = json!({
                    "event": "admin.state.confirm",
                    "alternate_path": *variant_label == "alternate",
                    "path_variant": *variant_label,
                    "is_dead": retry_is_dead,
                    "level": if retry_status == 200 { "info" } else { "error" },
                    "status": retry_status,
                    "duration_ms": retry_started.elapsed().as_millis(),
                    "coordination_key": coordination_key_label(key),
                    "generation": retry_resp.get_header_str("generation"),
                    "expected_written_ms": expected_ts,
                    "api_cache": retry_resp.get_header_str("x-cache"),
                    "api_pop": retry_resp.get_header_str("x-served-by"),
                    "runtime_service_id": std::env::var("FASTLY_SERVICE_ID").ok(),
                    "runtime_service_version": std::env::var("FASTLY_SERVICE_VERSION").ok(),
                });
                if reason == "dead_generation" {
                    event["retry_after_dead_generation"] = json!(true);
                } else {
                    event["retry_after_alternate_404"] = json!(true);
                }
                self.admin_event(event);
                if retry_status == 200 {
                    let Some(ref g) = retry_gen else {
                        if !have_200 {
                            response = retry_resp;
                            status = 200;
                            break;
                        }
                        continue;
                    };
                    let retry_dead = crate::admin::transport::should_retry_kv_rest_on_dead_gen(
                        coordinated,
                        coord.as_ref(),
                        retry_status,
                        g,
                    );
                    if !retry_dead {
                        response = retry_resp;
                        status = 200;
                        break;
                    }
                    if !have_200 {
                        response = retry_resp;
                        status = 200;
                        have_200 = true;
                    }
                    reason = "dead_generation";
                } else if retry_status == 404 {
                    continue;
                } else if have_200 {
                    break;
                } else {
                    return Err("admin_state_confirmation_rejected".into());
                }
            }
            if status == 404 && alternate && (compact || coordinated) {
                return Err("admin_state_confirmation_stale".into());
            }
        }
        if status == 404 {
            if let Some(record) = min_expected_ts.and_then(|expected| {
                read_local_kv().filter(|r| {
                    r.value["_kv_written_ms"]
                        .as_u64()
                        .is_some_and(|ts| ts >= expected)
                })
            }) {
                if coordinated
                    && coord
                        .as_ref()
                        .is_some_and(|c| c.is_dead(&record.generation))
                {
                    return Err("admin_state_confirmation_stale".into());
                }
                if Self::is_cacheable_kv_key(key) {
                    self.kv_cache
                        .borrow_mut()
                        .insert(key.into(), Some(record.clone()));
                    self.kv_core_cache_put(key, Some(&record));
                }
                return Ok(Some(record));
            }
            if expected_ts.is_none() && Self::is_cacheable_kv_key(key) {
                self.kv_cache.borrow_mut().insert(key.into(), None);
                self.kv_core_cache_put(key, None);
            }
            return Ok(None);
        }
        if status != 200 {
            return Err("admin_state_confirmation_rejected".into());
        }
        let generation = response
            .get_header_str("generation")
            .ok_or("admin_state_generation_missing")?
            .parse::<u64>()
            .map_err(|_| "admin_state_generation_invalid")?
            .to_string();
        let value = bounded_json_with_limit(response.take_body(), KV_VALUE_MAX_BYTES)?;
        let api_record = crate::admin::Record { generation, value };
        if coordinated {
            // Compare the KV REST API response against Compute's local KVStore lookup and pick
            // whichever carries the newer `_kv_written_ms` (or escapes a known dead generation).
            // Reject confirmation if every available candidate is already known to be dead.
            let local_record = if !has_prefetched_local
                && crate::shell::can_skip_local_kv_lookup(
                    expected_ts,
                    min_expected_ts,
                    &api_record,
                    coord.as_ref(),
                ) {
                None
            } else {
                read_local_kv()
            };
            if compact {
                return Ok(Some(crate::admin::transport::confirm_compaction_record_at(
                    api_record,
                    local_record,
                    coord.as_ref(),
                    compute_common::runtime::now_ms(),
                )?));
            }
            if crate::admin::transport::is_cron_state(key) {
                return Ok(Some(crate::admin::transport::confirm_cron_record_at(
                    api_record,
                    local_record,
                    coord.as_ref(),
                    compute_common::runtime::now_ms(),
                )?));
            }
            let record = crate::admin::transport::confirm_coordinated_record(
                api_record,
                local_record,
                coord.as_ref(),
            )?;
            return Ok(Some(record));
        }
        if min_expected_ts.is_some_and(|expected| {
            api_record.value["_kv_written_ms"]
                .as_u64()
                .is_none_or(|ts| ts < expected)
        }) {
            if let Some(record) = min_expected_ts.and_then(|expected| {
                read_local_kv().filter(|r| {
                    r.value["_kv_written_ms"]
                        .as_u64()
                        .is_some_and(|ts| ts >= expected)
                })
            }) {
                if Self::is_cacheable_kv_key(key) {
                    self.kv_cache
                        .borrow_mut()
                        .insert(key.into(), Some(record.clone()));
                    self.kv_core_cache_put(key, Some(&record));
                }
                return Ok(Some(record));
            }
            return Ok(Some(api_record));
        }
        if Self::is_cacheable_kv_key(key) {
            self.kv_cache
                .borrow_mut()
                .insert(key.into(), Some(api_record.clone()));
            self.kv_core_cache_put(key, Some(&api_record));
        }
        Ok(Some(api_record))
    }

    fn admin_cas_fresh(
        &self,
        key: &str,
        generation: u64,
        body: &str,
        token: &str,
    ) -> Result<Option<Option<String>>, String> {
        let store = self.required("kv_store_id")?;
        let path = format!(
            "/resources/stores/kv/{store}/keys/{}",
            crate::admin::transport::encode_kv_key(key)
        );
        let url = format!("https://api.fastly.com{path}");
        for rest_attempt in 0..2 {
            if rest_attempt > 0 {
                std::thread::sleep(std::time::Duration::from_millis(1_100));
            }
            self.budget.charge()?;
            self.kv_ops.set(self.kv_ops.get().saturating_add(1));
            self.record_kv_class(true);
            let started = Instant::now();
            let response = bounded_send_with_timeout(
                Request::put(&url)
                    .with_header("fastly-key", token)
                    .with_header("if-generation-match", generation.to_string())
                    .with_header("content-type", "application/octet-stream")
                    .with_header("cache-control", "no-cache")
                    .with_body(body.as_bytes().to_vec()),
                "api_fastly",
                STATE_CAS_TIMEOUT,
            )?;
            let status = response.get_status().as_u16();
            let gen_hdr = response.get_header_str("generation").map(str::to_owned);
            self.admin_event(json!({
                "event": "admin.state.cas_confirm",
                "level": if (200..300).contains(&status) || status == 412 {
                    "info"
                } else if status == 429 {
                    "warn"
                } else {
                    "error"
                },
                "status": status,
                "attempt": rest_attempt + 1,
                "duration_ms": started.elapsed().as_millis(),
                "coordination_key": coordination_key_label(key),
                "if_generation_match": generation.to_string(),
                "generation": gen_hdr,
                "has_generation": gen_hdr.is_some(),
                "api_cache": response.get_header_str("x-cache"),
                "api_pop": response.get_header_str("x-served-by"),
                "runtime_service_id": std::env::var("FASTLY_SERVICE_ID").ok(),
                "runtime_service_version": std::env::var("FASTLY_SERVICE_VERSION").ok(),
            }));
            match classify_kv_rest_cas(status, gen_hdr.as_deref()) {
                Ok(KvRestCasOutcome::Committed {
                    generation: new_gen,
                }) => return Ok(Some(new_gen)),
                Ok(KvRestCasOutcome::PreconditionFailed) => return Ok(None),
                Ok(KvRestCasOutcome::RateLimited)
                    if rest_attempt == 0 && self.budget.remaining() > 0 =>
                {
                    continue;
                }
                Ok(KvRestCasOutcome::RateLimited) => {
                    return Err("admin_state_cas_rate_limited".into());
                }
                Err(err) => return Err(format!("{err}_{status}")),
            }
        }
        Err("admin_state_cas_confirm_failed".into())
    }

    fn build_admin_api_request(input: &crate::admin::ApiRequest<'_>) -> Result<Request, String> {
        if !input.path.starts_with('/')
            || input.path.contains("..")
            || input.path.contains(['\r', '\n', '?'])
            || input.query.contains(['\r', '\n', '#', ' ', '?'])
        {
            return Err("api_path_invalid".into());
        }
        let url = if input.query.is_empty() {
            format!("https://api.fastly.com{}", input.path)
        } else {
            format!("https://api.fastly.com{}?{}", input.path, input.query)
        };
        let mut request = Request::new(input.method, url)
            .with_header("fastly-key", input.token)
            .with_header("accept", "application/json")
            .with_header("cache-control", "no-cache");
        if let Some(ref body) = input.body {
            if input.path.starts_with("/resources/")
                && !input.path.starts_with("/resources/stores/config/")
            {
                request = request
                    .with_header("content-type", "application/json")
                    .with_body(body.to_string());
            } else {
                let mut form = url::form_urlencoded::Serializer::new(String::new());
                for (key, value) in body.as_object().ok_or("invalid_api_body")? {
                    if value.is_null() {
                        continue;
                    }
                    form.append_pair(
                        key,
                        value
                            .as_str()
                            .map(str::to_owned)
                            .unwrap_or_else(|| value.to_string())
                            .as_str(),
                    );
                }
                request = request
                    .with_header("content-type", "application/x-www-form-urlencoded")
                    .with_body(form.finish());
            }
        }
        Ok(request)
    }

    fn send_admin_api_many(
        &self,
        requests: Vec<crate::admin::ApiRequest<'_>>,
    ) -> Vec<Result<crate::admin::ApiResponse, String>> {
        let mut results: Vec<Option<Result<crate::admin::ApiResponse, String>>> =
            std::iter::repeat_with(|| None)
                .take(requests.len())
                .collect();
        let mut meta = Vec::with_capacity(requests.len());
        let mut pending = Vec::new();
        for (index, input) in requests.into_iter().enumerate() {
            let started = Instant::now();
            let timeout = input.timeout.min(FASTLY_API_TIMEOUT);
            let method = input.method;
            let path = input.path.to_owned();
            let token = input.token.to_owned();
            let mut stage = "budget";
            let sent: Result<_, String> = (|| {
                if timeout.is_zero() {
                    return Err("backend_deadline".into());
                }
                self.budget.charge()?;
                if method == "POST" && path.contains("/purge/") {
                    self.purges.set(self.purges.get().saturating_add(1));
                }
                stage = "request";
                let request = Self::build_admin_api_request(&input)?;
                stage = "headers";
                request
                    .with_pass(true)
                    .send_async("api_fastly")
                    .map_err(|error| send_error_category(&error, "backend_send_failed").into())
            })();
            match sent {
                Ok(req) => pending.push((index, req, started, timeout)),
                Err(err) => {
                    self.api_log.record(
                        method,
                        &path,
                        None,
                        started.elapsed().as_millis() as u64,
                        Some(&err),
                        &token,
                    );
                    println!(
                        "{}",
                        json!({"event":"admin.external.call","level":"error","method":method,"resource":api_resource(&path),"status":Value::Null,"stage":stage,"error":err,"timeout_ms":timeout.as_millis(),"duration_ms":started.elapsed().as_millis()})
                    );
                    results[index] = Some(Err(err));
                }
            }
            meta.push((method, path, token, started, timeout));
        }

        while !pending.is_empty() {
            let mut waiting = Vec::new();
            let mut min_wait = std::time::Duration::from_millis(10);
            for (index, req, started, timeout) in pending {
                let (method, ref path, ref token, _, _) = meta[index];
                if started.elapsed() >= timeout {
                    let err = String::from("backend_deadline");
                    self.api_log.record(
                        method,
                        path,
                        None,
                        started.elapsed().as_millis() as u64,
                        Some(&err),
                        token,
                    );
                    println!(
                        "{}",
                        json!({"event":"admin.external.call","level":"error","method":method,"resource":api_resource(path),"status":Value::Null,"stage":"headers","error":err,"timeout_ms":timeout.as_millis(),"duration_ms":started.elapsed().as_millis()})
                    );
                    results[index] = Some(Err(err));
                    continue;
                }
                match req.poll() {
                    fastly::http::request::PollResult::Done(done) => {
                        let mut stage = "headers";
                        let mut status = None;
                        let result: Result<_, String> = done
                            .map_err(|error| {
                                send_error_category(&error, "backend_poll_failed").into()
                            })
                            .and_then(|mut response| {
                                let response_status = response.get_status().as_u16();
                                status = Some(response_status);
                                let retry_after = crate::admin::transport::parse_retry_after(
                                    response.get_header_str("retry-after"),
                                );
                                stage = "body";
                                let value = if (200..300).contains(&response_status) {
                                    bounded_json(response.take_body())?
                                } else {
                                    Value::Null
                                };
                                if started.elapsed() >= timeout {
                                    return Err("backend_deadline".into());
                                }
                                Ok(crate::admin::ApiResponse {
                                    status: response_status,
                                    body: value,
                                    retry_after,
                                })
                            });
                        self.api_log.record(
                            method,
                            path,
                            status,
                            started.elapsed().as_millis() as u64,
                            result.as_ref().err().map(String::as_str),
                            token,
                        );
                        println!(
                            "{}",
                            json!({"event":"admin.external.call","level":if result.is_err() {"error"} else {"info"},"method":method,"resource":api_resource(path),"status":status,"stage":stage,"error":result.as_ref().err(),"timeout_ms":timeout.as_millis(),"duration_ms":started.elapsed().as_millis()})
                        );
                        results[index] = Some(result);
                    }
                    fastly::http::request::PollResult::Pending(req) => {
                        min_wait = min_wait.min(timeout.saturating_sub(started.elapsed()));
                        waiting.push((index, req, started, timeout));
                    }
                }
            }
            pending = waiting;
            if !pending.is_empty() {
                std::thread::sleep(min_wait);
            }
        }

        results
            .into_iter()
            .map(|entry| entry.unwrap_or_else(|| Err(String::from("backend_deadline"))))
            .collect()
    }

    fn raw_admin_api(
        &self,
        input: crate::admin::ApiRequest<'_>,
    ) -> Result<crate::admin::ApiResponse, String> {
        let started = Instant::now();
        let timeout = input.timeout.min(FASTLY_API_TIMEOUT);
        let mut stage = "budget";
        let mut status = None;
        let result: Result<_, String> = (|| {
            self.budget.charge()?;
            if input.method == "POST" && input.path.contains("/purge/") {
                self.purges.set(self.purges.get().saturating_add(1));
            }
            stage = "request";
            let request = Self::build_admin_api_request(&input)?;
            stage = "headers";
            let mut response = bounded_send_with_timeout(
                request,
                "api_fastly",
                timeout.saturating_sub(started.elapsed()),
            )?;
            let response_status = response.get_status().as_u16();
            status = Some(response_status);
            let retry_after =
                crate::admin::transport::parse_retry_after(response.get_header_str("retry-after"));
            stage = "body";
            let value = if (200..300).contains(&response_status) {
                bounded_json(response.take_body())?
            } else {
                Value::Null
            };
            if started.elapsed() >= timeout {
                return Err("backend_deadline".into());
            }
            Ok(crate::admin::ApiResponse {
                status: response_status,
                body: value,
                retry_after,
            })
        })();
        self.api_log.record(
            input.method,
            input.path,
            status,
            started.elapsed().as_millis() as u64,
            result.as_ref().err().map(String::as_str),
            input.token,
        );
        println!(
            "{}",
            json!({"event":"admin.external.call","level":if result.is_err() {"error"} else {"info"},"method":input.method,"resource":api_resource(input.path),"status":status,"stage":stage,"error":result.as_ref().err(),"timeout_ms":timeout.as_millis(),"duration_ms":started.elapsed().as_millis()})
        );
        result
    }

    fn reconcile_secret_bundle(&self, store: &str, token: &str) -> Result<usize, String> {
        if let Some(cfg_store) = &self.config {
            if cfg_store
                .try_get(CONFIG_BUNDLE_KEY)
                .ok()
                .flatten()
                .is_none()
                && self.budget.remaining() > 2
            {
                if let Ok(cfg_id) = self.required("config_store_id") {
                    let mut cfg_map = BTreeMap::new();
                    for &k in crate::setup::CONFIG_KEYS {
                        if let Ok(Some(v)) = self.config(k) {
                            cfg_map.insert(k.to_owned(), v);
                        }
                    }
                    if let Ok(serialized) = serde_json::to_string(&cfg_map) {
                        let cfg_enc = crate::admin::transport::encode(&cfg_id);
                        let _ = self.raw_admin_api(crate::admin::ApiRequest {
                            method: "PUT",
                            path: &format!(
                                "/resources/stores/config/{cfg_enc}/item/{CONFIG_BUNDLE_KEY}"
                            ),
                            query: "",
                            token,
                            body: Some(json!({"item_value": serialized})),
                            timeout: FASTLY_API_TIMEOUT,
                        });
                    }
                }
            }
        }
        self.ensure_secret_bundle_loaded()?;
        let store_enc = crate::admin::transport::encode(store);
        let response = self.raw_admin_api(crate::admin::ApiRequest {
            method: "GET",
            path: &format!("/resources/stores/secret/{store_enc}/secrets"),
            query: "limit=200",
            token,
            body: None,
            timeout: FASTLY_API_TIMEOUT,
        })?;
        if response.status != 200 {
            return Err(format!("secret_store_status_{}", response.status));
        }
        let items = response.body["data"]
            .as_array()
            .ok_or("secret_store_shape")?;
        let names: Vec<String> = items
            .iter()
            .filter_map(|v| v["name"].as_str().map(str::to_owned))
            .collect();
        let standalone: Vec<String> = names
            .iter()
            .filter(|n| n.as_str() != SECRET_BUNDLE_KEY)
            .cloned()
            .collect();
        if standalone.is_empty() && names.iter().any(|n| n == SECRET_BUNDLE_KEY) {
            return Ok(1);
        }
        let crate::setup::SecretBundlePlan { desired, cleanup } =
            crate::setup::secret_bundle_plan(&self.bundle_map.borrow(), &standalone, |name| {
                if self.secret_reads.get() < MAX_RAW_SECRET_READS {
                    self.read_raw_secret(name)
                } else {
                    Ok(None)
                }
            })?;
        if desired.is_empty() {
            return Ok(names.len());
        }
        if !self.bundle_from_edge.get() || *self.bundle_map.borrow() != desired {
            if self.budget.remaining() > 1 {
                let serialized =
                    serde_json::to_string(&desired).map_err(|_| "secret_bundle_encode_failed")?;
                let b64 = base64::engine::general_purpose::STANDARD.encode(serialized.as_bytes());
                let put_resp = self.raw_admin_api(crate::admin::ApiRequest {
                    method: "PUT",
                    path: &format!("/resources/stores/secret/{store_enc}/secrets"),
                    query: "",
                    token,
                    body: Some(json!({"name": SECRET_BUNDLE_KEY, "secret": b64})),
                    timeout: FASTLY_API_TIMEOUT,
                })?;
                if (200..300).contains(&put_resp.status) {
                    *self.bundle_map.borrow_mut() = desired;
                    if !names.iter().any(|n| n == SECRET_BUNDLE_KEY) {
                        return Ok(names.len() + 1);
                    }
                }
            }
            return Ok(names.len());
        }
        let mut remaining_count = names.len();
        for name in cleanup {
            if self.budget.remaining() <= 1 {
                break;
            }
            let del = self.raw_admin_api(crate::admin::ApiRequest {
                method: "DELETE",
                path: &format!(
                    "/resources/stores/secret/{store_enc}/secrets/{}",
                    crate::admin::transport::encode(name)
                ),
                query: "",
                token,
                body: None,
                timeout: FASTLY_API_TIMEOUT,
            })?;
            if (200..300).contains(&del.status) || del.status == 404 {
                remaining_count = remaining_count.saturating_sub(1);
            }
        }
        Ok(remaining_count)
    }

    fn finish_cas_precondition_failed(
        &self,
        kv: &fastly::kv_store::KVStore,
        key: &str,
        g_str: &str,
        value: &Value,
        coord: Option<crate::admin::transport::KvCoordState>,
        rest_err: Option<String>,
    ) -> Result<(bool, Option<String>), String> {
        use fastly::kv_store::InsertMode;
        let now_ms = compute_common::runtime::now_ms();
        let is_cron = crate::admin::transport::is_cron_state(key);
        let dead_since = coord
            .as_ref()
            .filter(|c| {
                c.dead_generation.as_deref() == Some(g_str) || (is_cron && c.is_dead(g_str))
            })
            .map(|c| c.dead_since_ms)
            .unwrap_or(0);
        let dead_gen = coord.as_ref().and_then(|c| {
            if is_cron && c.is_dead(g_str) {
                Some(g_str)
            } else {
                c.dead_generation.as_deref()
            }
        });
        if crate::admin::transport::allow_stale_pop_overwrite(
            key,
            coord.as_ref().and_then(|c| c.last_written_value.as_ref()),
            value,
            dead_gen,
            dead_since,
            g_str,
            now_ms,
        ) && self.kv_ops.get() < crate::shell::KV_OP_BUDGET
        {
            std::thread::sleep(std::time::Duration::from_millis(1_100));
            self.charge_kv_class_a()?;
            let heal_ts = compute_common::runtime::now_ms();
            let mut heal_val = if is_cron {
                match coord.as_ref().and_then(|c| c.last_written_value.as_ref()) {
                    Some(last) => crate::admin::transport::merge_cron_state_values(last, value),
                    None => value.clone(),
                }
            } else {
                value.clone()
            };
            heal_val["_kv_written_ms"] = heal_ts.into();
            if kv
                .build_insert()
                .mode(InsertMode::Overwrite)
                .execute(key, heal_val.to_string())
                .is_ok()
            {
                self.admin_writes.borrow_mut().insert(key.into(), heal_ts);
                let mut state = coord.unwrap_or_default();
                state.record_local_commit(heal_ts, heal_val);
                self.kv_coord_put(key, &state);
                self.admin_event(json!({
                    "event": "admin.state.healed_stale_pop_cache",
                    "level": "warn",
                    "coordination_key": key,
                    "dead_generation": g_str,
                    "dead_age_ms": heal_ts.saturating_sub(dead_since),
                    "runtime_service_id": std::env::var("FASTLY_SERVICE_ID").ok(),
                    "runtime_service_version": std::env::var("FASTLY_SERVICE_VERSION").ok(),
                }));
                return Ok((true, None));
            }
        }
        if let Some(err) = rest_err {
            return Err(err);
        }
        let mut state = coord.unwrap_or_default();
        if state.record_dead(g_str, now_ms) {
            self.kv_coord_put(key, &state);
        }
        self.admin_event(json!({
            "event": "admin.state.cas_conflict",
            "level": "warn",
            "coordination_key": coordination_key_label(key),
            "dead_generation": g_str,
            "rest_err": Value::Null,
            "runtime_service_id": std::env::var("FASTLY_SERVICE_ID").ok(),
            "runtime_service_version": std::env::var("FASTLY_SERVICE_VERSION").ok(),
        }));
        Ok((false, None))
    }
}

impl SetupStores for FastlyRuntime {
    fn config_present(&self, name: &str) -> Result<bool, String> {
        Ok(self.config(name)?.is_some_and(|value| !value.is_empty()))
    }
    fn secret_present(&self, name: &str) -> Result<bool, String> {
        self.ensure_secret_bundle_loaded()?;
        if let Some(value) = self.secret_cache.borrow().get(name) {
            return Ok(value.is_some());
        }
        if self.bundle_map.borrow().contains_key(name) {
            return Ok(true);
        }
        if self.secret_presence.borrow().is_none() {
            let token = self.secret("fastly_token")?;
            let Some(token) = token else {
                return Ok(false);
            };
            let store = self.required("secret_store_id")?;
            let response = self.raw_admin_api(crate::admin::ApiRequest {
                method: "GET",
                path: &format!("/resources/stores/secret/{store}/secrets"),
                query: "",
                token: &token,
                body: None,
                timeout: REQUEST_PROBE_TIMEOUT,
            })?;
            let value = response.body;
            let values = value
                .as_array()
                .or_else(|| value["data"].as_array())
                .ok_or("secret_metadata_invalid")?;
            let names = values
                .iter()
                .filter_map(|v| v["name"].as_str().map(str::to_owned))
                .collect();
            *self.secret_presence.borrow_mut() = Some(names);
        }
        Ok(self
            .secret_presence
            .borrow()
            .as_ref()
            .is_some_and(|names| names.contains(name)))
    }
    fn state_linked(&self) -> Result<bool, String> {
        Ok(self.kv.is_some())
    }
}

impl Runtime for FastlyRuntime {
    fn config(&self, name: &str) -> Result<Option<String>, String> {
        self.ensure_config_bundle_loaded()?;
        if let Some(value) = self.config_cache.borrow().get(name) {
            return Ok(value.clone());
        }
        let value = match &self.config {
            Some(store) => store
                .try_get(name)
                .map_err(|_| String::from("config_lookup_failed")),
            None => Ok(None),
        }?;
        self.config_cache
            .borrow_mut()
            .insert(name.into(), value.clone());
        Ok(value)
    }
    fn secret(&self, name: &str) -> Result<Option<String>, String> {
        self.ensure_secret_bundle_loaded()?;
        if let Some(value) = self.secret_cache.borrow().get(name) {
            return Ok(value.clone());
        }
        if crate::setup::rotatable_secret(name) {
            if let Some(standalone) = self.read_raw_secret(name)? {
                self.secret_cache
                    .borrow_mut()
                    .insert(name.into(), Some(standalone.clone()));
                return Ok(Some(standalone));
            }
        }
        if let Some(value) = self.bundle_map.borrow().get(name).cloned() {
            self.secret_cache
                .borrow_mut()
                .insert(name.into(), Some(value.clone()));
            return Ok(Some(value));
        }
        let value = self.read_raw_secret(name)?;
        self.secret_cache
            .borrow_mut()
            .insert(name.into(), value.clone());
        Ok(value)
    }
    fn random(&self) -> Result<[u8; 32], String> {
        let mut bytes = [0u8; 32];
        getrandom::getrandom(&mut bytes).map_err(|_| "random_unavailable")?;
        Ok(bytes)
    }
    fn now(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |time| time.as_secs())
    }
    fn checks(&self, front_rl: bool) -> Result<Value, String> {
        let (last_tick, last_tick_cached) = self.read_tick();
        let environment = Environment {
            now: self.now(),
            front_rl,
            front_verified: true,
            front_service_id: self.required("front_service_id")?,
            fla_service_id: self.required("fla_service_id")?,
            worker_service_id: self.required("worker_service_id")?,
            config_store_id: self.required("config_store_id")?,
            secret_store_id: self.required("secret_store_id")?,
            kv_store_id: self.required("kv_store_id")?,
            buckets_dictionary_id: self.required("buckets_dictionary_id")?,
            credentials_dictionary_id: self.required("credentials_dictionary_id")?,
            compute_host: self.required("compute_host")?,
            install_name: self.required("install_name")?,
            last_tick,
            last_tick_cached,
            clock_interval_s: self
                .required("clock_interval_s")?
                .parse()
                .map_err(|_| "clock_interval_invalid")?,
            fos_regions: crate::catalog::fos_regions(),
        };
        let mut api = FastlyApi {
            runtime: self,
            token: self.secret("fastly_token")?.ok_or("missing_api_token")?,
        };
        let mut probe = Probe { runtime: self };
        serde_json::to_value(checks::run_checks(&mut api, &mut probe, &environment))
            .map_err(|_| "checks_serialize".into())
    }
    fn versions(&self) -> Result<Value, String> {
        let mut api = FastlyApi {
            runtime: self,
            token: self.secret("fastly_token")?.ok_or("missing_api_token")?,
        };
        let mut rows = Vec::new();
        let name = self.required("install_name")?;
        for (resource, key) in [
            (name.clone(), "fla_service_id"),
            (format!("{name}-worker"), "worker_service_id"),
        ] {
            let id = self.required(key)?;
            let (status, versions) = api.get(&format!("/service/{id}/version"))?;
            if status != 200 {
                return Err("version_api_failed".into());
            }
            let active = versions
                .as_array()
                .ok_or("version_api_shape")?
                .iter()
                .find(|version| version["active"] == true)
                .ok_or("active_version_missing")?;
            let version = active["number"].as_u64().ok_or("active_version_invalid")?;
            let sha = if key == "fla_service_id" {
                env!("FLA_BUILD_SHA").to_owned()
            } else {
                let host = self.required("worker_host")?;
                let worker_key = self.secret("worker_secret")?.ok_or("missing_worker_key")?;
                let mut response = bounded_send_with_timeout(
                    Request::get(format!("https://{host}/version"))
                        .with_header("x-fla-worker-key", worker_key),
                    "fla_worker",
                    PEER_TIMEOUT,
                )
                .map_err(|_| "worker_version_unavailable")?;
                if response.get_status().as_u16() != 200 {
                    return Err("worker_version_denied".into());
                }
                let data = bounded_json(response.take_body())?;
                data["build_sha"]
                    .as_str()
                    .ok_or("worker_version_invalid")?
                    .to_owned()
            };
            rows.push(json!({"name":resource,"version":version.to_string(),"source_sha":sha}));
        }
        Ok(json!({"versions":rows}))
    }
    fn compute_service_id(&self) -> Option<String> {
        std::env::var("FASTLY_SERVICE_ID").ok()
    }
    fn compute_service_version(&self) -> Option<String> {
        std::env::var("FASTLY_SERVICE_VERSION").ok()
    }
    fn setup_missing(
        &self,
        control_plane: bool,
    ) -> Result<Vec<crate::setup::MissingEntry>, String> {
        if !control_plane {
            return crate::setup::missing_entries(self);
        }
        // Signed-in control-plane routes read their own credentials below. Re-reading
        // bootstrap secret metadata here would consume the sixth secret read.
        let mut missing = Vec::new();
        for &name in crate::setup::CONFIG_KEYS {
            if !self.config_present(name)? {
                missing.push(crate::setup::MissingEntry{store:"Config",name,command:format!("fastly config-store-entry create --store-id=<config-store-id> --key={name} --stdin")});
            }
        }
        if !self.state_linked()? {
            return Err("kv_store_unavailable".into());
        }
        Ok(missing)
    }
    fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
        if Self::is_cacheable_kv_key(key) {
            if let Some(cached) = self.kv_cache.borrow().get(key) {
                return Ok(cached.clone());
            }
            if let Some(cached) = self.kv_core_cache_get(key) {
                self.kv_cache
                    .borrow_mut()
                    .insert(key.into(), cached.clone());
                return Ok(cached);
            }
            return self.admin_get_direct(key);
        }
        self.req_kv_memo
            .get_with(key, || self.admin_get_direct(key))
    }
    fn admin_get_direct(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
        self.req_kv_memo.bypass_with(key, || {
            let kv = self.kv.as_ref().ok_or("kv_store_unavailable")?;
            for attempt in 0..2 {
                if attempt > 0 {
                    std::thread::sleep(std::time::Duration::from_millis(50));
                }
                self.charge_kv_class_b()?;
                match kv.lookup(key) {
                    Ok(response) => return self.finish_kv_lookup(key, response),
                    Err(fastly::kv_store::KVStoreError::ItemNotFound) => {
                        return self.kv_lookup_miss(key);
                    }
                    Err(_) if attempt == 0 && self.kv_ops.get() < crate::shell::KV_OP_BUDGET => {
                        continue
                    }
                    Err(_) => break,
                }
            }
            self.kv_lookup_fallback(key)
        })
    }
    fn admin_get_many(&self, keys: &[&str]) -> Vec<Result<Option<crate::admin::Record>, String>> {
        resolve_admin_get_many(
            keys,
            |key| {
                if let Some(cached) = self.kv_cache.borrow().get(key) {
                    return Some(cached.clone());
                }
                let cached = self.kv_core_cache_get(key)?;
                self.kv_cache
                    .borrow_mut()
                    .insert(key.into(), cached.clone());
                Some(cached)
            },
            &self.req_kv_memo,
            |keys, results, pending| {
                let Some(kv) = self.kv.as_ref() else {
                    for &idx in pending {
                        results[idx] = Some(Err("kv_store_unavailable".into()));
                    }
                    return;
                };
                enum Launch {
                    Handle(fastly::kv_store::PendingLookupHandle),
                    Done(Result<Option<crate::admin::Record>, String>),
                    Failed,
                }
                let mut pending = pending.to_vec();
                let mut fallbacks = Vec::new();
                for attempt in 0..2 {
                    if pending.is_empty() {
                        break;
                    }
                    if attempt > 0 {
                        std::thread::sleep(std::time::Duration::from_millis(50));
                    }
                    let mut launched = Vec::with_capacity(pending.len());
                    for idx in pending.drain(..) {
                        let key = keys[idx];
                        if let Err(err) = self.charge_kv_class_b() {
                            launched.push((idx, Launch::Done(Err(err))));
                            continue;
                        }
                        let launch = match kv.build_lookup().execute_async(key) {
                            Ok(handle) => Launch::Handle(handle),
                            Err(fastly::kv_store::KVStoreError::ItemNotFound) => {
                                Launch::Done(self.kv_lookup_miss(key))
                            }
                            Err(_) => Launch::Failed,
                        };
                        launched.push((idx, launch));
                    }
                    let mut failed = Vec::new();
                    for (idx, launch) in launched {
                        let key = keys[idx];
                        match launch {
                            Launch::Done(res) => results[idx] = Some(res),
                            Launch::Failed => failed.push(idx),
                            Launch::Handle(handle) => match kv.pending_lookup_wait(handle) {
                                Ok(response) => {
                                    results[idx] = Some(self.finish_kv_lookup(key, response));
                                }
                                Err(fastly::kv_store::KVStoreError::ItemNotFound) => {
                                    results[idx] = Some(self.kv_lookup_miss(key));
                                }
                                Err(_) => failed.push(idx),
                            },
                        }
                    }
                    if attempt == 0 && self.kv_ops.get() < crate::shell::KV_OP_BUDGET {
                        pending = failed;
                    } else {
                        fallbacks = failed;
                    }
                }
                for idx in fallbacks {
                    results[idx] = Some(self.kv_lookup_fallback(keys[idx]));
                }
            },
        )
    }
    fn admin_get_raw(&self, key: &str) -> Result<Option<crate::admin::RawRecord>, String> {
        let kv = self.kv.as_ref().ok_or("kv_store_unavailable")?;
        for attempt in 0..2 {
            if attempt > 0 {
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            self.charge_kv_class_b()?;
            match kv.lookup(key) {
                Ok(response) => return self.finish_kv_lookup_raw(response),
                Err(fastly::kv_store::KVStoreError::ItemNotFound) => return Ok(None),
                Err(_) if attempt == 0 && self.kv_ops.get() < crate::shell::KV_OP_BUDGET => {
                    continue
                }
                Err(_) => break,
            }
        }
        self.raw_kv_lookup_fallback(key)
    }
    fn admin_get_raw_many(
        &self,
        keys: &[&str],
    ) -> Vec<Result<Option<crate::admin::RawRecord>, String>> {
        let Some(kv) = self.kv.as_ref() else {
            return keys
                .iter()
                .map(|_| Err("kv_store_unavailable".into()))
                .collect();
        };
        enum Launch {
            Handle(fastly::kv_store::PendingLookupHandle),
            Done(Result<Option<crate::admin::RawRecord>, String>),
            Failed,
        }
        let mut results: Vec<Option<Result<Option<crate::admin::RawRecord>, String>>> =
            (0..keys.len()).map(|_| None).collect();
        let mut pending: Vec<usize> = (0..keys.len()).collect();
        let mut fallbacks = Vec::new();
        for attempt in 0..2 {
            if pending.is_empty() {
                break;
            }
            if attempt > 0 {
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            let mut launched = Vec::with_capacity(pending.len());
            for idx in pending.drain(..) {
                let key = keys[idx];
                if let Err(err) = self.charge_kv_class_b() {
                    launched.push((idx, Launch::Done(Err(err))));
                    continue;
                }
                let launch = match kv.build_lookup().execute_async(key) {
                    Ok(handle) => Launch::Handle(handle),
                    Err(fastly::kv_store::KVStoreError::ItemNotFound) => Launch::Done(Ok(None)),
                    Err(_) => Launch::Failed,
                };
                launched.push((idx, launch));
            }
            let mut failed = Vec::new();
            for (idx, launch) in launched {
                match launch {
                    Launch::Done(res) => results[idx] = Some(res),
                    Launch::Failed => failed.push(idx),
                    Launch::Handle(handle) => match kv.pending_lookup_wait(handle) {
                        Ok(response) => results[idx] = Some(self.finish_kv_lookup_raw(response)),
                        Err(fastly::kv_store::KVStoreError::ItemNotFound) => {
                            results[idx] = Some(Ok(None));
                        }
                        Err(_) => failed.push(idx),
                    },
                }
            }
            if attempt == 0 && self.kv_ops.get() < crate::shell::KV_OP_BUDGET {
                pending = failed;
            } else {
                fallbacks = failed;
            }
        }
        for idx in fallbacks {
            results[idx] = Some(self.raw_kv_lookup_fallback(keys[idx]));
        }
        results
            .into_iter()
            .map(|item| item.unwrap_or_else(|| Err("admin_state_lookup_failed".into())))
            .collect()
    }
    fn admin_cas_raw(
        &self,
        key: &str,
        generation: Option<&str>,
        body: &str,
    ) -> Result<bool, String> {
        use fastly::kv_store::{InsertMode, KVStoreError};
        self.req_kv_memo.invalidate(key);
        let now = compute_common::runtime::now_ms;
        if let Some(&last) = self.admin_writes.borrow().get(key) {
            let delay = crate::admin::kv_write_delay_ms(last, now())?;
            if delay > 0 {
                std::thread::sleep(std::time::Duration::from_millis(delay));
            }
        }
        let kv = self.kv.as_ref().ok_or("kv_store_unavailable")?;
        let parsed_gen = match generation {
            Some(g) => Some(g.parse::<u64>().map_err(|_| "invalid_generation")?),
            None => None,
        };
        for attempt in 0..3 {
            match attempt {
                1 => std::thread::sleep(std::time::Duration::from_millis(1_150)),
                2 => std::thread::sleep(std::time::Duration::from_millis(1_500)),
                _ => {}
            }
            self.charge_kv_class_a()?;
            let mut builder = kv.build_insert();
            builder = match parsed_gen {
                Some(g) => builder.if_generation_match(g),
                None => builder.mode(InsertMode::Add),
            };
            match builder.execute(key, body.as_bytes()) {
                Ok(()) => {
                    self.admin_writes.borrow_mut().insert(key.into(), now());
                    return Ok(true);
                }
                Err(KVStoreError::ItemPreconditionFailed) => return Ok(false),
                Err(_) if attempt < 2 => continue,
                Err(_) => return Err("admin_state_write_failed".into()),
            }
        }
        Err("admin_state_write_failed".into())
    }
    fn admin_cas(
        &self,
        key: &str,
        generation: Option<&str>,
        value: &Value,
    ) -> Result<bool, String> {
        self.admin_cas_gen(key, generation, value)
            .map(|(committed, _)| committed)
    }
    fn admin_cas_gen(
        &self,
        key: &str,
        generation: Option<&str>,
        value: &Value,
    ) -> Result<(bool, Option<String>), String> {
        use fastly::kv_store::{InsertMode, KVStoreError};
        self.req_kv_memo.invalidate(key);
        let now = compute_common::runtime::now_ms;
        let coordinated = Self::is_coordinated_kv_key(key);
        let coord = if coordinated {
            self.kv_coord_get(key)
        } else {
            None
        };
        let last_write = self
            .admin_writes
            .borrow()
            .get(key)
            .copied()
            .into_iter()
            .chain(coord.as_ref().map(|c| c.last_write_ms).filter(|&ts| ts > 0))
            .max();
        if let Some(last) = last_write {
            let delay = crate::admin::kv_write_delay_ms(last, now())?;
            if delay > 0 {
                std::thread::sleep(std::time::Duration::from_millis(delay));
            }
        }
        let kv = self.kv.as_ref().ok_or("kv_store_unavailable")?;
        let parsed_gen = match generation {
            Some(g) => Some(g.parse::<u64>().map_err(|_| "invalid_generation")?),
            None => None,
        };
        let direct_rest_token = if crate::admin::transport::is_direct_rest_cas_key(key)
            && parsed_gen.is_some()
            && self.budget.remaining() > 0
        {
            self.kv_rest_token()
        } else {
            None
        };
        if crate::admin::transport::use_direct_rest_cas(
            key,
            parsed_gen.is_some(),
            self.budget.remaining(),
            direct_rest_token.is_some(),
        ) {
            if let (Some(g), Some(g_str), Some(token)) = (parsed_gen, generation, direct_rest_token)
            {
                let rest_ts = now();
                let mut rest_val = value.clone();
                rest_val["_kv_written_ms"] = rest_ts.into();
                match self.admin_cas_fresh(key, g, &rest_val.to_string(), &token) {
                    Ok(Some(new_gen)) => {
                        self.admin_writes.borrow_mut().insert(key.into(), rest_ts);
                        self.kv_core_cache_invalidate(key);
                        let mut state = coord.unwrap_or_default();
                        state.record_rest_commit(rest_ts, rest_val, new_gen.clone());
                        self.kv_coord_put(key, &state);
                        return Ok((true, new_gen));
                    }
                    Ok(None) => {
                        self.kv_core_cache_invalidate(key);
                        return self
                            .finish_cas_precondition_failed(kv, key, g_str, value, coord, None);
                    }
                    Err(err) => return Err(err),
                }
            }
        }
        for attempt in 0..3 {
            match attempt {
                1 => std::thread::sleep(std::time::Duration::from_millis(1_150)),
                2 => std::thread::sleep(std::time::Duration::from_millis(1_500)),
                _ => {}
            }
            self.charge_kv_class_a()?;
            let mut builder = kv.build_insert();
            builder = match parsed_gen {
                Some(g) => builder.if_generation_match(g),
                None => builder.mode(InsertMode::Add),
            };
            let timestamp = now();
            let mut value = value.clone();
            value["_kv_written_ms"] = timestamp.into();
            match builder.execute(key, value.to_string()) {
                Ok(()) => {
                    self.admin_writes.borrow_mut().insert(key.into(), timestamp);
                    self.kv_core_cache_invalidate(key);
                    if coordinated {
                        let mut state = coord.unwrap_or_default();
                        state.record_local_commit(timestamp, value);
                        self.kv_coord_put(key, &state);
                    }
                    return Ok((true, None));
                }
                Err(KVStoreError::ItemPreconditionFailed) => {
                    self.kv_core_cache_invalidate(key);
                    if coordinated {
                        if let Some(g_str) = generation {
                            let rest_token = if parsed_gen.is_some() && self.budget.remaining() > 0
                            {
                                self.kv_rest_token()
                            } else {
                                None
                            };
                            let mut rest_err: Option<String> = None;
                            if let (Some(g), Some(token)) = (parsed_gen, rest_token) {
                                let rest_ts = now();
                                let mut rest_val = value.clone();
                                rest_val["_kv_written_ms"] = rest_ts.into();
                                // Only a genuine 412 (`Ok(None)`) means `g` is dead (`record_dead`).
                                // On HTTP/network errors (`Err`), still allow monotonic local-POP
                                // stale-cache healing if already eligible, else return `Err` so the
                                // caller gets `state_write_failed` instead of poisoning `kv_coord`
                                // and reporting a false `generation_conflict`.
                                match self.admin_cas_fresh(key, g, &rest_val.to_string(), &token) {
                                    Ok(Some(new_gen)) => {
                                        self.admin_writes.borrow_mut().insert(key.into(), rest_ts);
                                        let mut state = coord.unwrap_or_default();
                                        state.record_rest_commit(
                                            rest_ts,
                                            rest_val,
                                            new_gen.clone(),
                                        );
                                        self.kv_coord_put(key, &state);
                                        return Ok((true, new_gen));
                                    }
                                    Ok(None) => {}
                                    Err(err) => rest_err = Some(err),
                                }
                            }
                            return self.finish_cas_precondition_failed(
                                kv, key, g_str, &value, coord, rest_err,
                            );
                        }
                    }
                    return Ok((false, None));
                }
                Err(_) if attempt < 2 => continue,
                Err(_) => {
                    if coordinated && parsed_gen.is_some() && self.budget.remaining() > 0 {
                        if let (Some(g), Some(token)) = (parsed_gen, self.kv_rest_token()) {
                            let rest_ts = now();
                            let mut rest_val = value.clone();
                            rest_val["_kv_written_ms"] = rest_ts.into();
                            if let Ok(Some(new_gen)) =
                                self.admin_cas_fresh(key, g, &rest_val.to_string(), &token)
                            {
                                self.admin_writes.borrow_mut().insert(key.into(), rest_ts);
                                let mut state = coord.unwrap_or_default();
                                state.record_rest_commit(rest_ts, rest_val, new_gen.clone());
                                self.kv_coord_put(key, &state);
                                return Ok((true, new_gen));
                            }
                        }
                    }
                    return Err("admin_state_write_failed".into());
                }
            }
        }
        Err("admin_state_write_failed".into())
    }
    fn admin_delete_fresh(&self, key: &str, token: &str) -> Result<(), String> {
        self.req_kv_memo.invalidate(key);
        let store = self.required("kv_store_id")?;
        let path = format!(
            "/resources/stores/kv/{store}/keys/{}",
            crate::admin::transport::encode_kv_key(key)
        );
        let rest_token = self.kv_rest_token().unwrap_or_else(|| token.to_owned());
        self.budget.charge()?;
        self.kv_ops.set(self.kv_ops.get().saturating_add(1));
        self.record_kv_class(true);
        let response = bounded_send_with_timeout(
            Request::delete(format!("https://api.fastly.com{path}?force=true"))
                .with_header("fastly-key", &rest_token)
                .with_header("cache-control", "no-cache"),
            "api_fastly",
            STATE_CAS_TIMEOUT,
        )?;
        let status = response.get_status().as_u16();
        if !(200..300).contains(&status) && status != 404 {
            return Err(format!("admin_state_delete_failed_{status}"));
        }
        if status != 404 {
            if let Some(kv) = &self.kv {
                if self.charge_kv_class_a().is_ok() {
                    let _ = kv.delete(key);
                }
            }
        }
        let ts = compute_common::runtime::now_ms();
        self.admin_writes.borrow_mut().insert(key.into(), ts);
        self.kv_core_cache_invalidate(key);
        if Self::is_coordinated_kv_key(key) {
            self.kv_coord_put(
                key,
                &KvCoordState {
                    last_write_ms: ts,
                    ..Default::default()
                },
            );
        }
        Ok(())
    }
    fn mark_kv_stale(&self, key: &str, generation: &str) {
        if generation.is_empty() {
            return;
        }
        self.req_kv_memo.invalidate(key);
        if !Self::is_coordinated_kv_key(key) {
            return;
        }
        let now_ms = compute_common::runtime::now_ms();
        let mut state = self.kv_coord_get(key).unwrap_or_default();
        if state.record_dead(generation, now_ms) {
            self.kv_coord_put(key, &state);
        }
    }
    fn admin_get_fresh(
        &self,
        key: &str,
        token: &str,
    ) -> Result<Option<crate::admin::Record>, String> {
        self.admin_get_fresh_with_local(key, token, None)
    }
    fn admin_get_fresh_with_local(
        &self,
        key: &str,
        token: &str,
        local: Option<Option<crate::admin::Record>>,
    ) -> Result<Option<crate::admin::Record>, String> {
        FastlyRuntime::admin_get_fresh_with_local(self, key, token, local)
    }
    fn admin_api(
        &self,
        input: crate::admin::ApiRequest<'_>,
    ) -> Result<crate::admin::ApiResponse, String> {
        if let Some(rest) = input.path.strip_prefix("/resources/stores/secret/") {
            let _ = self.ensure_secret_bundle_loaded();
            let bundle_active = self.bundle_from_edge.get() || !self.bundle_map.borrow().is_empty();
            if bundle_active {
                if input.method == "PUT" {
                    if let Some((_store, "secrets")) = rest.split_once('/') {
                        if let Some(ref body) = input.body {
                            if let (Some(name), Some(b64)) =
                                (body["name"].as_str(), body["secret"].as_str())
                            {
                                if name != SECRET_BUNDLE_KEY {
                                    let decoded = base64::engine::general_purpose::STANDARD
                                        .decode(b64)
                                        .map_err(|_| String::from("secret_encoding_invalid"))?;
                                    let plaintext = String::from_utf8(decoded)
                                        .map_err(|_| String::from("secret_encoding_invalid"))?;
                                    let mut map = self.bundle_map.borrow_mut();
                                    map.insert(name.to_owned(), plaintext.clone());
                                    self.secret_cache
                                        .borrow_mut()
                                        .insert(name.to_owned(), Some(plaintext));
                                    let serialized = serde_json::to_string(&*map)
                                        .map_err(|_| String::from("secret_bundle_encode_failed"))?;
                                    drop(map);
                                    let bundle_b64 = base64::engine::general_purpose::STANDARD
                                        .encode(serialized.as_bytes());
                                    let new_body =
                                        json!({"name": SECRET_BUNDLE_KEY, "secret": bundle_b64});
                                    return self.raw_admin_api(crate::admin::ApiRequest {
                                        method: "PUT",
                                        path: input.path,
                                        query: input.query,
                                        token: input.token,
                                        body: Some(new_body),
                                        timeout: input.timeout,
                                    });
                                }
                            }
                        }
                    }
                } else if input.method == "DELETE" {
                    if let Some((store, tail)) = rest.split_once("/secrets/") {
                        let name = percent_encoding::percent_decode_str(tail).decode_utf8_lossy();
                        if name != SECRET_BUNDLE_KEY {
                            self.secret_cache
                                .borrow_mut()
                                .insert(name.clone().into_owned(), None);
                            let removed =
                                self.bundle_map.borrow_mut().remove(name.as_ref()).is_some();
                            if removed {
                                let serialized = serde_json::to_string(&*self.bundle_map.borrow())
                                    .map_err(|_| String::from("secret_bundle_encode_failed"))?;
                                let bundle_b64 = base64::engine::general_purpose::STANDARD
                                    .encode(serialized.as_bytes());
                                let new_body =
                                    json!({"name": SECRET_BUNDLE_KEY, "secret": bundle_b64});
                                let put_path = format!("/resources/stores/secret/{store}/secrets");
                                let resp = self.raw_admin_api(crate::admin::ApiRequest {
                                    method: "PUT",
                                    path: &put_path,
                                    query: "",
                                    token: input.token,
                                    body: Some(new_body),
                                    timeout: input.timeout,
                                })?;
                                return Ok(crate::admin::ApiResponse {
                                    status: if (200..300).contains(&resp.status) {
                                        204
                                    } else {
                                        resp.status
                                    },
                                    body: Value::Null,
                                    retry_after: resp.retry_after,
                                });
                            }
                            return Ok(crate::admin::ApiResponse {
                                status: 204,
                                body: Value::Null,
                                retry_after: None,
                            });
                        }
                    }
                } else if input.method == "GET" {
                    if let Some((_store, tail)) = rest.split_once("/secrets/") {
                        if !tail.is_empty() && !tail.contains('/') {
                            let name =
                                percent_encoding::percent_decode_str(tail).decode_utf8_lossy();
                            if name != SECRET_BUNDLE_KEY
                                && self.bundle_map.borrow().contains_key(name.as_ref())
                            {
                                return Ok(crate::admin::ApiResponse {
                                    status: 200,
                                    body: json!({"name": name}),
                                    retry_after: None,
                                });
                            }
                        }
                    }
                }
            }
        }
        self.raw_admin_api(input)
    }
    fn admin_api_raw(
        &self,
        input: crate::admin::ApiRawRequest<'_>,
    ) -> Result<crate::admin::ApiResponse, String> {
        self.budget.charge()?;
        if !input.path.starts_with('/')
            || input.path.contains("..")
            || input.path.contains(['\r', '\n', '?'])
        {
            return Err("api_path_invalid".into());
        }
        let url = format!("https://api.fastly.com{}", input.path);
        let request = Request::new(input.method, url)
            .with_header("fastly-key", input.token)
            .with_header("accept", "application/json")
            .with_header("cache-control", "no-cache")
            .with_header("content-type", input.content_type)
            .with_body(input.body.to_vec());
        let timeout = input.timeout.min(crate::admin::transport::FOS_TIMEOUT);
        let mut response = bounded_send_with_timeout(request, "api_fastly", timeout)?;
        let response_status = response.get_status().as_u16();
        let retry_after =
            crate::admin::transport::parse_retry_after(response.get_header_str("retry-after"));
        let value = if (200..300).contains(&response_status) {
            bounded_json(response.take_body())?
        } else {
            Value::Null
        };
        Ok(crate::admin::ApiResponse {
            status: response_status,
            body: value,
            retry_after,
        })
    }
    fn admin_fos(
        &self,
        input: crate::admin::FosRequest<'_>,
    ) -> Result<crate::admin::FosResponse, String> {
        self.fos_call(input).map(|(response, _)| response)
    }
    fn admin_fos_many(
        &self,
        requests: Vec<crate::admin::FosRequest<'_>>,
    ) -> Vec<Result<crate::admin::FosResponse, String>> {
        self.fos_many(requests)
            .into_iter()
            .map(|result| result.map(|(response, _)| response))
            .collect()
    }
    fn admin_fos_etag_many(
        &self,
        requests: Vec<crate::admin::FosRequest<'_>>,
    ) -> Vec<Result<(crate::admin::FosResponse, Option<String>), String>> {
        self.fos_many(requests)
    }
    fn admin_fos_etag(
        &self,
        input: crate::admin::FosRequest<'_>,
    ) -> Result<(crate::admin::FosResponse, Option<String>), String> {
        self.fos_call(input)
    }
    fn admin_cdn_get(
        &self,
        service_id: &str,
        key: &str,
        cdn_key: &str,
        max_bytes: usize,
        timeout: std::time::Duration,
    ) -> Result<crate::admin::FosResponse, String> {
        self.admin_cdn_read(service_id, key, cdn_key, max_bytes, timeout, None)
    }
    fn admin_cdn_read(
        &self,
        service_id: &str,
        key: &str,
        cdn_key: &str,
        max_bytes: usize,
        timeout: std::time::Duration,
        range: Option<(u64, u64)>,
    ) -> Result<crate::admin::FosResponse, String> {
        let unread = range
            .is_none()
            .then(|| {
                self.unread
                    .borrow_mut()
                    .remove(&format!("{service_id}/{key}"))
            })
            .flatten();
        let started = Instant::now();
        let (sent, result) = match unread {
            // A speculative read already sent and charged: wait for it and read its body exactly
            // as a fresh read would.
            Some((sent, pending, _)) => (
                sent,
                if timeout.is_zero() {
                    Err("backend_deadline".into())
                } else {
                    wait_pending(pending, started, timeout)
                        .and_then(|response| cdn_response(response, max_bytes))
                },
            ),
            None => (
                started,
                (|| {
                    if timeout.is_zero() {
                        return Err("backend_deadline".into());
                    }
                    let request = self.cdn_request(service_id, key, cdn_key, range)?;
                    let pass = key.contains("/partial=") || range.is_some();
                    let response = send_with_timeout(request, "fla_front", timeout, pass)?;
                    cdn_response(response, max_bytes)
                })(),
            ),
        };
        self.record_cdn_get(key, sent.elapsed(), &result);
        result
    }
    fn admin_cdn_get_many(
        &self,
        service_id: &str,
        keys: &[(String, usize)],
        cdn_key: &str,
        timeout: std::time::Duration,
    ) -> Vec<Result<crate::admin::FosResponse, String>> {
        let Some(((first, max_bytes), rest)) = keys.split_first() else {
            return Vec::new();
        };
        let mut results = Vec::with_capacity(keys.len());
        if timeout.is_zero() {
            results.push(Err("backend_deadline".to_owned()));
            self.record_cdn_get(first, std::time::Duration::ZERO, &results[0]);
        } else if self
            .unread
            .borrow()
            .contains_key(&format!("{service_id}/{first}"))
        {
            self.send_unread(service_id, rest, cdn_key);
            results
                .push(self.admin_cdn_read(service_id, first, cdn_key, *max_bytes, timeout, None));
        } else {
            let started = Instant::now();
            let sent = self
                .cdn_request(service_id, first, cdn_key, None)
                .and_then(|request| {
                    request
                        .send_async("fla_front")
                        .map_err(|error| send_error_category(&error, "backend_send_failed").into())
                });
            match sent {
                Ok(pending) => {
                    self.send_unread(service_id, rest, cdn_key);
                    results.push(
                        wait_pending(pending, started, timeout)
                            .and_then(|response| cdn_response(response, *max_bytes)),
                    );
                }
                Err(error) => results.push(Err(error)),
            }
            self.record_cdn_get(first, started.elapsed(), &results[0]);
        }
        results.extend(
            rest.iter()
                .map(|_| Err(crate::shell::PREFETCH_UNREAD.to_owned())),
        );
        results
    }
    fn release_unread(&self) {
        for (key, (sent, _, _)) in std::mem::take(&mut *self.unread.borrow_mut()) {
            let key = key.split_once('/').map_or(key.as_str(), |(_, key)| key);
            let duration_ms = sent.elapsed().as_millis();
            self.usage
                .record_cdn(key, None, None, duration_ms as u64, 0);
            // An unused speculative read is expected, not a failed read.
            println!(
                "{}",
                json!({"event":"admin.external.call","level":"info","service":"cdn","method":"GET","outcome":"prefetch_unused","duration_ms":duration_ms})
            );
        }
    }
    fn admin_unread(&self, service_id: &str) -> BTreeMap<String, usize> {
        let prefix = format!("{service_id}/");
        self.unread
            .borrow()
            .iter()
            .filter_map(|(id, (_, _, limit))| Some((id.strip_prefix(&prefix)?.to_owned(), *limit)))
            .collect()
    }
    fn admin_remaining_calls(&self) -> u32 {
        self.budget.remaining()
    }
    fn execution_backend_calls(&self) -> Option<u32> {
        Some(self.budget.used())
    }
    fn admin_charge_call(&self) -> Result<(), String> {
        self.budget.charge()
    }
    fn cache_ops(&self) -> u32 {
        self.cache_ops.get()
    }
    fn kv_ops(&self) -> u32 {
        self.kv_ops.get()
    }
    fn kv_class_a_ops(&self) -> u32 {
        self.kv_class_a.get()
    }
    fn kv_class_b_ops(&self) -> u32 {
        self.kv_class_b.get()
    }
    fn secret_reads(&self) -> u32 {
        self.secret_reads.get()
    }
    fn cache_lookups(&self) -> u32 {
        self.cache_lookups.get()
    }
    fn cache_replaces(&self) -> u32 {
        self.cache_replaces.get()
    }
    fn purges(&self) -> u32 {
        self.purges.get()
    }
    fn worker_requests(&self) -> u32 {
        self.worker_sent.get()
    }
    fn compute_billing(&self, from: u64, to: u64) -> Result<Value, String> {
        let token = self.secret("fastly_token")?.ok_or("missing_api_token")?;
        let (granularity, bucket_seconds) = crate::telemetry::usage::billing_granularity(from, to)?;
        let app_id = self.required("fla_service_id");
        let worker_id = self.required("worker_service_id");
        let front_id = match self.config("front_service_id") {
            Ok(Some(id)) if !id.is_empty() => Ok(id),
            Ok(_) => Err(String::from("not_configured")),
            Err(reason) => Err(reason),
        };
        let scorer_target = crate::telemetry::usage::scorer_billing_target(self);

        let mut metric_roles: Vec<(&'static str, String, &[&str])> = Vec::with_capacity(3);
        let app_idx = app_id.as_ref().ok().map(|id| {
            let idx = metric_roles.len();
            metric_roles.push(("app", id.clone(), &crate::telemetry::usage::BILLING_FIELDS));
            idx
        });
        let worker_idx = worker_id.as_ref().ok().map(|id| {
            let idx = metric_roles.len();
            metric_roles.push((
                "worker",
                id.clone(),
                &crate::telemetry::usage::BILLING_FIELDS,
            ));
            idx
        });
        let front_idx = front_id.as_ref().ok().map(|id| {
            let idx = metric_roles.len();
            metric_roles.push((
                "front",
                id.clone(),
                &crate::telemetry::usage::FRONT_QUERY_FIELDS,
            ));
            idx
        });
        let metric_targets: Vec<(&str, &[&str])> = metric_roles
            .iter()
            .map(|(_, id, fields)| (id.as_str(), *fields))
            .collect();

        let scorer_verify_paths = match (&scorer_target, &app_id) {
            (Ok(Some((scorer_id, scorer_token))), Ok(app)) => Some((
                format!("/service/{}/details", crate::admin::transport::encode(app)),
                format!(
                    "/service/{}/details",
                    crate::admin::transport::encode(scorer_id)
                ),
                scorer_token.clone(),
            )),
            _ => None,
        };
        let mut first_round = true;
        let mut scorer_verify_res: Option<(Result<Value, String>, Result<Value, String>)> = None;
        let mut metric_results = crate::telemetry::usage::batch_fetch_platform_entity_metrics(
            &metric_targets,
            granularity,
            from,
            to,
            |batch| {
                let mut requests: Vec<crate::admin::ApiRequest<'_>> = batch
                    .iter()
                    .map(|(path, query)| crate::admin::ApiRequest {
                        method: "GET",
                        path,
                        query,
                        token: &token,
                        body: None,
                        timeout: FASTLY_API_TIMEOUT,
                    })
                    .collect();
                let attached_verify = if first_round {
                    first_round = false;
                    if let Some((ref app_path, ref scorer_path, ref scorer_token)) =
                        scorer_verify_paths
                    {
                        requests.push(crate::admin::ApiRequest {
                            method: "GET",
                            path: app_path,
                            query: "",
                            token: &token,
                            body: None,
                            timeout: FASTLY_API_TIMEOUT,
                        });
                        requests.push(crate::admin::ApiRequest {
                            method: "GET",
                            path: scorer_path,
                            query: "",
                            token: scorer_token,
                            body: None,
                            timeout: FASTLY_API_TIMEOUT,
                        });
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };
                let mut responses = self.send_admin_api_many(requests);
                if attached_verify {
                    let parse = |res: Result<crate::admin::ApiResponse, String>| {
                        res.and_then(|resp| {
                            if (200..300).contains(&resp.status) {
                                Ok(resp.body)
                            } else {
                                Err(String::from("scorer_account_unavailable"))
                            }
                        })
                    };
                    let scorer_resp = responses
                        .pop()
                        .unwrap_or_else(|| Err(String::from("scorer_account_unavailable")));
                    let app_resp = responses
                        .pop()
                        .unwrap_or_else(|| Err(String::from("scorer_account_unavailable")));
                    scorer_verify_res = Some((parse(app_resp), parse(scorer_resp)));
                }
                responses
            },
        );
        let mut take_metric =
            |idx: Option<usize>, id_res: Result<String, String>| match (idx, id_res) {
                (Some(i), Ok(id)) => (
                    Some(id),
                    std::mem::replace(
                        &mut metric_results[i],
                        Err(String::from("platform_metrics_missing")),
                    ),
                ),
                (_, Err(reason)) => (None, Err(reason)),
                (None, Ok(_)) => (None, Err(String::from("platform_metrics_missing"))),
            };
        let (app_sid, app_res) = take_metric(app_idx, app_id);
        let (worker_sid, worker_res) = take_metric(worker_idx, worker_id);
        let (front_sid, front_res) = take_metric(front_idx, front_id);

        let secrets = self.required("secret_store_id").and_then(|store| {
            self.reconcile_secret_bundle(&store, &token)
                .map(|count| (store, count))
        });

        let scorer = match scorer_target {
            Ok(None) => None,
            Err(reason) => Some((None, Err(reason))),
            Ok(Some((scorer_id, scorer_token))) => {
                let verified = match scorer_verify_res {
                    Some((app_det, scorer_det)) => {
                        crate::telemetry::usage::verify_scorer_account_responses(
                            app_det, scorer_det,
                        )
                    }
                    None => Err(String::from("scorer_account_unavailable")),
                };
                let result = verified.and_then(|()| {
                    fetch_platform_entity_metrics(
                        &scorer_id,
                        granularity,
                        from,
                        to,
                        &crate::telemetry::usage::BILLING_FIELDS,
                        None,
                        |path, query| {
                            self.admin_api(crate::admin::ApiRequest {
                                method: "GET",
                                path,
                                query,
                                token: &scorer_token,
                                body: None,
                                timeout: FASTLY_API_TIMEOUT,
                            })
                        },
                    )
                });
                Some((Some(scorer_id), result))
            }
        };

        Ok(crate::telemetry::usage::assemble_compute_billing(
            from,
            to,
            granularity,
            bucket_seconds,
            vec![
                crate::telemetry::usage::RoleBillingInput {
                    role: "app",
                    service_id: app_sid,
                    result: app_res,
                },
                crate::telemetry::usage::RoleBillingInput {
                    role: "worker",
                    service_id: worker_sid,
                    result: worker_res,
                },
                crate::telemetry::usage::RoleBillingInput {
                    role: "front",
                    service_id: front_sid,
                    result: front_res,
                },
            ],
            secrets,
            scorer,
        ))
    }
    fn logged_traffic(&self, service_id: &str, from: u64, to: u64) -> Result<Value, String> {
        let token = self.secret("fastly_token")?.ok_or("missing_api_token")?;
        let mut days = std::collections::BTreeMap::<u64, serde_json::Map<String, Value>>::new();
        let body = fetch_platform_metrics(
            service_id,
            from,
            to,
            &crate::telemetry::usage::TRAFFIC_FIELDS,
            None,
            |path, query| {
                self.admin_api(crate::admin::ApiRequest {
                    method: "GET",
                    path,
                    query,
                    token: &token,
                    body: None,
                    timeout: FASTLY_API_TIMEOUT,
                })
            },
        )?;
        for field in crate::telemetry::usage::TRAFFIC_FIELDS {
            let (_, _, _, buckets) = crate::telemetry::usage::stats_field_buckets(&body, field)?;
            for (day, total) in crate::telemetry::usage::daily_totals(&buckets, field) {
                let entry = days.entry(day).or_default();
                entry.insert("day".into(), day.into());
                entry.insert(field.into(), total.into());
            }
        }
        Ok(json!({
            "service_id": service_id, "from": from, "to": to,
            "days": days.into_values().map(Value::Object).collect::<Vec<_>>(),
        }))
    }
    fn service_stats(
        &self,
        service_id: &str,
        from: u64,
        to: u64,
        fields: &[&str],
    ) -> Result<Value, String> {
        let token = self.secret("fastly_token")?.ok_or("missing_api_token")?;
        let mut hours = std::collections::BTreeMap::<u64, serde_json::Map<String, Value>>::new();
        let body = fetch_platform_metrics(service_id, from, to, fields, None, |path, query| {
            self.admin_api(crate::admin::ApiRequest {
                method: "GET",
                path,
                query,
                token: &token,
                body: None,
                timeout: FASTLY_API_TIMEOUT,
            })
        })?;
        for field in fields {
            let (_, _, _, buckets) = crate::telemetry::usage::stats_field_buckets(&body, field)?;
            for bucket in buckets {
                if let Some(start) = bucket["start_time"].as_u64() {
                    let entry = hours.entry(start).or_default();
                    entry.insert("start_time".into(), start.into());
                    entry.insert((*field).into(), bucket[*field].clone());
                }
            }
        }
        Ok(Value::Array(
            hours.into_values().map(Value::Object).collect(),
        ))
    }
    fn usage_agg(&self) -> Option<&crate::telemetry::usage::UsageAgg> {
        Some(&self.usage)
    }
    fn set_telemetry_budget(&self, on: bool) {
        self.budget.set_telemetry(on);
    }
    fn api_log(&self) -> Option<&crate::telemetry::api::ApiLog> {
        Some(&self.api_log)
    }
    fn admin_event(&self, event: Value) {
        println!("{event}");
        if event["event"] != "cron.execution"
            && event["event"] != "admin.state.confirm"
            && event["event"] != "admin.state.cas_confirm"
            && event["event"] != "admin.state.cas_conflict"
            && event["event"] != "admin.state.healed_stale_pop_cache"
            && !(event["event"] == "cron.finalize" && event["stage"] == "dispatch_start")
        {
            return;
        }
        let result = (|| -> Result<(), &str> {
            let Some(name) = self
                .config("execution_log_endpoint")
                .map_err(|_| "config_lookup_failed")?
            else {
                return Ok(());
            };
            let timestamp_us = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| "clock_before_epoch")?
                .as_micros()
                .try_into()
                .map_err(|_| "clock_out_of_range")?;
            let mut endpoint =
                fastly::log::Endpoint::try_from_name(&name).map_err(|_| "endpoint_unavailable")?;
            crate::telemetry::execution::write_resource_event(&mut endpoint, &event, timestamp_us)
                .map_err(|_| "event_write_failed")
        })();
        if let Err(reason) = result {
            eprintln!(
                "{}",
                json!({
                    "event": "cron.execution_log_error",
                    "root_run_id": event["root_run_id"],
                    "reason": reason,
                })
            );
        }
    }
    fn realtime_api(
        &self,
        path: &str,
        token: &str,
        timeout: std::time::Duration,
    ) -> Result<(u16, Value), String> {
        let started = Instant::now();
        let mut status = None;
        let (clean_path, query) = path.split_once('?').unwrap_or((path, ""));
        let result: Result<(u16, Value), String> = (|| {
            if !clean_path.starts_with('/')
                || clean_path.contains("..")
                || clean_path.contains(['\r', '\n', '?'])
                || query.contains(['\r', '\n', '#', ' ', '?'])
            {
                return Err("api_path_invalid".into());
            }
            self.budget.charge()?;
            let request = Request::get(format!("https://rt.fastly.com{path}"))
                .with_header("fastly-key", token)
                .with_header("accept", "application/json")
                .with_header("cache-control", "no-cache");
            let mut response = bounded_send_with_timeout(
                request,
                "rt_fastly",
                timeout.saturating_sub(started.elapsed()),
            )
            .map_err(|err| {
                if matches!(
                    err.as_str(),
                    "backend_deadline"
                        | "backend_response_timeout"
                        | "backend_connection_timeout"
                        | "backend_dns_timeout"
                ) {
                    "rt_timeout".to_owned()
                } else {
                    err
                }
            })?;
            let response_status = response.get_status().as_u16();
            status = Some(response_status);
            let value = if (200..300).contains(&response_status) {
                bounded_json(response.take_body())?
            } else {
                Value::Null
            };
            Ok((response_status, value))
        })();
        self.api_log.record(
            "GET",
            clean_path,
            status,
            started.elapsed().as_millis() as u64,
            result.as_ref().err().map(String::as_str),
            token,
        );
        result
    }
    fn core_cache_replace(
        &self,
        key: &str,
        surrogate_keys: &[&str],
        ttl: std::time::Duration,
        update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
    ) -> Result<(), CoreCacheError> {
        use fastly::cache::core::{self, CacheKey, ReplaceStrategy};
        self.charge_cache_op()?;
        self.cache_replaces
            .set(self.cache_replaces.get().saturating_add(1));
        let replace = core::replace(CacheKey::copy_from_slice(key.as_bytes()))
            .replace_strategy(ReplaceStrategy::Wait)
            .begin()
            .map_err(|_| CoreCacheError::ReplaceFailed)?;
        let existing = match replace.existing_object() {
            Some(found) => {
                let mut stream = found
                    .to_stream()
                    .map_err(|_| CoreCacheError::ReplaceFailed)?;
                let body = read_bounded(
                    &mut stream,
                    CORE_CACHE_MAX_BYTES,
                    "core_cache_too_large",
                    "core_cache_unavailable",
                )
                .map_err(|_| CoreCacheError::ReplaceFailed)?;
                Some((body, found.user_metadata().to_vec()))
            }
            None => None,
        };
        let (body, meta) = update(existing);
        let mut stream = replace
            .known_length(body.len() as u64)
            .user_metadata(bytes::Bytes::from(meta))
            .surrogate_keys(surrogate_keys.iter().copied())
            .execute(ttl)
            .map_err(|_| CoreCacheError::ReplaceFailed)?;
        std::io::Write::write_all(&mut stream, &body).map_err(|_| CoreCacheError::ReplaceFailed)?;
        stream.finish().map_err(|_| CoreCacheError::ReplaceFailed)
    }
    fn core_cache_put(
        &self,
        key: &str,
        surrogate_keys: &[&str],
        ttl: std::time::Duration,
        body: Vec<u8>,
        meta: Vec<u8>,
    ) -> Result<(), CoreCacheError> {
        use fastly::cache::core::{self, CacheKey, ReplaceStrategy};
        self.charge_cache_op()?;
        self.cache_replaces
            .set(self.cache_replaces.get().saturating_add(1));
        let replace = core::replace(CacheKey::copy_from_slice(key.as_bytes()))
            .replace_strategy(ReplaceStrategy::Wait)
            .begin()
            .map_err(|_| CoreCacheError::ReplaceFailed)?;
        let mut stream = replace
            .known_length(body.len() as u64)
            .user_metadata(bytes::Bytes::from(meta))
            .surrogate_keys(surrogate_keys.iter().copied())
            .execute(ttl)
            .map_err(|_| CoreCacheError::ReplaceFailed)?;
        std::io::Write::write_all(&mut stream, &body).map_err(|_| CoreCacheError::ReplaceFailed)?;
        stream.finish().map_err(|_| CoreCacheError::ReplaceFailed)
    }
    fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
        use fastly::cache::core::{self, CacheKey};
        self.charge_cache_op()?;
        self.cache_lookups
            .set(self.cache_lookups.get().saturating_add(1));
        let found = core::lookup(CacheKey::copy_from_slice(key.as_bytes()))
            .execute()
            .map_err(|e| CoreCacheError::Failed(e.to_string()))?;
        let Some(found) = found else {
            return Ok(None);
        };
        let mut stream = found
            .to_stream()
            .map_err(|e| CoreCacheError::Failed(e.to_string()))?;
        let body = read_bounded(
            &mut stream,
            CORE_CACHE_MAX_BYTES,
            "core_cache_too_large",
            "core_cache_unavailable",
        )
        .map_err(CoreCacheError::Failed)?;
        Ok(Some((body, found.user_metadata().to_vec())))
    }
    fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
        self.charge_cache_op()?;
        self.purges.set(self.purges.get().saturating_add(1));
        fastly::http::purge::purge_surrogate_key(surrogate).map_err(|e| {
            let message = e.to_string();
            let upper = message.to_ascii_uppercase();
            if ["LIMIT", "RATE", "429"].iter().any(|t| upper.contains(t)) {
                CoreCacheError::PurgeRateLimited
            } else {
                CoreCacheError::Failed(message)
            }
        })
    }
    fn kv_list(&self, prefix: &str, cursor: Option<&str>, limit: u32) -> Result<KvPage, String> {
        self.charge_kv_class_a()?;
        let kv = self.kv.as_ref().ok_or("kv_store_unavailable")?;
        let stem = crate::shell::kv_list_stem(prefix);
        let mut builder = kv.build_list().prefix(stem).limit(limit);
        if let Some(cursor) = cursor {
            builder = builder.cursor(cursor);
        }
        let page = builder.execute().map_err(|_| "kv_list_failed")?;
        let next = page.next_cursor();
        Ok(crate::shell::kv_filter_stem_page(
            prefix,
            page.into_keys(),
            next,
        ))
    }
    fn kv_delete(&self, key: &str) -> Result<(), String> {
        self.req_kv_memo.invalidate(key);
        let now = compute_common::runtime::now_ms;
        let coord = self.kv_coord_get(key);
        let last_write = self
            .admin_writes
            .borrow()
            .get(key)
            .copied()
            .into_iter()
            .chain(coord.as_ref().map(|c| c.last_write_ms).filter(|&t| t > 0))
            .max();
        if let Some(last) = last_write {
            let delay = crate::admin::kv_write_delay_ms(last, now())?;
            if delay > 0 {
                std::thread::sleep(std::time::Duration::from_millis(delay));
            }
        }
        self.charge_kv_class_a()?;
        let kv = self.kv.as_ref().ok_or("kv_store_unavailable")?;
        let res = match kv.delete(key) {
            Ok(()) | Err(fastly::kv_store::KVStoreError::ItemNotFound) => Ok(()),
            Err(_) => Err("kv_delete_failed".into()),
        };
        if res.is_ok() {
            let ts = now();
            self.admin_writes.borrow_mut().insert(key.into(), ts);
            self.kv_coord_put(
                key,
                &KvCoordState {
                    last_write_ms: ts,
                    ..Default::default()
                },
            );
            self.kv_core_cache_invalidate(key);
            if Self::is_cacheable_kv_key(key) {
                self.kv_cache.borrow_mut().insert(key.into(), None);
            }
        }
        res
    }
    fn worker_delete(&self, body: &Value) -> Result<Value, String> {
        self.budget.charge()?;
        let host = self.required("worker_host")?;
        let key = self.secret("worker_secret")?.ok_or("missing_worker_key")?;
        self.worker_sent.set(self.worker_sent.get() + 1);
        let mut response = bounded_send_with_timeout(
            Request::post(format!("https://{host}/_internal/delete"))
                .with_header("x-fla-worker-key", key)
                .with_header("content-type", "application/json")
                .with_body(body.to_string()),
            "fla_worker",
            PEER_TIMEOUT,
        )
        .map_err(|_| "worker_delete_unavailable")?;
        let status = response.get_status().as_u16();
        if status != 200 {
            return Err(format!("worker_delete_http_{status}"));
        }
        bounded_json(response.take_body())
    }
    fn worker_dispatch(
        &self,
        requests: &[(String, Value)],
        deadline: std::time::Duration,
    ) -> Vec<Result<Value, String>> {
        let started = Instant::now();
        let mut results: Vec<Result<Value, String>> = requests
            .iter()
            .map(|_| Err("worker_deadline".into()))
            .collect();
        let worker_id = self.config("worker_service_id").ok().flatten();
        if worker_id.is_none() {
            return requests
                .iter()
                .map(|_| Err(crate::shell::WORKER_DISPATCH_FORBIDDEN.into()))
                .collect();
        }
        // A service can't call its own domain: the worker service's relay reaches the main one.
        let relaying = std::env::var("FASTLY_SERVICE_ID").ok() == worker_id;
        if relaying
            && requests.iter().any(|(path, _)| {
                ![
                    crate::ingest::worker::PATH,
                    crate::ingest::worker::RANGE_PATH,
                ]
                .contains(&path.as_str())
            })
        {
            return requests
                .iter()
                .map(|_| Err(crate::shell::WORKER_DISPATCH_FORBIDDEN.into()))
                .collect();
        }
        let (host_name, backend) = if relaying {
            ("compute_host", "fla_compute")
        } else {
            ("worker_host", "fla_worker")
        };
        let target = self.required(host_name).and_then(|host| {
            let key = self.secret("worker_secret")?.ok_or("missing_worker_key")?;
            Ok((host, key))
        });
        let (host, key) = match target {
            Ok(target) => target,
            Err(error) => return requests.iter().map(|_| Err(error.clone())).collect(),
        };
        let mut pending = Vec::new();
        for (index, (path, body)) in requests.iter().enumerate() {
            if let Err(error) = self.budget.charge() {
                results[index] = Err(error);
                continue;
            }
            let sent = Request::post(format!("https://{host}{path}"))
                .with_header("x-fla-worker-key", &key)
                .with_header("content-type", "application/json")
                .with_body(body.to_string())
                .with_pass(true)
                .send_async(backend);
            match sent {
                Ok(request) => {
                    self.worker_sent.set(self.worker_sent.get() + 1);
                    pending.push((index, request));
                }
                Err(error) => {
                    results[index] = Err(send_error_category(&error, "worker_send_failed").into())
                }
            }
        }
        while !pending.is_empty() && started.elapsed() < deadline {
            let mut waiting = Vec::new();
            for (index, request) in pending {
                match request.poll() {
                    fastly::http::request::PollResult::Done(Ok(mut response)) => {
                        let status = response.get_status().as_u16();
                        results[index] = if status == 200 {
                            bounded_json(response.take_body())
                        } else {
                            Err(format!("worker_http_{status}"))
                        };
                    }
                    fastly::http::request::PollResult::Done(Err(error)) => {
                        results[index] =
                            Err(send_error_category(&error, "worker_poll_failed").into());
                    }
                    fastly::http::request::PollResult::Pending(request) => {
                        waiting.push((index, request))
                    }
                }
            }
            pending = waiting;
            if !pending.is_empty() {
                std::thread::sleep(
                    std::time::Duration::from_millis(10)
                        .min(deadline.saturating_sub(started.elapsed())),
                );
            }
        }
        println!(
            "{}",
            json!({"event":"admin.external.call","service":"worker","requests":requests.len(),"unfinished":pending.len(),"duration_ms":started.elapsed().as_millis()})
        );
        results
    }
    fn vcpu_ms(&self) -> u64 {
        fastly::compute_runtime::elapsed_vcpu_ms().unwrap_or(0)
    }
    fn execution_vcpu_ms(&self) -> Option<u64> {
        fastly::compute_runtime::elapsed_vcpu_ms().ok()
    }
    fn heap_mib(&self) -> Option<u32> {
        fastly::compute_runtime::heap_memory_snapshot_mib().ok()
    }
    fn linear_memory_high_water_bytes(&self) -> Option<u64> {
        Some(core::arch::wasm32::memory_size::<0>() as u64 * 65_536)
    }
    fn pop(&self) -> Option<String> {
        Some(fastly::compute_runtime::pop().to_owned())
    }
    fn on_log_shield(&self) -> bool {
        fastly::shielding::Shield::new("iad-va-us")
            .map(|shield| shield.running_on())
            .unwrap_or(false)
    }
    // Fastly Compute rejects self-chaining (`compute -> fla_front -> compute`) with HTTP 503
    // `service_chain_error: loop_detected`, so clock continuation uses the trait's no-op default
    // and the next clock probe drives the following turn.
}

impl FastlyRuntime {
    /// Sends the GET of a streamed body to the front's `/fos/<service>/<key>` path, passing the
    /// client's `Range` on, and returns once the answer's headers arrive; its body streams.
    pub fn upstream(&self, upstream: &crate::http::Upstream) -> Result<fastly::Response, String> {
        let base = self.required("public_base_url")?;
        let host = url::Url::parse(&base)
            .ok()
            .and_then(|u| u.host_str().map(str::to_owned))
            .ok_or("public_base_url_invalid")?;
        self.budget.charge()?;
        let path = upstream
            .key
            .split('/')
            .map(crate::admin::transport::encode)
            .collect::<Vec<_>>()
            .join("/");
        let url = format!("https://{host}/fos/{}/{path}", upstream.service_id);
        let mut request = if upstream.head_only {
            Request::head(url)
        } else {
            Request::get(url)
        }
        .with_header("x-fastly-key", &upstream.cdn_key);
        if let Some(range) = &upstream.range {
            request.set_header("range", range);
        }
        let mut response = send_with_timeout(
            request,
            "fla_front",
            std::time::Duration::from_secs(30),
            false,
        )?;
        if upstream.head_only
            && upstream.range.as_deref() == Some("bytes=0-")
            && response.get_status().as_u16() == 200
        {
            if let Some(length) = response
                .get_header_str("content-length")
                .and_then(|length| length.parse::<u64>().ok())
                .filter(|length| *length > 0)
            {
                response.set_status(206);
                response.set_header("accept-ranges", "bytes");
                response.set_header("content-range", format!("bytes 0-{}/{length}", length - 1));
            }
        }
        Ok(response)
    }
}

impl FastlyRuntime {
    /// A GET of `key` through the Front VCL CDN; charges one backend call.
    fn cdn_request(
        &self,
        service_id: &str,
        key: &str,
        cdn_key: &str,
        range: Option<(u64, u64)>,
    ) -> Result<Request, String> {
        if cdn_key.is_empty() {
            return Err("backend_deadline".into());
        }
        let base = self.required("public_base_url")?;
        let host = url::Url::parse(&base)
            .ok()
            .and_then(|u| u.host_str().map(str::to_owned))
            .ok_or("public_base_url_invalid")?;
        self.budget.charge()?;
        let path = key
            .split('/')
            .map(crate::admin::transport::encode)
            .collect::<Vec<_>>()
            .join("/");
        let mut request = Request::get(format!("https://{host}/fos/{service_id}/{path}"))
            .with_header("x-fastly-key", cdn_key);
        let is_partial = key.contains("/partial=");
        if let Some((start, end)) = range {
            request.set_header("range", format!("bytes={start}-{end}"));
        } else if !is_partial {
            request.set_auto_decompress_gzip(true);
        }
        let pass = is_partial || range.is_some();
        Ok(request.with_pass(pass))
    }

    /// Sends speculative CDN reads of `keys` not already sent and leaves their answers unread,
    /// so a stalled header or body never holds the batch's required read. A later
    /// `admin_cdn_read` of the key waits for and reads it under that read's own deadline.
    fn send_unread(&self, service_id: &str, keys: &[(String, usize)], cdn_key: &str) {
        for (key, limit) in keys {
            let id = format!("{service_id}/{key}");
            if self.unread.borrow().contains_key(&id) {
                continue;
            }
            let Ok(request) = self.cdn_request(service_id, key, cdn_key, None) else {
                break;
            };
            match request.send_async("fla_front") {
                Ok(pending) => {
                    self.unread
                        .borrow_mut()
                        .insert(id, (Instant::now(), pending, *limit));
                }
                Err(error) => self.record_cdn_get(
                    key,
                    std::time::Duration::ZERO,
                    &Err(send_error_category(&error, "backend_send_failed").into()),
                ),
            }
        }
    }

    fn record_cdn_get(
        &self,
        key: &str,
        duration: std::time::Duration,
        result: &Result<crate::admin::FosResponse, String>,
    ) {
        if let Ok(response) = result {
            self.usage.record_cdn(
                key,
                Some(response.status),
                response.cdn_cache.as_deref(),
                duration.as_millis() as u64,
                response.body.len() as u64,
            );
        } else {
            self.usage
                .record_cdn(key, None, None, duration.as_millis() as u64, 0);
        }
        println!(
            "{}",
            json!({"event":"admin.external.call","level":if result.is_err() {"error"} else {"info"},"service":"cdn","method":"GET","status":result.as_ref().ok().map(|r| r.status),"error":result.as_ref().err(),"duration_ms":duration.as_millis()})
        );
    }
}

fn coordination_key_label(key: &str) -> &str {
    match key {
        crate::ingest::PLAN_KEY
        | crate::ingest::WATERMARK_KEY
        | crate::ingest::compaction::STATE_KEY
        | crate::ingest::bundle::STATE_KEY
        | crate::ingest::bundle::CMCD_STATE_KEY
        | crate::ingest::bundle::RUM_STATE_KEY
        | "cron:state" => key,
        k if k.ends_with(":watermark") || k.ends_with(":plan") => k,
        k if k.starts_with("logs:cursor:") => "logs:cursor",
        _ => "other",
    }
}

fn validate_cdn_body_length(
    status: u16,
    content_length: Option<&str>,
    content_encoding: Option<&str>,
    actual_len: usize,
) -> Result<(), &'static str> {
    if status != 200 && status != 206 {
        return Ok(());
    }
    let has_encoding = content_encoding
        .map(str::trim)
        .is_some_and(|v| !v.is_empty() && !v.eq_ignore_ascii_case("identity"));
    if has_encoding {
        return Ok(());
    }
    let Some(expected) = content_length
        .map(str::trim)
        .and_then(|v| v.parse::<u64>().ok())
    else {
        return Ok(());
    };
    if actual_len as u64 != expected {
        return Err("cdn_body_truncated");
    }
    Ok(())
}

fn cdn_response(
    mut response: fastly::Response,
    max_bytes: usize,
) -> Result<crate::admin::FosResponse, String> {
    let status = response.get_status().as_u16();
    let content_length = response.get_header_str("content-length").map(str::to_owned);
    let content_encoding = response
        .get_header_str("content-encoding")
        .map(str::to_owned);
    let cdn_cache = response.get_header_str("x-fla-fos-cache").map(|val| {
        if val == "MISS"
            && (response
                .get_header_str("age")
                .and_then(|a| a.parse::<u64>().ok())
                .is_some_and(|a| a > 0)
                || response
                    .get_header_str("x-cache")
                    .is_some_and(|c| c.to_ascii_uppercase().contains("HIT")))
        {
            "HIT".to_owned()
        } else {
            val.to_owned()
        }
    });
    let retry_after =
        crate::admin::transport::parse_retry_after(response.get_header_str("retry-after"));
    let bytes = read_bounded(
        response.take_body(),
        max_bytes,
        "cdn_body_too_large",
        "cdn_body_unavailable",
    )?;
    validate_cdn_body_length(
        status,
        content_length.as_deref(),
        content_encoding.as_deref(),
        bytes.len(),
    )?;
    Ok(crate::admin::FosResponse {
        retry_after,
        status,
        body: if status == 200 || status == 206 {
            bytes
        } else {
            Vec::new()
        },
        cdn_cache,
    })
}

impl FastlyRuntime {
    fn finish_kv_lookup_raw(
        &self,
        mut response: fastly::kv_store::LookupResponse,
    ) -> Result<Option<crate::admin::RawRecord>, String> {
        let generation = response.current_generation().to_string();
        let bytes = read_bounded(
            response.take_body(),
            KV_VALUE_MAX_BYTES,
            "backend_response_too_large",
            "backend_body_unavailable",
        )?;
        Ok(Some(crate::admin::RawRecord {
            generation,
            body: decode_outbox_body(bytes)?,
        }))
    }

    fn finish_kv_lookup(
        &self,
        key: &str,
        mut response: fastly::kv_store::LookupResponse,
    ) -> Result<Option<crate::admin::Record>, String> {
        let cacheable = Self::is_cacheable_kv_key(key);
        let mut generation = response.current_generation().to_string();
        let mut value = bounded_json_with_limit(response.take_body(), KV_VALUE_MAX_BYTES)?;
        if Self::is_coordinated_kv_key(key) {
            if let Some(mut coord) = self.kv_coord_get(key) {
                let (eff_gen, eff_val, mutated, needs_fresh) =
                    coord.reconcile_local_lookup(&generation, &value);
                if mutated {
                    self.kv_coord_put(key, &coord);
                }
                let raw_gen = std::mem::replace(&mut generation, eff_gen);
                let raw_val = std::mem::replace(&mut value, eff_val);
                let cur_is_dead = coord.is_dead(&generation);
                if needs_fresh && self.budget.remaining() > 2 {
                    if let Some(token) = self.kv_rest_token() {
                        let local = crate::admin::Record {
                            generation: raw_gen,
                            value: raw_val,
                        };
                        match self.admin_get_fresh_with_local(key, &token, Some(Some(local))) {
                            Ok(Some(fresh)) => {
                                let cron_healed = crate::admin::transport::is_cron_state(key)
                                    && crate::admin::transport::cron_dead_heal_ready(
                                        Some(&coord),
                                        &fresh.generation,
                                        compute_common::runtime::now_ms(),
                                    );
                                if cron_healed
                                    || crate::admin::transport::should_adopt_fresh_record(
                                        &generation,
                                        cur_is_dead,
                                        &value,
                                        &fresh,
                                        Some(&coord),
                                    )
                                {
                                    return Ok(Some(fresh));
                                }
                                if cur_is_dead {
                                    return Err("admin_state_confirmation_stale".into());
                                }
                            }
                            Ok(None) if cur_is_dead => {
                                return Err("admin_state_confirmation_stale".into());
                            }
                            Err(err) if cur_is_dead => {
                                return Err(err);
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
        let record = crate::admin::Record { generation, value };
        if cacheable {
            self.kv_cache
                .borrow_mut()
                .insert(key.into(), Some(record.clone()));
            self.kv_core_cache_put(key, Some(&record));
        }
        Ok(Some(record))
    }

    fn kv_lookup_miss(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
        if Self::is_cacheable_kv_key(key) {
            self.kv_cache.borrow_mut().insert(key.into(), None);
            self.kv_core_cache_put(key, None);
        }
        Ok(None)
    }

    fn raw_kv_lookup_fallback(&self, key: &str) -> Result<Option<crate::admin::RawRecord>, String> {
        if self.budget.remaining() <= 1 {
            return Err("admin_state_lookup_failed".into());
        }
        let Some(token) = self.kv_rest_token() else {
            return Err("admin_state_lookup_failed".into());
        };
        let store = self.required("kv_store_id")?;
        let path = format!(
            "/resources/stores/kv/{store}/keys/{}",
            crate::admin::transport::encode_kv_key(key)
        );
        self.budget.charge()?;
        self.kv_ops.set(self.kv_ops.get().saturating_add(1));
        self.record_kv_class(false);
        let mut response = bounded_send_with_timeout(
            Request::get(format!("https://api.fastly.com{path}"))
                .with_header("fastly-key", token)
                .with_header("cache-control", "no-cache, no-store, max-age=0")
                .with_header("pragma", "no-cache"),
            "api_fastly",
            STATE_CONFIRMATION_TIMEOUT,
        )?;
        let status = response.get_status().as_u16();
        if status == 404 {
            return Ok(None);
        }
        if status != 200 {
            return Err("admin_state_lookup_failed".into());
        }
        let generation = response
            .get_header_str("generation")
            .ok_or("admin_state_generation_missing")?
            .parse::<u64>()
            .map_err(|_| "admin_state_generation_invalid")?
            .to_string();
        let bytes = read_bounded(
            response.take_body(),
            KV_VALUE_MAX_BYTES,
            "backend_response_too_large",
            "backend_body_unavailable",
        )?;
        Ok(Some(crate::admin::RawRecord {
            generation,
            body: decode_outbox_body(bytes)?,
        }))
    }

    fn kv_lookup_fallback(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
        if Self::is_coordinated_kv_key(key) && self.budget.remaining() > 1 {
            if let Some(token) = self.kv_rest_token() {
                if let Ok(record) = self.admin_get_fresh_with_local(key, &token, Some(None)) {
                    return Ok(record);
                }
            }
        }
        Err("admin_state_lookup_failed".into())
    }

    fn fos_call(
        &self,
        mut input: crate::admin::FosRequest<'_>,
    ) -> Result<(crate::admin::FosResponse, Option<String>), String> {
        let started = Instant::now();
        let timeout = input.timeout.min(FOS_TIMEOUT);
        let mut stage = "budget";
        let mut status = None;
        let mut bytes_read = 0;
        let bytes_in = input.body.len() as u64;
        let result: Result<_, String> = (|| {
            if timeout.is_zero() {
                return Err("backend_deadline".into());
            }
            self.budget.charge()?;
            stage = "request";
            let request = self.fos_request(&mut input)?;
            stage = "headers";
            let response = bounded_send_with_timeout(
                request,
                &fos_backend(input.region),
                timeout.saturating_sub(started.elapsed()),
            )?;
            status = Some(response.get_status().as_u16());
            stage = "body";
            fos_answer(
                response,
                input.response_limit,
                started,
                timeout,
                &mut bytes_read,
            )
        })();
        let call = FosCall {
            stage,
            status,
            started,
            timeout,
            bytes_in,
            bytes_read,
        };
        self.fos_record(&input, &call, result.as_ref().err());
        result
    }

    /// The signed request for `input`. Its body moves into the request.
    fn fos_request(&self, input: &mut crate::admin::FosRequest<'_>) -> Result<Request, String> {
        if !crate::catalog::is_valid_fos_region(input.region)
            || !crate::admin::valid_bucket(input.bucket)
        {
            return Err("invalid_fos_target".into());
        }
        let host = format!("{}.object.fastlystorage.app", input.region);
        let path = crate::admin::fos_path(input.bucket, input.key);
        let query = if input.query.is_empty() {
            String::new()
        } else {
            format!("?{}", input.query)
        };
        let mut request = Request::new(input.method, format!("https://{host}{path}{query}"));
        for (name, value) in crate::admin::fos_headers(input, self.now())? {
            request.set_header(name, value);
        }
        if !input.body.is_empty() {
            // POST bodies (bulk delete, multipart complete) are XML whatever the key.
            let content_type = if input.method == "POST" {
                "application/xml"
            } else if input.key.ends_with(".json") {
                "application/json"
            } else if input.key.ends_with(".js") {
                "application/javascript; charset=utf-8"
            } else if input.key.ends_with(".parquet") {
                "application/vnd.apache.parquet"
            } else {
                "application/xml"
            };
            request = request
                .with_header("content-type", content_type)
                .with_body(std::mem::take(&mut input.body));
        }
        Ok(request)
    }

    fn fos_record(
        &self,
        input: &crate::admin::FosRequest<'_>,
        call: &FosCall,
        error: Option<&String>,
    ) {
        self.usage.record_fos(
            input.method,
            input.key,
            input.query,
            call.status,
            call.started.elapsed().as_millis() as u64,
            call.bytes_in,
            call.bytes_read as u64,
        );
        println!(
            "{}",
            json!({"event":"admin.external.call","level":if error.is_some() {"error"} else {"info"},"service":"fos","method":input.method,"status":call.status,"stage":call.stage,"error":error,"timeout_ms":call.timeout.as_millis(),"duration_ms":call.started.elapsed().as_millis(),"bytes":call.bytes_read})
        );
    }

    /// Sends every request before waiting for any, so the round takes about as long as its
    /// slowest request. Each is charged and logged like [`Self::fos_call`].
    fn fos_many(
        &self,
        requests: Vec<crate::admin::FosRequest<'_>>,
    ) -> Vec<Result<(crate::admin::FosResponse, Option<String>), String>> {
        let started = Instant::now();
        let sent: Vec<_> = requests
            .into_iter()
            .map(|mut input| {
                let timeout = input.timeout.min(FOS_TIMEOUT);
                let bytes_in = input.body.len() as u64;
                let mut stage = "budget";
                let pending: Result<_, String> = (|| {
                    if timeout.is_zero() {
                        return Err("backend_deadline".into());
                    }
                    self.budget.charge()?;
                    stage = "request";
                    let request = self.fos_request(&mut input)?;
                    stage = "headers";
                    request
                        .with_pass(true)
                        .send_async(fos_backend(input.region).as_str())
                        .map_err(|error| send_error_category(&error, "backend_send_failed").into())
                })();
                (input, timeout, bytes_in, stage, pending)
            })
            .collect();
        sent.into_iter()
            .map(|(input, timeout, bytes_in, mut stage, pending)| {
                let mut status = None;
                let mut bytes_read = 0;
                let result = pending.and_then(|pending| {
                    let response = wait_pending(pending, started, timeout)?;
                    status = Some(response.get_status().as_u16());
                    stage = "body";
                    fos_answer(
                        response,
                        input.response_limit,
                        started,
                        timeout,
                        &mut bytes_read,
                    )
                });
                let call = FosCall {
                    stage,
                    status,
                    started,
                    timeout,
                    bytes_in,
                    bytes_read,
                };
                self.fos_record(&input, &call, result.as_ref().err());
                result
            })
            .collect()
    }
}

/// What [`FastlyRuntime::fos_record`] logs about one object storage call.
struct FosCall {
    stage: &'static str,
    status: Option<u16>,
    started: Instant,
    timeout: std::time::Duration,
    bytes_in: u64,
    bytes_read: usize,
}

fn fos_backend(region: &str) -> String {
    format!("fos_{}", region.replace('-', "_"))
}

/// Reads an object storage answer whose headers arrived; a body that finishes past `timeout`
/// after `started` is a deadline error.
fn fos_answer(
    mut response: fastly::Response,
    response_limit: usize,
    started: Instant,
    timeout: std::time::Duration,
    bytes_read: &mut usize,
) -> Result<(crate::admin::FosResponse, Option<String>), String> {
    let status = response.get_status().as_u16();
    let etag = response.get_header_str("etag").map(str::to_owned);
    let retry_after =
        crate::admin::transport::parse_retry_after(response.get_header_str("retry-after"));
    let body = crate::admin::transport::read_fos_body(
        response.take_body(),
        status,
        response_limit,
        bytes_read,
    )?;
    if started.elapsed() >= timeout {
        return Err("backend_deadline".into());
    }
    Ok((
        crate::admin::FosResponse {
            retry_after,
            status,
            body,
            cdn_cache: None,
        },
        etag,
    ))
}

fn bounded_send_with_timeout(
    request: Request,
    backend: &str,
    timeout: std::time::Duration,
) -> Result<fastly::Response, String> {
    send_with_timeout(request, backend, timeout, true)
}

fn send_with_timeout(
    request: Request,
    backend: &str,
    timeout: std::time::Duration,
    pass: bool,
) -> Result<fastly::Response, String> {
    if timeout.is_zero() {
        return Err("backend_deadline".into());
    }
    let started = Instant::now();
    let pending = request
        .with_pass(pass)
        .send_async(backend)
        .map_err(|error| send_error_category(&error, "backend_send_failed"))?;
    wait_pending(pending, started, timeout)
}

/// Polls `pending` until its headers arrive or `timeout` after `started` passes.
fn wait_pending(
    mut pending: fastly::http::request::PendingRequest,
    started: Instant,
    timeout: std::time::Duration,
) -> Result<fastly::Response, String> {
    loop {
        if started.elapsed() >= timeout {
            return Err("backend_deadline".into());
        }
        pending = match pending.poll() {
            fastly::http::request::PollResult::Done(result) => {
                return result
                    .map_err(|error| send_error_category(&error, "backend_poll_failed").into())
            }
            fastly::http::request::PollResult::Pending(pending) => pending,
        };
        std::thread::sleep(
            std::time::Duration::from_millis(10).min(timeout.saturating_sub(started.elapsed())),
        );
    }
}

fn send_error_category(
    error: &fastly::http::request::SendError,
    fallback: &'static str,
) -> &'static str {
    use fastly::http::request::SendErrorCause;
    match error.root_cause() {
        SendErrorCause::DnsTimeout => "backend_dns_timeout",
        SendErrorCause::DnsError { .. } => "backend_dns_error",
        SendErrorCause::DestinationNotFound => "backend_not_found",
        SendErrorCause::DestinationUnavailable => "backend_unavailable",
        SendErrorCause::DestinationIpUnroutable => "backend_unroutable",
        SendErrorCause::ConnectionRefused => "backend_connection_refused",
        SendErrorCause::ConnectionTerminated => "backend_connection_terminated",
        SendErrorCause::ConnectionTimeout => "backend_connection_timeout",
        SendErrorCause::ConnectionLimitReached => "backend_connection_limit",
        SendErrorCause::TlsProtocolError => "backend_tls_protocol_error",
        SendErrorCause::TlsCertificateError => "backend_tls_certificate_error",
        SendErrorCause::TlsAlertReceived { .. } => "backend_tls_alert",
        SendErrorCause::TlsConfigurationError => "backend_tls_configuration_error",
        SendErrorCause::HttpResponseTimeout => "backend_response_timeout",
        SendErrorCause::HttpIncompleteResponse => "backend_incomplete_response",
        SendErrorCause::HttpResponseHeaderSectionTooLarge
        | SendErrorCause::HttpResponseBodyTooLarge => "backend_response_limit",
        SendErrorCause::HttpProtocolError | SendErrorCause::HttpResponseStatusInvalid => {
            "backend_http_protocol_error"
        }
        SendErrorCause::IoError(_) => "backend_io_error",
        SendErrorCause::InternalError(detail) => {
            eprintln!(
                "fla backend_internal_error backend={} detail={detail:?}",
                error.backend_name()
            );
            "backend_internal_error"
        }
        _ => fallback,
    }
}

fn api_resource(path: &str) -> &'static str {
    if path.contains("/secrets") {
        "secret"
    } else if path.contains("/dictionary/") {
        "dictionary"
    } else if path.contains("/access-keys") {
        "fos_key"
    } else if path.contains("/version/") {
        "version"
    } else {
        "service"
    }
}

struct FastlyApi<'a> {
    runtime: &'a FastlyRuntime,
    token: String,
}
impl CheckApi for FastlyApi<'_> {
    fn get(&mut self, path: &str) -> Result<(u16, Value), String> {
        let response = self.runtime.admin_api(crate::admin::ApiRequest {
            method: "GET",
            path,
            query: "",
            token: &self.token,
            body: None,
            timeout: FASTLY_API_TIMEOUT,
        })?;
        Ok((response.status, response.body))
    }
}

const KV_VALUE_MAX_BYTES: usize = 25 * 1024 * 1024;
const CORE_CACHE_MAX_BYTES: usize = 16 * 1024 * 1024;

fn read_bounded(
    mut body: impl Read,
    max_bytes: usize,
    too_large: &'static str,
    unavailable: &'static str,
) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    let mut buffer = [0; 8192];
    loop {
        let remaining = max_bytes - bytes.len();
        let read_limit = buffer.len().min(remaining + 1);
        let count = match body.read(&mut buffer[..read_limit]) {
            Ok(count) => count,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(unavailable.into()),
        };
        if count == 0 {
            return Ok(bytes);
        }
        if count > remaining {
            return Err(too_large.into());
        }
        if bytes.capacity() - bytes.len() < count {
            let capacity = bytes.capacity().saturating_mul(2).max(bytes.len() + count);
            bytes
                .try_reserve_exact(capacity.min(max_bytes) - bytes.len())
                .map_err(|_| unavailable)?;
        }
        bytes.extend_from_slice(&buffer[..count]);
    }
}

#[derive(serde::Deserialize)]
struct LegacyOutbox {
    ndjson: String,
}

fn kv_coord_cache_allowed(cache_ops: u32) -> bool {
    cache_ops + 2 < crate::shell::CACHE_OP_BUDGET
}

fn decode_outbox_body(bytes: Vec<u8>) -> Result<String, String> {
    let trimmed = bytes.trim_ascii_start();
    if trimmed.starts_with(b"{\"ndjson\":") || trimmed.starts_with(b"{\"_kv_written_ms\":") {
        if let Ok(legacy) = serde_json::from_slice::<LegacyOutbox>(&bytes) {
            return Ok(legacy.ndjson);
        }
    }
    String::from_utf8(bytes).map_err(|_| "invalid_live_source".into())
}

fn bounded_json(body: fastly::Body) -> Result<Value, String> {
    bounded_json_with_limit(body, 2_097_152)
}

fn bounded_json_with_limit(body: fastly::Body, max_bytes: usize) -> Result<Value, String> {
    let bytes = read_bounded(
        body,
        max_bytes,
        "backend_response_too_large",
        "backend_body_unavailable",
    )?;
    if bytes.is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_slice(&bytes).map_err(|_| "backend_json_invalid".into())
}

struct Probe<'a> {
    runtime: &'a FastlyRuntime,
}
impl CheckProbe for Probe<'_> {
    fn probe(&mut self, host: &str, path: &str) -> Result<u16, String> {
        if host == self.runtime.required("compute_host")? && path == "/" {
            let worker = self.runtime.required("worker_host")?;
            return crate::shell::unauthenticated_probe_status(self.runtime, || {
                bounded_send_with_timeout(
                    Request::get(format!("https://{worker}/")),
                    "fla_worker",
                    PEER_TIMEOUT,
                )
                .map(|response| response.get_status().as_u16())
                .map_err(|_| "peer_probe_unavailable".into())
            });
        }
        let Some(region) = host
            .strip_suffix(".object.fastlystorage.app")
            .filter(|r| path == "/" && crate::catalog::is_valid_fos_region(r))
        else {
            return Err("probe_target_invalid".into());
        };
        let backend = fos_backend(region);
        bounded_send_with_timeout(
            Request::get(format!("https://{host}/")),
            &backend,
            FOS_TIMEOUT,
        )
        .map(|response| response.get_status().as_u16())
        .map_err(|_| "fos_probe_unavailable".into())
    }
}

/// Shard requests relayed to the main service by the worker service's `RELAY_PATH`.
pub fn is_relayed_shard(request: &crate::http::Request) -> bool {
    request.method == "POST"
        && request.header("x-fla-worker-key").is_some()
        && [
            crate::ingest::worker::PATH,
            crate::ingest::worker::RANGE_PATH,
        ]
        .contains(&request.path.as_str())
}

pub fn worker(request: &crate::http::Request, runtime: &FastlyRuntime) -> crate::http::Response {
    if !crate::ingest::worker::authorized(runtime, request) {
        return crate::http::Response::new(403, "Forbidden").private();
    }
    if (request.method.as_str(), request.path.as_str()) == ("POST", "/_internal/delete") {
        return crate::ingest::retention::handle_worker_delete(runtime, request);
    }
    if request.method == "POST"
        && [
            crate::ingest::worker::PATH,
            crate::ingest::worker::RANGE_PATH,
        ]
        .contains(&request.path.as_str())
    {
        return crate::ingest::worker::handle_worker_ingest(runtime, request);
    }
    if (request.method.as_str(), request.path.as_str())
        == ("POST", crate::ingest::worker::RELAY_PATH)
    {
        return crate::ingest::worker::handle_worker_relay(runtime, request);
    }
    if (request.method.as_str(), request.path.as_str()) == ("POST", crate::admin::stage::PATH) {
        return crate::admin::stage::handle_worker_stage(runtime, request);
    }
    let data = match (request.method.as_str(), request.path.as_str()) {
        ("GET", "/healthz") => json!({"healthy":true}),
        ("GET", "/version") => json!({"build_sha":env!("FLA_BUILD_SHA")}),
        ("GET", "/_internal/probe") => {
            let result = runtime.required("compute_host").and_then(|host| {
                bounded_send_with_timeout(
                    Request::get(format!("https://{host}/")),
                    "fla_compute",
                    PEER_TIMEOUT,
                )
                .map(|response| response.get_status().as_u16())
                .map_err(|_| "direct_probe_unavailable".into())
            });
            match result {
                Ok(status) => json!({"status":status}),
                Err(_) => return crate::http::Response::new(503, "Probe unavailable").private(),
            }
        }
        _ => return crate::http::Response::new(404, "Not found").private(),
    };
    crate::http::Response::json(200, &data)
}

#[cfg(test)]
mod platform_metrics_tests {
    use super::{fetch_platform_metrics, read_bounded};
    use serde_json::json;
    use std::cell::RefCell;

    fn response(body: serde_json::Value) -> crate::admin::ApiResponse {
        crate::admin::ApiResponse {
            status: 200,
            body,
            retry_after: None,
        }
    }

    #[test]
    fn batches_metrics_and_follows_top_level_pagination() {
        let calls = RefCell::new(Vec::new());
        let mut page = 0;
        let body = fetch_platform_metrics(
            "service/id",
            0,
            3_600,
            &["requests", "bandwidth"],
            None,
            |path, query| {
                calls.borrow_mut().push((path.to_owned(), query.to_owned()));
                page += 1;
                if page == 1 {
                    Ok(response(json!({
                        "data": [{"timestamp": "1970-01-01T00:00:00Z", "requests": 2}],
                        "next_cursor": "page/2",
                    })))
                } else {
                    Ok(response(json!({
                        "data": [{"timestamp": "1970-01-01T01:00:00Z", "bandwidth": 4}],
                        "next_cursor": null,
                    })))
                }
            },
        )
        .unwrap();

        assert_eq!(body["data"].as_array().unwrap().len(), 2);
        assert_eq!(
            calls.into_inner(),
            [
                (
                    "/metrics/v2/platform/entities/service%2Fid/hourly".to_owned(),
                    "from=1970-01-01T00:00:00Z&to=1970-01-01T01:00:00Z&metric=requests,bandwidth&limit=10000".to_owned(),
                ),
                (
                    "/metrics/v2/platform/entities/service%2Fid/hourly".to_owned(),
                    "from=1970-01-01T00:00:00Z&to=1970-01-01T01:00:00Z&metric=requests,bandwidth&limit=10000&cursor=page%2F2".to_owned(),
                ),
            ]
        );
    }

    #[test]
    fn rejects_non_string_pagination_cursors() {
        let result = fetch_platform_metrics("svc", 0, 3_600, &["requests"], None, |_, _| {
            Ok(response(json!({"data": [], "next_cursor": 7})))
        });

        assert!(result.is_err());
    }

    #[test]
    fn rejects_out_of_window_and_duplicate_timestamps() {
        for data in [
            json!([{"timestamp": "1970-01-01T01:00:00Z", "requests": 1}]),
            json!([
                {"timestamp": "1970-01-01T00:00:00Z", "requests": 1},
                {"timestamp": "1970-01-01T00:00:00+00:00", "requests": 2},
            ]),
        ] {
            let result = fetch_platform_metrics("svc", 30, 3_600, &["requests"], None, |_, _| {
                Ok(response(json!({"data": data})))
            });
            assert!(result.is_err());
        }
    }

    #[test]
    fn rejects_repeated_pagination_cursors() {
        let result = fetch_platform_metrics("svc", 0, 3_600, &["requests"], None, |_, _| {
            Ok(response(json!({"data": [], "next_cursor": "same"})))
        });

        assert_eq!(result.unwrap_err(), "platform_metrics_pagination_loop");
    }

    #[test]
    fn read_bounded_caps_allocation_and_rejects_oversized_input() {
        let data = vec![b'a'; 20_000];
        let out = read_bounded(&data[..], 20_000, "too_large", "unavail").unwrap();
        assert_eq!(out.len(), 20_000);
        assert!(out.capacity() <= 20_000);

        let err = read_bounded(&data[..], 19_999, "too_large", "unavail").unwrap_err();
        assert_eq!(err, "too_large");
    }
}

#[cfg(test)]
mod req_kv_memo_tests {
    use super::{resolve_admin_get_many, ReqKvMemo};
    use crate::admin::Record;
    use serde_json::json;
    use std::cell::{Cell, RefCell};
    use std::collections::BTreeMap;

    fn rec(gen: &str, n: u64) -> Record {
        Record {
            generation: gen.into(),
            value: json!({ "n": n }),
        }
    }

    #[test]
    fn memoizes_non_cacheable_keys_without_touching_core_cache() {
        let memo = ReqKvMemo::default();
        let kv_reads = Cell::new(0u32);
        let core_cache_ops = Cell::new(0u32);
        let current = RefCell::new(Some(rec("1", 10)));
        let keys = [
            "ingest:watermark",
            "ingest:plan",
            "summary:request_bundle_state",
            "cron:state",
            "auth:state",
        ];

        for key in keys {
            let first = memo
                .get_with(key, || {
                    kv_reads.set(kv_reads.get() + 1);
                    Ok(current.borrow().clone())
                })
                .unwrap();
            let second = memo
                .get_with(key, || {
                    kv_reads.set(kv_reads.get() + 1);
                    Ok(Some(rec("9", 99)))
                })
                .unwrap();
            assert_eq!(first, Some(rec("1", 10)), "{key}");
            assert_eq!(second, Some(rec("1", 10)), "{key}");
            assert_eq!(core_cache_ops.get(), 0, "{key}");
        }
        assert_eq!(kv_reads.get(), keys.len() as u32);

        // Cacheable keys must never be stored in the non-cacheable request memo.
        let cached = memo
            .get_with("svc:abc", || {
                kv_reads.set(kv_reads.get() + 1);
                Ok(Some(rec("1", 1)))
            })
            .unwrap();
        assert_eq!(cached, Some(rec("1", 1)));
        assert_eq!(memo.get("svc:abc"), None);
    }

    #[test]
    fn memoizes_misses_and_does_not_memoize_errors() {
        let memo = ReqKvMemo::default();
        let kv_reads = Cell::new(0u32);

        let first = memo
            .get_with("ingest:plan", || {
                kv_reads.set(kv_reads.get() + 1);
                Ok(None)
            })
            .unwrap();
        let second = memo
            .get_with("ingest:plan", || {
                kv_reads.set(kv_reads.get() + 1);
                Ok(Some(rec("2", 2)))
            })
            .unwrap();
        assert_eq!(first, None);
        assert_eq!(second, None);
        assert_eq!(kv_reads.get(), 1);

        let err = memo.get_with("cron:state", || {
            kv_reads.set(kv_reads.get() + 1);
            Err("transient".into())
        });
        assert_eq!(err.unwrap_err(), "transient");
        let recovered = memo
            .get_with("cron:state", || {
                kv_reads.set(kv_reads.get() + 1);
                Ok(Some(rec("3", 3)))
            })
            .unwrap();
        assert_eq!(recovered, Some(rec("3", 3)));
        assert_eq!(kv_reads.get(), 3);
    }

    #[test]
    fn invalidation_and_bypass_force_fresh_reads() {
        let memo = ReqKvMemo::default();
        let kv_reads = Cell::new(0u32);
        let store = RefCell::new(BTreeMap::from([(
            "ingest:watermark".to_owned(),
            rec("1", 1),
        )]));
        let read = |key: &str| {
            memo.get_with(key, || {
                kv_reads.set(kv_reads.get() + 1);
                Ok(store.borrow().get(key).cloned())
            })
            .unwrap()
        };

        assert_eq!(read("ingest:watermark"), Some(rec("1", 1)));
        assert_eq!(kv_reads.get(), 1);

        // Simulated direct/fresh bypass invalidates without repopulating the memo.
        store
            .borrow_mut()
            .insert("ingest:watermark".into(), rec("2", 2));
        let direct = memo.bypass_with("ingest:watermark", || {
            kv_reads.set(kv_reads.get() + 1);
            store.borrow().get("ingest:watermark").cloned()
        });
        assert_eq!(direct, Some(rec("2", 2)));
        assert_eq!(memo.get("ingest:watermark"), None);
        assert_eq!(read("ingest:watermark"), Some(rec("2", 2)));
        assert_eq!(kv_reads.get(), 3);

        // Simulated mutation invalidation clears the memoized entry.
        store
            .borrow_mut()
            .insert("ingest:watermark".into(), rec("3", 3));
        memo.invalidate("ingest:watermark");
        assert_eq!(read("ingest:watermark"), Some(rec("3", 3)));
        assert_eq!(kv_reads.get(), 4);
    }

    #[test]
    fn resolve_admin_get_many_reuses_and_dedups_non_cacheable_keys() {
        let memo = ReqKvMemo::default();
        let fetched = RefCell::new(Vec::<String>::new());
        let core_cache_ops = Cell::new(0u32);

        let first = resolve_admin_get_many(
            &[
                "ingest:watermark",
                "ingest:watermark",
                "svc:1",
                "cron:state",
            ],
            |key| {
                core_cache_ops.set(core_cache_ops.get() + 1);
                (key == "svc:1").then(|| Some(rec("s1", 99)))
            },
            &memo,
            |keys, results, pending| {
                for &idx in pending {
                    let key = keys[idx];
                    fetched.borrow_mut().push(key.to_owned());
                    results[idx] = Some(Ok((key == "ingest:watermark").then(|| rec("w1", 7))));
                }
            },
        );
        assert_eq!(
            fetched.borrow().as_slice(),
            ["ingest:watermark", "cron:state"]
        );
        assert_eq!(core_cache_ops.get(), 1);
        assert_eq!(first[0].as_ref().unwrap(), &Some(rec("w1", 7)));
        assert_eq!(first[1].as_ref().unwrap(), &Some(rec("w1", 7)));
        assert_eq!(first[2].as_ref().unwrap(), &Some(rec("s1", 99)));
        assert_eq!(first[3].as_ref().unwrap(), &None);

        fetched.borrow_mut().clear();
        let second = resolve_admin_get_many(
            &["ingest:watermark", "cron:state"],
            |_| {
                core_cache_ops.set(core_cache_ops.get() + 1);
                None
            },
            &memo,
            |keys, _, pending| {
                for &idx in pending {
                    fetched.borrow_mut().push(keys[idx].to_owned());
                }
            },
        );
        assert!(fetched.borrow().is_empty());
        assert_eq!(core_cache_ops.get(), 1);
        assert_eq!(second[0].as_ref().unwrap(), &Some(rec("w1", 7)));
        assert_eq!(second[1].as_ref().unwrap(), &None);
    }
}

#[cfg(test)]
mod cas_and_cdn_tests {
    use super::{
        coordination_key_label, decode_outbox_body, kv_coord_cache_allowed,
        validate_cdn_body_length,
    };

    #[test]
    fn decode_outbox_body_reads_raw_ndjson_and_legacy_json_wrappers() {
        let raw = "{\"kind\":\"cron_runs\",\"timestamp\":1}\n{\"kind\":\"ingest_files\",\"timestamp\":2}\n";
        let raw_bytes = raw.as_bytes().to_vec();
        let raw_ptr = raw_bytes.as_ptr();
        let decoded = decode_outbox_body(raw_bytes).unwrap();
        assert_eq!(decoded, raw);
        assert_eq!(decoded.as_ptr(), raw_ptr);
        let legacy = format!(r#"{{"ndjson":{}}}"#, serde_json::json!(raw));
        assert_eq!(decode_outbox_body(legacy.into_bytes()).unwrap(), raw);
        let legacy_ts = format!(
            r#"{{"_kv_written_ms":123,"ndjson":{}}}"#,
            serde_json::json!(raw)
        );
        assert_eq!(decode_outbox_body(legacy_ts.into_bytes()).unwrap(), raw);
        assert!(decode_outbox_body(vec![0xff, 0xfe]).is_err());
    }

    #[test]
    fn kv_coord_cache_allowed_keeps_coordination_active_until_two_ops_left() {
        assert!(kv_coord_cache_allowed(0));
        assert!(kv_coord_cache_allowed(56));
        assert!(kv_coord_cache_allowed(61));
        assert!(!kv_coord_cache_allowed(62));
        assert!(!kv_coord_cache_allowed(63));
    }

    #[test]
    fn coordination_key_label_maps_known_and_unknown_keys() {
        for key in [
            crate::ingest::PLAN_KEY,
            crate::ingest::WATERMARK_KEY,
            crate::ingest::compaction::STATE_KEY,
            crate::ingest::bundle::STATE_KEY,
            crate::ingest::bundle::CMCD_STATE_KEY,
            crate::ingest::bundle::RUM_STATE_KEY,
            "cron:state",
            "ingest:rum:watermark",
            "ingest:rum:plan",
        ] {
            assert_eq!(coordination_key_label(key), key);
        }
        assert_eq!(coordination_key_label("logs:cursor:abc"), "logs:cursor");
        assert_eq!(coordination_key_label("svc:123"), "other");
        assert_eq!(coordination_key_label("unknown:key"), "other");
    }

    #[test]
    fn validate_cdn_body_length_checks_unencoded_200_and_206() {
        assert_eq!(
            validate_cdn_body_length(200, Some("100"), None, 100),
            Ok(())
        );
        assert_eq!(
            validate_cdn_body_length(200, Some("100"), None, 99),
            Err("cdn_body_truncated")
        );
        assert_eq!(
            validate_cdn_body_length(206, Some("100"), Some("identity"), 99),
            Err("cdn_body_truncated")
        );
        assert_eq!(
            validate_cdn_body_length(200, Some("100"), Some("gzip"), 250),
            Ok(())
        );
        assert_eq!(validate_cdn_body_length(404, Some("100"), None, 0), Ok(()));
        assert_eq!(validate_cdn_body_length(200, None, None, 42), Ok(()));
        assert_eq!(
            validate_cdn_body_length(200, Some("not-a-number"), None, 42),
            Ok(())
        );
    }
}
