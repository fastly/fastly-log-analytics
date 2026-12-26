use super::projection::{Kv, KvRecord, ProjectedStore};
use super::{parse_kv_meta, StateError};
use crate::sdk::CacheOpsCounters;
use ::fastly::kv_store::{InsertMode, KVStore, KVStoreError, LookupResponse, PendingLookupHandle};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const AUTH_PROJ_SURROGATE_KEY: &str = "fla-auth-proj";
// Normal auth mutations rotate `root_gen` in the cache key; 300s bounds the blind window for
// out-of-band KV repairs without purging `fla-auth-proj` manually.
const AUTH_PROJ_MARKER_TTL: Duration = Duration::from_secs(300);

pub struct SdkKv {
    store: Option<KVStore>,
    kv_ops: Rc<Cell<u32>>,
    cache_ops: CacheOpsCounters,
    writes: RefCell<BTreeMap<String, u64>>,
    last_root_gen: RefCell<Option<String>>,
}
pub type FastlyState = ProjectedStore<SdkKv>;

fn now_ms() -> u64 {
    compute_common::runtime::now_ms()
}

fn auth_proj_cache_key(key: &str, root_gen: &str) -> ::fastly::cache::core::CacheKey {
    ::fastly::cache::core::CacheKey::copy_from_slice(
        format!("fla:authproj:v1:{root_gen}:{key}").as_bytes(),
    )
}

fn cache_projection_marker_lookup(
    key: &str,
    root_gen: Option<&str>,
    cache_ops: &CacheOpsCounters,
) -> Option<KvRecord> {
    let root_gen = root_gen.filter(|_| key.starts_with("auth:projection:"))?;
    if !cache_ops.charge_lookup() {
        return None;
    }
    let found = ::fastly::cache::core::lookup(auth_proj_cache_key(key, root_gen))
        .execute()
        .ok()??;
    let mut stream = found.to_stream().ok()?;
    let mut body = [0u8; 5];
    let mut len = 0usize;
    while len < body.len() {
        match std::io::Read::read(&mut stream, &mut body[len..]) {
            Ok(0) => break,
            Ok(n) => len += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return None,
        }
    }
    if &body[..len] != b"true" {
        return None;
    }
    Some(KvRecord {
        generation: "0".into(),
        revision: None,
        value: body[..len].to_vec(),
    })
}

fn cache_projection_marker_store(
    key: &str,
    root_gen: Option<&str>,
    value: &[u8],
    cache_ops: &CacheOpsCounters,
) {
    if value != b"true" {
        return;
    }
    let Some(root_gen) = root_gen.filter(|_| key.starts_with("auth:projection:")) else {
        return;
    };
    if !cache_ops.charge_replace() {
        return;
    }
    use ::fastly::cache::core::{self, ReplaceStrategy};
    // Idempotent "true" marker: Immediate avoids stalling cold-POP auth reads behind one writer.
    let Ok(replace) = core::replace(auth_proj_cache_key(key, root_gen))
        .replace_strategy(ReplaceStrategy::Immediate)
        .begin()
    else {
        return;
    };
    let Ok(mut stream) = replace
        .known_length(value.len() as u64)
        .surrogate_keys([AUTH_PROJ_SURROGATE_KEY])
        .execute(AUTH_PROJ_MARKER_TTL)
    else {
        return;
    };
    if std::io::Write::write_all(&mut stream, value).is_ok() {
        let _ = stream.finish();
    }
}

impl FastlyState {
    pub fn open() -> Result<Self, StateError> {
        Self::open_with_counters(Rc::new(Cell::new(0)), CacheOpsCounters::default())
    }
    pub fn open_with_counters(
        kv_ops: Rc<Cell<u32>>,
        cache_ops: CacheOpsCounters,
    ) -> Result<Self, StateError> {
        let store =
            KVStore::open("fla_state").map_err(|_| StateError("KV store link failed".into()))?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| StateError("clock unavailable".into()))?
            .as_secs();
        Ok(Self::new(
            SdkKv {
                store,
                kv_ops,
                cache_ops,
                writes: RefCell::new(BTreeMap::new()),
                last_root_gen: RefCell::new(None),
            },
            now,
        ))
    }
}
impl SdkKv {
    fn charge_kv_op(&self) -> Result<(), StateError> {
        let used = self.kv_ops.get();
        if used >= crate::shell::KV_OP_BUDGET {
            return Err(StateError("kv_op_budget_exhausted".into()));
        }
        self.kv_ops.set(used.saturating_add(1));
        Ok(())
    }
    fn finish_lookup(
        &self,
        key: &str,
        mut response: LookupResponse,
        root_gen: Option<&str>,
    ) -> KvRecord {
        let generation = response.current_generation().to_string();
        let (revision, written_ms) = response
            .metadata()
            .map(|b| parse_kv_meta(&b))
            .unwrap_or((None, None));
        if let Some(ts) = written_ms {
            self.writes.borrow_mut().insert(key.into(), ts);
        }
        let value = response.take_body_bytes();
        if key == "auth:state" {
            *self.last_root_gen.borrow_mut() = Some(generation.clone());
        } else {
            cache_projection_marker_store(key, root_gen, &value, &self.cache_ops);
        }
        KvRecord {
            generation,
            revision,
            value,
        }
    }
}
impl Kv for SdkKv {
    fn get(&self, key: &str) -> Result<Option<KvRecord>, StateError> {
        let root_gen = self.last_root_gen.borrow().clone();
        if let Some(record) =
            cache_projection_marker_lookup(key, root_gen.as_deref(), &self.cache_ops)
        {
            return Ok(Some(record));
        }
        let store = self
            .store
            .as_ref()
            .ok_or_else(|| StateError("fla_state is not linked".into()))?;
        for attempt in 0..2 {
            if attempt > 0 {
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            self.charge_kv_op()?;
            match store.lookup(key) {
                Ok(response) => {
                    return Ok(Some(self.finish_lookup(key, response, root_gen.as_deref())));
                }
                Err(KVStoreError::ItemNotFound) => {
                    if key == "auth:state" {
                        *self.last_root_gen.borrow_mut() = None;
                    }
                    return Ok(None);
                }
                Err(_) if attempt == 0 && self.kv_ops.get() < crate::shell::KV_OP_BUDGET => {
                    continue
                }
                Err(_) => return Err(StateError("KV lookup failed".into())),
            }
        }
        Err(StateError("KV lookup failed".into()))
    }
    fn get_many(&self, keys: &[&str]) -> Vec<Result<Option<KvRecord>, StateError>> {
        if keys.is_empty() {
            return Vec::new();
        }
        let root_gen = (!keys.contains(&"auth:state"))
            .then(|| self.last_root_gen.borrow().clone())
            .flatten();
        let mut results: Vec<Result<Option<KvRecord>, StateError>> =
            vec![Err(StateError("KV lookup failed".into())); keys.len()];
        let mut pending = Vec::with_capacity(keys.len());
        for (idx, &key) in keys.iter().enumerate() {
            if let Some(record) =
                cache_projection_marker_lookup(key, root_gen.as_deref(), &self.cache_ops)
            {
                results[idx] = Ok(Some(record));
            } else {
                pending.push(idx);
            }
        }
        if pending.is_empty() {
            return results;
        }
        let Some(store) = self.store.as_ref() else {
            for idx in pending {
                results[idx] = Err(StateError("fla_state is not linked".into()));
            }
            return results;
        };
        enum Launch {
            Handle(PendingLookupHandle),
            Done(Result<Option<KvRecord>, StateError>),
            Failed,
        }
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
                if let Err(err) = self.charge_kv_op() {
                    launched.push((idx, Launch::Done(Err(err))));
                    continue;
                }
                let launch = match store.build_lookup().execute_async(key) {
                    Ok(handle) => Launch::Handle(handle),
                    Err(KVStoreError::ItemNotFound) => {
                        if key == "auth:state" {
                            *self.last_root_gen.borrow_mut() = None;
                        }
                        Launch::Done(Ok(None))
                    }
                    Err(_) => Launch::Failed,
                };
                launched.push((idx, launch));
            }
            let mut failed = Vec::new();
            for (idx, launch) in launched {
                let key = keys[idx];
                match launch {
                    Launch::Done(res) => results[idx] = res,
                    Launch::Failed => failed.push(idx),
                    Launch::Handle(handle) => match store.pending_lookup_wait(handle) {
                        Ok(response) => {
                            results[idx] =
                                Ok(Some(self.finish_lookup(key, response, root_gen.as_deref())));
                        }
                        Err(KVStoreError::ItemNotFound) => {
                            if key == "auth:state" {
                                *self.last_root_gen.borrow_mut() = None;
                            }
                            results[idx] = Ok(None);
                        }
                        Err(_) => failed.push(idx),
                    },
                }
            }
            if attempt == 0 && self.kv_ops.get() < crate::shell::KV_OP_BUDGET {
                pending = failed;
            }
        }
        results
    }
    fn put(
        &self,
        key: &str,
        expected: Option<&str>,
        value: &[u8],
        revision: Option<u64>,
    ) -> Result<bool, StateError> {
        if let Some(last) = self.writes.borrow().get(key).copied() {
            let delay = crate::admin::kv_write_delay_ms(last, now_ms()).map_err(StateError)?;
            if delay > 0 {
                std::thread::sleep(std::time::Duration::from_millis(delay));
            }
        }
        let store = self
            .store
            .as_ref()
            .ok_or_else(|| StateError("fla_state is not linked".into()))?;
        let parsed_gen = match expected {
            Some(generation) => Some(
                generation
                    .parse::<u64>()
                    .map_err(|_| StateError("invalid KV generation".into()))?,
            ),
            None => None,
        };
        let ttl = if key.starts_with("webauthn_challenge:") {
            serde_json::from_slice::<serde_json::Value>(value)
                .ok()
                .and_then(|v| v["expires_at"].as_u64())
                .map(|expires| {
                    let now = now_ms() / 1000;
                    std::time::Duration::from_secs(expires.saturating_sub(now).max(1))
                })
        } else {
            None
        };
        let rev_prefix = revision.map(|v| v.to_string()).unwrap_or_default();
        for attempt in 0..2 {
            if attempt > 0 {
                std::thread::sleep(std::time::Duration::from_millis(1_100));
            }
            self.charge_kv_op()?;
            let timestamp = now_ms();
            let meta = format!("{rev_prefix}@{timestamp}");
            let mut builder = store.build_insert().metadata(&meta);
            builder = match parsed_gen {
                Some(g) => builder.if_generation_match(g),
                None => builder.mode(InsertMode::Add),
            };
            if let Some(ttl) = ttl {
                builder = builder.time_to_live(ttl);
            }
            match builder.execute(key, value.to_vec()) {
                Ok(()) => {
                    self.writes.borrow_mut().insert(key.into(), timestamp);
                    if key == "auth:state" {
                        *self.last_root_gen.borrow_mut() = None;
                    }
                    return Ok(true);
                }
                Err(KVStoreError::ItemPreconditionFailed) => return Ok(false),
                Err(_) if attempt == 0 => continue,
                Err(_) => return Err(StateError("KV generation write failed".into())),
            }
        }
        Err(StateError("KV generation write failed".into()))
    }
}
