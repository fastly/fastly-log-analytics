//! Hour-aligned listing of a dataset's day folders that serves closed hours from Core Cache.
//!
//! A cached hour is keyed by the watermark's `manifest_gen`, which every commit that adds a
//! window to a closed hour bumps (`super::manifest_hour_closed`), so a late window is never
//! hidden behind a cached listing. Hours are stored only when no plan is in flight, because an
//! uncommitted plan's outputs are listed but may still be deleted by its cleanup, and only
//! between the retention edge and the closed edge.

use super::{
    hour_dir, hour_floor, rfc3339, settle_s, storage::Object, storage::Store, PLAN_KEY,
    WATERMARK_KEY,
};
use crate::{
    admin::Service,
    shell::{cache_ops_remaining, Runtime},
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::time::Duration;

/// Seconds a reader waits past `manifest_hour_closed` before caching an hour, so a writer whose
/// clock runs behind the reader's still bumps the generation for that hour.
pub const CLOSE_MARGIN_S: i64 = 600;
/// Hours this close to the retention cutoff are never cached, since retention may delete them.
const RETENTION_MARGIN_S: i64 = 2 * 86_400;
const TTL: Duration = Duration::from_secs(3600);
/// Core Cache operations left for the rest of the execution.
const CACHE_OPS_RESERVE: u32 = 4;
const LIST_PAGE: usize = 1000;

/// Objects in key order, and the `start-after` key the day continues from (`None`: day done).
pub struct Block {
    pub objects: Vec<Object>,
    pub next: Option<String>,
}

/// Already-fetched stream publication state used to avoid re-reading watermark and plan KV keys.
pub struct StreamState<'a> {
    pub manifest_gen: u64,
    pub run_id: Option<&'a str>,
    pub plan_id: Option<&'a str>,
}

/// Owned variant of [`StreamState`] returned by [`Lister::finish_with_state`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedStreamState {
    pub manifest_gen: u64,
    pub run_id: Option<String>,
    pub plan_id: Option<String>,
}

impl OwnedStreamState {
    pub fn as_borrowed(&self) -> StreamState<'_> {
        StreamState {
            manifest_gen: self.manifest_gen,
            run_id: self.run_id.as_deref(),
            plan_id: self.plan_id.as_deref(),
        }
    }
}

struct Cache {
    generation: u64,
    run_id: Option<String>,
    prefetched_plan_id: Option<Option<String>>,
    /// Hours in `[from, before)` may be cached.
    from: i64,
    before: i64,
    namespace: String,
    surrogate: String,
    plan_key: String,
    ttl: Duration,
}

pub struct Lister<'a, 's, R: Runtime> {
    store: &'s Store<'a, R>,
    root: String,
    cache: Option<Cache>,
    pending: Vec<(String, Vec<u8>)>,
}

/// `{root}year=/month=/day=/` folder of the day starting at `day`.
pub fn day_dir(day: i64) -> String {
    let dir = hour_dir(day);
    dir.split("hour=").next().unwrap_or("").to_owned()
}

/// Start of the hour a key under `root` is filed in, and whether the key is exactly that hour's
/// (or day's) folder rather than an object inside it.
fn key_hour(root: &str, key: &str) -> Option<(i64, bool)> {
    let mut parts = key.strip_prefix(root)?.split('/');
    let mut number = |name: &str| -> Option<u32> { parts.next()?.strip_prefix(name)?.parse().ok() };
    let (year, month, day) = (number("year=")?, number("month=")?, number("day=")?);
    let date = time::Date::from_calendar_date(
        i32::try_from(year).ok()?,
        time::Month::try_from(u8::try_from(month).ok()?).ok()?,
        u8::try_from(day).ok()?,
    )
    .ok()?;
    let start = date.midnight().assume_utc().unix_timestamp();
    match parts.next() {
        None | Some("") => Some((start, true)),
        Some(hour) => {
            let hour: i64 = hour.strip_prefix("hour=")?.parse().ok()?;
            if !(0..24).contains(&hour) {
                return None;
            }
            let rest: Vec<&str> = parts.collect();
            Some((start + hour * 3600, rest.is_empty() || rest == [""]))
        }
    }
}

impl<'a, 's, R: Runtime> Lister<'a, 's, R> {
    /// Lists `root` (a dataset folder ending in `/`). With `cached`, closed hours of
    /// `[first_hour, last_hour]` come from and go to Core Cache; that costs a KV read now and
    /// one in `finish`, both taken from `calls`.
    pub fn new(
        store: &'s Store<'a, R>,
        service: &Service,
        root: &str,
        cached: bool,
        bounds: (i64, i64),
        calls: &mut u32,
    ) -> Self {
        Self::for_stream(
            store,
            service,
            root,
            cached,
            bounds,
            calls,
            (
                WATERMARK_KEY,
                PLAN_KEY,
                service.log_period,
                service.log_retention_days,
            ),
        )
    }

    /// Like [`Self::new`], parameterized for a stream's own watermark, plan, log period, and
    /// retention window (for example RUM).
    pub fn for_stream(
        store: &'s Store<'a, R>,
        service: &Service,
        root: &str,
        cached: bool,
        bounds: (i64, i64),
        calls: &mut u32,
        stream: (&str, &str, u32, u32),
    ) -> Self {
        Self::for_stream_with_state(store, service, root, cached, bounds, calls, stream, None)
    }

    /// Like [`Self::for_stream`], reusing already-fetched publication metadata when provided so
    /// neither `watermark_key` nor `plan_key` is re-read from KV.
    #[allow(clippy::too_many_arguments)]
    pub fn for_stream_with_state(
        store: &'s Store<'a, R>,
        service: &Service,
        root: &str,
        cached: bool,
        (first_hour, last_hour): (i64, i64),
        calls: &mut u32,
        (watermark_key, plan_key, log_period, retention_days): (&str, &str, u32, u32),
        prefetched: Option<StreamState<'_>>,
    ) -> Self {
        let runtime = store.runtime;
        let now = i64::try_from(runtime.now()).unwrap_or(i64::MAX);
        let settle = i64::try_from(settle_s(log_period)).unwrap_or(i64::MAX);
        let before = hour_floor(now.saturating_sub(settle).saturating_sub(CLOSE_MARGIN_S));
        let oldest = now - i64::from(retention_days) * 86_400 + RETENTION_MARGIN_S;
        let from = hour_floor(oldest + 3599);
        let min_calls = if prefetched.is_some() { 2 } else { 4 };
        let useful = cached
            && first_hour < before
            && last_hour >= from
            && *calls >= min_calls
            && cache_ops_remaining(runtime) > CACHE_OPS_RESERVE;
        let cache = useful
            .then(|| {
                let (generation, run_id, prefetched_plan_id) = match prefetched {
                    Some(state) => (
                        state.manifest_gen,
                        state.run_id.map(str::to_owned),
                        Some(state.plan_id.map(str::to_owned)),
                    ),
                    None => {
                        *calls -= 2;
                        let watermark = runtime.admin_get(watermark_key).ok()?;
                        let value = watermark.map(|r| r.value).unwrap_or(Value::Null);
                        (
                            value["manifest_gen"].as_u64().unwrap_or(0),
                            value["run_id"].as_str().map(str::to_owned),
                            None,
                        )
                    }
                };
                let digest = Sha256::digest(format!("{}\n{root}", service.fos_bucket).as_bytes());
                Some(Cache {
                    generation,
                    run_id,
                    prefetched_plan_id,
                    from,
                    before,
                    namespace: hex::encode(&digest[..8]),
                    surrogate: format!("fla-manifest-{}", service.service_id),
                    plan_key: plan_key.to_owned(),
                    ttl: TTL,
                })
            })
            .flatten();
        Self {
            store,
            root: root.to_owned(),
            cache,
            pending: Vec::new(),
        }
    }

    /// Overrides the Core Cache TTL used when storing closed-hour listings.
    pub fn with_ttl(mut self, ttl: Duration) -> Self {
        if let Some(cache) = self.cache.as_mut() {
            cache.ttl = ttl;
        }
        self
    }

    /// Overrides the Core Cache surrogate tag used when storing closed-hour listings.
    pub fn with_surrogate(mut self, surrogate: String) -> Self {
        if let Some(cache) = self.cache.as_mut() {
            cache.surrogate = surrogate;
        }
        self
    }

    /// Where a listing of the day starting at `day` begins, or of the hour `hour` within it.
    pub fn start(&self, hour: i64) -> String {
        format!("{}{}", self.root, hour_dir(hour))
    }

    pub fn day_start(&self, day: i64) -> String {
        format!("{}{}", self.root, day_dir(day))
    }

    fn cache_key(&self, hour: i64) -> Option<String> {
        let cache = self.cache.as_ref()?;
        (hour >= cache.from && hour < cache.before).then(|| {
            format!(
                "fla-manifest:{}:g{}:{hour}",
                cache.namespace, cache.generation
            )
        })
    }

    fn lookup(&self, hour: i64) -> Option<Vec<Object>> {
        let key = self.cache_key(hour)?;
        let runtime = self.store.runtime;
        if cache_ops_remaining(runtime) <= CACHE_OPS_RESERVE + self.pending.len() as u32 {
            return None;
        }
        let (body, _) = runtime.core_cache_lookup(&key).ok()??;
        let entries: Vec<(String, u64, Option<String>)> = serde_json::from_slice(&body).ok()?;
        Some(
            entries
                .into_iter()
                .map(|(name, size, last_modified)| Object {
                    key: format!("{}{name}", self.root),
                    size,
                    last_modified,
                })
                .collect(),
        )
    }

    fn remember(&mut self, hour: i64, objects: &[Object]) {
        let Some(key) = self.cache_key(hour) else {
            return;
        };
        let entries: Vec<(&str, u64, Option<&str>)> = objects
            .iter()
            .map(|o| {
                (
                    &o.key[self.root.len()..],
                    o.size,
                    o.last_modified.as_deref(),
                )
            })
            .collect();
        if let Ok(body) = serde_json::to_vec(&entries) {
            self.pending.push((key, body));
        }
    }

    /// The next objects of the day starting at `day`, from the `start-after` key `pos` through
    /// hour `last_hour`: one cached hour, or one LIST page cut back to whole hours when it has
    /// more than one. Every whole hour a LIST returns is kept for `finish` to cache.
    pub fn next_block(
        &mut self,
        day: i64,
        pos: &str,
        last_hour: i64,
        used: &mut u32,
    ) -> Result<Block, String> {
        let end = last_hour.min(day + 86_400 - 3600);
        let at = key_hour(&self.root, pos);
        if let Some((hour, true)) = at {
            if hour > end {
                return Ok(Block {
                    objects: Vec::new(),
                    next: None,
                });
            }
            if let Some(objects) = self.lookup(hour) {
                let next = hour + 3600;
                return Ok(Block {
                    objects,
                    next: (next <= end).then(|| self.start(next)),
                });
            }
        }
        *used += 1;
        let page = self.store.list(
            &format!("{}{}", self.root, day_dir(day)),
            Some(pos),
            None,
            LIST_PAGE,
            None,
        )?;
        let mut objects = page.objects;
        let last_folder = self.start(end);
        let past = objects
            .iter()
            .position(|o| o.key > last_folder && !o.key.starts_with(&last_folder));
        let done = page.next_token.is_none() || past.is_some();
        objects.truncate(past.unwrap_or(objects.len()));
        let hours: Vec<Option<i64>> = objects
            .iter()
            .map(|o| key_hour(&self.root, &o.key).map(|(h, _)| h))
            .collect();
        let (next, known_to) = if done {
            (None, Some(end + 3600))
        } else {
            match hours.last().copied().flatten() {
                Some(last) => match hours.iter().position(|h| *h == Some(last)) {
                    Some(cut) if cut > 0 => {
                        objects.truncate(cut);
                        (Some(self.start(last)), Some(last))
                    }
                    _ => (objects.last().map(|o| o.key.clone()), Some(last)),
                },
                None => (objects.last().map(|o| o.key.clone()), None),
            }
        };
        let known_from = match at {
            Some((hour, true)) => Some(hour),
            Some((hour, false)) => Some(hour + 3600),
            None => None,
        };
        let hours = &hours[..objects.len()];
        if let (Some(mut hour), Some(to), true) =
            (known_from, known_to, hours.iter().all(Option::is_some))
        {
            // Objects of the hour `pos` falls inside were not listed from its start.
            let mut index = hours.iter().take_while(|h| **h < Some(hour)).count();
            while hour < to {
                let begin = index;
                while index < objects.len() && hours[index] == Some(hour) {
                    index += 1;
                }
                let listed = objects[begin..index].to_vec();
                self.remember(hour, &listed);
                hour += 3600;
            }
        }
        Ok(Block { objects, next })
    }

    /// Caches the whole hours listed unless a plan is in flight. With `advertise`, returns what
    /// a browser may key its own closed-hour cache on (`Null` when it must not cache).
    pub fn finish(self, advertise: bool) -> Value {
        self.finish_with_state(advertise).0
    }

    /// Like [`Self::finish`], also returning the resolved publication state when both
    /// `watermark_key` and `plan_key` were read cleanly so another [`Lister`] in the same request
    /// can skip those KV reads.
    pub fn finish_with_state(self, advertise: bool) -> (Value, Option<OwnedStreamState>) {
        let Some(cache) = &self.cache else {
            return (Value::Null, None);
        };
        if self.pending.is_empty() && !advertise {
            return (Value::Null, None);
        }
        let runtime = self.store.runtime;
        let (in_flight, state) = match &cache.prefetched_plan_id {
            Some(plan_id) => (
                plan_id
                    .as_deref()
                    .is_some_and(|id| Some(id) != cache.run_id.as_deref()),
                Some(OwnedStreamState {
                    manifest_gen: cache.generation,
                    run_id: cache.run_id.clone(),
                    plan_id: plan_id.clone(),
                }),
            ),
            None => match runtime.admin_get(&cache.plan_key) {
                Ok(None) => (
                    false,
                    Some(OwnedStreamState {
                        manifest_gen: cache.generation,
                        run_id: cache.run_id.clone(),
                        plan_id: None,
                    }),
                ),
                Ok(Some(record)) => {
                    let id = record.value["plan_id"]
                        .as_str()
                        .or_else(|| record.value["run_id"].as_str())
                        .map(str::to_owned);
                    (
                        id.as_deref() != cache.run_id.as_deref(),
                        Some(OwnedStreamState {
                            manifest_gen: cache.generation,
                            run_id: cache.run_id.clone(),
                            plan_id: id,
                        }),
                    )
                }
                Err(_) => (true, None),
            },
        };
        if in_flight {
            return (Value::Null, state);
        }
        for (key, body) in self.pending {
            if cache_ops_remaining(runtime) <= CACHE_OPS_RESERVE {
                break;
            }
            let _ = runtime.core_cache_put(
                &key,
                &[cache.surrogate.as_str()],
                cache.ttl,
                body,
                Vec::new(),
            );
        }
        let value = if advertise {
            json!({
                "gen": cache.generation,
                "from": rfc3339(cache.from),
                "before": rfc3339(cache.before),
            })
        } else {
            Value::Null
        };
        (value, state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hour_floor_rounds_down_to_the_hour() {
        let values: [i64; 11] = [
            -86_401,
            -3_601,
            -1,
            0,
            1,
            3_599,
            3_600,
            86_399,
            86_400,
            1_800_000_123,
            i64::MAX,
        ];
        let got: Vec<i64> = values.iter().map(|&v| hour_floor(v)).collect();
        assert_eq!(
            got,
            [
                -90_000,
                -7_200,
                -3_600,
                0,
                0,
                0,
                3_600,
                82_800,
                86_400,
                1_800_000_000,
                i64::MAX - i64::MAX.rem_euclid(3600)
            ]
        );
    }

    #[test]
    fn key_hour_tells_folders_from_objects() {
        let root = "s/processed/request/";
        let day = 1_800_000_000 - 8 * 3600;
        assert_eq!(
            key_hour(root, "s/processed/request/year=2027/month=01/day=15/"),
            Some((day, true))
        );
        assert_eq!(
            key_hour(
                root,
                "s/processed/request/year=2027/month=01/day=15/hour=09/"
            ),
            Some((day + 9 * 3600, true))
        );
        assert_eq!(
            key_hour(
                root,
                "s/processed/request/year=2027/month=01/day=15/hour=09/window=1-2-r.parquet"
            ),
            Some((day + 9 * 3600, false))
        );
        assert_eq!(key_hour(root, "s/processed/request/year=2027/x"), None);
        assert_eq!(key_hour(root, "other/year=2027/month=01/day=15/"), None);
    }

    use crate::admin::{ApiRequest, ApiResponse, FosRequest, FosResponse, Record};
    use crate::ingest::{plan_key, rum, watermark_key};
    use crate::setup::SetupStores;
    use crate::shell::{CoreCacheEntry, CoreCacheError};
    use std::cell::{Cell, RefCell};
    use std::collections::{BTreeMap, BTreeSet};
    use std::time::Instant;

    struct MockRt {
        now: Cell<u64>,
        kv: RefCell<BTreeMap<String, (u64, Value)>>,
        keys: RefCell<BTreeSet<String>>,
        cache: RefCell<BTreeMap<String, CoreCacheEntry>>,
        cache_ops: Cell<u32>,
        list_calls: Cell<u32>,
        kv_gets: RefCell<Vec<String>>,
    }

    impl MockRt {
        fn new(now: u64) -> Self {
            Self {
                now: Cell::new(now),
                kv: RefCell::new(BTreeMap::new()),
                keys: RefCell::new(BTreeSet::new()),
                cache: RefCell::new(BTreeMap::new()),
                cache_ops: Cell::new(0),
                list_calls: Cell::new(0),
                kv_gets: RefCell::new(Vec::new()),
            }
        }
    }

    impl SetupStores for MockRt {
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

    impl Runtime for MockRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(Some("s".into()))
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            self.now.get()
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
            100
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            self.kv_gets.borrow_mut().push(key.to_owned());
            Ok(self.kv.borrow().get(key).map(|(g, v)| Record {
                generation: g.to_string(),
                value: v.clone(),
            }))
        }
        fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
            Ok(true)
        }
        fn admin_api(&self, _: ApiRequest<'_>) -> Result<ApiResponse, String> {
            Err("unused".into())
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.list_calls.set(self.list_calls.get() + 1);
            let params: BTreeMap<String, String> =
                url::form_urlencoded::parse(req.query.as_bytes())
                    .into_owned()
                    .collect();
            let prefix = params.get("prefix").map(String::as_str).unwrap_or("");
            let after = params.get("start-after").map(String::as_str);
            let mut body = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
            for key in self.keys.borrow().iter() {
                if key.starts_with(prefix) && after.is_none_or(|a| key.as_str() > a) {
                    body.push_str(&format!(
                        "<Contents><Key>{key}</Key><Size>12</Size></Contents>"
                    ));
                }
            }
            body.push_str("</ListBucketResult>");
            Ok(FosResponse {
                status: 200,
                body: body.into_bytes(),
                cdn_cache: None,
                retry_after: None,
            })
        }
        fn admin_fos_etag(
            &self,
            req: FosRequest<'_>,
        ) -> Result<(FosResponse, Option<String>), String> {
            Ok((self.admin_fos(req)?, None))
        }
        fn cache_ops(&self) -> u32 {
            self.cache_ops.get()
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.cache_ops.set(self.cache_ops.get() + 1);
            Ok(self.cache.borrow().get(key).cloned())
        }
        fn core_cache_replace(
            &self,
            key: &str,
            _: &[&str],
            _: Duration,
            update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            self.cache_ops.set(self.cache_ops.get() + 1);
            let prev = self.cache.borrow().get(key).cloned();
            self.cache.borrow_mut().insert(key.to_owned(), update(prev));
            Ok(())
        }
    }

    fn test_service() -> Service {
        serde_json::from_value(json!({
            "service_id": "svc-1",
            "name": "demo",
            "status": "active",
            "created_at": 1,
            "updated_at": 1,
            "config_version": 1,
            "logging_enabled": true,
            "logging_endpoint_name": "ep",
            "log_period": 3600,
            "sample_rate": 100,
            "edge_only": false,
            "custom_condition": "",
            "fos_bucket": "bucket",
            "fos_prefix": "logs/",
            "fos_region": "us-east-1",
            "fos_endpoint": "us-east.object.fastlystorage.app",
            "log_fields": {},
            "field_limits": {},
            "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak",
            "fos_secret_key_ref": "sk",
            "owner": "owner",
            "bucket_adopted": true,
            "bucket_checked": true,
            "log_retention_days": 1,
            "rum_retention_days": 30,
            "rum": { "enabled": true, "log_period": 60 }
        }))
        .expect("service")
    }

    fn make_store<'a>(rt: &'a MockRt, svc: &'a Service) -> Store<'a, MockRt> {
        Store {
            runtime: rt,
            service: svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        }
    }

    #[test]
    fn for_stream_uses_rum_state_period_retention_and_isolates_namespaces() {
        let now = 1_800_000_000u64;
        let rt = MockRt::new(now);
        let svc = test_service();
        let store = make_store(&rt, &svc);
        let wm_rum = watermark_key(rum::STREAM);
        let pl_rum = plan_key(rum::STREAM);

        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.into(),
            (1, json!({"manifest_gen": 1, "run_id": "req-1"})),
        );
        rt.kv
            .borrow_mut()
            .insert(PLAN_KEY.into(), (1, json!({"plan_id": "req-in-flight"})));
        rt.kv.borrow_mut().insert(
            wm_rum.clone(),
            (1, json!({"manifest_gen": 5, "run_id": "rum-1"})),
        );

        let hour = hour_floor(now as i64 - 10 * 86_400);
        let day = hour - hour.rem_euclid(86_400);
        let errors_root = "processed/rum/client_errors/";
        let vitals_root = "processed/rum/client_vitals/";
        let summary_root = "processed/rum/summary/";
        let key_err = format!(
            "{errors_root}{}window={hour}-{}-r1-n1.parquet",
            hour_dir(hour),
            hour + 60
        );
        rt.keys.borrow_mut().insert(key_err.clone());

        let mut calls = 10;
        let mut req_lister = Lister::new(&store, &svc, errors_root, true, (hour, hour), &mut calls);
        assert!(req_lister.cache_key(hour).is_none());
        let mut used = 0;
        let _ = req_lister
            .next_block(day, &req_lister.start(hour), hour, &mut used)
            .unwrap();
        req_lister.finish(false);
        assert!(rt.cache.borrow().is_empty());

        let mut calls = 10;
        let mut rum_lister = Lister::for_stream(
            &store,
            &svc,
            errors_root,
            true,
            (hour, hour),
            &mut calls,
            (&wm_rum, &pl_rum, svc.rum.log_period, svc.rum_retention_days),
        );
        let err_key = rum_lister.cache_key(hour).expect("rum hour cacheable");
        assert!(err_key.contains(":g5:"), "{err_key}");
        let mut used = 0;
        let first = rum_lister
            .next_block(day, &rum_lister.start(hour), hour, &mut used)
            .unwrap();
        assert_eq!(first.objects.len(), 1);
        assert_eq!(first.objects[0].key, key_err);
        rum_lister.finish(false);
        assert!(rt.cache.borrow().contains_key(&err_key));
        assert!(rt.kv_gets.borrow().contains(&wm_rum));
        assert!(rt.kv_gets.borrow().contains(&pl_rum));

        rt.list_calls.set(0);
        let mut calls = 10;
        let mut rum_cached = Lister::for_stream(
            &store,
            &svc,
            errors_root,
            true,
            (hour, hour),
            &mut calls,
            (&wm_rum, &pl_rum, svc.rum.log_period, svc.rum_retention_days),
        );
        let mut used = 0;
        let second = rum_cached
            .next_block(day, &rum_cached.start(hour), hour, &mut used)
            .unwrap();
        assert_eq!(rt.list_calls.get(), 0);
        assert_eq!(second.objects[0].key, key_err);
        rum_cached.finish(false);

        let mut calls = 10;
        let vit_key = Lister::for_stream(
            &store,
            &svc,
            vitals_root,
            true,
            (hour, hour),
            &mut calls,
            (&wm_rum, &pl_rum, svc.rum.log_period, svc.rum_retention_days),
        )
        .cache_key(hour)
        .expect("vitals key");
        let mut calls = 10;
        let sum_key = Lister::for_stream(
            &store,
            &svc,
            summary_root,
            true,
            (hour, hour),
            &mut calls,
            (&wm_rum, &pl_rum, svc.rum.log_period, svc.rum_retention_days),
        )
        .cache_key(hour)
        .expect("summary key");
        assert_ne!(err_key, vit_key);
        assert_ne!(err_key, sum_key);
        assert_ne!(vit_key, sum_key);

        rt.cache.borrow_mut().clear();
        rt.kv
            .borrow_mut()
            .insert(pl_rum.clone(), (1, json!({"plan_id": "rum-in-flight"})));
        let mut calls = 10;
        let mut rum_blocked = Lister::for_stream(
            &store,
            &svc,
            errors_root,
            true,
            (hour, hour),
            &mut calls,
            (&wm_rum, &pl_rum, svc.rum.log_period, svc.rum_retention_days),
        );
        let mut used = 0;
        let _ = rum_blocked
            .next_block(day, &rum_blocked.start(hour), hour, &mut used)
            .unwrap();
        rum_blocked.finish(false);
        assert!(rt.cache.borrow().is_empty());
    }

    #[test]
    fn for_stream_with_state_skips_kv_reads_and_respects_in_flight_plan() {
        let now = 1_800_000_000u64;
        let rt = MockRt::new(now);
        let svc = test_service();
        let store = make_store(&rt, &svc);
        let wm_rum = watermark_key(rum::STREAM);
        let pl_rum = plan_key(rum::STREAM);
        let hour = hour_floor(now as i64 - 10 * 86_400);
        let day = hour - hour.rem_euclid(86_400);
        let root = "processed/rum/summary/";
        let key = format!(
            "{root}{}summary={hour}-{}-r1-n1.parquet",
            hour_dir(hour),
            hour + 60
        );
        rt.keys.borrow_mut().insert(key);

        // plan_id: None caches with 0 KV reads.
        let mut calls = 4;
        let mut lister = Lister::for_stream_with_state(
            &store,
            &svc,
            root,
            true,
            (hour, hour),
            &mut calls,
            (&wm_rum, &pl_rum, svc.rum.log_period, svc.rum_retention_days),
            Some(StreamState {
                manifest_gen: 7,
                run_id: Some("rum-1"),
                plan_id: None,
            }),
        );
        assert_eq!(calls, 4);
        let cache_key = lister.cache_key(hour).expect("cacheable");
        assert!(cache_key.contains(":g7:"));
        let mut used = 0;
        let _ = lister
            .next_block(day, &lister.start(hour), hour, &mut used)
            .unwrap();
        lister.finish(false);
        assert!(rt.kv_gets.borrow().is_empty());
        assert!(rt.cache.borrow().contains_key(&cache_key));

        // Matching plan_id == run_id caches with 0 KV reads.
        rt.cache.borrow_mut().clear();
        let mut calls = 4;
        let mut lister = Lister::for_stream_with_state(
            &store,
            &svc,
            root,
            true,
            (hour, hour),
            &mut calls,
            (&wm_rum, &pl_rum, svc.rum.log_period, svc.rum_retention_days),
            Some(StreamState {
                manifest_gen: 7,
                run_id: Some("rum-1"),
                plan_id: Some("rum-1"),
            }),
        );
        let mut used = 0;
        let _ = lister
            .next_block(day, &lister.start(hour), hour, &mut used)
            .unwrap();
        lister.finish(false);
        assert!(rt.kv_gets.borrow().is_empty());
        assert!(rt.cache.borrow().contains_key(&cache_key));

        // Different in-flight plan_id skips caching with 0 KV reads.
        rt.cache.borrow_mut().clear();
        let mut calls = 4;
        let mut lister = Lister::for_stream_with_state(
            &store,
            &svc,
            root,
            true,
            (hour, hour),
            &mut calls,
            (&wm_rum, &pl_rum, svc.rum.log_period, svc.rum_retention_days),
            Some(StreamState {
                manifest_gen: 7,
                run_id: Some("rum-1"),
                plan_id: Some("rum-2"),
            }),
        );
        let mut used = 0;
        let _ = lister
            .next_block(day, &lister.start(hour), hour, &mut used)
            .unwrap();
        lister.finish(false);
        assert!(rt.kv_gets.borrow().is_empty());
        assert!(rt.cache.borrow().is_empty());
    }

    #[test]
    fn finish_with_state_returns_resolved_state_and_omits_on_plan_error() {
        let now = 1_800_000_000u64;
        let mut svc = test_service();
        svc.log_retention_days = 30;
        let hour = hour_floor(now as i64 - 10 * 86_400);
        let root = "processed/request/";

        // Clean plan_key Ok(None) returns OwnedStreamState with plan_id: None.
        let rt = MockRt::new(now);
        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.into(),
            (1, json!({"manifest_gen": 9, "run_id": "r1"})),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut calls = 10;
        let lister = Lister::new(&store, &svc, root, true, (hour, hour), &mut calls);
        let (adv, state) = lister.finish_with_state(true);
        assert!(!adv.is_null());
        assert_eq!(
            state,
            Some(OwnedStreamState {
                manifest_gen: 9,
                run_id: Some("r1".into()),
                plan_id: None,
            })
        );

        // In-flight plan_key Ok(Some) returns Null advertisement while preserving plan_id.
        rt.kv
            .borrow_mut()
            .insert(PLAN_KEY.into(), (1, json!({"plan_id": "r2"})));
        let mut calls = 10;
        let lister = Lister::new(&store, &svc, root, true, (hour, hour), &mut calls);
        let (adv, state) = lister.finish_with_state(true);
        assert!(adv.is_null());
        assert_eq!(
            state,
            Some(OwnedStreamState {
                manifest_gen: 9,
                run_id: Some("r1".into()),
                plan_id: Some("r2".into()),
            })
        );

        // Failing plan_key lookup must return None so a sibling Lister never assumes idle.
        struct FailPlanRt(MockRt);
        impl SetupStores for FailPlanRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.0.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.0.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.0.state_linked()
            }
        }
        impl Runtime for FailPlanRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.0.config(k)
            }
            fn secret(&self, k: &str) -> Result<Option<String>, String> {
                self.0.secret(k)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.0.random()
            }
            fn now(&self) -> u64 {
                self.0.now()
            }
            fn checks(&self, c: bool) -> Result<Value, String> {
                self.0.checks(c)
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
            fn admin_remaining_calls(&self) -> u32 {
                self.0.admin_remaining_calls()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                if key == PLAN_KEY {
                    Err("kv_down".into())
                } else {
                    self.0.admin_get(key)
                }
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.0.admin_cas(k, g, v)
            }
            fn admin_api(&self, r: ApiRequest<'_>) -> Result<ApiResponse, String> {
                self.0.admin_api(r)
            }
            fn admin_fos(&self, r: FosRequest<'_>) -> Result<FosResponse, String> {
                self.0.admin_fos(r)
            }
            fn admin_fos_etag(
                &self,
                r: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                self.0.admin_fos_etag(r)
            }
            fn cache_ops(&self) -> u32 {
                self.0.cache_ops()
            }
            fn core_cache_lookup(&self, k: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                self.0.core_cache_lookup(k)
            }
            fn core_cache_replace(
                &self,
                k: &str,
                t: &[&str],
                ttl: Duration,
                u: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
            ) -> Result<(), CoreCacheError> {
                self.0.core_cache_replace(k, t, ttl, u)
            }
        }
        let fail_rt = FailPlanRt(rt);
        let fail_store = Store {
            runtime: &fail_rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut calls = 10;
        let lister = Lister::new(&fail_store, &svc, root, true, (hour, hour), &mut calls);
        let (adv, state) = lister.finish_with_state(true);
        assert!(adv.is_null());
        assert_eq!(state, None);
    }
}
