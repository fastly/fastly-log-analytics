use crate::{
    admin::Service,
    http::{Request, Response},
    ingest::api::valid_processed_key,
    ingest::storage::{Store, CDN_READ_LIMIT},
    shell::Runtime,
};
use arrow_array::{
    Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    TimestampMillisecondArray,
};
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ProjectionMask};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Instant;

pub const VCPU_STOP_MS: u64 = 600;
pub const HEAP_SPLIT_MIB: u32 = 80;
pub const MAX_MICROCUBE_BUCKETS: usize = 2048;
pub const MAX_MICROCUBE_BODY_BYTES: usize = 64 * 1024;
pub const MAX_MICROCUBE_KEYS: usize = 256;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct PartialAggRequest {
    pub keys: Vec<String>,
    pub from_ms: i64,
    pub to_ms: i64,
    pub pop: Option<String>,
    pub status_class: Option<String>,
    pub cache_status: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct MicrocubeBucketKey {
    pub pop: String,
    pub status_class: String,
    pub cache_status: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MicrocubeBucket {
    pub pop: String,
    pub status_class: String,
    pub cache_status: String,
    pub requests: u64,
    pub bytes: u64,
    pub sum_elapsed_us: u64,
    pub count_elapsed: u64,
    pub sum_ttfb_us: u64,
    pub count_ttfb: u64,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MicrocubeResponse {
    pub microcube_version: u32,
    pub buckets: Vec<MicrocubeBucket>,
    pub rows_scanned: usize,
    pub files_scanned: usize,
    pub partial: bool,
    pub limit_reason: Option<String>,
}

fn json_error(status: u16, detail: &str) -> Response {
    let body = serde_json::json!({ "detail": detail }).to_string();
    Response::new(status, body)
        .header("content-type", "application/json")
        .private()
}

fn status_class(status: i64) -> &'static str {
    if (200..300).contains(&status) {
        "2xx"
    } else if (300..400).contains(&status) {
        "3xx"
    } else if (400..500).contains(&status) {
        "4xx"
    } else if (500..600).contains(&status) {
        "5xx"
    } else {
        "other"
    }
}

fn normalize_cache_status(raw: &str) -> std::borrow::Cow<'static, str> {
    if raw.is_empty() {
        return std::borrow::Cow::Borrowed("OTHER");
    }
    for known in [
        "HIT",
        "MISS",
        "PASS",
        "SYNTH",
        "HIT-CLUSTER",
        "MISS-CLUSTER",
        "HIT-STALE",
        "ERROR",
        "OTHER",
    ] {
        if raw.eq_ignore_ascii_case(known) {
            return std::borrow::Cow::Borrowed(known);
        }
    }
    std::borrow::Cow::Owned(raw.to_ascii_uppercase())
}

fn read_num(col: Option<&dyn Array>, i: usize) -> Option<f64> {
    let col = col?;
    if !col.is_valid(i) {
        return None;
    }
    if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        return Some(a.value(i) as f64);
    }
    if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
        return Some(f64::from(a.value(i)));
    }
    col.as_any()
        .downcast_ref::<Float64Array>()
        .map(|a| a.value(i))
}

pub fn build_microcubes_from_batch_window(
    batch: &RecordBatch,
    from_ms: Option<i64>,
    to_ms: Option<i64>,
    pop_filter: Option<&str>,
    status_class_filter: Option<&str>,
    cache_status_filter: Option<&str>,
    buckets: &mut BTreeMap<MicrocubeBucketKey, MicrocubeBucket>,
) -> usize {
    let rows = batch.num_rows();
    if rows == 0 {
        return 0;
    }

    let ts_arr = batch
        .column_by_name("timestamp")
        .and_then(|c| c.as_any().downcast_ref::<TimestampMillisecondArray>());
    let pop_arr = batch
        .column_by_name("pop")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>());
    let status_arr = batch.column_by_name("status").map(|c| c.as_ref());
    let cache_status_arr = batch
        .column_by_name("cache_status")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>());
    let cache_arr = batch
        .column_by_name("cache")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>());

    let resp_bytes_col = batch
        .column_by_name("resp_bytes")
        .or_else(|| batch.column_by_name("resp_body_size"))
        .map(|c| c.as_ref());

    let elapsed_usec_col = batch
        .column_by_name("time_elapsed_usec")
        .or_else(|| batch.column_by_name("elapsed"))
        .map(|c| c.as_ref());

    let ttfb_ms_col = batch.column_by_name("ttfb_ms").map(|c| c.as_ref());
    let ttfb_col = batch.column_by_name("ttfb").map(|c| c.as_ref());

    let mut scanned = 0;
    #[allow(clippy::type_complexity)]
    let mut local: BTreeMap<
        (&str, &'static str, std::borrow::Cow<'static, str>),
        (u64, u64, u64, u64, u64, u64),
    > = BTreeMap::new();

    for i in 0..rows {
        if let (Some(ts), Some(from), Some(to)) = (ts_arr, from_ms, to_ms) {
            if !ts.is_valid(i) {
                continue;
            }
            let ms = ts.value(i);
            if ms < from || ms >= to {
                continue;
            }
        }
        let pop = pop_arr
            .filter(|a| a.is_valid(i))
            .map(|a| a.value(i))
            .unwrap_or("");
        if let Some(f) = pop_filter {
            if pop != f {
                continue;
            }
        }

        let status = read_num(status_arr, i).map(|v| v as i64).unwrap_or(0);
        let s_class = status_class(status);
        if let Some(f) = status_class_filter {
            if s_class != f {
                continue;
            }
        }

        let cs = cache_status_arr
            .filter(|a| a.is_valid(i))
            .map(|a| a.value(i))
            .or_else(|| cache_arr.filter(|a| a.is_valid(i)).map(|a| a.value(i)))
            .unwrap_or("OTHER");
        let cs_upper = normalize_cache_status(cs);
        if let Some(f) = cache_status_filter {
            if cs_upper.as_ref() != f {
                continue;
            }
        }

        scanned += 1;

        let entry = local
            .entry((pop, s_class, cs_upper))
            .or_insert((0, 0, 0, 0, 0, 0));

        entry.0 += 1;

        if let Some(v) = read_num(resp_bytes_col, i) {
            if v >= 0.0 {
                entry.1 += v as u64;
            }
        }

        if let Some(v) = read_num(elapsed_usec_col, i) {
            if v >= 0.0 {
                entry.2 += v as u64;
                entry.3 += 1;
            }
        }

        if let Some(v) = read_num(ttfb_ms_col, i) {
            if v >= 0.0 {
                entry.4 += (v * 1000.0) as u64;
                entry.5 += 1;
            }
        } else if let Some(v) = read_num(ttfb_col, i) {
            if v >= 0.0 {
                entry.4 += (v * 1_000_000.0) as u64;
                entry.5 += 1;
            }
        }
    }

    for ((pop, s_class, cs_upper), (req_c, b_c, el_sum, el_cnt, ttfb_sum, ttfb_cnt)) in local {
        if let Some(existing) = buckets
            .iter_mut()
            .find(|(k, _)| {
                k.pop == pop && k.status_class == s_class && k.cache_status == cs_upper.as_ref()
            })
            .map(|(_, v)| v)
        {
            existing.requests += req_c;
            existing.bytes += b_c;
            existing.sum_elapsed_us += el_sum;
            existing.count_elapsed += el_cnt;
            existing.sum_ttfb_us += ttfb_sum;
            existing.count_ttfb += ttfb_cnt;
        } else {
            let pop_owned = pop.to_owned();
            let s_owned = s_class.to_owned();
            let cs_owned = cs_upper.into_owned();
            let key = MicrocubeBucketKey {
                pop: pop_owned.clone(),
                status_class: s_owned.clone(),
                cache_status: cs_owned.clone(),
            };
            buckets.insert(
                key,
                MicrocubeBucket {
                    pop: pop_owned,
                    status_class: s_owned,
                    cache_status: cs_owned,
                    requests: req_c,
                    bytes: b_c,
                    sum_elapsed_us: el_sum,
                    count_elapsed: el_cnt,
                    sum_ttfb_us: ttfb_sum,
                    count_ttfb: ttfb_cnt,
                },
            );
        }
    }

    scanned
}

pub fn merge_microcubes(dst: &mut Vec<MicrocubeBucket>, mut src: Vec<MicrocubeBucket>) {
    let mut map: BTreeMap<MicrocubeBucketKey, MicrocubeBucket> = BTreeMap::new();
    for b in dst.drain(..) {
        let key = MicrocubeBucketKey {
            pop: b.pop.clone(),
            status_class: b.status_class.clone(),
            cache_status: b.cache_status.clone(),
        };
        map.insert(key, b);
    }
    for b in src.drain(..) {
        let key = MicrocubeBucketKey {
            pop: b.pop,
            status_class: b.status_class,
            cache_status: b.cache_status,
        };
        if let Some(bucket) = map.get_mut(&key) {
            bucket.requests += b.requests;
            bucket.bytes += b.bytes;
            bucket.sum_elapsed_us += b.sum_elapsed_us;
            bucket.count_elapsed += b.count_elapsed;
            bucket.sum_ttfb_us += b.sum_ttfb_us;
            bucket.count_ttfb += b.count_ttfb;
        } else {
            let entry_bucket = MicrocubeBucket {
                pop: key.pop.clone(),
                status_class: key.status_class.clone(),
                cache_status: key.cache_status.clone(),
                requests: b.requests,
                bytes: b.bytes,
                sum_elapsed_us: b.sum_elapsed_us,
                count_elapsed: b.count_elapsed,
                sum_ttfb_us: b.sum_ttfb_us,
                count_ttfb: b.count_ttfb,
            };
            map.insert(key, entry_bucket);
        }
    }

    let mut vec: Vec<_> = map.into_values().collect();
    if vec.len() > MAX_MICROCUBE_BUCKETS {
        vec.sort_by_key(|b| std::cmp::Reverse(b.requests));
        vec.truncate(MAX_MICROCUBE_BUCKETS);
    }
    *dst = vec;
}

pub fn partial_agg_worker<R: Runtime>(
    runtime: &R,
    service: &Service,
    request: &Request,
    started: Instant,
) -> Response {
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller("api:microcube");
    }

    if request.body.len() > MAX_MICROCUBE_BODY_BYTES {
        return json_error(413, "Request body too large");
    }
    let Ok(body_str) = std::str::from_utf8(&request.body) else {
        return json_error(400, "Invalid UTF-8 body");
    };
    let req: PartialAggRequest = match serde_json::from_str(body_str) {
        Ok(r) => r,
        Err(_) => return json_error(400, "Invalid JSON"),
    };
    if req.keys.len() > MAX_MICROCUBE_KEYS {
        return json_error(400, "Too many keys requested");
    }

    let Some((access_key, secret_key)) = crate::admin::fos_credentials(runtime, service) else {
        return json_error(503, "Object storage credentials are not available");
    };
    let store = Store {
        runtime,
        service,
        access_key,
        secret_key,
        started,
        vcpu_start: runtime.vcpu_ms(),
    };

    let mut total_rows = 0;
    let mut total_files = 0;
    let mut partial = false;
    let mut limit_reason = None;
    let mut merged: Vec<MicrocubeBucket> = Vec::new();
    let (from_ms, to_ms) = if req.to_ms > req.from_ms {
        (Some(req.from_ms), Some(req.to_ms))
    } else {
        (None, None)
    };

    for key in req.keys {
        if !valid_processed_key(service, &key) || crate::ingest::api::is_ops_key(service, &key) {
            return json_error(403, "Forbidden key");
        }

        if !store.can_afford(2, 0, VCPU_STOP_MS) {
            partial = true;
            limit_reason = Some("budget_exhausted".to_string());
            break;
        }

        if runtime.heap_mib().is_some_and(|m| m >= HEAP_SPLIT_MIB) {
            partial = true;
            limit_reason = Some("heap_limit".to_string());
            break;
        }

        let bytes = match store.get_direct(&key, CDN_READ_LIMIT) {
            Ok(Some(b)) => b,
            _ => {
                partial = true;
                limit_reason.get_or_insert_with(|| "unreadable_file".to_string());
                continue;
            }
        };
        total_files += 1;

        let reader_result = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes));
        let reader = match reader_result {
            Ok(r) => {
                let root_indices: Vec<usize> = r
                    .schema()
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| {
                        matches!(
                            f.name().as_str(),
                            "timestamp"
                                | "pop"
                                | "status"
                                | "cache_status"
                                | "cache"
                                | "resp_bytes"
                                | "resp_body_size"
                                | "time_elapsed_usec"
                                | "elapsed"
                                | "ttfb_ms"
                                | "ttfb"
                        )
                    })
                    .map(|(i, _)| i)
                    .collect();
                let mask = ProjectionMask::roots(r.parquet_schema(), root_indices);
                match r.with_projection(mask).build() {
                    Ok(b) => b,
                    Err(_) => {
                        partial = true;
                        limit_reason.get_or_insert_with(|| "unreadable_file".to_string());
                        continue;
                    }
                }
            }
            Err(_) => {
                partial = true;
                limit_reason.get_or_insert_with(|| "unreadable_file".to_string());
                continue;
            }
        };

        let mut file_buckets = BTreeMap::new();
        let mut file_rows = 0;

        for batch_result in reader {
            let batch = match batch_result {
                Ok(b) => b,
                Err(_) => {
                    partial = true;
                    limit_reason.get_or_insert_with(|| "unreadable_file".to_string());
                    continue;
                }
            };
            file_rows += build_microcubes_from_batch_window(
                &batch,
                from_ms,
                to_ms,
                req.pop.as_deref(),
                req.status_class.as_deref(),
                req.cache_status.as_deref(),
                &mut file_buckets,
            );
        }
        total_rows += file_rows;

        let file_vec: Vec<MicrocubeBucket> = file_buckets.into_values().collect();
        merge_microcubes(&mut merged, file_vec);
    }

    let resp = MicrocubeResponse {
        microcube_version: 1,
        buckets: merged,
        rows_scanned: total_rows,
        files_scanned: total_files,
        partial,
        limit_reason,
    };

    let body = match serde_json::to_string(&resp) {
        Ok(s) => s,
        Err(_) => return json_error(500, "Serialization error"),
    };

    Response::new(200, body)
        .header("content-type", "application/json")
        .header("cache-control", "no-store, private")
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::ArrayRef;
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use std::sync::Arc;

    #[test]
    fn builds_and_merges_int64_and_float64_batches_within_window() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                true,
            ),
            Field::new("pop", DataType::Utf8, true),
            Field::new("status", DataType::Int64, true),
            Field::new("cache", DataType::Utf8, true),
            Field::new("resp_bytes", DataType::Int64, true),
            Field::new("elapsed", DataType::Int64, true),
            Field::new("ttfb", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(
                    TimestampMillisecondArray::from(vec![Some(1_000), Some(2_000), Some(5_000)])
                        .with_timezone("UTC"),
                ) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("JFK"),
                    Some("JFK"),
                    Some("SJC"),
                ])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(200), Some(503), Some(200)])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("HIT"),
                    Some("MISS"),
                    Some("HIT"),
                ])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(1024), Some(256), Some(999)])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(1500), Some(42000), Some(100)])) as ArrayRef,
                Arc::new(Float64Array::from(vec![Some(0.001), Some(0.04), Some(0.5)])) as ArrayRef,
            ],
        )
        .unwrap();

        let mut map = BTreeMap::new();
        let scanned = build_microcubes_from_batch_window(
            &batch,
            Some(1_000),
            Some(3_000),
            Some("JFK"),
            None,
            None,
            &mut map,
        );
        assert_eq!(scanned, 2);
        assert_eq!(map.len(), 2);

        let hit = map
            .get(&MicrocubeBucketKey {
                pop: "JFK".into(),
                status_class: "2xx".into(),
                cache_status: "HIT".into(),
            })
            .unwrap();
        assert_eq!(hit.requests, 1);
        assert_eq!(hit.bytes, 1024);
        assert_eq!(hit.sum_elapsed_us, 1500);
        assert_eq!(hit.sum_ttfb_us, 1000);

        let mut dst: Vec<MicrocubeBucket> = map.into_values().collect();
        let copy = dst.clone();
        merge_microcubes(&mut dst, copy);
        assert_eq!(dst.len(), 2);
        assert_eq!(dst[0].requests, 2);
    }
}
