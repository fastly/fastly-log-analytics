//! Column schemas and strict NDJSON → Parquet conversion for operational logs.

use super::LogKind;
use crate::ingest::convert::{
    arrow_schema, rows_to_parquet, Column, Kind, SummaryBatchWriter, SCHEMA_VERSION,
};
use arrow_array::{
    builder::{
        BooleanBuilder, Float64Builder, Int64Builder, StringBuilder, TimestampMillisecondBuilder,
    },
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMillisecondArray,
};
use parquet::file::metadata::KeyValue;
use serde_json::Value;
use std::sync::{Arc, OnceLock};

use Kind::{Bool, Float64, Int64, TimestampMs, Utf8};

const COMMON: &[(&str, Kind)] = &[
    ("timestamp", TimestampMs),
    ("event_id", Utf8),
    ("service_id", Utf8),
    ("severity", Utf8),
];

fn specific(kind: LogKind) -> &'static [(&'static str, Kind)] {
    match kind {
        LogKind::CronRuns => &[
            ("cron_kind", Utf8),
            ("run_id", Utf8),
            ("tick_event_id", Utf8),
            ("trigger", Utf8),
            ("actor", Utf8),
            ("bucket", Int64),
            ("outcome", Utf8),
            ("started_at", TimestampMs),
            ("duration_ms", Int64),
            ("vcpu_ms", Int64),
            ("listed_files", Int64),
            ("converted_files", Int64),
            ("deleted_files", Int64),
            ("lines_read", Int64),
            ("rows_written", Int64),
            ("bad_lines", Int64),
            ("bytes_read", Int64),
            ("bytes_written", Int64),
            ("parquet_files_written", Int64),
            ("backend_requests_used", Int64),
            ("cache_lookups", Int64),
            ("cache_replaces", Int64),
            ("kv_ops", Int64),
            ("kv_class_a", Int64),
            ("kv_class_b", Int64),
            ("purges", Int64),
            ("more_pending", Bool),
            ("details_json", Utf8),
            ("error", Utf8),
            ("idle_ticks", Int64),
            ("idle_vcpu_ms", Int64),
            ("worker_executions", Int64),
        ],
        LogKind::CronTicks => &[
            ("trigger", Utf8),
            ("actor", Utf8),
            ("bucket", Int64),
            ("outcome", Utf8),
            ("ticks_count", Int64),
            ("triggered_crons", Utf8),
            ("duration_ms", Int64),
            ("vcpu_ms", Int64),
            ("backend_requests_used", Int64),
            ("pop", Utf8),
            ("error", Utf8),
        ],
        LogKind::IngestFiles => &[
            ("run_id", Utf8),
            ("dataset", Utf8),
            ("raw_key", Utf8),
            ("raw_size", Int64),
            ("status", Utf8),
            ("state_version", Int64),
            ("rows", Int64),
            ("lines_read", Int64),
            ("bad_lines", Int64),
            ("raw_bytes", Int64),
            ("output_keys_json", Utf8),
            ("raw_deleted", Bool),
            ("raw_deleted_at", TimestampMs),
            ("reason", Utf8),
        ],
        LogKind::FosUsage => &[
            ("op", Utf8),
            ("op_class", Utf8),
            ("op_count", Int64),
            ("dataset", Utf8),
            ("bucket", Utf8),
            ("sample_key", Utf8),
            ("caller", Utf8),
            ("status_code", Int64),
            ("duration_ms", Int64),
            ("bytes_in", Int64),
            ("bytes_out", Int64),
            ("bytes_deleted", Int64),
            ("bytes_deleted_complete", Bool),
            ("cdn_cache", Utf8),
            ("est_cost_usd", Float64),
            ("harness", Utf8),
        ],
        LogKind::AdminAudit => &[
            ("domain", Utf8),
            ("actor", Utf8),
            ("action", Utf8),
            ("target", Utf8),
            ("job_id", Utf8),
            ("step_name", Utf8),
            ("outcome", Utf8),
            ("ip", Utf8),
            ("source", Utf8),
            ("source_seq", Int64),
            ("details_json", Utf8),
        ],
        LogKind::ApiTelemetry => &[
            ("source", Utf8),
            ("method", Utf8),
            ("path", Utf8),
            ("status_code", Int64),
            ("duration_ms", Int64),
            ("vcpu_ms", Int64),
            ("pop", Utf8),
            ("actor", Utf8),
            ("files_listed", Int64),
            ("files_fetched", Int64),
            ("files_cached", Int64),
            ("cdn_hits", Int64),
            ("rows_scanned", Int64),
            ("bytes_scanned", Int64),
            ("kv_ops", Int64),
            ("cache_lookups", Int64),
            // Avoid the "secret" substring so telemetry::redact preserves this counter.
            ("secstore_reads", Int64),
            ("truncation_reason", Utf8),
            ("details_json", Utf8),
        ],
        LogKind::PlatformErrors => &[
            ("error_domain", Utf8),
            ("code", Utf8),
            ("caller", Utf8),
            ("status_code", Int64),
            ("object_key", Utf8),
            ("message", Utf8),
            ("sample_json", Utf8),
        ],
        LogKind::StorageInventory => &[
            ("snapshot_id", Utf8),
            ("dataset", Utf8),
            ("key", Utf8),
            ("size", Int64),
            ("last_modified", Utf8),
            ("complete", Bool),
            ("expected_objects", Int64),
            ("expected_bytes", Int64),
            ("completed_at", TimestampMs),
        ],
    }
}

pub fn columns(kind: LogKind) -> &'static [Column] {
    static ALL: OnceLock<Vec<Vec<Column>>> = OnceLock::new();
    &ALL.get_or_init(|| {
        LogKind::ALL
            .iter()
            .map(|kind| {
                COMMON
                    .iter()
                    .chain(specific(*kind))
                    .map(|&(id, kind)| Column { id, kind })
                    .collect()
            })
            .collect()
    })[LogKind::ALL.iter().position(|k| *k == kind).unwrap_or(0)]
}

/// Reads only Parquet metadata and checks schema presence to verify a `compact=` row count without
/// decoding every JSON row onto the Wasm heap.
pub fn parquet_row_count(kind: LogKind, bytes: Vec<u8>) -> Result<u64, String> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .map_err(|_| "parquet_unreadable".to_string())?;
    let schema = builder.schema();
    if columns(kind)
        .iter()
        .all(|col| schema.column_with_name(col.id).is_none())
    {
        return Err("parquet_unreadable".into());
    }
    u64::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| "parquet_unreadable".to_string())
}

/// Decodes a file written by `to_parquet` back into row objects; null cells are omitted.
pub fn from_parquet(kind: LogKind, bytes: Vec<u8>) -> Result<Vec<Value>, String> {
    use arrow_array::{
        Array, BooleanArray, Float64Array, Int64Array, StringArray, TimestampMillisecondArray,
    };
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .and_then(|builder| builder.build())
        .map_err(|_| "parquet_unreadable".to_string())?;
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|_| "parquet_unreadable".to_string())?;
        for index in 0..batch.num_rows() {
            let mut row = serde_json::Map::new();
            for column in columns(kind) {
                let Some(array) = batch.column_by_name(column.id) else {
                    continue;
                };
                if array.is_null(index) {
                    continue;
                }
                let value = match column.kind {
                    Utf8 => array
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .map(|a| Value::from(a.value(index))),
                    Int64 => array
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .map(|a| Value::from(a.value(index))),
                    TimestampMs => array
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .map(|a| Value::from(a.value(index))),
                    Float64 => array
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .map(|a| Value::from(a.value(index))),
                    Bool => array
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .map(|a| Value::from(a.value(index))),
                };
                if let Some(value) = value {
                    row.insert(column.id.to_string(), value);
                }
            }
            rows.push(Value::Object(row));
        }
    }
    Ok(rows)
}

/// Reads only canonical columns for `kind`, failing if none match (matching `parquet_row_count`).
pub(super) fn read_batches(kind: LogKind, bytes: Vec<u8>) -> Result<Vec<RecordBatch>, String> {
    use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ProjectionMask};
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .map_err(|_| "parquet_unreadable".to_string())?;
    let cols = columns(kind);
    let roots: Vec<usize> = builder
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| cols.iter().any(|c| c.id == field.name().as_str()))
        .map(|(idx, _)| idx)
        .collect();
    if roots.is_empty() {
        return Err("parquet_unreadable".into());
    }
    let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
    let reader = builder
        .with_projection(mask)
        .build()
        .map_err(|_| "parquet_unreadable".to_string())?;
    let mut batches = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|_| "parquet_unreadable".to_string())?;
        if batch.num_rows() > 0 {
            batches.push(batch);
        }
    }
    Ok(batches)
}

fn gather_column(
    col: &Column,
    field: &arrow_schema::Field,
    batches: &[RecordBatch],
    order: &[(u32, u32)],
) -> ArrayRef {
    let len = order.len();
    match col.kind {
        Utf8 => {
            let arrays: Vec<Option<&StringArray>> = batches
                .iter()
                .map(|b| {
                    b.column_by_name(col.id)
                        .and_then(|a| a.as_any().downcast_ref::<StringArray>())
                })
                .collect();
            let mut data_bytes = 0usize;
            let mut any_valid = false;
            for &(b, r) in order {
                if let Some(arr) = arrays[b as usize] {
                    let r = r as usize;
                    if arr.is_valid(r) {
                        any_valid = true;
                        data_bytes += arr.value(r).len();
                    }
                }
            }
            if !any_valid {
                return arrow_array::new_null_array(field.data_type(), len);
            }
            let mut builder = StringBuilder::with_capacity(len, data_bytes);
            for &(b, r) in order {
                match arrays[b as usize] {
                    Some(arr) if arr.is_valid(r as usize) => {
                        builder.append_value(arr.value(r as usize));
                    }
                    _ => builder.append_null(),
                }
            }
            Arc::new(builder.finish())
        }
        Int64 => {
            let arrays: Vec<Option<&Int64Array>> = batches
                .iter()
                .map(|b| {
                    b.column_by_name(col.id)
                        .and_then(|a| a.as_any().downcast_ref::<Int64Array>())
                })
                .collect();
            if !order
                .iter()
                .any(|&(b, r)| arrays[b as usize].is_some_and(|arr| arr.is_valid(r as usize)))
            {
                return arrow_array::new_null_array(field.data_type(), len);
            }
            let mut builder = Int64Builder::with_capacity(len);
            for &(b, r) in order {
                match arrays[b as usize] {
                    Some(arr) if arr.is_valid(r as usize) => {
                        builder.append_value(arr.value(r as usize));
                    }
                    _ => builder.append_null(),
                }
            }
            Arc::new(builder.finish())
        }
        TimestampMs => {
            let arrays: Vec<Option<&TimestampMillisecondArray>> = batches
                .iter()
                .map(|b| {
                    b.column_by_name(col.id)
                        .and_then(|a| a.as_any().downcast_ref::<TimestampMillisecondArray>())
                })
                .collect();
            if !order
                .iter()
                .any(|&(b, r)| arrays[b as usize].is_some_and(|arr| arr.is_valid(r as usize)))
            {
                return arrow_array::new_null_array(field.data_type(), len);
            }
            // Restore UTC timezone stripped when a source file omits Arrow timezone metadata.
            let mut builder = TimestampMillisecondBuilder::with_capacity(len).with_timezone("UTC");
            for &(b, r) in order {
                match arrays[b as usize] {
                    Some(arr) if arr.is_valid(r as usize) => {
                        builder.append_value(arr.value(r as usize));
                    }
                    _ => builder.append_null(),
                }
            }
            Arc::new(builder.finish())
        }
        Float64 => {
            let arrays: Vec<Option<&Float64Array>> = batches
                .iter()
                .map(|b| {
                    b.column_by_name(col.id)
                        .and_then(|a| a.as_any().downcast_ref::<Float64Array>())
                })
                .collect();
            if !order
                .iter()
                .any(|&(b, r)| arrays[b as usize].is_some_and(|arr| arr.is_valid(r as usize)))
            {
                return arrow_array::new_null_array(field.data_type(), len);
            }
            let mut builder = Float64Builder::with_capacity(len);
            for &(b, r) in order {
                match arrays[b as usize] {
                    Some(arr) if arr.is_valid(r as usize) => {
                        builder.append_value(arr.value(r as usize));
                    }
                    _ => builder.append_null(),
                }
            }
            Arc::new(builder.finish())
        }
        Bool => {
            let arrays: Vec<Option<&BooleanArray>> = batches
                .iter()
                .map(|b| {
                    b.column_by_name(col.id)
                        .and_then(|a| a.as_any().downcast_ref::<BooleanArray>())
                })
                .collect();
            if !order
                .iter()
                .any(|&(b, r)| arrays[b as usize].is_some_and(|arr| arr.is_valid(r as usize)))
            {
                return arrow_array::new_null_array(field.data_type(), len);
            }
            let mut builder = BooleanBuilder::with_capacity(len);
            for &(b, r) in order {
                match arrays[b as usize] {
                    Some(arr) if arr.is_valid(r as usize) => {
                        builder.append_value(arr.value(r as usize));
                    }
                    _ => builder.append_null(),
                }
            }
            Arc::new(builder.finish())
        }
    }
}

/// Writes `order` `(batch_idx, row_idx)` pairs into one row group, one column at a time, keeping
/// chunk statistics and offset indexes enabled for `telemetry/engine.ts`.
pub(super) fn write_merged_batches(
    kind: LogKind,
    batches: &[RecordBatch],
    order: &[(u32, u32)],
) -> Result<Vec<u8>, String> {
    let cols = columns(kind);
    let schema = arrow_schema(cols);
    // `lean_summary_stats = false` is required so chunk stats and offset indexes remain enabled.
    let mut writer = SummaryBatchWriter::try_new_with_options(
        schema,
        vec![KeyValue::new(
            "flp_schema".into(),
            SCHEMA_VERSION.to_string(),
        )],
        true,
        false,
        1,
    )?;
    writer.write_row_group_with(order.len(), |idx, field| {
        Ok(gather_column(&cols[idx], field, batches, order))
    })?;
    writer.finish()
}

pub fn to_parquet(kind: LogKind, rows: &[Value]) -> Result<Vec<u8>, String> {
    let empty = serde_json::Map::new();
    let objects: Vec<_> = rows
        .iter()
        .map(|row| row.as_object().unwrap_or(&empty))
        .collect();
    rows_to_parquet(columns(kind), &objects)
}
