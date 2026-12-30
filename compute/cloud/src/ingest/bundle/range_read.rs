use crate::ingest::storage::CDN_READ_LIMIT;
use bytes::{Buf, Bytes};
use parquet::{
    arrow::arrow_reader::ArrowReaderMetadata,
    file::{
        metadata::{ParquetMetaDataReader, RowGroupMetaData},
        reader::{ChunkReader, Length},
    },
};
use std::sync::Arc;

pub(super) const FOOTER_PREFETCH_BYTES: usize = 256 * 1024;
pub(super) const MAX_BUNDLE_FOOTER_BYTES: usize = 4 * 1024 * 1024;
pub(super) const BUNDLE_RANGE_CHUNK_BYTES: usize = 4 * 1024 * 1024;
pub(super) const BUNDLE_RANGE_GAP_BYTES: u64 = 256 * 1024;

#[derive(Debug)]
pub(super) enum Ranged<T> {
    Ok(T),
    Deferred,
    Vanished { mutated: bool },
}

#[derive(Clone)]
pub(super) struct SliceChunkReader {
    size: u64,
    slices: Vec<(u64, Bytes)>,
}

impl SliceChunkReader {
    pub(super) fn new(size: u64, slices: Vec<(u64, Bytes)>) -> Self {
        Self { size, slices }
    }
}

impl Length for SliceChunkReader {
    fn len(&self) -> u64 {
        self.size
    }
}

impl ChunkReader for SliceChunkReader {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        for (base, data) in &self.slices {
            let slice_end = base.saturating_add(data.len() as u64);
            if start >= *base && start < slice_end {
                let rel_start = (start - base) as usize;
                return Ok(data.slice(rel_start..).reader());
            }
        }
        Err(parquet::errors::ParquetError::General(format!(
            "range_slice_missing:{start}"
        )))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let end = start.checked_add(length as u64).ok_or_else(|| {
            parquet::errors::ParquetError::IndexOutOfBound(start as usize, self.size as usize)
        })?;
        for (base, data) in &self.slices {
            let slice_end = base.saturating_add(data.len() as u64);
            if start >= *base && end <= slice_end {
                let rel_start = (start - base) as usize;
                let rel_end = (end - base) as usize;
                return Ok(data.slice(rel_start..rel_end));
            }
        }
        Err(parquet::errors::ParquetError::General(format!(
            "range_slice_missing:{start}:{length}"
        )))
    }
}

pub(super) fn read_footer(
    size: u64,
    unreadable_err: &'static str,
    fetch: &mut dyn FnMut(u64, usize) -> Result<Vec<u8>, String>,
    can_fetch: &dyn Fn(u32) -> bool,
) -> Result<Ranged<(ArrowReaderMetadata, u64)>, String> {
    read_footer_with_prefetch(
        size,
        FOOTER_PREFETCH_BYTES,
        unreadable_err,
        fetch,
        can_fetch,
    )
}

pub(super) fn read_footer_with_prefetch(
    size: u64,
    prefetch_bytes: usize,
    unreadable_err: &'static str,
    fetch: &mut dyn FnMut(u64, usize) -> Result<Vec<u8>, String>,
    can_fetch: &dyn Fn(u32) -> bool,
) -> Result<Ranged<(ArrowReaderMetadata, u64)>, String> {
    if size < 12 {
        return Err(unreadable_err.into());
    }
    if !can_fetch(1) {
        return Ok(Ranged::Deferred);
    }
    let tail_len = (size as usize).min(prefetch_bytes.max(8));
    let tail_start = size - tail_len as u64;
    let tail = match fetch(tail_start, tail_len) {
        Ok(bytes) => bytes,
        Err(err) if err == "get_http_404" => return Ok(Ranged::Vanished { mutated: false }),
        Err(err) => return Err(err),
    };
    if tail.len() != tail_len || &tail[tail_len - 4..] != b"PAR1" {
        return Err(unreadable_err.into());
    }
    let footer_len = u32::from_le_bytes(
        tail[tail_len - 8..tail_len - 4]
            .try_into()
            .map_err(|_| unreadable_err.to_owned())?,
    ) as usize;
    if footer_len == 0 || footer_len > MAX_BUNDLE_FOOTER_BYTES || footer_len as u64 + 12 > size {
        return Err(unreadable_err.into());
    }
    let data_end = size - 8 - footer_len as u64;
    let owned_footer;
    let footer_bytes: &[u8] = if footer_len + 8 <= tail_len {
        let start = tail_len - 8 - footer_len;
        &tail[start..tail_len - 8]
    } else {
        if !can_fetch(1) {
            return Ok(Ranged::Deferred);
        }
        owned_footer = match fetch(data_end, footer_len) {
            Ok(bytes) => bytes,
            Err(err) if err == "get_http_404" => return Ok(Ranged::Vanished { mutated: false }),
            Err(err) => return Err(err),
        };
        if owned_footer.len() != footer_len {
            return Err(unreadable_err.into());
        }
        &owned_footer
    };
    let pq_meta =
        ParquetMetaDataReader::decode_metadata(footer_bytes).map_err(|_| unreadable_err)?;
    let metadata = ArrowReaderMetadata::try_new(Arc::new(pq_meta), Default::default())
        .map_err(|_| unreadable_err)?;
    Ok(Ranged::Ok((metadata, data_end)))
}

pub(super) struct RowGroupPlan {
    pub(super) rg_idx: usize,
    pub(super) root_indices: Option<Vec<usize>>,
    pub(super) spans: Vec<(u64, u64)>,
}

pub(super) fn build_rg_plan(
    rg_idx: usize,
    rg_meta: &RowGroupMetaData,
    root_indices: Option<Vec<usize>>,
    data_end: u64,
    row_group_limit: u64,
    unreadable_err: &'static str,
    too_large_err: &'static str,
) -> Result<Option<RowGroupPlan>, String> {
    if rg_meta.num_rows() <= 0 {
        return Ok(None);
    }
    let mut raw = Vec::new();
    let collect = |col_idx: usize, out: &mut Vec<(u64, u64)>| -> Result<(), String> {
        let (start, length) = rg_meta.column(col_idx).byte_range();
        if length == 0 {
            return Ok(());
        }
        let end = start.checked_add(length).ok_or(unreadable_err)?;
        if start < 4 || end > data_end {
            return Err(unreadable_err.into());
        }
        out.push((start, end));
        Ok(())
    };
    match &root_indices {
        Some(indices) => {
            if indices.is_empty() {
                return Ok(None);
            }
            raw.reserve(indices.len());
            for &col_idx in indices {
                collect(col_idx, &mut raw)?;
            }
        }
        None => {
            raw.reserve(rg_meta.num_columns());
            for col_idx in 0..rg_meta.num_columns() {
                collect(col_idx, &mut raw)?;
            }
        }
    }
    if raw.is_empty() {
        return Ok(None);
    }
    raw.sort_unstable();
    let mut spans: Vec<(u64, u64)> = Vec::with_capacity(raw.len());
    let mut total_bytes = 0u64;
    for (start, end) in raw {
        if let Some((_, prev_end)) = spans.last_mut().filter(|(_, prev_end)| start <= *prev_end) {
            if end > *prev_end {
                total_bytes = total_bytes.saturating_add(end - *prev_end);
                *prev_end = end;
            }
        } else {
            total_bytes = total_bytes.saturating_add(end - start);
            spans.push((start, end));
        }
        if total_bytes > row_group_limit {
            return Err(too_large_err.into());
        }
    }
    Ok(Some(RowGroupPlan {
        rg_idx,
        root_indices,
        spans,
    }))
}

pub(super) struct FetchPlan {
    pub(super) chunks: Vec<(u64, u64)>,
    pub(super) rg_chunks: Vec<Vec<usize>>,
    pub(super) chunk_last_rg: Vec<usize>,
}

pub(super) fn plan_fetches(plans: &[RowGroupPlan]) -> FetchPlan {
    let mut all_spans: Vec<(u64, u64)> =
        plans.iter().flat_map(|p| p.spans.iter().copied()).collect();
    all_spans.sort_unstable();
    let mut chunks: Vec<(u64, u64)> = Vec::new();
    for (start, end) in all_spans {
        if let Some((cur_start, cur_end)) = chunks.last_mut() {
            let new_end = (*cur_end).max(end);
            let merged_len = new_end.saturating_sub(*cur_start);
            let gap = start.saturating_sub(*cur_end);
            let overlaps = start <= *cur_end && merged_len <= CDN_READ_LIMIT as u64;
            let close_enough =
                gap <= BUNDLE_RANGE_GAP_BYTES && merged_len <= BUNDLE_RANGE_CHUNK_BYTES as u64;
            if overlaps || close_enough {
                *cur_end = new_end;
                continue;
            }
        }
        chunks.push((start, end));
    }
    let mut rg_chunks = Vec::with_capacity(plans.len());
    let mut chunk_last_rg = vec![0usize; chunks.len()];
    for (plan_idx, plan) in plans.iter().enumerate() {
        let mut needed = Vec::new();
        for &(start, end) in &plan.spans {
            let idx = chunks
                .partition_point(|&(c_start, _)| c_start <= start)
                .saturating_sub(1);
            debug_assert!(chunks[idx].0 <= start && end <= chunks[idx].1);
            if needed.last() != Some(&idx) {
                needed.push(idx);
            }
        }
        needed.sort_unstable();
        needed.dedup();
        for &idx in &needed {
            chunk_last_rg[idx] = plan_idx;
        }
        rg_chunks.push(needed);
    }
    FetchPlan {
        chunks,
        rg_chunks,
        chunk_last_rg,
    }
}

pub(super) fn fold_planned_row_groups<F>(
    size: u64,
    plans: Vec<RowGroupPlan>,
    fetch: &mut dyn FnMut(u64, usize) -> Result<Vec<u8>, String>,
    can_fetch: &dyn Fn(u32) -> bool,
    max_fresh_calls: u32,
    mut fold_rg: F,
) -> Result<Ranged<()>, String>
where
    F: FnMut(SliceChunkReader, &RowGroupPlan) -> Result<(), String>,
{
    if plans.is_empty() {
        return Ok(Ranged::Ok(()));
    }
    let fetch_plan = plan_fetches(&plans);
    let needed_calls = u32::try_from(fetch_plan.chunks.len()).unwrap_or(u32::MAX);
    if !can_fetch(needed_calls) {
        return if needed_calls > max_fresh_calls {
            Err("summary_source_too_large".into())
        } else {
            Ok(Ranged::Deferred)
        };
    }
    let mut cached: Vec<(usize, u64, Bytes)> = Vec::new();
    let mut mutated = false;
    for (plan_idx, plan) in plans.iter().enumerate() {
        let needed = &fetch_plan.rg_chunks[plan_idx];
        cached.retain(|(chunk_idx, _, _)| fetch_plan.chunk_last_rg[*chunk_idx] >= plan_idx);
        for &chunk_idx in needed {
            if cached.iter().any(|(idx, _, _)| *idx == chunk_idx) {
                continue;
            }
            let (start, end) = fetch_plan.chunks[chunk_idx];
            let length = usize::try_from(end - start)
                .map_err(|_| "summary_row_group_too_large".to_owned())?;
            let bytes = match fetch(start, length) {
                Ok(bytes) => bytes,
                Err(err) if err == "get_http_404" => return Ok(Ranged::Vanished { mutated }),
                Err(err) => return Err(err),
            };
            if bytes.len() != length {
                return Err("compact_range_invalid_response".into());
            }
            cached.push((chunk_idx, start, Bytes::from(bytes)));
        }
        let slices = if needed.len() == 1 {
            let chunk_idx = needed[0];
            let (_, base, data) = cached
                .iter()
                .find(|(idx, _, _)| *idx == chunk_idx)
                .expect("chunk fetched");
            vec![(*base, data.clone())]
        } else {
            let mut exact = Vec::with_capacity(plan.spans.len());
            for &(span_start, span_end) in &plan.spans {
                let (_, base, data) = cached
                    .iter()
                    .find(|(_, c_start, c_data)| {
                        span_start >= *c_start
                            && span_end <= c_start.saturating_add(c_data.len() as u64)
                    })
                    .expect("covering chunk fetched");
                let rel_start = (span_start - base) as usize;
                let rel_end = (span_end - base) as usize;
                exact.push((
                    span_start,
                    Bytes::copy_from_slice(&data[rel_start..rel_end]),
                ));
            }
            exact
        };
        let reader = SliceChunkReader::new(size, slices);
        mutated = true;
        fold_rg(reader, plan)?;
    }
    Ok(Ranged::Ok(()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::{
        bundle::{keys::Unit, merge::Acc},
        cmcd_summary, rum_summary, summary,
    };
    use arrow_array::{
        builder::{BooleanBuilder, Float64Builder, StringBuilder, TimestampMillisecondBuilder},
        ArrayRef, RecordBatch,
    };
    use parquet::{
        arrow::ArrowWriter,
        basic::{Compression, ZstdLevel},
        file::properties::WriterProperties,
    };
    use std::cell::{Cell, RefCell};

    fn make_uncompressible(seed: &mut u64, len: usize) -> String {
        let mut out = String::with_capacity(len);
        for _ in 0..len {
            *seed ^= *seed << 13;
            *seed ^= *seed >> 7;
            *seed ^= *seed << 17;
            out.push((b'!' + (*seed % 94) as u8) as char);
        }
        out
    }

    fn build_large_summary_parquet(
        num_groups: usize,
        rows_per_group: usize,
        val_len: usize,
    ) -> Vec<u8> {
        let schema = summary::schema();
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(1).unwrap()))
            .set_max_row_group_row_count(Some(rows_per_group + 2))
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema.clone(), Some(props)).unwrap();
        let mut seed = 0xdead_beef_cafe_babe_u64;
        for rg in 0..num_groups {
            let mut bundle = StringBuilder::new();
            let mut bucket = TimestampMillisecondBuilder::new().with_timezone("UTC");
            let mut field = StringBuilder::new();
            let mut value = StringBuilder::new();
            let mut count = Float64Builder::new();
            let mut requests = Float64Builder::new();
            let mut truncated = BooleanBuilder::new();
            let mut n = 0usize;
            if rg == 0 {
                bundle.append_value("overview");
                bucket.append_value(1_800_000_000_000);
                field.append_null();
                value.append_null();
                count.append_null();
                requests.append_value(100.0);
                truncated.append_null();
                n += 1;

                bundle.append_value("field_totals");
                bucket.append_value(1_800_000_000_000);
                field.append_value("url");
                value.append_null();
                count.append_value((num_groups * rows_per_group) as f64);
                requests.append_null();
                truncated.append_value(false);
                n += 1;
            }
            for row in 0..rows_per_group {
                bundle.append_value("all_fields");
                bucket.append_value(1_800_000_000_000);
                field.append_value("url");
                value.append_value(format!(
                    "/r{rg}/i{row}/{}",
                    make_uncompressible(&mut seed, val_len)
                ));
                count.append_value(1.0);
                requests.append_null();
                truncated.append_null();
                n += 1;
            }
            let cols: Vec<ArrayRef> = schema
                .fields()
                .iter()
                .map(|f| -> ArrayRef {
                    match f.name().as_str() {
                        "bundle" => Arc::new(bundle.finish()),
                        "bucket" => Arc::new(bucket.finish()),
                        "field" => Arc::new(field.finish()),
                        "value" => Arc::new(value.finish()),
                        "count" => Arc::new(count.finish()),
                        "requests" => Arc::new(requests.finish()),
                        "truncated" => Arc::new(truncated.finish()),
                        _ => arrow_array::new_null_array(f.data_type(), n),
                    }
                })
                .collect();
            let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
            writer.write(&batch).unwrap();
            writer.flush().unwrap();
        }
        writer.append_key_value_metadata(parquet::file::metadata::KeyValue::new(
            "flp_summary".into(),
            summary::SUMMARY_VERSION.to_string(),
        ));
        writer.append_key_value_metadata(parquet::file::metadata::KeyValue::new(
            "flp_summary_weights_exact".into(),
            "1".to_owned(),
        ));
        writer.close().unwrap();
        buf
    }

    #[test]
    fn ranged_fold_over_cdn_limit_matches_whole_file_bit_for_bit() {
        let parquet = build_large_summary_parquet(6, 512, 3_500);
        assert!(
            parquet.len() > CDN_READ_LIMIT,
            "fixture must exceed CDN_READ_LIMIT: {}",
            parquet.len()
        );
        let mut whole = Acc::new(Unit::Day);
        whole.fold(parquet.clone(), 1).unwrap();
        let whole_out = whole.write(1_800_000_000, Some(Unit::Day), "day").unwrap();

        let calls = RefCell::new(Vec::new());
        let mut ranged = Acc::new(Unit::Day);
        let outcome = ranged
            .fold_ranged(
                parquet.len() as u64,
                1,
                &mut |start, length| {
                    calls.borrow_mut().push((start, length));
                    assert!(length <= BUNDLE_RANGE_CHUNK_BYTES);
                    Ok(parquet[start as usize..start as usize + length].to_vec())
                },
                &|_| true,
                26,
            )
            .unwrap();
        assert!(matches!(outcome, Ranged::Ok(())));
        let ranged_out = ranged.write(1_800_000_000, Some(Unit::Day), "day").unwrap();
        assert_eq!(ranged_out, whole_out);
        assert!(
            calls.borrow().len() >= 3 && calls.borrow().len() <= 8,
            "unexpected range call count: {:?}",
            calls.borrow()
        );
    }

    #[test]
    fn footer_larger_than_prefetch_issues_second_range_read() {
        let parquet = build_large_summary_parquet(2, 16, 128);
        let calls = RefCell::new(Vec::new());
        let result = read_footer_with_prefetch(
            parquet.len() as u64,
            16,
            "summary_unreadable",
            &mut |start, length| {
                calls.borrow_mut().push((start, length));
                Ok(parquet[start as usize..start as usize + length].to_vec())
            },
            &|_| true,
        )
        .unwrap();
        let Ranged::Ok((meta, _)) = result else {
            panic!("expected footer");
        };
        assert_eq!(meta.metadata().num_row_groups(), 2);
        assert_eq!(calls.borrow().len(), 2);
    }

    #[test]
    fn oversized_single_row_group_is_rejected_cleanly() {
        let parquet = build_large_summary_parquet(1, 3_000, 4_000);
        assert!(parquet.len() > CDN_READ_LIMIT);
        let data_calls = Cell::new(0u32);
        let mut acc = Acc::new(Unit::Day);
        let err = acc
            .fold_ranged(
                parquet.len() as u64,
                1,
                &mut |start, length| {
                    if start + length as u64 != parquet.len() as u64 {
                        data_calls.set(data_calls.get() + 1);
                    }
                    Ok(parquet[start as usize..start as usize + length].to_vec())
                },
                &|_| true,
                26,
            )
            .unwrap_err();
        assert_eq!(err, "summary_row_group_too_large");
        assert_eq!(data_calls.get(), 0);
    }

    #[test]
    fn vanished_and_deferred_and_too_large_outcomes() {
        let parquet = build_large_summary_parquet(6, 512, 3_500);
        let size = parquet.len() as u64;
        let mut acc = Acc::new(Unit::Day);
        assert!(matches!(
            acc.fold_ranged(
                size,
                1,
                &mut |_, _| Err("get_http_404".into()),
                &|_| true,
                26
            )
            .unwrap(),
            Ranged::Vanished { mutated: false }
        ));
        let call_n = Cell::new(0u32);
        assert!(matches!(
            acc.fold_ranged(
                size,
                1,
                &mut |start, length| {
                    let n = call_n.get();
                    call_n.set(n + 1);
                    if n == 2 {
                        return Err("get_http_404".into());
                    }
                    Ok(parquet[start as usize..start as usize + length].to_vec())
                },
                &|_| true,
                26,
            )
            .unwrap(),
            Ranged::Vanished { mutated: true }
        ));
        let mut acc = Acc::new(Unit::Day);
        assert!(matches!(
            acc.fold_ranged(
                size,
                1,
                &mut |start, length| Ok(parquet[start as usize..start as usize + length].to_vec()),
                &|need| need <= 1,
                26,
            )
            .unwrap(),
            Ranged::Deferred
        ));
        let err = acc
            .fold_ranged(
                size,
                1,
                &mut |start, length| Ok(parquet[start as usize..start as usize + length].to_vec()),
                &|need| need <= 1,
                1,
            )
            .unwrap_err();
        assert_eq!(err, "summary_source_too_large");
    }

    #[test]
    fn cmcd_and_rum_ranged_folds_match_whole_file() {
        use crate::ingest::bundle::merge::Fold;

        let cmcd_schema = cmcd_summary::schema();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1))
            .build();
        let mut cmcd_pq = Vec::new();
        {
            let mut w =
                ArrowWriter::try_new(&mut cmcd_pq, cmcd_schema.clone(), Some(props.clone()))
                    .unwrap();
            for (kind_val, key_val, reqs_val) in [("totals", "", 5.0), ("dim", "br", 3.0)] {
                let mut kind = StringBuilder::new();
                let mut key = StringBuilder::new();
                let mut reqs = Float64Builder::new();
                kind.append_value(kind_val);
                if key_val.is_empty() {
                    key.append_null();
                } else {
                    key.append_value(key_val);
                }
                reqs.append_value(reqs_val);
                let cols: Vec<ArrayRef> = cmcd_schema
                    .fields()
                    .iter()
                    .map(|f| -> ArrayRef {
                        match f.name().as_str() {
                            "kind" => Arc::new(kind.finish()),
                            "key" => Arc::new(key.finish()),
                            "reqs" => Arc::new(reqs.finish()),
                            _ => arrow_array::new_null_array(f.data_type(), 1),
                        }
                    })
                    .collect();
                w.write(&RecordBatch::try_new(cmcd_schema.clone(), cols).unwrap())
                    .unwrap();
                w.flush().unwrap();
            }
            w.append_key_value_metadata(parquet::file::metadata::KeyValue::new(
                "flp_cmcd_summary".into(),
                cmcd_summary::CMCD_SUMMARY_VERSION.to_string(),
            ));
            w.close().unwrap();
        }
        let mut cmcd_whole = cmcd_summary::BundleAcc::default();
        cmcd_whole.fold(cmcd_pq.clone()).unwrap();
        let mut cmcd_ranged = cmcd_summary::BundleAcc::default();
        assert!(matches!(
            cmcd_ranged
                .fold_source_ranged(
                    cmcd_pq.len() as u64,
                    &mut |start, length| Ok(
                        cmcd_pq[start as usize..start as usize + length].to_vec()
                    ),
                    &|_| true,
                    26,
                )
                .unwrap(),
            Ranged::Ok(())
        ));
        assert_eq!(cmcd_ranged.write().unwrap(), cmcd_whole.write().unwrap());

        let rum_schema = rum_summary::schema();
        let mut rum_pq = Vec::new();
        {
            let mut w = ArrowWriter::try_new(&mut rum_pq, rum_schema.clone(), Some(props)).unwrap();
            for ts in [1_800_000_000_000i64, 1_800_000_300_000i64] {
                let mut kind = StringBuilder::new();
                let mut bucket = TimestampMillisecondBuilder::new().with_timezone("UTC");
                let mut count = Float64Builder::new();
                kind.append_value("vitals_total");
                bucket.append_value(ts);
                count.append_value(3.0);
                let cols: Vec<ArrayRef> = rum_schema
                    .fields()
                    .iter()
                    .map(|f| -> ArrayRef {
                        match f.name().as_str() {
                            "kind" => Arc::new(kind.finish()),
                            "bucket" => Arc::new(bucket.finish()),
                            "count" => Arc::new(count.finish()),
                            _ => arrow_array::new_null_array(f.data_type(), 1),
                        }
                    })
                    .collect();
                w.write(&RecordBatch::try_new(rum_schema.clone(), cols).unwrap())
                    .unwrap();
                w.flush().unwrap();
            }
            w.append_key_value_metadata(parquet::file::metadata::KeyValue::new(
                "flp_rum_summary".into(),
                rum_summary::VERSION.to_string(),
            ));
            w.close().unwrap();
        }
        let mut rum_whole = rum_summary::BundleAcc::default();
        rum_whole.fold(rum_pq.clone()).unwrap();
        let mut rum_ranged = rum_summary::BundleAcc::default();
        assert!(matches!(
            rum_ranged
                .fold_source_ranged(
                    rum_pq.len() as u64,
                    &mut |start, length| Ok(
                        rum_pq[start as usize..start as usize + length].to_vec()
                    ),
                    &|_| true,
                    26,
                )
                .unwrap(),
            Ranged::Ok(())
        ));
        assert_eq!(rum_ranged.write().unwrap(), rum_whole.write().unwrap());
    }
}
