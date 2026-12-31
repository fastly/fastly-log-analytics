use std::io::{self, Write};

const MAGIC: &[u8; 4] = b"O2BF";
const VERSION: u8 = 1;
pub const MAX_O2BF_ROW_GROUPS: usize = 512;
pub const MAX_BF_ROWS_PER_FILE: usize = 250_000;
pub const MAX_HASHES_PER_RG: usize = 16_384;
pub const MAX_O2BF_BITS: u32 = 131_072;
pub const MAX_O2BF_COLUMN_BYTES: usize = 1_048_576;
pub const UNBOUNDED_RG_SENTINEL: [u64; 2] = [u64::MAX, 0];

pub fn is_unbounded_rg(hashes: &[u64]) -> bool {
    hashes == UNBOUNDED_RG_SENTINEL
}

pub fn unbounded_rg_map() -> std::collections::BTreeMap<String, Vec<u64>> {
    let mut map = std::collections::BTreeMap::new();
    for name in ["ip", "fastly_req_id", "req_id", "rid", "ja4", "url"] {
        map.insert(name.to_string(), UNBOUNDED_RG_SENTINEL.to_vec());
    }
    map
}

pub struct O2bfEncoder {
    num_row_groups: u32,
    columns: Vec<ColumnBloom>,
}

struct ColumnBloom {
    name: String,
    k: u8,
    m: u32,
    data: Vec<u8>,
}

impl O2bfEncoder {
    pub fn new(num_row_groups: u32) -> Self {
        Self {
            num_row_groups,
            columns: Vec::new(),
        }
    }

    pub fn add_column(&mut self, name: &str, k: u8, m: u32, row_group_hashes: &[Vec<u64>]) {
        if k == 0
            || m == 0
            || self.num_row_groups == 0
            || (self.num_row_groups as usize) > MAX_O2BF_ROW_GROUPS
            || row_group_hashes.len() != self.num_row_groups as usize
        {
            return;
        }
        let m = m.min(MAX_O2BF_BITS);
        let bytes_per_vec = (self.num_row_groups.div_ceil(8)) as usize;
        let Some(total_bytes) = (m as usize).checked_mul(bytes_per_vec) else {
            return;
        };
        if total_bytes > MAX_O2BF_COLUMN_BYTES {
            return;
        }
        let mut data = vec![0u8; total_bytes];

        for (rg_idx, hashes) in row_group_hashes.iter().enumerate() {
            if is_unbounded_rg(hashes) {
                for bit_idx in 0..(m as usize) {
                    let byte_offset = bit_idx * bytes_per_vec + (rg_idx / 8);
                    data[byte_offset] |= 1 << (rg_idx % 8);
                }
                continue;
            }
            for &h in hashes {
                let h1 = h as u32;
                let h2 = (h >> 32) as u32;
                for i in 0..k {
                    let bit_idx = (h1.wrapping_add((i as u32).wrapping_mul(h2))) % m;
                    let byte_offset = (bit_idx as usize) * bytes_per_vec + (rg_idx / 8);
                    let bit_offset = rg_idx % 8;
                    data[byte_offset] |= 1 << bit_offset;
                }
            }
        }

        self.columns.push(ColumnBloom {
            name: name.to_string(),
            k,
            m,
            data,
        });
    }

    pub fn write<W: Write>(&self, mut writer: W) -> io::Result<()> {
        writer.write_all(MAGIC)?;
        writer.write_all(&[VERSION])?;
        writer.write_all(&self.num_row_groups.to_le_bytes())?;
        writer.write_all(&(self.columns.len() as u32).to_le_bytes())?;

        for col in &self.columns {
            let name_bytes = col.name.as_bytes();
            writer.write_all(&(name_bytes.len() as u16).to_le_bytes())?;
            writer.write_all(name_bytes)?;
            writer.write_all(&[col.k])?;
            writer.write_all(&col.m.to_le_bytes())?;
            writer.write_all(&col.data)?;
        }
        Ok(())
    }
}

fn dedup_column(hashes: &mut Vec<u64>) {
    if !is_unbounded_rg(hashes) {
        hashes.sort_unstable();
        hashes.dedup();
    }
}

fn collect_batch_hashes_capped(
    batch: &arrow_array::RecordBatch,
    column_indices: &[(usize, &String)],
    rg_hash: &mut std::collections::BTreeMap<String, Vec<u64>>,
    rg_budget: usize,
) -> bool {
    use arrow_array::{Array, StringArray};

    let mut rg_used: usize = rg_hash.values().map(Vec::len).sum();
    for (batch_col_idx, name) in column_indices {
        if rg_hash.get(*name).is_some_and(|h| is_unbounded_rg(h)) {
            continue;
        }
        let Some(strings) = batch
            .column(*batch_col_idx)
            .as_any()
            .downcast_ref::<StringArray>()
        else {
            continue;
        };
        let col_before = rg_hash.get(*name).map_or(0, Vec::len);
        let mut other_used = rg_used.saturating_sub(col_before);
        let mut others_deduped = false;
        if other_used > rg_budget {
            for (k, v) in rg_hash.iter_mut() {
                if k != *name {
                    dedup_column(v);
                }
            }
            others_deduped = true;
            other_used = rg_hash
                .iter()
                .filter(|(k, _)| *k != *name)
                .map(|(_, v)| v.len())
                .sum();
            if other_used > rg_budget {
                return false;
            }
        }
        let mut col_budget = rg_budget.saturating_sub(other_used);
        let mut hashes = rg_hash.remove(*name).unwrap_or_default();
        let mut row_idx = 0;
        while row_idx < strings.len() {
            if !strings.is_null(row_idx) {
                hashes.push(compute_common::crypto::fnv1a64(
                    strings.value(row_idx).bytes(),
                ));
                let limit = MAX_HASHES_PER_RG.min(col_budget);
                if hashes.len() > limit {
                    hashes.sort_unstable();
                    hashes.dedup();
                    if hashes.len() > MAX_HASHES_PER_RG {
                        hashes = UNBOUNDED_RG_SENTINEL.to_vec();
                        break;
                    }
                    if hashes.len() > col_budget {
                        if !others_deduped {
                            for v in rg_hash.values_mut() {
                                dedup_column(v);
                            }
                            others_deduped = true;
                            other_used = rg_hash.values().map(Vec::len).sum();
                            if other_used > rg_budget {
                                rg_hash.insert((*name).clone(), hashes);
                                return false;
                            }
                            col_budget = rg_budget.saturating_sub(other_used);
                        }
                        if hashes.len() > col_budget {
                            rg_hash.insert((*name).clone(), hashes);
                            return false;
                        }
                    }
                }
            }
            row_idx += 1;
        }
        let col_after = hashes.len();
        rg_hash.insert((*name).clone(), hashes);
        rg_used = other_used.saturating_add(col_after);
        if rg_used > rg_budget {
            for v in rg_hash.values_mut() {
                dedup_column(v);
            }
            rg_used = rg_hash.values().map(Vec::len).sum();
            if rg_used > rg_budget {
                return false;
            }
        }
    }
    true
}

fn is_bloom_indexed_column(name: &str) -> bool {
    matches!(
        name,
        "ip" | "fastly_req_id" | "req_id" | "rid" | "ja4" | "url"
    )
}

pub fn extract_bf_hashes_from_batches(
    batches: &[arrow_array::RecordBatch],
) -> std::collections::BTreeMap<String, Vec<u64>> {
    extract_bf_hashes_from_batches_capped(batches, usize::MAX)
}

pub fn extract_bf_hashes_from_batches_capped(
    batches: &[arrow_array::RecordBatch],
    max_total_hashes: usize,
) -> std::collections::BTreeMap<String, Vec<u64>> {
    let mut rg_hash = std::collections::BTreeMap::<String, Vec<u64>>::new();
    let Some(first) = batches.first() else {
        return rg_hash;
    };
    let schema = first.schema();
    let mut cols: Vec<(usize, String)> = Vec::new();
    for (i, field) in schema.fields().iter().enumerate() {
        if is_bloom_indexed_column(field.name()) {
            cols.push((i, field.name().to_string()));
        }
    }
    if cols.is_empty() {
        return rg_hash;
    }
    if max_total_hashes == 0 {
        return unbounded_rg_map();
    }
    let col_refs: Vec<(usize, &String)> = cols.iter().map(|(i, n)| (*i, n)).collect();
    let mut rows_seen = 0usize;
    for batch in batches {
        rows_seen = rows_seen.saturating_add(batch.num_rows());
        if rows_seen > MAX_BF_ROWS_PER_FILE
            || !collect_batch_hashes_capped(batch, &col_refs, &mut rg_hash, max_total_hashes)
        {
            return unbounded_rg_map();
        }
    }
    for hashes in rg_hash.values_mut() {
        dedup_column(hashes);
    }
    rg_hash
}

pub fn extract_bf_hashes(bytes: bytes::Bytes) -> Vec<std::collections::BTreeMap<String, Vec<u64>>> {
    use parquet::arrow::arrow_reader::ArrowReaderMetadata;

    let metadata = match ArrowReaderMetadata::load(&bytes, Default::default()) {
        Ok(m) => m,
        Err(_) => return Vec::new(),
    };
    extract_bf_hashes_with_arrow_metadata(bytes, metadata, usize::MAX)
}

pub fn extract_bf_hashes_with_metadata_capped(
    bytes: bytes::Bytes,
    metadata: &parquet::file::metadata::ParquetMetaData,
    max_total_hashes: usize,
) -> Vec<std::collections::BTreeMap<String, Vec<u64>>> {
    use parquet::arrow::arrow_reader::ArrowReaderMetadata;

    let num_row_groups = metadata.num_row_groups();
    if num_row_groups == 0 || num_row_groups > MAX_O2BF_ROW_GROUPS {
        return Vec::new();
    }
    if max_total_hashes == 0 {
        return vec![unbounded_rg_map(); num_row_groups];
    }
    let arrow_meta = match ArrowReaderMetadata::try_new(
        std::sync::Arc::new(metadata.clone()),
        Default::default(),
    ) {
        Ok(m) => m,
        Err(_) => return Vec::new(),
    };
    extract_bf_hashes_with_arrow_metadata(bytes, arrow_meta, max_total_hashes)
}

fn extract_bf_hashes_with_arrow_metadata(
    bytes: bytes::Bytes,
    metadata: parquet::arrow::arrow_reader::ArrowReaderMetadata,
    max_total_hashes: usize,
) -> Vec<std::collections::BTreeMap<String, Vec<u64>>> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::ProjectionMask;

    let schema = metadata.schema();
    let pq_schema = metadata.parquet_schema();

    let mut root_indices = Vec::new();
    let mut names = Vec::new();
    for (i, field) in schema.fields().iter().enumerate() {
        if is_bloom_indexed_column(field.name()) {
            root_indices.push(i);
            names.push(field.name().to_string());
        }
    }
    if root_indices.is_empty() {
        return Vec::new();
    }

    let mask = ProjectionMask::roots(pq_schema, root_indices);
    let num_row_groups = metadata.metadata().num_row_groups();
    if num_row_groups == 0 || num_row_groups > MAX_O2BF_ROW_GROUPS {
        return Vec::new();
    }
    if max_total_hashes == 0 {
        return vec![unbounded_rg_map(); num_row_groups];
    }
    let col_refs: Vec<(usize, &String)> = names.iter().enumerate().collect();
    let mut rg_hashes = vec![std::collections::BTreeMap::<String, Vec<u64>>::new(); num_row_groups];
    let mut rows_seen = 0usize;
    let mut committed_hashes = 0usize;

    for (rg_idx, rg_hash) in rg_hashes.iter_mut().enumerate() {
        let rg_budget = max_total_hashes.saturating_sub(committed_hashes);
        let reader = match ParquetRecordBatchReaderBuilder::new_with_metadata(
            bytes.clone(),
            metadata.clone(),
        )
        .with_row_groups(vec![rg_idx])
        .with_projection(mask.clone())
        .build()
        {
            Ok(r) => r,
            Err(_) => {
                *rg_hash = unbounded_rg_map();
                committed_hashes =
                    committed_hashes.saturating_add(rg_hash.values().map(Vec::len).sum::<usize>());
                if committed_hashes > max_total_hashes {
                    return vec![unbounded_rg_map(); num_row_groups];
                }
                continue;
            }
        };
        let mut rg_err = false;
        for batch in reader {
            let batch = match batch {
                Ok(b) => b,
                Err(_) => {
                    *rg_hash = unbounded_rg_map();
                    rg_err = true;
                    break;
                }
            };
            rows_seen = rows_seen.saturating_add(batch.num_rows());
            if rows_seen > MAX_BF_ROWS_PER_FILE
                || !collect_batch_hashes_capped(&batch, &col_refs, rg_hash, rg_budget)
            {
                return vec![unbounded_rg_map(); num_row_groups];
            }
        }
        if !rg_err {
            for hashes in rg_hash.values_mut() {
                dedup_column(hashes);
            }
        }
        committed_hashes =
            committed_hashes.saturating_add(rg_hash.values().map(Vec::len).sum::<usize>());
        if committed_hashes > max_total_hashes {
            return vec![unbounded_rg_map(); num_row_groups];
        }
    }
    rg_hashes
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, RecordBatch, StringArray};
    use parquet::arrow::ArrowWriter;
    use std::sync::Arc;

    #[test]
    fn extract_bf_hashes_from_batches_matches_parquet_round_trip() {
        let batch = RecordBatch::try_from_iter([
            (
                "ip",
                Arc::new(StringArray::from(vec!["1.1.1.1", "2.2.2.2", "1.1.1.1"])) as ArrayRef,
            ),
            (
                "url",
                Arc::new(StringArray::from(vec!["/a", "/b", "/a"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let mut pw = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        pw.write(&batch).unwrap();
        let pq = bytes::Bytes::from(pw.into_inner().unwrap());

        let from_file = extract_bf_hashes(pq);
        let from_batches = extract_bf_hashes_from_batches(&[batch]);
        assert_eq!(from_file, vec![from_batches]);
    }

    #[test]
    fn saturated_row_group_sets_unbounded_sentinel_and_sets_all_bits() {
        let many_rids: Vec<String> = (0..(MAX_HASHES_PER_RG + 25))
            .map(|i| format!("rid-{i:06}"))
            .collect();
        let batch = RecordBatch::try_from_iter([(
            "rid",
            Arc::new(StringArray::from(many_rids)) as ArrayRef,
        )])
        .unwrap();
        let extracted = extract_bf_hashes_from_batches(&[batch]);
        let hashes = extracted.get("rid").expect("rid column present");
        assert!(is_unbounded_rg(hashes));

        let mut encoder = O2bfEncoder::new(2);
        let hit = compute_common::crypto::fnv1a64(*b"hit");
        encoder.add_column("rid", 2, 64, &[vec![hit], hashes.clone()]);
        let mut out = Vec::new();
        encoder.write(&mut out).unwrap();
        // Header: 4 magic + 1 ver + 4 num_rgs + 4 col_count + 2 name_len + 3 name + 1 k + 4 m = 23 bytes
        let data = &out[23..];
        assert_eq!(data.len(), 64);
        assert!(data.iter().all(|b| (b & 0b10) != 0));
        assert!(data.iter().filter(|b| (*b & 0b01) != 0).count() <= 2);
    }

    #[test]
    fn capped_extract_returns_unbounded_on_budget_overflow_and_dedups_before_abort() {
        let rg0 = RecordBatch::try_from_iter([
            (
                "ip",
                Arc::new(StringArray::from(vec!["1.1.1.1", "1.1.1.1", "1.1.1.1"])) as ArrayRef,
            ),
            (
                "url",
                Arc::new(StringArray::from(vec!["/a", "/a", "/a"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let rg1 = RecordBatch::try_from_iter([
            (
                "ip",
                Arc::new(StringArray::from(vec!["2.2.2.2", "3.3.3.3", "4.4.4.4"])) as ArrayRef,
            ),
            (
                "url",
                Arc::new(StringArray::from(vec!["/b", "/c", "/d"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let mut buf = Vec::new();
        let mut pw = ArrowWriter::try_new(&mut buf, rg0.schema(), None).unwrap();
        pw.write(&rg0).unwrap();
        pw.flush().unwrap();
        pw.write(&rg1).unwrap();
        let meta = pw.finish().unwrap();
        drop(pw);
        let pq = bytes::Bytes::from(buf);

        assert_eq!(
            extract_bf_hashes_with_metadata_capped(pq.clone(), &meta, 0),
            vec![unbounded_rg_map(); 2]
        );
        assert_eq!(
            extract_bf_hashes_with_metadata_capped(pq.clone(), &meta, 7),
            vec![unbounded_rg_map(); 2]
        );
        assert_eq!(
            extract_bf_hashes_with_metadata_capped(pq.clone(), &meta, 8),
            extract_bf_hashes(pq)
        );
        // Duplicates in `ip` must not trigger a false overflow when `url` is checked.
        let dup_batch = RecordBatch::try_from_iter([
            (
                "ip",
                Arc::new(StringArray::from(vec!["1.1.1.1"; 100])) as ArrayRef,
            ),
            (
                "url",
                Arc::new(StringArray::from(vec!["/a"; 100])) as ArrayRef,
            ),
        ])
        .unwrap();
        let exact = extract_bf_hashes_from_batches_capped(std::slice::from_ref(&dup_batch), 2);
        assert_eq!(exact["ip"].len(), 1);
        assert_eq!(exact["url"].len(), 1);
        assert_eq!(
            extract_bf_hashes_from_batches_capped(&[dup_batch], 1),
            unbounded_rg_map()
        );
    }
}
