use std::io::{self, Write};

pub fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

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

fn collect_batch_hashes(
    batch: &arrow_array::RecordBatch,
    column_indices: &[(usize, &String)],
    rg_hash: &mut std::collections::BTreeMap<String, Vec<u64>>,
) {
    use arrow_array::{Array, StringArray};

    for (batch_col_idx, name) in column_indices {
        let hashes = rg_hash.entry((*name).clone()).or_default();
        if is_unbounded_rg(hashes) {
            continue;
        }
        if let Some(strings) = batch
            .column(*batch_col_idx)
            .as_any()
            .downcast_ref::<StringArray>()
        {
            for i in 0..strings.len() {
                if !strings.is_null(i) {
                    hashes.push(fnv1a_64(strings.value(i).as_bytes()));
                    if hashes.len() > MAX_HASHES_PER_RG {
                        hashes.sort_unstable();
                        hashes.dedup();
                        if hashes.len() > MAX_HASHES_PER_RG {
                            *hashes = UNBOUNDED_RG_SENTINEL.to_vec();
                            break;
                        }
                    }
                }
            }
        }
    }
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
    let col_refs: Vec<(usize, &String)> = cols.iter().map(|(i, n)| (*i, n)).collect();
    let mut rows_seen = 0usize;
    for batch in batches {
        rows_seen = rows_seen.saturating_add(batch.num_rows());
        if rows_seen > MAX_BF_ROWS_PER_FILE {
            return unbounded_rg_map();
        }
        collect_batch_hashes(batch, &col_refs, &mut rg_hash);
    }
    for hashes in rg_hash.values_mut() {
        if !is_unbounded_rg(hashes) {
            hashes.sort_unstable();
            hashes.dedup();
        }
    }
    rg_hash
}

pub fn extract_bf_hashes(bytes: bytes::Bytes) -> Vec<std::collections::BTreeMap<String, Vec<u64>>> {
    use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder};
    use parquet::arrow::ProjectionMask;

    let metadata = match ArrowReaderMetadata::load(&bytes, Default::default()) {
        Ok(m) => m,
        Err(_) => return Vec::new(),
    };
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
    let col_refs: Vec<(usize, &String)> = names.iter().enumerate().collect();
    let mut rg_hashes = vec![std::collections::BTreeMap::<String, Vec<u64>>::new(); num_row_groups];
    let mut rows_seen = 0usize;

    for (rg_idx, rg_hash) in rg_hashes.iter_mut().enumerate() {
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
            if rows_seen > MAX_BF_ROWS_PER_FILE {
                return vec![unbounded_rg_map(); num_row_groups];
            }
            collect_batch_hashes(&batch, &col_refs, rg_hash);
        }
        if rg_err {
            continue;
        }
        for hashes in rg_hash.values_mut() {
            if !is_unbounded_rg(hashes) {
                hashes.sort_unstable();
                hashes.dedup();
            }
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
        let hit = fnv1a_64(b"hit");
        encoder.add_column("rid", 2, 64, &[vec![hit], hashes.clone()]);
        let mut out = Vec::new();
        encoder.write(&mut out).unwrap();
        // Header: 4 magic + 1 ver + 4 num_rgs + 4 col_count + 2 name_len + 3 name + 1 k + 4 m = 23 bytes
        let data = &out[23..];
        assert_eq!(data.len(), 64);
        assert!(data.iter().all(|b| (b & 0b10) != 0));
        assert!(data.iter().filter(|b| (*b & 0b01) != 0).count() <= 2);
    }
}
