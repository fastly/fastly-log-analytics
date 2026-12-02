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

pub fn extract_bf_hashes(bytes: bytes::Bytes) -> Vec<std::collections::BTreeMap<String, Vec<u64>>> {
    use arrow_array::{Array, StringArray};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::ProjectionMask;

    let builder = match ParquetRecordBatchReaderBuilder::try_new(bytes.clone()) {
        Ok(b) => b,
        Err(_) => return Vec::new(),
    };
    let schema = builder.schema();
    let pq_schema = builder.parquet_schema();

    let mut root_indices = Vec::new();
    let mut names = Vec::new();
    for (i, field) in schema.fields().iter().enumerate() {
        if matches!(
            field.name().as_str(),
            "ip" | "fastly_req_id" | "req_id" | "ja4" | "url"
        ) {
            root_indices.push(i);
            names.push(field.name().to_string());
        }
    }
    if root_indices.is_empty() {
        return Vec::new();
    }

    let mask = ProjectionMask::roots(pq_schema, root_indices);
    let num_row_groups = builder.metadata().num_row_groups();
    if num_row_groups == 0 || num_row_groups > MAX_O2BF_ROW_GROUPS {
        return Vec::new();
    }
    let mut rg_hashes = vec![std::collections::BTreeMap::<String, Vec<u64>>::new(); num_row_groups];
    let mut rows_seen = 0usize;

    for (rg_idx, rg_hash) in rg_hashes.iter_mut().enumerate() {
        let builder = match ParquetRecordBatchReaderBuilder::try_new(bytes.clone()) {
            Ok(b) => b
                .with_row_groups(vec![rg_idx])
                .with_projection(mask.clone()),
            Err(_) => continue,
        };
        let reader = match builder.build() {
            Ok(r) => r,
            Err(_) => continue,
        };
        for batch in reader {
            let batch = match batch {
                Ok(b) => b,
                Err(_) => continue,
            };
            rows_seen = rows_seen.saturating_add(batch.num_rows());
            if rows_seen > MAX_BF_ROWS_PER_FILE {
                return Vec::new();
            }
            for (col_idx, array) in batch.columns().iter().enumerate() {
                let name = &names[col_idx];
                let hashes = rg_hash.entry(name.clone()).or_default();
                if let Some(strings) = array.as_any().downcast_ref::<StringArray>() {
                    for i in 0..strings.len() {
                        if !strings.is_null(i) {
                            hashes.push(fnv1a_64(strings.value(i).as_bytes()));
                            if hashes.len() > MAX_HASHES_PER_RG {
                                hashes.sort_unstable();
                                hashes.dedup();
                                if hashes.len() > MAX_HASHES_PER_RG {
                                    hashes.truncate(MAX_HASHES_PER_RG);
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }
        for hashes in rg_hash.values_mut() {
            hashes.sort_unstable();
            hashes.dedup();
        }
    }
    rg_hashes
}
