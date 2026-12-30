use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use serde::{Deserialize, Serialize};

pub const METADATA_BYTES: usize = 4096;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Metadata {
    pub row_groups: Vec<RowGroup>,
    pub columns_complete: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RowGroup {
    pub rows: u64,
    pub columns: Vec<Column>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub offset: u64,
    pub length: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nulls: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<String>,
    pub physical_type: String,
}

pub fn encoded_footer_len(footer: &[u8]) -> Option<u64> {
    if footer.len() < 8 || &footer[footer.len() - 4..] != b"PAR1" {
        return None;
    }
    let len =
        u32::from_le_bytes(footer[footer.len() - 8..footer.len() - 4].try_into().ok()?) as u64;
    (len > 0 && len.checked_add(8) == Some(footer.len() as u64)).then_some(len)
}

pub fn parquet_footer_len(bytes: &[u8]) -> Option<u64> {
    if bytes.len() < 12 || &bytes[bytes.len() - 4..] != b"PAR1" {
        return None;
    }
    let len = u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().ok()?) as u64;
    (len > 0 && len.checked_add(12).is_some_and(|n| n <= bytes.len() as u64)).then_some(len)
}

pub fn decode_parquet_footer(bytes: &[u8]) -> Result<ParquetMetaData, String> {
    let tail = bytes
        .get(bytes.len().saturating_sub(8)..)
        .ok_or("parquet_footer_missing")?;
    if tail.len() != 8 || &tail[4..] != b"PAR1" {
        return Err("parquet_footer_invalid".into());
    }
    let length =
        u32::from_le_bytes(tail[..4].try_into().map_err(|_| "parquet_footer_invalid")?) as usize;
    let end = bytes.len() - 8;
    let start = end.checked_sub(length).ok_or("parquet_footer_invalid")?;
    ParquetMetaDataReader::decode_metadata(&bytes[start..end]).map_err(|e| e.to_string())
}

pub fn from_parquet(bytes: &[u8]) -> Result<Option<Metadata>, String> {
    let metadata = decode_parquet_footer(bytes)?;
    Ok(from_metadata(&metadata))
}

pub fn from_metadata(metadata: &ParquetMetaData) -> Option<Metadata> {
    let mut groups = Vec::new();
    let columns_complete = metadata.file_metadata().schema_descr().num_columns() <= 12;
    for group in metadata.row_groups() {
        let columns = group
            .columns()
            .iter()
            .filter(|column| {
                columns_complete
                    || matches!(
                        column.column_path().string().as_str(),
                        "ts_ms"
                            | "timestamp"
                            | "time"
                            | "status"
                            | "host"
                            | "url"
                            | "path"
                            | "method"
                            | "bytes"
                            | "pop"
                            | "content_type"
                            | "cache_status"
                            | "response_time"
                    )
            })
            .take(12)
            .map(|column| {
                let (offset, length) = column.byte_range();
                let stats = column.statistics();
                Column {
                    name: column.column_path().string(),
                    offset,
                    length,
                    nulls: stats.and_then(|s| s.null_count_opt()),
                    min: stats
                        .filter(|s| s.min_is_exact())
                        .and_then(|s| s.min_bytes_opt())
                        .map(hex::encode),
                    max: stats
                        .filter(|s| s.max_is_exact())
                        .and_then(|s| s.max_bytes_opt())
                        .map(hex::encode),
                    physical_type: column.column_type().to_string(),
                }
            })
            .collect();
        groups.push(RowGroup {
            rows: group.num_rows().try_into().ok()?,
            columns,
        });
        if groups.len() > 8 {
            return None;
        }
    }
    let metadata = Metadata {
        row_groups: groups,
        columns_complete,
    };
    (serde_json::to_vec(&metadata).ok()?.len() <= METADATA_BYTES).then_some(metadata)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn footer_len_helpers_match_parquet_trailer_and_reject_invalid_inputs() {
        let trailer = |meta_len: u32, payload_len: usize, magic: &[u8; 4]| {
            let mut out = vec![0x42u8; payload_len];
            out.extend_from_slice(&meta_len.to_le_bytes());
            out.extend_from_slice(magic);
            out
        };

        assert_eq!(encoded_footer_len(&trailer(16, 16, b"PAR1")), Some(16));
        assert_eq!(encoded_footer_len(&trailer(0, 0, b"PAR1")), None);
        assert_eq!(encoded_footer_len(&trailer(17, 16, b"PAR1")), None);
        assert_eq!(encoded_footer_len(&trailer(16, 16, b"BAD!")), None);
        assert_eq!(encoded_footer_len(b"PAR1"), None);

        let mut file = b"PAR1".to_vec();
        file.extend_from_slice(&trailer(16, 16, b"PAR1"));
        assert_eq!(parquet_footer_len(&file), Some(16));
        assert_eq!(parquet_footer_len(&trailer(16, 16, b"PAR1")), None);
        assert_eq!(parquet_footer_len(&trailer(0, 4, b"PAR1")), None);
        assert_eq!(parquet_footer_len(&trailer(20, 16, b"PAR1")), None);
        assert_eq!(parquet_footer_len(&trailer(16, 16, b"BAD!")), None);
        assert_eq!(parquet_footer_len(b"PAR11234567"), None);
    }
}
