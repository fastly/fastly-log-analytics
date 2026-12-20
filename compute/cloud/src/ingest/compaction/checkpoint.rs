use parquet::file::metadata::{
    FileMetaData, ParquetMetaData, ParquetMetaDataReader, ParquetMetaDataWriter, RowGroupMetaData,
};

/// A compact's footer grows by one column-chunk entry per column per row group (about 6 KiB
/// per 4096-row group of the request schema), so this bounds a compact's size well before its
/// byte target: 1 MiB is roughly 170 groups, about 700k rows or 28 MiB of request logs.
pub const MAX_FOOTER_BYTES: usize = 1024 * 1024;
pub const MAX_ROW_GROUPS: usize = 512;
/// Aggregate cap across all row groups in one checkpoint (~1 MiB of `u64` hashes).
pub const MAX_TOTAL_BLOOM_HASHES: usize = 131_072;
/// Covers what an append can add outside its own row groups: the total row count's and the
/// row-group list header's varints.
const APPEND_SLACK: usize = 16;

pub struct Writer {
    metadata: ParquetMetaData,
    pub buffer: Vec<u8>,
    pub flushed: u64,
    /// At least the encoded footer's length, so appends far below the limit skip re-encoding it.
    footer_bound: usize,
    pub bloom_hashes: Vec<std::collections::BTreeMap<String, Vec<u64>>>,
    bloom_hash_count: usize,
    #[cfg(test)]
    encodes: std::cell::Cell<usize>,
}

impl Writer {
    pub fn new(source: &ParquetMetaData) -> Self {
        let mut writer = Self {
            metadata: ParquetMetaData::new(source.file_metadata().clone(), Vec::new()),
            buffer: b"PAR1".to_vec(),
            flushed: 0,
            footer_bound: usize::MAX,
            bloom_hashes: Vec::new(),
            bloom_hash_count: 0,
            #[cfg(test)]
            encodes: Default::default(),
        };
        if let Ok(empty) = encoded_len(&ParquetMetaData::new(writer.file_metadata(0), Vec::new())) {
            writer.footer_bound = empty;
        }
        writer
    }

    fn file_metadata(&self, rows: i64) -> FileMetaData {
        let expected = self.metadata.file_metadata();
        FileMetaData::new(
            expected.version(),
            rows,
            Some("fastly-log-analytics resumable compactor".into()),
            expected.key_value_metadata().cloned(),
            expected.schema_descr_ptr(),
            expected.column_orders().cloned(),
        )
    }

    /// Adds rebased row groups, encoding the whole footer only once its bound nears the limit.
    fn extend(&mut self, added: Vec<RowGroupMetaData>) -> Result<(), String> {
        let sum = |groups: &[RowGroupMetaData]| {
            groups
                .iter()
                .try_fold(0i64, |total, group| total.checked_add(group.num_rows()))
                .ok_or("compact_row_count_overflow")
        };
        let added_rows = sum(&added)?;
        let rows = sum(self.metadata.row_groups())?
            .checked_add(added_rows)
            .ok_or("compact_row_count_overflow")?;
        let empty = encoded_len(&ParquetMetaData::new(self.file_metadata(0), Vec::new()))?;
        let part = ParquetMetaData::new(self.file_metadata(added_rows), added);
        let growth = encoded_len(&part)?.saturating_sub(empty) + APPEND_SLACK;
        let added = part.into_builder().take_row_groups();
        let metadata = self.file_metadata(rows);
        let mut groups = std::mem::replace(
            &mut self.metadata,
            ParquetMetaData::new(metadata.clone(), Vec::new()),
        )
        .into_builder()
        .take_row_groups();
        groups.extend(added);
        self.metadata = ParquetMetaData::new(metadata, groups);
        self.footer_bound = self.footer_bound.saturating_add(growth);
        if self.footer_bound > MAX_FOOTER_BYTES {
            self.footer_bound = self.footer()?.len();
            if self.footer_bound > MAX_FOOTER_BYTES {
                return Err("compact_footer_limit".into());
            }
        }
        Ok(())
    }

    /// Whether `source` has this output's schema and key-value metadata.
    pub fn accepts(&self, source: &ParquetMetaData) -> bool {
        let expected = self.metadata.file_metadata();
        let incoming = source.file_metadata();
        expected.schema() == incoming.schema()
            && expected.key_value_metadata() == incoming.key_value_metadata()
    }

    pub fn append(
        &mut self,
        bytes: &[u8],
        source: &ParquetMetaData,
        mut bf_hashes: Vec<std::collections::BTreeMap<String, Vec<u64>>>,
    ) -> Result<(), String> {
        if !self.accepts(source) {
            return Err("compact_schema_mismatch".into());
        }
        if self.metadata.num_row_groups() + source.num_row_groups() > MAX_ROW_GROUPS {
            return Err("compact_row_group_limit".into());
        }
        if bf_hashes.len() != source.num_row_groups() {
            // Unindexed source row groups must stay conservatively matchable in O2BF rather than all-zero misses.
            bf_hashes.resize(
                source.num_row_groups(),
                crate::ingest::bloom_sidecar::unbounded_rg_map(),
            );
        }
        let added_hashes: usize = bf_hashes
            .iter()
            .map(|rg| rg.values().map(Vec::len).sum::<usize>())
            .sum();
        if self.bloom_hash_count.saturating_add(added_hashes) > MAX_TOTAL_BLOOM_HASHES {
            bf_hashes = vec![crate::ingest::bloom_sidecar::unbounded_rg_map(); bf_hashes.len()];
        }
        self.bloom_hash_count = self.bloom_hash_count.saturating_add(
            bf_hashes
                .iter()
                .map(|rg| rg.values().map(Vec::len).sum::<usize>())
                .sum::<usize>(),
        );
        self.bloom_hashes.extend(bf_hashes);
        let ordinal = self.metadata.num_row_groups();
        let mut groups = Vec::with_capacity(source.num_row_groups());
        for group in source.row_groups() {
            let mut columns = Vec::new();
            let group_start = self.flushed + self.buffer.len() as u64;
            for column in group.columns() {
                let (offset, length) = column.byte_range();
                let end = offset
                    .checked_add(length)
                    .ok_or("compact_offset_overflow")?;
                let chunk = bytes
                    .get(
                        offset as usize
                            ..usize::try_from(end).map_err(|_| "compact_offset_overflow")?,
                    )
                    .ok_or("compact_column_out_of_bounds")?;
                let next_offset = self.flushed + self.buffer.len() as u64;
                let shift = i64::try_from(next_offset).map_err(|_| "compact_offset_overflow")?
                    - i64::try_from(offset).map_err(|_| "compact_offset_overflow")?;
                let rebase = |value: i64| value.checked_add(shift).ok_or("compact_offset_overflow");
                let metadata = column
                    .clone()
                    .into_builder()
                    .set_data_page_offset(rebase(column.data_page_offset())?)
                    .set_dictionary_page_offset(
                        column.dictionary_page_offset().map(rebase).transpose()?,
                    )
                    .set_index_page_offset(None)
                    .set_bloom_filter_offset(None)
                    .set_bloom_filter_length(None)
                    .set_column_index_offset(None)
                    .set_column_index_length(None)
                    .set_offset_index_offset(None)
                    .set_offset_index_length(None)
                    .build()
                    .map_err(|e| e.to_string())?;
                self.buffer.extend_from_slice(chunk);
                columns.push(metadata);
            }
            groups.push(
                group
                    .clone()
                    .into_builder()
                    .set_column_metadata(columns)
                    .set_file_offset(group_start as i64)
                    .set_ordinal((ordinal + groups.len()) as i32)
                    .build()
                    .map_err(|e| e.to_string())?,
            );
        }
        self.extend(groups)
    }

    pub fn append_group_metadata(
        &mut self,
        source: &ParquetMetaData,
        index: usize,
    ) -> Result<(u64, u64), String> {
        let expected = self.metadata.file_metadata();
        let incoming = source.file_metadata();
        if expected.schema() != incoming.schema()
            || expected.key_value_metadata() != incoming.key_value_metadata()
        {
            return Err("compact_schema_mismatch".into());
        }
        if self.metadata.num_row_groups() >= MAX_ROW_GROUPS {
            return Err("compact_row_group_limit".into());
        }
        let group = source
            .row_groups()
            .get(index)
            .ok_or("compact_row_group_invalid")?;
        let start = group
            .columns()
            .iter()
            .map(|column| column.byte_range().0)
            .min()
            .ok_or("compact_row_group_invalid")?;
        let end = group
            .columns()
            .iter()
            .map(|column| {
                let (offset, length) = column.byte_range();
                offset.checked_add(length).ok_or("compact_offset_overflow")
            })
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .max()
            .ok_or("compact_row_group_invalid")?;
        let destination = self.flushed + self.buffer.len() as u64;
        let shift = i64::try_from(destination).map_err(|_| "compact_offset_overflow")?
            - i64::try_from(start).map_err(|_| "compact_offset_overflow")?;
        let rebase = |value: i64| value.checked_add(shift).ok_or("compact_offset_overflow");
        let columns = group
            .columns()
            .iter()
            .map(|column| {
                column
                    .clone()
                    .into_builder()
                    .set_data_page_offset(rebase(column.data_page_offset())?)
                    .set_dictionary_page_offset(
                        column.dictionary_page_offset().map(rebase).transpose()?,
                    )
                    .set_index_page_offset(None)
                    .set_bloom_filter_offset(None)
                    .set_bloom_filter_length(None)
                    .set_column_index_offset(None)
                    .set_column_index_length(None)
                    .set_offset_index_offset(None)
                    .set_offset_index_length(None)
                    .build()
                    .map_err(|e| e.to_string())
            })
            .collect::<Result<Vec<_>, String>>()?;
        let rebased = group
            .clone()
            .into_builder()
            .set_column_metadata(columns)
            .set_file_offset(i64::try_from(destination).map_err(|_| "compact_offset_overflow")?)
            .set_ordinal(self.metadata.num_row_groups() as i32)
            .build()
            .map_err(|e| e.to_string())?;
        self.extend(vec![rebased])?;
        Ok((
            start,
            end.checked_sub(start).ok_or("compact_offset_overflow")?,
        ))
    }

    pub fn metadata(&self) -> &ParquetMetaData {
        &self.metadata
    }

    pub fn footer(&self) -> Result<Vec<u8>, String> {
        #[cfg(test)]
        self.encodes.set(self.encodes.get() + 1);
        encode(&self.metadata)
    }

    fn encode_header(&self) -> Result<Vec<u8>, String> {
        let footer = self.footer()?;
        let bf_bytes = if self.bloom_hashes.is_empty() {
            None
        } else {
            Some(encode_bloom_hashes(&self.bloom_hashes)?)
        };
        let extra = bf_bytes.as_ref().map_or(0, |b| 4 + b.len());
        let mut header = Vec::with_capacity(16 + footer.len() + extra);
        header.extend_from_slice(if bf_bytes.is_some() { b"FLP3" } else { b"FLP1" });
        header.extend_from_slice(&self.flushed.to_le_bytes());
        header.extend_from_slice(&(footer.len() as u32).to_le_bytes());
        header.extend_from_slice(&footer);
        if let Some(bf) = bf_bytes {
            let bf_len = u32::try_from(bf.len()).map_err(|_| "compact_checkpoint_invalid")?;
            header.extend_from_slice(&bf_len.to_le_bytes());
            header.extend_from_slice(&bf);
        }
        Ok(header)
    }

    pub fn checkpoint(&self) -> Result<Vec<u8>, String> {
        let header = self.encode_header()?;
        let mut body = Vec::new();
        body.try_reserve_exact(header.len() + self.buffer.len())
            .map_err(|_| "compact_checkpoint_oom")?;
        body.extend_from_slice(&header);
        body.extend_from_slice(&self.buffer);
        Ok(body)
    }

    /// Consumes the writer to release metadata and bloom hashes before assembling the checkpoint
    /// buffer, reusing `self.buffer` in place whenever spare capacity fits the header.
    pub fn checkpoint_owned(mut self) -> Result<Vec<u8>, String> {
        let header = self.encode_header()?;
        let mut body = std::mem::take(&mut self.buffer);
        drop(self.bloom_hashes);
        drop(self.metadata);
        if body.capacity() - body.len() >= header.len() {
            let old_len = body.len();
            body.resize(old_len + header.len(), 0);
            body.copy_within(0..old_len, header.len());
            body[..header.len()].copy_from_slice(&header);
            return Ok(body);
        }
        let mut out = Vec::new();
        out.try_reserve_exact(header.len() + body.len())
            .map_err(|_| "compact_checkpoint_oom")?;
        out.extend_from_slice(&header);
        out.extend_from_slice(&body);
        Ok(out)
    }

    pub fn restore(bytes: &[u8]) -> Result<Self, String> {
        let (metadata, flushed, length, bloom_hashes, offset) = parse_header(bytes)?;
        let bloom_hash_count = bloom_hashes
            .iter()
            .map(|rg| rg.values().map(Vec::len).sum::<usize>())
            .sum();
        Ok(Self {
            metadata,
            buffer: bytes[offset..].to_vec(),
            flushed,
            footer_bound: length,
            bloom_hashes,
            bloom_hash_count,
            #[cfg(test)]
            encodes: Default::default(),
        })
    }

    pub fn restore_owned(mut bytes: Vec<u8>) -> Result<Self, String> {
        let (metadata, flushed, length, bloom_hashes, offset) = parse_header(&bytes)?;
        let bloom_hash_count = bloom_hashes
            .iter()
            .map(|rg| rg.values().map(Vec::len).sum::<usize>())
            .sum();
        bytes.drain(..offset);
        Ok(Self {
            metadata,
            buffer: bytes,
            flushed,
            footer_bound: length,
            bloom_hashes,
            bloom_hash_count,
            #[cfg(test)]
            encodes: Default::default(),
        })
    }
}

fn encode_bloom_hashes(
    rgs: &[std::collections::BTreeMap<String, Vec<u64>>],
) -> Result<Vec<u8>, String> {
    let rg_count = u32::try_from(rgs.len()).map_err(|_| "compact_checkpoint_invalid")?;
    let mut out = Vec::new();
    out.extend_from_slice(&rg_count.to_le_bytes());
    for rg in rgs {
        let col_count = u16::try_from(rg.len()).map_err(|_| "compact_checkpoint_invalid")?;
        out.extend_from_slice(&col_count.to_le_bytes());
        for (name, hashes) in rg {
            let nb = name.as_bytes();
            let name_len = u16::try_from(nb.len()).map_err(|_| "compact_checkpoint_invalid")?;
            let hash_count =
                u32::try_from(hashes.len()).map_err(|_| "compact_checkpoint_invalid")?;
            out.extend_from_slice(&name_len.to_le_bytes());
            out.extend_from_slice(nb);
            out.extend_from_slice(&hash_count.to_le_bytes());
            for &h in hashes {
                out.extend_from_slice(&h.to_le_bytes());
            }
        }
    }
    Ok(out)
}

fn decode_bloom_hashes(
    bytes: &[u8],
) -> Result<Vec<std::collections::BTreeMap<String, Vec<u64>>>, String> {
    let mut pos = 0usize;
    let take = |pos: &mut usize, n: usize| -> Result<&[u8], String> {
        let end = pos.checked_add(n).ok_or("compact_checkpoint_invalid")?;
        let slice = bytes.get(*pos..end).ok_or("compact_checkpoint_invalid")?;
        *pos = end;
        Ok(slice)
    };
    let rg_count = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
    if rg_count > MAX_ROW_GROUPS {
        return Err("compact_checkpoint_invalid".into());
    }
    let mut out = Vec::with_capacity(rg_count);
    for _ in 0..rg_count {
        let col_count = u16::from_le_bytes(take(&mut pos, 2)?.try_into().unwrap()) as usize;
        if col_count > 64 {
            return Err("compact_checkpoint_invalid".into());
        }
        let mut map = std::collections::BTreeMap::new();
        for _ in 0..col_count {
            let name_len = u16::from_le_bytes(take(&mut pos, 2)?.try_into().unwrap()) as usize;
            let name = std::str::from_utf8(take(&mut pos, name_len)?)
                .map_err(|_| "compact_checkpoint_invalid")?
                .to_owned();
            let hash_count = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
            if hash_count > crate::ingest::bloom_sidecar::MAX_HASHES_PER_RG {
                return Err("compact_checkpoint_invalid".into());
            }
            let raw = take(
                &mut pos,
                hash_count
                    .checked_mul(8)
                    .ok_or("compact_checkpoint_invalid")?,
            )?;
            let mut hashes = Vec::with_capacity(hash_count);
            for chunk in raw.chunks_exact(8) {
                hashes.push(u64::from_le_bytes(chunk.try_into().unwrap()));
            }
            map.insert(name, hashes);
        }
        out.push(map);
    }
    if pos != bytes.len() {
        return Err("compact_checkpoint_invalid".into());
    }
    Ok(out)
}

#[allow(clippy::type_complexity)]
fn parse_header(
    bytes: &[u8],
) -> Result<
    (
        ParquetMetaData,
        u64,
        usize,
        Vec<std::collections::BTreeMap<String, Vec<u64>>>,
        usize,
    ),
    String,
> {
    if bytes.len() < 24 {
        return Err("compact_checkpoint_invalid".into());
    }
    let magic = &bytes[..4];
    let is_v2 = magic == b"FLP2";
    let is_v3 = magic == b"FLP3";
    if !is_v2 && !is_v3 && magic != b"FLP1" {
        return Err("compact_checkpoint_invalid".into());
    }
    let flushed = u64::from_le_bytes(
        bytes[4..12]
            .try_into()
            .map_err(|_| "compact_checkpoint_invalid")?,
    );
    let length = u32::from_le_bytes(
        bytes[12..16]
            .try_into()
            .map_err(|_| "compact_checkpoint_invalid")?,
    ) as usize;
    if !(8..=MAX_FOOTER_BYTES).contains(&length) || bytes.len() < 16 + length {
        return Err("compact_checkpoint_invalid".into());
    }
    let footer = &bytes[16..16 + length];
    if &footer[length - 4..] != b"PAR1" {
        return Err("compact_checkpoint_invalid".into());
    }
    let metadata =
        ParquetMetaDataReader::decode_metadata(&footer[..length - 8]).map_err(|e| e.to_string())?;

    let mut offset = 16 + length;
    let mut bloom_hashes = Vec::new();
    if is_v2 || is_v3 {
        if bytes.len() < offset + 4 {
            return Err("compact_checkpoint_invalid".into());
        }
        let bf_len = u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        offset += 4;
        if bytes.len() < offset + bf_len {
            return Err("compact_checkpoint_invalid".into());
        }
        if is_v3 {
            bloom_hashes = decode_bloom_hashes(&bytes[offset..offset + bf_len])?;
        } else if let Ok(parsed) = serde_json::from_slice(&bytes[offset..offset + bf_len]) {
            bloom_hashes = parsed;
        }
        offset += bf_len;
    }

    Ok((metadata, flushed, length, bloom_hashes, offset))
}

fn encode(metadata: &ParquetMetaData) -> Result<Vec<u8>, String> {
    let mut footer = Vec::new();
    ParquetMetaDataWriter::new(&mut footer, metadata)
        .with_preserve_page_index_locations(false)
        .finish()
        .map_err(|e| e.to_string())?;
    Ok(footer)
}

fn encoded_len(metadata: &ParquetMetaData) -> Result<usize, String> {
    encode(metadata).map(|footer| footer.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use bytes::Bytes;
    use parquet::arrow::ArrowWriter;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use std::sync::Arc;

    fn source(seed: i64) -> (Bytes, ParquetMetaData) {
        let columns = (0..40)
            .map(|c| {
                let values = (0..64).map(|r| seed * 1_000_003 + c * 7919 + r * r);
                (
                    format!("c{c}"),
                    Arc::new(Int64Array::from_iter_values(values)) as ArrayRef,
                )
            })
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let bytes = Bytes::from(writer.into_inner().unwrap());
        let metadata = SerializedFileReader::new(bytes.clone())
            .unwrap()
            .metadata()
            .clone();
        (bytes, metadata)
    }

    fn exact(writer: &Writer) -> usize {
        let mut footer = Vec::new();
        ParquetMetaDataWriter::new(&mut footer, writer.metadata())
            .with_preserve_page_index_locations(false)
            .finish()
            .unwrap();
        footer.len()
    }

    #[test]
    fn appends_check_the_footer_limit_without_reencoding_the_whole_footer_each_time() {
        let sources = (0..32).map(source).collect::<Vec<_>>();
        let mut writer = Writer::new(&sources[0].1);
        for (bytes, metadata) in &sources {
            writer.append(bytes, metadata, Vec::new()).unwrap();
        }
        assert!(exact(&writer) < MAX_FOOTER_BYTES / 2);
        assert!(
            writer.encodes.get() <= 2,
            "{} full footer encodes for {} appends far below the limit",
            writer.encodes.get(),
            sources.len()
        );
    }

    #[test]
    fn the_footer_limit_rejects_exactly_the_first_append_past_it() {
        let mut writer = Writer::new(&source(0).1);
        let mut appended = 0;
        let error = loop {
            let (bytes, metadata) = source(appended);
            let before = writer.metadata().clone();
            match writer.append(&bytes, &metadata, Vec::new()) {
                Ok(()) => {
                    assert!(exact(&writer) <= MAX_FOOTER_BYTES);
                    appended += 1;
                }
                Err(error) => {
                    assert!(exact(&writer) > MAX_FOOTER_BYTES);
                    let mut fits = Writer::new(&metadata);
                    fits.metadata = before;
                    assert!(exact(&fits) <= MAX_FOOTER_BYTES);
                    break error;
                }
            }
        };
        assert_eq!(error, "compact_footer_limit");
        assert!(appended > 32, "{appended}");
    }

    #[test]
    fn checkpoint_round_trip_preserves_fla3_bloom_hashes() {
        let (bytes, metadata) = source(7);
        let mut writer = Writer::new(&metadata);
        let mut hashes = std::collections::BTreeMap::new();
        hashes.insert("ip".to_string(), vec![101u64, 202u64]);
        writer
            .append(&bytes, &metadata, vec![hashes.clone()])
            .unwrap();
        let cp = writer.checkpoint().unwrap();
        assert_eq!(&cp[..4], b"FLP3");
        let restored = Writer::restore(&cp).unwrap();
        assert_eq!(restored.bloom_hashes, vec![hashes]);
        assert_eq!(restored.buffer, writer.buffer);
    }

    #[test]
    fn restores_legacy_fla2_bloom_hashes() {
        let (bytes, metadata) = source(7);
        let mut writer = Writer::new(&metadata);
        let mut hashes = std::collections::BTreeMap::new();
        hashes.insert("ip".to_string(), vec![101u64, 202u64]);
        writer
            .append(&bytes, &metadata, vec![hashes.clone()])
            .unwrap();
        let footer = writer.footer().unwrap();
        let bf = serde_json::to_vec(&writer.bloom_hashes).unwrap();
        let mut fla2 = Vec::new();
        fla2.extend_from_slice(b"FLP2");
        fla2.extend_from_slice(&writer.flushed.to_le_bytes());
        fla2.extend_from_slice(&(footer.len() as u32).to_le_bytes());
        fla2.extend_from_slice(&footer);
        fla2.extend_from_slice(&(bf.len() as u32).to_le_bytes());
        fla2.extend_from_slice(&bf);
        fla2.extend_from_slice(&writer.buffer);
        let restored = Writer::restore(&fla2).unwrap();
        assert_eq!(restored.bloom_hashes, vec![hashes]);
        assert_eq!(restored.buffer, writer.buffer);
    }

    #[test]
    fn checkpoint_owned_matches_checkpoint_and_reuses_spare_capacity() {
        let (bytes, metadata) = source(7);
        let mut writer = Writer::new(&metadata);
        writer.append(&bytes, &metadata, Vec::new()).unwrap();
        let expected = writer.checkpoint().unwrap();
        writer.buffer.reserve(expected.len());
        let ptr_before = writer.buffer.as_ptr();
        let owned = writer.checkpoint_owned().unwrap();
        assert_eq!(owned, expected);
        assert_eq!(owned.as_ptr(), ptr_before);
    }

    #[test]
    fn append_caps_total_bloom_hashes_with_unbounded_sentinel() {
        let (bytes, metadata) = source(7);
        let mut writer = Writer::new(&metadata);
        writer.bloom_hash_count = MAX_TOTAL_BLOOM_HASHES - 1;
        let mut hashes = std::collections::BTreeMap::new();
        hashes.insert("ip".to_string(), vec![1u64, 2u64]);
        writer.append(&bytes, &metadata, vec![hashes]).unwrap();
        assert_eq!(
            writer.bloom_hashes,
            vec![crate::ingest::bloom_sidecar::unbounded_rg_map()]
        );
    }

    #[test]
    fn decode_bloom_hashes_rejects_oversized_counts() {
        let mut too_many_cols = Vec::new();
        too_many_cols.extend_from_slice(&1u32.to_le_bytes());
        too_many_cols.extend_from_slice(&65u16.to_le_bytes());
        assert_eq!(
            decode_bloom_hashes(&too_many_cols).unwrap_err(),
            "compact_checkpoint_invalid"
        );

        let mut too_many_hashes = Vec::new();
        too_many_hashes.extend_from_slice(&1u32.to_le_bytes());
        too_many_hashes.extend_from_slice(&1u16.to_le_bytes());
        too_many_hashes.extend_from_slice(&2u16.to_le_bytes());
        too_many_hashes.extend_from_slice(b"ip");
        let over = (crate::ingest::bloom_sidecar::MAX_HASHES_PER_RG as u32) + 1;
        too_many_hashes.extend_from_slice(&over.to_le_bytes());
        assert_eq!(
            decode_bloom_hashes(&too_many_hashes).unwrap_err(),
            "compact_checkpoint_invalid"
        );
    }
}
