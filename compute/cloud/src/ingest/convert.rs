use arrow_array::{
    builder::{
        BooleanBuilder, Float64Builder, Int64Builder, StringBuilder, TimestampMillisecondBuilder,
    },
    cast::AsArray,
    types::{Float64Type, Int32Type, Int64Type, TimestampMillisecondType},
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    TimestampMillisecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use parquet::{
    arrow::{
        add_encoded_arrow_schema_to_metadata,
        arrow_writer::{compute_leaves, ArrowRowGroupWriterFactory},
        ArrowSchemaConverter, ArrowWriter,
    },
    basic::{Compression, Encoding, ZstdLevel},
    file::{
        metadata::{KeyValue, ParquetMetaData, SortingColumn},
        properties::{EnabledStatistics, WriterProperties},
        writer::SerializedFileWriter,
    },
    schema::types::ColumnPath,
};
use serde::de::{self, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
    fmt,
    io::{BufRead, BufReader, Read},
    sync::{Arc, OnceLock},
};

/// A `HashMap` with a keyed, DoS-resistant hasher that is much cheaper than SipHash. Callers must
/// not depend on its iteration order.
pub(crate) type FastMap<K, V> = HashMap<K, V, ahash::RandomState>;

pub const SCHEMA_VERSION: &str = "v3";
pub const MAX_DECOMPRESSED_BYTES: u64 = 48 * 1024 * 1024;
pub const MAX_LINE_BYTES: u64 = 256 * 1024;
/// A segmented raw object may decompress to at most this much; segments skip up to it.
pub const MAX_OBJECT_DECOMPRESSED_BYTES: u64 = 512 * 1024 * 1024;
/// Decompressed bytes between two calls of a segment read's or measurement's `stop` check.
pub const CHECKPOINT_BYTES: u64 = 1024 * 1024;

/// A decompressed byte range of a raw object. A line belongs to the segment holding its first
/// byte, so segments that tile `[0, ∞)` read every line exactly once.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Segment {
    pub start: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<u64>,
}

impl Segment {
    pub const WHOLE: Self = Self {
        start: 0,
        end: None,
    };
}
pub(crate) const ROUTING_TOLERANCE_S: i64 = 24 * 3600;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Kind {
    Utf8,
    Int64,
    Float64,
    Bool,
    TimestampMs,
}

pub struct Column {
    pub id: &'static str,
    pub kind: Kind,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ConvertError {
    Corrupt,
    TooLarge,
    TooManyWindows,
    /// The caller's `stop` check asked to stop; nothing was converted.
    Stopped,
}

impl ConvertError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Corrupt => "corrupt_gzip",
            Self::TooLarge => "decompressed_too_large",
            Self::TooManyWindows => "too_many_windows",
            Self::Stopped => "worker_budget_stopped",
        }
    }
}

pub fn columns() -> &'static [Column] {
    static COLUMNS: OnceLock<Vec<Column>> = OnceLock::new();
    COLUMNS.get_or_init(|| {
        crate::catalog::data()["fields"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|field| {
                let id: &'static str = field["id"].as_str()?;
                let kind = match field["duckdb_type"].as_str()? {
                    "VARCHAR" => Kind::Utf8,
                    "BOOLEAN" => Kind::Bool,
                    "TIMESTAMP" => Kind::TimestampMs,
                    "FLOAT" | "DOUBLE" => Kind::Float64,
                    _ => Kind::Int64,
                };
                Some(Column { id, kind })
            })
            .collect()
    })
}

pub fn schema() -> SchemaRef {
    RequestSchema::base().arrow()
}

/// A custom (or CMCD) field's column: added after the catalog columns, in name order.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CustomColumn {
    pub name: String,
    pub kind: Kind,
    /// Logged, but of a type no column takes: the decoder consumes its array slot and nothing
    /// more, so the fields after it stay aligned.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub slot_only: bool,
    /// (position, width) of the markerless suffix. Position == width reserves only the width.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub legacy_slot: Option<(u8, u8)>,
}

pub(crate) fn custom_kind(duckdb_type: &str) -> Option<Kind> {
    match duckdb_type {
        "VARCHAR" => Some(Kind::Utf8),
        "BIGINT" | "INTEGER" => Some(Kind::Int64),
        "DOUBLE" | "FLOAT" => Some(Kind::Float64),
        "BOOLEAN" => Some(Kind::Bool),
        _ => None,
    }
}

/// The request table's columns for one service: every catalog column, then each custom field
/// that is committed or enabled. A disabled committed field stays a null
/// column, so the schema never shrinks once a field is locked. A logged field of an unsupported
/// type is a [`CustomColumn::slot_only`] entry.
pub fn custom_columns(log_fields: &Value) -> Vec<CustomColumn> {
    let mut custom: Vec<CustomColumn> = crate::catalog::logged_custom_fields(log_fields)
        .iter()
        .filter_map(|field| {
            let name = field["name"].as_str()?;
            let valid = !name.is_empty()
                && name
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_');
            let kind = field["duckdb_type"].as_str().and_then(custom_kind);
            valid.then(|| CustomColumn {
                name: name.to_owned(),
                kind: kind.unwrap_or(Kind::Utf8),
                slot_only: kind.is_none(),
                legacy_slot: None,
            })
        })
        .collect();
    custom.sort_by(|a, b| a.name.cmp(&b.name));
    custom.dedup_by(|a, b| a.name == b.name);
    custom
}

pub struct RequestSchema {
    kinds: Vec<Kind>,
    index: FastMap<String, usize>,
    /// `index` inverted: the field name at each column, if any.
    names: Vec<Option<String>>,
    /// The column of each positional-array slot, in the compact log format's order: logged
    /// catalog fields, then custom columns. `None` is a slot with no column.
    wire: Vec<Option<usize>>,
    builtin_len: usize,
    /// `(gap_start, gap_len)` pairs when trailing catalog slots are absent in older VCL array
    /// lines of length `wire.len() - gap_len`: `sample_prob..span_id` plus `tls_cipher` (4 slots)
    /// or `tls_cipher` alone (1 slot).
    legacy_tail_gaps: Vec<(usize, usize)>,
    arrow: SchemaRef,
    custom: Vec<CustomColumn>,
    hash: String,
}

impl RequestSchema {
    /// The catalog alone: a service with no custom fields.
    pub fn base() -> &'static RequestSchema {
        static BASE: OnceLock<RequestSchema> = OnceLock::new();
        BASE.get_or_init(|| RequestSchema::new(Vec::new()))
    }

    pub fn for_fields(log_fields: &Value) -> Self {
        Self::new(custom_columns(log_fields))
    }

    pub fn for_service(service: &crate::admin::Service) -> Self {
        let deployed = service
            .deployed_snapshot
            .as_ref()
            .filter(|_| service.pending_job_id.is_some())
            .and_then(|snapshot| snapshot.get("log_fields"));
        let mut custom = custom_columns(deployed.unwrap_or(&service.log_fields));
        let slots = service.legacy_custom_slots.as_deref();
        if deployed.is_some() {
            // Activation precedes finalization. Marked rows can use either layout;
            // unmarked rows must keep the deployed slots, even when there were none.
            if slots.is_none() {
                let width = custom.len() as u8;
                for (position, column) in custom.iter_mut().enumerate() {
                    column.legacy_slot = Some((position as u8, width));
                }
            }
            let mut candidate = custom_columns(&service.log_fields);
            candidate.retain(|new| !custom.iter().any(|old| old.name == new.name));
            custom.extend(candidate);
        }
        custom.extend(service.retired_custom_fields.iter().filter_map(|field| {
            Some(CustomColumn {
                name: field.name.clone(),
                kind: custom_kind(&field.duckdb_type)?,
                slot_only: false,
                legacy_slot: None,
            })
        }));
        let frozen = slots.is_some() || deployed.is_some();
        let slots = slots.unwrap_or_default();
        for (position, name) in slots.iter().enumerate() {
            if let Some(column) = custom.iter_mut().find(|column| column.name == *name) {
                column.legacy_slot = Some((position as u8, slots.len() as u8));
            }
        }
        // A suffix can be empty or consist only of managed fields that are now gone.
        if frozen && custom.iter().all(|column| column.legacy_slot.is_none()) {
            if let Some(first) = custom.first_mut() {
                let width = slots.len() as u8;
                first.legacy_slot = Some((width, width));
            }
        }
        Self::new(custom)
    }

    pub fn new(mut custom: Vec<CustomColumn>) -> Self {
        custom.sort_by(|a, b| a.name.cmp(&b.name));
        custom.dedup_by(|a, b| a.name == b.name);
        let catalog = columns();
        let mut kinds: Vec<Kind> = catalog.iter().map(|c| c.kind).collect();
        let mut index: FastMap<String, usize> = catalog
            .iter()
            .enumerate()
            .map(|(i, c)| (c.id.to_owned(), i))
            .collect();
        let mut fields: Vec<Field> = arrow_schema(catalog)
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        index.insert("_fla_source_fields_v1".to_owned(), kinds.len());
        kinds.push(Kind::Utf8);
        fields.push(Field::new("_fla_source_fields_v1", DataType::Utf8, true));
        custom.retain(|c| !index.contains_key(&c.name));
        for column in custom.iter().filter(|c| !c.slot_only) {
            index.insert(column.name.clone(), kinds.len());
            kinds.push(column.kind);
            fields.push(Field::new(&column.name, data_type(column.kind), true));
        }
        let mut ordered_logged: Vec<(usize, &str, Option<usize>, u64)> = crate::catalog::data()
            ["fields"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .filter(|(_, field)| crate::catalog::logged_vcl(field).is_some())
            .map(|(idx, field)| {
                let id = field["id"].as_str().unwrap_or("");
                let slot = field["wire_slot"].as_u64().unwrap_or(idx as u64);
                (idx, id, index.get(id).copied(), slot)
            })
            .collect();
        ordered_logged.sort_by_key(|(idx, _, _, slot)| (*slot, *idx));
        let logged_catalog: Vec<(&str, Option<usize>)> = ordered_logged
            .into_iter()
            .map(|(_, id, col, _)| (id, col))
            .collect();
        const LEGACY_SHIPPED_WIRE_SLOTS: &[usize] = &[56, 73, 76, 77, 83];
        let mut legacy_tail_gaps = Vec::new();
        if !custom.is_empty() {
            for &gap_start in LEGACY_SHIPPED_WIRE_SLOTS.iter().rev() {
                if gap_start < logged_catalog.len() {
                    legacy_tail_gaps.push((gap_start, logged_catalog.len() - gap_start));
                }
            }
        }
        let mut wire: Vec<Option<usize>> = logged_catalog.into_iter().map(|(_, col)| col).collect();
        let builtin_len = wire.len();
        if let Some((_, width)) = custom.iter().find_map(|c| c.legacy_slot) {
            wire.resize(builtin_len + usize::from(width), None);
            for column in &custom {
                if let Some((slot, _)) = column.legacy_slot {
                    if let Some(target) = wire.get_mut(builtin_len + usize::from(slot)) {
                        *target = index.get(&column.name).copied();
                    }
                }
            }
        } else {
            wire.extend(
                custom
                    .iter()
                    .map(|c| (!c.slot_only).then(|| index[c.name.as_str()])),
            );
        }
        let hash = {
            use sha2::{Digest, Sha256};
            let mut digest = Sha256::new();
            digest.update(format!(
                "{SCHEMA_VERSION}|{ROUTING_TOLERANCE_S}|{MAX_LINE_BYTES}|{MAX_DECOMPRESSED_BYTES}|"
            ));
            for column in catalog {
                digest.update(format!("{}:{:?};", column.id, column.kind));
            }
            digest.update(b"_fla_source_fields_v1:Utf8;");
            for column in &custom {
                let slot = if column.slot_only { ":slot" } else { "" };
                digest.update(format!("custom:{}:{:?}{slot};", column.name, column.kind));
            }
            digest.update(format!("wire:{wire:?};"));
            hex::encode(&digest.finalize()[..8])
        };
        let mut names = vec![None; kinds.len()];
        for (name, &i) in &index {
            names[i] = Some(name.clone());
        }
        Self {
            kinds,
            names,
            index,
            wire,
            builtin_len,
            legacy_tail_gaps,
            arrow: Arc::new(Schema::new(fields)),
            custom,
            hash,
        }
    }

    /// Identity of everything that decides which rows land in which window file, and how: the
    /// Parquet columns and their types, the routing tolerance and the line cap. Ingest plans and
    /// workers must agree on it, so a release or custom-field change can never reuse a plan's
    /// output keys.
    pub fn hash(&self) -> &str {
        &self.hash
    }

    pub fn custom(&self) -> &[CustomColumn] {
        &self.custom
    }

    pub fn arrow(&self) -> SchemaRef {
        self.arrow.clone()
    }
}

fn data_type(kind: Kind) -> DataType {
    match kind {
        Kind::Utf8 => DataType::Utf8,
        Kind::Int64 => DataType::Int64,
        Kind::Float64 => DataType::Float64,
        Kind::Bool => DataType::Boolean,
        Kind::TimestampMs => DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
    }
}

pub(crate) fn arrow_schema(columns: &[Column]) -> SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|column| Field::new(column.id, data_type(column.kind), true))
            .collect::<Vec<_>>(),
    ))
}

enum Builder {
    Utf8(StringBuilder),
    Int64(Int64Builder),
    Float64(Float64Builder),
    Bool(BooleanBuilder),
    Timestamp(TimestampMillisecondBuilder),
}

impl Builder {
    fn new(kind: Kind) -> Self {
        match kind {
            Kind::Utf8 => Self::Utf8(StringBuilder::new()),
            Kind::Int64 => Self::Int64(Int64Builder::new()),
            Kind::Float64 => Self::Float64(Float64Builder::new()),
            Kind::Bool => Self::Bool(BooleanBuilder::new()),
            Kind::TimestampMs => {
                Self::Timestamp(TimestampMillisecondBuilder::new().with_timezone("UTC"))
            }
        }
    }

    fn push_ref(&mut self, value: Option<RawRef<'_>>) {
        match (self, value) {
            (Self::Utf8(b), Some(RawRef::Str(s))) => b.append_value(s),
            (Self::Utf8(b), Some(RawRef::Num(n))) => b.append_value(n.to_string()),
            (Self::Utf8(b), Some(RawRef::Bool(v))) => {
                b.append_value(if v { "true" } else { "false" })
            }
            (Self::Utf8(b), _) => b.append_null(),
            (Self::Int64(b), value) => b.append_option(value.and_then(integer_ref)),
            (Self::Float64(b), value) => b.append_option(value.and_then(float_ref)),
            (Self::Bool(b), value) => b.append_option(value.and_then(boolean_ref)),
            (Self::Timestamp(b), value) => b.append_option(value.and_then(timestamp_ms_ref)),
        }
    }

    /// No coercion: a value of the wrong JSON type becomes null. Timestamps are epoch
    /// milliseconds.
    fn push_strict(&mut self, value: Option<&Value>) {
        match self {
            Self::Utf8(b) => b.append_option(value.and_then(Value::as_str)),
            Self::Int64(b) => b.append_option(value.and_then(strict_integer)),
            Self::Float64(b) => b.append_option(
                value
                    .and_then(|v| v.as_number().and_then(serde_json::Number::as_f64))
                    .filter(|v| v.is_finite()),
            ),
            Self::Bool(b) => b.append_option(value.and_then(Value::as_bool)),
            Self::Timestamp(b) => b.append_option(value.and_then(strict_integer)),
        }
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Utf8(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Float64(b) => Arc::new(b.finish()),
            Self::Bool(b) => Arc::new(b.finish()),
            Self::Timestamp(b) => Arc::new(b.finish()),
        }
    }
}

fn strict_integer(value: &Value) -> Option<i64> {
    let number = value.as_number()?;
    number
        .as_i64()
        .or_else(|| number.as_u64().and_then(|v| i64::try_from(v).ok()))
}

fn number_integer(n: &Number) -> Option<i64> {
    n.as_i64()
        .or_else(|| n.as_u64().and_then(|v| i64::try_from(v).ok()))
}

fn integer(value: &Raw<'_>) -> Option<i64> {
    integer_ref(value.as_ref())
}

fn integer_ref(value: RawRef<'_>) -> Option<i64> {
    match value {
        RawRef::Num(n) => number_integer(n),
        RawRef::Str(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn float(value: &Raw<'_>) -> Option<f64> {
    float_ref(value.as_ref())
}

fn float_ref(value: RawRef<'_>) -> Option<f64> {
    let parsed = match value {
        RawRef::Num(n) => n.as_f64(),
        RawRef::Str(s) => s.trim().parse().ok(),
        _ => None,
    };
    parsed.filter(|v| v.is_finite())
}

fn boolean(value: &Raw<'_>) -> Option<bool> {
    boolean_ref(value.as_ref())
}

fn boolean_ref(value: RawRef<'_>) -> Option<bool> {
    match value {
        RawRef::Bool(b) => Some(b),
        RawRef::Num(n) => match n.as_i64() {
            Some(0) => Some(false),
            Some(1) => Some(true),
            _ => None,
        },
        RawRef::Str(s) => match s.trim().to_ascii_lowercase().as_str() {
            "1" | "true" => Some(true),
            "0" | "false" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

/// Text timestamps are parsed; integers (`ts_ms`) are epoch milliseconds.
fn timestamp_ms(value: &Raw<'_>) -> Option<i64> {
    timestamp_ms_ref(value.as_ref())
}

fn timestamp_ms_ref(value: RawRef<'_>) -> Option<i64> {
    match value {
        RawRef::Str(s) => parse_ms(s),
        RawRef::Num(n) => number_integer(n),
        _ => None,
    }
}

#[derive(Clone, Copy)]
enum RawRef<'a> {
    Str(&'a str),
    Num(&'a Number),
    Bool(bool),
    Null,
    Other,
    #[allow(dead_code)]
    SourceFields(&'a str),
}

/// A log line's field value, decoded without building a `serde_json::Value`. Strings borrow
/// from the line unless they contain escapes; arrays and objects are validated and dropped.
#[derive(Clone)]
enum Raw<'a> {
    Str(Cow<'a, str>),
    Num(Number),
    Bool(bool),
    Null,
    Other,
    SourceFields(String),
}

impl Raw<'_> {
    fn as_ref(&self) -> RawRef<'_> {
        match self {
            Self::Str(s) => RawRef::Str(s),
            Self::Num(n) => RawRef::Num(n),
            Self::Bool(b) => RawRef::Bool(*b),
            Self::Null => RawRef::Null,
            Self::Other => RawRef::Other,
            Self::SourceFields(s) => RawRef::SourceFields(s),
        }
    }
}

/// Lifetime-free string stored in [`SlotBuf`], borrowing from the current line via byte range.
#[derive(Clone)]
enum SlotStr {
    Range(usize, usize),
    Static(&'static str),
    Owned(String),
}

#[derive(Clone)]
enum SlotVal {
    Str(SlotStr),
    Num(Number),
    Bool(bool),
    Null,
    Other,
    SourceFields(String),
}

impl SlotVal {
    fn str_val<'a>(&'a self, text: Option<&'a str>) -> Option<&'a str> {
        match self {
            Self::Str(SlotStr::Range(start, end)) => text.and_then(|t| t.get(*start..*end)),
            Self::Str(SlotStr::Static(s)) => Some(s),
            Self::Str(SlotStr::Owned(s)) => Some(s.as_str()),
            _ => None,
        }
    }

    fn as_ref<'a>(&'a self, text: Option<&'a str>) -> RawRef<'a> {
        match self {
            Self::Str(SlotStr::Range(start, end)) => text
                .and_then(|t| t.get(*start..*end))
                .map_or(RawRef::Null, RawRef::Str),
            Self::Str(SlotStr::Static(s)) => RawRef::Str(s),
            Self::Str(SlotStr::Owned(s)) => RawRef::Str(s),
            Self::Num(n) => RawRef::Num(n),
            Self::Bool(b) => RawRef::Bool(*b),
            Self::Null => RawRef::Null,
            Self::Other => RawRef::Other,
            Self::SourceFields(s) => RawRef::SourceFields(s),
        }
    }

    fn from_raw(value: Raw<'_>, line_text: Option<&str>) -> Self {
        match value {
            Raw::Str(Cow::Borrowed(v)) => Self::Str(match line_text {
                Some(text) => slot_str_from_slice(text, v),
                None => SlotStr::Owned(v.to_owned()),
            }),
            Raw::Str(Cow::Owned(v)) => Self::Str(SlotStr::Owned(v)),
            Raw::Num(n) => Self::Num(n),
            Raw::Bool(b) => Self::Bool(b),
            Raw::Null => Self::Null,
            Raw::Other => Self::Other,
            Raw::SourceFields(s) => Self::SourceFields(s),
        }
    }
}

fn slot_str_from_slice(text: &str, v: &str) -> SlotStr {
    if v.is_empty() {
        return SlotStr::Static("");
    }
    let base = text.as_ptr() as usize;
    if let Some(start) = (v.as_ptr() as usize).checked_sub(base) {
        if let Some(end) = start.checked_add(v.len()) {
            if end <= text.len() && text.is_char_boundary(start) && text.is_char_boundary(end) {
                return SlotStr::Range(start, end);
            }
        }
    }
    SlotStr::Owned(v.to_owned())
}

fn slot_str_from_cow(line_text: Option<&str>, orig: &str, norm: Cow<'_, str>) -> Option<SlotStr> {
    if norm.as_ref() == orig {
        return None;
    }
    Some(match norm {
        Cow::Borrowed("") => SlotStr::Static(""),
        Cow::Borrowed(b) => match line_text {
            Some(text) => slot_str_from_slice(text, b),
            None => SlotStr::Owned(b.to_owned()),
        },
        Cow::Owned(s) => SlotStr::Owned(s),
    })
}

/// Reusable per-object slot buffer hoisted outside the per-line decode loop. Only slots written
/// during a line are recorded in `touched` and cleared before the next line begins.
struct SlotBuf {
    stack: [Option<SlotVal>; 128],
    heap: Vec<Option<SlotVal>>,
    use_heap: bool,
    len: usize,
    touched: Vec<usize>,
}

impl SlotBuf {
    fn new(len: usize) -> Self {
        let use_heap = len > 128;
        Self {
            stack: std::array::from_fn(|_| None),
            heap: if use_heap {
                vec![None; len]
            } else {
                Vec::new()
            },
            use_heap,
            len,
            touched: Vec::with_capacity(len),
        }
    }

    fn slots(&self) -> &[Option<SlotVal>] {
        if self.use_heap {
            &self.heap
        } else {
            &self.stack[..self.len]
        }
    }

    fn slots_mut(&mut self) -> &mut [Option<SlotVal>] {
        if self.use_heap {
            &mut self.heap
        } else {
            &mut self.stack[..self.len]
        }
    }

    fn get(&self, index: usize) -> Option<&SlotVal> {
        self.slots()[index].as_ref()
    }

    fn set_val(&mut self, index: usize, value: SlotVal) {
        let slot = if self.use_heap {
            &mut self.heap[index]
        } else {
            &mut self.stack[index]
        };
        if slot.is_none() {
            self.touched.push(index);
        }
        *slot = Some(value);
    }

    fn clear_slot(&mut self, index: usize) {
        self.slots_mut()[index] = None;
    }

    fn clear(&mut self) {
        if self.use_heap {
            for idx in self.touched.drain(..) {
                self.heap[idx] = None;
            }
        } else {
            for idx in self.touched.drain(..) {
                self.stack[idx] = None;
            }
        }
    }
}

trait SlotTarget<'de> {
    fn set(&mut self, index: usize, value: Raw<'de>);
    fn clear_slot(&mut self, index: usize);
}

impl<'de> SlotTarget<'de> for [Option<Raw<'de>>] {
    fn set(&mut self, index: usize, value: Raw<'de>) {
        self[index] = Some(value);
    }
    fn clear_slot(&mut self, index: usize) {
        self[index] = None;
    }
}

struct SlotBufWriter<'a, 'de> {
    buf: &'a mut SlotBuf,
    line_text: Option<&'de str>,
}

impl<'de> SlotTarget<'de> for SlotBufWriter<'_, 'de> {
    fn set(&mut self, index: usize, value: Raw<'de>) {
        let val = SlotVal::from_raw(value, self.line_text);
        self.buf.set_val(index, val);
    }
    fn clear_slot(&mut self, index: usize) {
        self.buf.clear_slot(index);
    }
}

impl<'de> de::Deserialize<'de> for Raw<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(RawVisitor)
    }
}

struct RawVisitor;

impl<'de> Visitor<'de> for RawVisitor {
    type Value = Raw<'de>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value")
    }
    fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E> {
        Ok(Raw::Str(Cow::Borrowed(v)))
    }
    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Raw::Str(Cow::Owned(v.to_owned())))
    }
    fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
        Ok(Raw::Str(Cow::Owned(v)))
    }
    fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
        Ok(Raw::Num(v.into()))
    }
    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
        Ok(Raw::Num(v.into()))
    }
    fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E> {
        Ok(Number::from_f64(v).map_or(Raw::Null, Raw::Num))
    }
    fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
        Ok(Raw::Bool(v))
    }
    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(Raw::Null)
    }
    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(Raw::Null)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(Raw::Other)
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut marker = None;
        let mut keys = 0;
        while let Some(key) = map.next_key::<Cow<'de, str>>()? {
            keys += 1;
            if key == "_fla_source_fields_v1" {
                marker = map.next_value::<Value>()?.as_str().map(str::to_owned);
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(match (keys, marker) {
            (1, Some(value)) => Raw::SourceFields(value),
            _ => Raw::Other,
        })
    }
}

/// Decodes one JSON object or positional array line into per-column slots. Like `serde_json::Map`,
/// a repeated key keeps its last value; unknown keys or extra array elements are validated and skipped.
struct RowSeed<'s, 'de, T: SlotTarget<'de> + ?Sized> {
    schema: &'s RequestSchema,
    slots: &'s mut T,
    _marker: std::marker::PhantomData<fn(&'de ())>,
}

fn source_bits_for_prefix(encoded: &str, schema: &RequestSchema, count: usize) -> Option<String> {
    let builtin_len = schema.builtin_len;
    if count > builtin_len {
        return None;
    }
    if count == builtin_len {
        return Some(encoded.to_owned());
    }
    let mut bits = hex::decode(encoded).ok()?;
    for column in schema.wire[count..builtin_len].iter().flatten() {
        let Some(name) = schema.names[*column].as_deref() else {
            continue;
        };
        let slot = crate::catalog::data()["fields"]
            .as_array()?
            .iter()
            .find(|field| field["id"].as_str() == Some(name))?["wire_slot"]
            .as_u64()?;
        if let Some(byte) = bits.get_mut(slot as usize / 8) {
            *byte &= !(1 << (slot % 8));
        }
    }
    Some(hex::encode(bits))
}

impl<'de, T: SlotTarget<'de> + ?Sized> DeserializeSeed<'de> for RowSeed<'_, 'de, T> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de, T: SlotTarget<'de> + ?Sized> Visitor<'de> for RowSeed<'_, 'de, T> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON object or positional array")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut next = 0;
        while let Some(index) = map.next_key_seed(KeySeed {
            schema: self.schema,
            next,
        })? {
            match index {
                Some(i) => {
                    next = i + 1;
                    self.slots.set(i, map.next_value()?);
                }
                None => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(())
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let raw_compatible = |val: &Raw<'_>, kind: Kind| -> bool {
            match val {
                Raw::Null => true,
                Raw::Str(_) => match kind {
                    Kind::Utf8 => true,
                    Kind::TimestampMs => timestamp_ms(val).is_some(),
                    Kind::Int64 => integer(val).is_some(),
                    Kind::Float64 => float(val).is_some(),
                    Kind::Bool => boolean(val).is_some(),
                },
                Raw::Num(_) => {
                    matches!(
                        kind,
                        Kind::Int64 | Kind::Float64 | Kind::Bool | Kind::TimestampMs
                    )
                }
                Raw::Bool(_) => matches!(kind, Kind::Bool),
                Raw::Other | Raw::SourceFields(_) => false,
            }
        };
        let mismatches = |vals: &[Raw<'_>], cols: &[Option<usize>]| -> usize {
            vals.iter()
                .zip(cols)
                .filter(|(val, col)| {
                    col.is_some_and(|i| !raw_compatible(val, self.schema.kinds[i]))
                })
                .count()
        };
        if !self.schema.legacy_tail_gaps.is_empty() {
            let mut raw_vals = Vec::with_capacity(self.schema.wire.len() + 1);
            let mut extra = false;
            while raw_vals.len() < self.schema.wire.len() + 65 {
                let Some(value) = seq.next_element::<Raw<'de>>()? else {
                    break;
                };
                raw_vals.push(value);
            }
            while seq.next_element::<IgnoredAny>()?.is_some() {
                extra = true;
            }
            if !extra {
                if let Some(Raw::SourceFields(marker)) = raw_vals.last().cloned() {
                    raw_vals.pop();
                    if let Some((encoded, custom)) = marker.split_once(':') {
                        let custom_names: Vec<&str> =
                            custom.split(',').filter(|name| !name.is_empty()).collect();
                        let builtin_len = self.schema.builtin_len;
                        if let Some((source_len, encoded)) = raw_vals
                            .len()
                            .checked_sub(custom_names.len())
                            .filter(|&count| count <= builtin_len)
                            .and_then(|count| {
                                source_bits_for_prefix(encoded, self.schema, count)
                                    .map(|encoded| (count, encoded))
                            })
                        {
                            for (val, &col) in raw_vals[..source_len]
                                .iter()
                                .zip(&self.schema.wire[..source_len])
                            {
                                if let Some(i) = col {
                                    self.slots.set(i, val.clone());
                                }
                            }
                            let mut known = Vec::new();
                            for (val, marked_name) in
                                raw_vals[source_len..].iter().zip(custom_names)
                            {
                                let name = marked_name.strip_prefix('!').unwrap_or(marked_name);
                                if self
                                    .schema
                                    .custom
                                    .iter()
                                    .any(|c| c.name == name && !c.slot_only)
                                {
                                    let i = self.schema.index[name];
                                    self.slots.set(i, val.clone());
                                    known.push(marked_name);
                                }
                            }
                            let i = self.schema.index["_fla_source_fields_v1"];
                            self.slots.set(
                                i,
                                Raw::Str(Cow::Owned(format!("{encoded}:{}", known.join(",")))),
                            );
                            return Ok(());
                        }
                    }
                }
            }
            extra |= raw_vals.len() > self.schema.wire.len();
            let matched =
                (!extra)
                    .then(|| {
                        self.schema.legacy_tail_gaps.iter().copied().find(
                            |&(gap_start, gap_len)| {
                                raw_vals.len() + gap_len == self.schema.wire.len()
                                    && (self.schema.custom.is_empty()
                                        || mismatches(
                                            &raw_vals[gap_start..],
                                            &self.schema.wire[gap_start + gap_len..],
                                        ) <= mismatches(
                                            &raw_vals[gap_start..],
                                            &self.schema.wire[gap_start..],
                                        ))
                            },
                        )
                    })
                    .flatten();
            if let Some((gap_start, gap_len)) = matched {
                for (val, &col) in raw_vals[..gap_start]
                    .iter()
                    .zip(&self.schema.wire[..gap_start])
                {
                    if let Some(i) = col {
                        self.slots.set(i, val.clone());
                    }
                }
                for (val, &col) in raw_vals[gap_start..]
                    .iter()
                    .zip(&self.schema.wire[gap_start + gap_len..])
                {
                    if let Some(i) = col {
                        self.slots.set(i, val.clone());
                    }
                }
            } else {
                for (val, &col) in raw_vals.into_iter().zip(&self.schema.wire) {
                    if let Some(i) = col {
                        self.slots.set(i, val);
                    }
                }
            }
            return Ok(());
        }
        for (position, &column) in self.schema.wire.iter().enumerate() {
            match column {
                Some(i) => {
                    let Some(value) = seq.next_element()? else {
                        return Ok(());
                    };
                    if let Raw::SourceFields(marker) = &value {
                        if seq.next_element::<IgnoredAny>()?.is_none() {
                            if let Some((encoded, custom)) = marker.split_once(':') {
                                let names =
                                    custom.split(',').filter(|name| !name.is_empty()).count();
                                if let Some(source_len) = position.checked_sub(names) {
                                    if let Some(encoded) =
                                        source_bits_for_prefix(encoded, self.schema, source_len)
                                    {
                                        for col in
                                            self.schema.wire[source_len..position].iter().flatten()
                                        {
                                            self.slots.clear_slot(*col);
                                        }
                                        let marker_index =
                                            self.schema.index["_fla_source_fields_v1"];
                                        self.slots.set(
                                            marker_index,
                                            Raw::Str(Cow::Owned(format!("{encoded}:"))),
                                        );
                                    }
                                }
                            }
                        }
                        while seq.next_element::<IgnoredAny>()?.is_some() {}
                        return Ok(());
                    }
                    self.slots.set(i, value);
                }
                None => {
                    if seq.next_element::<IgnoredAny>()?.is_none() {
                        return Ok(());
                    }
                }
            }
        }
        let mut trailing = Vec::new();
        while trailing.len() < 65 {
            let Some(value) = seq.next_element::<Raw<'de>>()? else {
                break;
            };
            trailing.push(value);
        }
        let extra = seq.next_element::<IgnoredAny>()?.is_some();
        if !extra {
            if let Some(Raw::SourceFields(marker)) = trailing.last() {
                if let Some((encoded, custom)) = marker.split_once(':') {
                    let names = custom.split(',').filter(|name| !name.is_empty()).count();
                    if let Some(source_len) =
                        (self.schema.wire.len() + trailing.len() - 1).checked_sub(names)
                    {
                        if let Some(encoded) =
                            source_bits_for_prefix(encoded, self.schema, source_len)
                        {
                            for col in self.schema.wire[source_len..].iter().flatten() {
                                self.slots.clear_slot(*col);
                            }
                            let i = self.schema.index["_fla_source_fields_v1"];
                            self.slots
                                .set(i, Raw::Str(Cow::Owned(format!("{encoded}:"))));
                        }
                    }
                }
            }
        }
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(())
    }
}

/// Logged lines follow column order, so the column after the previous key is tried before the
/// hash lookup.
struct KeySeed<'s> {
    schema: &'s RequestSchema,
    next: usize,
}

impl<'de> DeserializeSeed<'de> for KeySeed<'_> {
    type Value = Option<usize>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for KeySeed<'_> {
    type Value = Option<usize>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a field name")
    }
    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
        if self.schema.names.get(self.next).and_then(Option::as_deref) == Some(v) {
            return Ok(Some(self.next));
        }
        Ok(self.schema.index.get(v).copied())
    }
}

/// A line validated as UTF-8 once skips serde_json's per-string check. Any other line keeps the
/// byte reader, which also accepts invalid UTF-8 inside skipped values.
#[cfg(test)]
fn decode_row<'de>(
    schema: &RequestSchema,
    line: &'de [u8],
    slots: &mut [Option<Raw<'de>>],
) -> bool {
    match std::str::from_utf8(line) {
        Ok(text) => decode_from(serde_json::Deserializer::from_str(text), schema, slots),
        Err(_) => decode_from(serde_json::Deserializer::from_slice(line), schema, slots),
    }
}

fn decode_row_into<'de>(
    schema: &RequestSchema,
    line: &'de [u8],
    buf: &mut SlotBuf,
) -> Result<Option<&'de str>, ()> {
    match std::str::from_utf8(line) {
        Ok(text) => {
            let mut writer = SlotBufWriter {
                buf,
                line_text: Some(text),
            };
            if decode_from(
                serde_json::Deserializer::from_str(text),
                schema,
                &mut writer,
            ) {
                Ok(Some(text))
            } else {
                Err(())
            }
        }
        Err(_) => {
            let mut writer = SlotBufWriter {
                buf,
                line_text: None,
            };
            if decode_from(
                serde_json::Deserializer::from_slice(line),
                schema,
                &mut writer,
            ) {
                Ok(None)
            } else {
                Err(())
            }
        }
    }
}

fn decode_from<'de, R: serde_json::de::Read<'de>, T: SlotTarget<'de> + ?Sized>(
    mut deserializer: serde_json::Deserializer<R>,
    schema: &RequestSchema,
    slots: &mut T,
) -> bool {
    RowSeed {
        schema,
        slots,
        _marker: std::marker::PhantomData,
    }
    .deserialize(&mut deserializer)
    .is_ok()
        && deserializer.end().is_ok()
}

/// Parses v3's `%Y-%m-%dT%H:%M:%S%z` (`+0000`) as well as RFC 3339 (`Z`, `+00:00`).
pub fn parse_ms(value: &str) -> Option<i64> {
    let value = value.trim();
    let bytes = value.as_bytes();
    let mut buf = [0u8; 64];
    let normalized: String;
    let value = if bytes.len() >= 5
        && matches!(bytes[bytes.len() - 5], b'+' | b'-')
        && bytes[bytes.len() - 4..].iter().all(u8::is_ascii_digit)
        && value.is_char_boundary(value.len() - 2)
    {
        let split = value.len() - 2;
        if value.len() < buf.len() {
            buf[..split].copy_from_slice(&bytes[..split]);
            buf[split] = b':';
            buf[split + 1..value.len() + 1].copy_from_slice(&bytes[split..]);
            std::str::from_utf8(&buf[..value.len() + 1]).ok()?
        } else {
            let (head, minutes) = value.split_at(split);
            normalized = format!("{head}:{minutes}");
            normalized.as_str()
        }
    } else {
        value
    };
    let parsed =
        time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).ok()?;
    i64::try_from(parsed.unix_timestamp_nanos() / 1_000_000).ok()
}

struct WindowBuilders {
    columns: Vec<Builder>,
    rows: u64,
}

pub struct ObjectRows {
    /// Window start → rows. For the RUM stream these are `client_vitals` rows.
    pub windows: BTreeMap<i64, RecordBatch>,
    /// RUM `client_errors` rows by window start; always empty for requests.
    pub errors: BTreeMap<i64, RecordBatch>,
    pub rows: u64,
    pub lines_read: u64,
    pub bad_lines: u64,
    /// The first rejected line, cut to `BAD_SAMPLE_BYTES`.
    pub bad_sample: Option<String>,
    pub decompressed: u64,
}

const BAD_SAMPLE_BYTES: usize = 2048;

pub(crate) fn sample_of(line: &[u8]) -> String {
    String::from_utf8_lossy(&line[..line.len().min(BAD_SAMPLE_BYTES)]).into_owned()
}

pub(crate) fn window_of(seconds: i64, window_s: i64) -> i64 {
    seconds - seconds.rem_euclid(window_s)
}

/// The second a row with time `ms` routes by: its own, unless it has none or it is more than
/// `ROUTING_TOLERANCE_S` from the object's time.
pub(crate) fn route(ms: Option<i64>, object_time_s: i64) -> i64 {
    ms.map(|ms| ms.div_euclid(1000))
        .filter(|s| (s - object_time_s).abs() <= ROUTING_TOLERANCE_S)
        .unwrap_or(object_time_s)
}

/// One non-empty line of a raw object: trimmed, or the first `MAX_LINE_BYTES` of one too long.
pub(crate) enum Line<'a> {
    Good(&'a [u8]),
    TooLong(&'a [u8]),
}

impl<'a> Line<'a> {
    pub(crate) fn good(&self) -> Option<&'a [u8]> {
        match self {
            Self::Good(line) => Some(line),
            Self::TooLong(_) => None,
        }
    }
    pub(crate) fn bytes(&self) -> &'a [u8] {
        match self {
            Self::Good(line) | Self::TooLong(line) => line,
        }
    }
}

/// Feeds every non-empty line of a zstd object to `on_line`, without holding more than one
/// line; returns the decompressed size. More than `max_decompressed` (at most
/// `MAX_DECOMPRESSED_BYTES`) is `TooLarge`.
pub(crate) fn read_lines(
    compressed: &[u8],
    max_decompressed: u64,
    on_line: impl FnMut(Line<'_>) -> Result<(), ConvertError>,
) -> Result<u64, ConvertError> {
    read_segment(
        compressed,
        Segment::WHOLE,
        max_decompressed,
        &|| false,
        on_line,
    )
}

/// Like [`read_lines`] for the lines starting inside `segment`; returns their size. Lines before
/// it are decompressed and skipped, and reading stops at the first line starting past its end.
/// `stop` is checked every `CHECKPOINT_BYTES` decompressed; when it answers true the read ends
/// with `Stopped`.
pub(crate) fn read_segment(
    compressed: &[u8],
    segment: Segment,
    max_decompressed: u64,
    stop: &dyn Fn() -> bool,
    on_line: impl FnMut(Line<'_>) -> Result<(), ConvertError>,
) -> Result<u64, ConvertError> {
    if !compressed.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
        return Err(ConvertError::Corrupt);
    }
    let decoder =
        zstd::stream::read::Decoder::new(compressed).map_err(|_| ConvertError::Corrupt)?;
    read_lines_from(decoder, segment, max_decompressed, stop, on_line)
}

/// The decompressed size of a zstd object; more than `max` is `TooLarge`. `stop` is
/// checked every `CHECKPOINT_BYTES`, as in [`read_segment`].
pub fn decompressed_len(
    compressed: &[u8],
    max: u64,
    stop: &dyn Fn() -> bool,
) -> Result<u64, ConvertError> {
    if !compressed.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
        return Err(ConvertError::Corrupt);
    }
    let decoder =
        zstd::stream::read::Decoder::new(compressed).map_err(|_| ConvertError::Corrupt)?;
    let mut decoder = decoder.take(max.saturating_add(1));
    let mut buffer = vec![0u8; 64 * 1024];
    let mut copied = 0u64;
    let mut checkpoint = CHECKPOINT_BYTES;
    loop {
        let n = match decoder.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => n,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(ConvertError::Corrupt),
        };
        copied += n as u64;
        if copied >= checkpoint {
            if stop() {
                return Err(ConvertError::Stopped);
            }
            checkpoint = copied + CHECKPOINT_BYTES;
        }
    }
    if copied > max {
        return Err(ConvertError::TooLarge);
    }
    Ok(copied)
}

fn read_lines_from<R: Read>(
    inner: R,
    segment: Segment,
    max_decompressed: u64,
    stop: &dyn Fn() -> bool,
    mut on_line: impl FnMut(Line<'_>) -> Result<(), ConvertError>,
) -> Result<u64, ConvertError> {
    let max_decompressed = max_decompressed.min(MAX_DECOMPRESSED_BYTES);
    let ceiling = if segment == Segment::WHOLE {
        max_decompressed
    } else {
        MAX_OBJECT_DECOMPRESSED_BYTES
    };
    let decoder = inner.take(ceiling + 1);
    let mut reader = BufReader::new(decoder);
    let mut offset = 0u64;
    let mut held = 0u64;
    let mut checkpoint = CHECKPOINT_BYTES;
    let mut line = Vec::new();
    let mut sink = Vec::new();
    loop {
        if segment.end.is_some_and(|end| offset >= end) {
            return Ok(held);
        }
        let skip = offset < segment.start;
        line.clear();
        let read = (&mut reader)
            .take(MAX_LINE_BYTES + 1)
            .read_until(b'\n', &mut line)
            .map_err(|_| ConvertError::Corrupt)?;
        if read == 0 {
            return Ok(held);
        }
        let mut add = |n: usize| {
            offset += n as u64;
            if !skip {
                held += n as u64;
            }
            if held > max_decompressed || offset > ceiling {
                return Err(ConvertError::TooLarge);
            }
            if offset >= checkpoint {
                if stop() {
                    return Err(ConvertError::Stopped);
                }
                checkpoint = offset + CHECKPOINT_BYTES;
            }
            Ok(())
        };
        add(read)?;
        if line.len() as u64 > MAX_LINE_BYTES && line.last() != Some(&b'\n') {
            if !skip {
                on_line(Line::TooLong(&line))?;
            }
            loop {
                sink.clear();
                let n = (&mut reader)
                    .take(MAX_LINE_BYTES)
                    .read_until(b'\n', &mut sink)
                    .map_err(|_| ConvertError::Corrupt)?;
                add(n)?;
                if n == 0 || sink.last() == Some(&b'\n') {
                    break;
                }
            }
            continue;
        }
        let trimmed = line.trim_ascii();
        if !skip && !trimmed.is_empty() {
            on_line(Line::Good(trimmed))?;
        }
    }
}

/// Rows route by their own `ts_ms`, or by `timestamp` when a line has no usable `ts_ms` (raw
/// objects logged before `ts_ms` existed). A row without either, or one wildly
/// outside the object's upload time, routes by the object's upload minute so no row is dropped
/// and a corrupt clock cannot demand an unbounded number of output files.
pub fn convert_object(
    gzip: &[u8],
    window_s: i64,
    object_time_s: i64,
) -> Result<ObjectRows, ConvertError> {
    convert_object_capped(
        gzip,
        window_s,
        object_time_s,
        MAX_DECOMPRESSED_BYTES,
        RequestSchema::base(),
    )
}

/// Like [`convert_object`] into `schema`'s columns, with a lower decompressed-byte ceiling (at
/// most `MAX_DECOMPRESSED_BYTES`); exceeding it returns `TooLarge`.
pub fn convert_object_capped(
    gzip: &[u8],
    window_s: i64,
    object_time_s: i64,
    max_decompressed: u64,
    schema: &RequestSchema,
) -> Result<ObjectRows, ConvertError> {
    convert_object_range(
        gzip,
        window_s,
        object_time_s,
        Segment::WHOLE,
        max_decompressed,
        schema,
        &|| false,
    )
}

fn enum_decode_maps() -> &'static BTreeMap<&'static str, BTreeMap<&'static str, &'static str>> {
    static MAPS: OnceLock<BTreeMap<&'static str, BTreeMap<&'static str, &'static str>>> =
        OnceLock::new();
    MAPS.get_or_init(|| effective_enum_decode_maps(crate::catalog::data()))
}

pub(super) fn effective_enum_decode_maps(data: &Value) -> BTreeMap<&str, BTreeMap<&str, &str>> {
    let invert = |table_name: &str| -> BTreeMap<&str, &str> {
        let obj = data["enum_encodings"][table_name]
            .as_object()
            .or_else(|| data[table_name].as_object());
        obj.into_iter()
            .flatten()
            .filter_map(|(full_str, code_val)| Some((code_val.as_str()?, full_str.as_str())))
            .collect()
    };
    let mut out = BTreeMap::new();
    if let Some(tables) = data["enum_field_tables"].as_object() {
        for (field_id, table_val) in tables {
            if let Some(table_name) = table_val.as_str() {
                out.insert(field_id.as_str(), invert(table_name));
            }
        }
    }
    if out.is_empty() {
        out.insert("c_speed", invert("CONN_SPEED_ENCODE"));
        out.insert("p_type", invert("PROXY_TYPE_ENCODE"));
        out.insert("p_desc", invert("PROXY_DESC_ENCODE"));
    }
    out
}

/// Looks up a 1-character VCL enum code (`CONN_SPEED_ENCODE`, `PROXY_TYPE_ENCODE`,
/// `PROXY_DESC_ENCODE`) in `catalog.json` and returns its `'static` canonical string.
pub fn lookup_enum_decode(field_id: &str, value: &str) -> Option<&'static str> {
    enum_decode_maps()
        .get(field_id)
        .and_then(|map| map.get(value).copied())
}

/// Decodes a 1-character VCL enum code (`CONN_SPEED_ENCODE`, `PROXY_TYPE_ENCODE`,
/// `PROXY_DESC_ENCODE`) back to its canonical string when present in `catalog.json`.
pub fn decode_enum_value<'a>(field_id: &str, value: &'a str) -> &'a str {
    lookup_enum_decode(field_id, value).unwrap_or(value)
}

pub use compute_common::str::normalize_content_type;

fn starts_with_ci(s: &str, prefix: &str) -> bool {
    s.len() >= prefix.len() && s[..prefix.len()].eq_ignore_ascii_case(prefix)
}

/// Extracts canonical `Cache-Control` directive tokens in fixed order; idempotent.
pub fn normalize_cc_flags(raw: &str) -> Cow<'_, str> {
    let s = raw.trim();
    if s.is_empty() {
        return Cow::Borrowed("");
    }
    let mut flags = [false; 7];
    for tok in s.split(|c: char| c == ',' || c.is_ascii_whitespace()) {
        if tok.is_empty() {
            continue;
        }
        if tok.eq_ignore_ascii_case("no-store") {
            flags[0] = true;
        } else if tok.eq_ignore_ascii_case("private") {
            flags[1] = true;
        } else if tok.eq_ignore_ascii_case("public") {
            flags[2] = true;
        } else if tok.eq_ignore_ascii_case("no-cache") || starts_with_ci(tok, "no-cache=") {
            flags[3] = true;
        } else if tok.eq_ignore_ascii_case("must-revalidate") {
            flags[4] = true;
        } else if tok.eq_ignore_ascii_case("immutable") {
            flags[5] = true;
        } else if tok.eq_ignore_ascii_case("stale-while-revalidate")
            || tok.eq_ignore_ascii_case("swr")
            || starts_with_ci(tok, "stale-while-revalidate=")
        {
            flags[6] = true;
        }
    }
    const NAMES: [&str; 7] = [
        "no-store",
        "private",
        "public",
        "no-cache",
        "must-revalidate",
        "immutable",
        "swr",
    ];
    let mut exact_len = 0usize;
    let mut count = 0usize;
    let mut single = "";
    for (present, name) in flags.into_iter().zip(NAMES) {
        if present {
            if count > 0 {
                exact_len += 1;
            }
            exact_len += name.len();
            count += 1;
            single = name;
        }
    }
    if count == 0 {
        return Cow::Borrowed("");
    }
    if count == 1 {
        return Cow::Borrowed(single);
    }
    if s.len() == exact_len {
        let mut rest = s.as_bytes();
        let mut first = true;
        let mut matches = true;
        for (present, name) in flags.into_iter().zip(NAMES) {
            if !present {
                continue;
            }
            if !first {
                if rest.first() != Some(&b',') {
                    matches = false;
                    break;
                }
                rest = &rest[1..];
            }
            first = false;
            if let Some(after) = rest.strip_prefix(name.as_bytes()) {
                rest = after;
            } else {
                matches = false;
                break;
            }
        }
        if matches && rest.is_empty() {
            return Cow::Borrowed(s);
        }
    }
    let mut out = String::with_capacity(exact_len);
    for (present, name) in flags.into_iter().zip(NAMES) {
        if present {
            if !out.is_empty() {
                out.push(',');
            }
            out.push_str(name);
        }
    }
    Cow::Owned(out)
}

/// Lowercases, trims around commas, and caps a `Vary` header at 64 characters; idempotent.
pub fn normalize_resp_vary(raw: &str) -> Cow<'_, str> {
    let s = raw.trim();
    if s.is_empty() {
        return Cow::Borrowed("");
    }
    if s.is_ascii() {
        if s.len() <= 64
            && !s.bytes().any(|b| b.is_ascii_uppercase())
            && s.split(',').all(|part| part.trim().len() == part.len())
        {
            return Cow::Borrowed(s);
        }
        let mut out = String::with_capacity(s.len().min(64));
        for (i, part) in s.split(',').enumerate() {
            if out.len() >= 64 {
                break;
            }
            if i > 0 {
                out.push(',');
            }
            let trimmed = part.trim();
            let take = trimmed.len().min(64 - out.len());
            for &b in &trimmed.as_bytes()[..take] {
                out.push(b.to_ascii_lowercase() as char);
            }
        }
        return Cow::Owned(out);
    }
    let mut out = String::with_capacity(s.len().min(64));
    for (i, part) in s.split(',').enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(part.trim());
    }
    Cow::Owned(out.to_lowercase().chars().take(64).collect())
}

/// Like [`convert_object_capped`] for the lines starting in `segment`; `max_decompressed` caps
/// their bytes, and `decompressed` reports them.
pub fn convert_object_range(
    gzip: &[u8],
    window_s: i64,
    object_time_s: i64,
    segment: Segment,
    max_decompressed: u64,
    schema: &RequestSchema,
    stop: &dyn Fn() -> bool,
) -> Result<ObjectRows, ConvertError> {
    convert_windowed(
        gzip,
        window_s,
        object_time_s,
        segment,
        max_decompressed,
        schema,
        stop,
        ..,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn convert_windowed(
    gzip: &[u8],
    window_s: i64,
    object_time_s: i64,
    segment: Segment,
    max_decompressed: u64,
    schema: &RequestSchema,
    stop: &dyn Fn() -> bool,
    assigned: impl std::ops::RangeBounds<i64>,
) -> Result<ObjectRows, ConvertError> {
    let timestamp_index = schema.index.get("timestamp").copied();
    let ts_ms_index = schema.index.get("ts_ms").copied();
    let content_type_index = schema.index.get("content_type").copied();
    let cc_flags_index = schema.index.get("cc_flags").copied();
    let resp_vary_index = schema.index.get("resp_vary").copied();
    let enum_cols: Vec<(&'static str, usize)> = enum_decode_maps()
        .keys()
        .filter_map(|&field_id| {
            schema
                .index
                .get(field_id)
                .copied()
                .map(|idx| (field_id, idx))
        })
        .collect();
    let mut windows: BTreeMap<i64, WindowBuilders> = BTreeMap::new();
    let mut bad_lines = 0u64;
    let mut lines_read = 0u64;
    let mut bad_sample = None;
    let mut slot_buf = SlotBuf::new(schema.kinds.len());
    let decompressed = read_segment(gzip, segment, max_decompressed, stop, |line| {
        lines_read += 1;
        let Some(trimmed) = line.good() else {
            bad_lines += 1;
            bad_sample.get_or_insert_with(|| sample_of(line.bytes()));
            return Ok(());
        };
        let res = (|| -> Result<(), ConvertError> {
            let Ok(line_text) = decode_row_into(schema, trimmed, &mut slot_buf) else {
                bad_lines += 1;
                bad_sample.get_or_insert_with(|| sample_of(trimmed));
                return Ok(());
            };
            if trimmed.first() == Some(&b'[') {
                if let (Some(ts_idx), Some(ms_idx)) = (timestamp_index, ts_ms_index) {
                    if matches!(slot_buf.get(ts_idx), None | Some(SlotVal::Null))
                        && !matches!(slot_buf.get(ms_idx), None | Some(SlotVal::Null))
                    {
                        if let Some(val) = slot_buf.get(ms_idx).cloned() {
                            slot_buf.set_val(ts_idx, val);
                        }
                    }
                }
            }
            let slot_ms = |index: Option<usize>| {
                index.and_then(|i| {
                    slot_buf
                        .get(i)
                        .and_then(|v| timestamp_ms_ref(v.as_ref(line_text)))
                })
            };
            let routed = route(
                slot_ms(ts_ms_index).or_else(|| slot_ms(timestamp_index)),
                object_time_s,
            );
            let window_start = window_of(routed, window_s);
            if !assigned.contains(&window_start) {
                return Ok(());
            }
            if !windows.contains_key(&window_start)
                && windows.len() >= super::MAX_WINDOWS_PER_OBJECT
            {
                return Err(ConvertError::TooManyWindows);
            }
            for &(field_id, idx) in &enum_cols {
                let decoded_opt = slot_buf
                    .get(idx)
                    .and_then(|v| v.str_val(line_text))
                    .and_then(|s| lookup_enum_decode(field_id, s));
                if let Some(decoded) = decoded_opt {
                    slot_buf.set_val(idx, SlotVal::Str(SlotStr::Static(decoded)));
                }
            }
            if let Some(idx) = content_type_index {
                let norm_opt = slot_buf
                    .get(idx)
                    .and_then(|v| v.str_val(line_text))
                    .and_then(|s| {
                        let norm = normalize_content_type(s);
                        (norm != s).then_some(norm)
                    });
                if let Some(norm) = norm_opt {
                    slot_buf.set_val(idx, SlotVal::Str(SlotStr::Static(norm)));
                }
            }
            if let Some(idx) = cc_flags_index {
                let norm_opt = slot_buf
                    .get(idx)
                    .and_then(|v| v.str_val(line_text))
                    .and_then(|s| slot_str_from_cow(line_text, s, normalize_cc_flags(s)));
                if let Some(norm) = norm_opt {
                    slot_buf.set_val(idx, SlotVal::Str(norm));
                }
            }
            if let Some(idx) = resp_vary_index {
                let norm_opt = slot_buf
                    .get(idx)
                    .and_then(|v| v.str_val(line_text))
                    .and_then(|s| slot_str_from_cow(line_text, s, normalize_resp_vary(s)));
                if let Some(norm) = norm_opt {
                    slot_buf.set_val(idx, SlotVal::Str(norm));
                }
            }
            push_row_slots(
                windows
                    .entry(window_start)
                    .or_insert_with(|| WindowBuilders {
                        columns: schema
                            .kinds
                            .iter()
                            .map(|&kind| Builder::new(kind))
                            .collect(),
                        rows: 0,
                    }),
                slot_buf.slots(),
                line_text,
            );
            Ok(())
        })();
        slot_buf.clear();
        res
    })?;
    let mut rows = 0;
    let mut batches = BTreeMap::new();
    for (start, mut builders) in windows {
        rows += builders.rows;
        let arrays = builders.columns.iter_mut().map(Builder::finish).collect();
        batches.insert(
            start,
            RecordBatch::try_new(schema.arrow(), arrays).map_err(|_| ConvertError::Corrupt)?,
        );
    }
    Ok(ObjectRows {
        windows: batches,
        errors: BTreeMap::new(),
        rows,
        lines_read,
        bad_lines,
        bad_sample,
        decompressed,
    })
}

fn push_row_slots(window: &mut WindowBuilders, slots: &[Option<SlotVal>], line_text: Option<&str>) {
    for (builder, value) in window.columns.iter_mut().zip(slots) {
        builder.push_ref(value.as_ref().map(|v| v.as_ref(line_text)));
    }
    window.rows += 1;
}

/// The order window files are written in: low-cardinality dimensions (`host`, `status`, `cache`,
/// `method`) first so dictionary and RLE encoding compress repeated runs, then `ts_ms` and
/// `timestamp`, ascending, nulls last.
pub const SORT_COLUMNS: [&str; 6] = ["host", "status", "cache", "method", "ts_ms", "timestamp"];
#[cfg(test)]
pub const PARQUET_SORT_COLUMNS: [&str; 4] = ["status", "cache", "pop", "timestamp"];

/// Low-cardinality sort order for RUM (`client_vitals` and `client_errors`) window files, followed
/// by `timestamp`.
pub const RUM_SORT_COLUMNS: [&str; 9] = [
    "metric_name",
    "metric_rating",
    "device",
    "browser",
    "os",
    "country",
    "pop",
    "tls",
    "timestamp",
];

/// Writes one window file with its rows sorted by [`SORT_COLUMNS`] (or [`RUM_SORT_COLUMNS`] for
/// RUM schemas), in the batches' schema. The sort is stable over the batches' order, so the same
/// batches always give the same bytes.
pub fn write_parquet(batches: &[&RecordBatch]) -> Result<Vec<u8>, String> {
    write_sorted(
        batches,
        vec![KeyValue::new(
            "flp_schema".into(),
            SCHEMA_VERSION.to_string(),
        )],
    )
}

/// [`write_parquet`] returning the indexed [`super::file_metadata::Metadata`] directly from the
/// writer without re-parsing the Parquet footer.
pub(crate) fn write_parquet_with_metadata(
    batches: &[&RecordBatch],
) -> Result<(Vec<u8>, Option<super::file_metadata::Metadata>), String> {
    let (bytes, parquet_meta) = write_sorted_with_metadata(
        batches,
        vec![KeyValue::new(
            "flp_schema".into(),
            SCHEMA_VERSION.to_string(),
        )],
    )?;
    let metadata = super::file_metadata::from_metadata(&parquet_meta);
    Ok((bytes, metadata))
}

/// [`write_parquet`] with the caller's key-value metadata, so rows merged from window files keep
/// the schema version those files were written with.
pub(crate) fn write_sorted(
    batches: &[&RecordBatch],
    metadata: Vec<KeyValue>,
) -> Result<Vec<u8>, String> {
    write_sorted_with_metadata(batches, metadata).map(|(bytes, _)| bytes)
}

pub(crate) fn write_sorted_with_metadata(
    batches: &[&RecordBatch],
    metadata: Vec<KeyValue>,
) -> Result<(Vec<u8>, ParquetMetaData), String> {
    let schema = batches.first().map_or_else(schema, |b| b.schema());
    let cols: &[&str] =
        if schema.index_of("metric_name").is_ok() || schema.index_of("error_message").is_ok() {
            &RUM_SORT_COLUMNS
        } else {
            &SORT_COLUMNS
        };
    let sort: Vec<usize> = cols
        .iter()
        .filter_map(|name| schema.index_of(name).ok())
        .collect();
    let sorted = sort_rows(&schema, batches, &sort)?;
    let sorting = sort
        .iter()
        .map(|&i| SortingColumn {
            column_idx: i as i32,
            descending: false,
            nulls_first: false,
        })
        .collect();
    write_with(
        schema,
        &sorted.iter().collect::<Vec<_>>(),
        metadata,
        Some(sorting),
        false,
    )
}

enum SortCol<'a> {
    Utf8(Vec<&'a StringArray>),
    Int64(Vec<&'a Int64Array>),
    TimestampMs(Vec<&'a TimestampMillisecondArray>),
}

impl SortCol<'_> {
    fn cmp(&self, (b1, i1): (usize, usize), (b2, i2): (usize, usize)) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        match self {
            Self::Utf8(cols) => match (cols[b1].is_valid(i1), cols[b2].is_valid(i2)) {
                (true, true) => cols[b1].value(i1).cmp(cols[b2].value(i2)),
                (true, false) => Ordering::Less,
                (false, true) => Ordering::Greater,
                (false, false) => Ordering::Equal,
            },
            Self::Int64(cols) => match (cols[b1].is_valid(i1), cols[b2].is_valid(i2)) {
                (true, true) => cols[b1].value(i1).cmp(&cols[b2].value(i2)),
                (true, false) => Ordering::Less,
                (false, true) => Ordering::Greater,
                (false, false) => Ordering::Equal,
            },
            Self::TimestampMs(cols) => match (cols[b1].is_valid(i1), cols[b2].is_valid(i2)) {
                (true, true) => cols[b1].value(i1).cmp(&cols[b2].value(i2)),
                (true, false) => Ordering::Less,
                (false, true) => Ordering::Greater,
                (false, false) => Ordering::Equal,
            },
        }
    }
}

#[cfg(test)]
pub(crate) fn sort_batch_for_parquet(batch: &RecordBatch) -> Result<RecordBatch, String> {
    if batch.num_rows() <= 1 {
        return Ok(batch.clone());
    }
    let schema = batch.schema();
    let sort: Vec<usize> = PARQUET_SORT_COLUMNS
        .iter()
        .filter_map(|name| schema.index_of(name).ok())
        .collect();
    let sorted_opt = sort_rows(&schema, &[batch], &sort)?;
    Ok(sorted_opt.unwrap_or_else(|| batch.clone()))
}

fn sort_rows(
    schema: &SchemaRef,
    batches: &[&RecordBatch],
    sort: &[usize],
) -> Result<Option<RecordBatch>, String> {
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    if total_rows == 0 {
        return Ok(None);
    }
    let single = {
        let mut non_empty = batches.iter().copied().filter(|b| b.num_rows() > 0);
        match (non_empty.next(), non_empty.next()) {
            (None, _) => return Ok(None),
            (Some(only), None) => Some(only),
            (Some(_), Some(_)) => None,
        }
    };
    if let Some(only) = single {
        if only.num_rows() == 1 {
            return Ok(Some(only.clone()));
        }
    }
    let single_buf;
    let batches = match single {
        Some(only) => {
            single_buf = [only];
            &single_buf[..]
        }
        None => batches,
    };
    let cols: Vec<SortCol<'_>> = sort
        .iter()
        .filter_map(|&c| match schema.field(c).data_type() {
            DataType::Utf8 => Some(SortCol::Utf8(
                batches.iter().map(|b| b.column(c).as_string()).collect(),
            )),
            DataType::Int64 => Some(SortCol::Int64(
                batches
                    .iter()
                    .map(|b| b.column(c).as_primitive::<Int64Type>())
                    .collect(),
            )),
            DataType::Timestamp(TimeUnit::Millisecond, _) => Some(SortCol::TimestampMs(
                batches
                    .iter()
                    .map(|b| b.column(c).as_primitive::<TimestampMillisecondType>())
                    .collect(),
            )),
            _ => None,
        })
        .collect();
    if let Some(only) = single {
        let already_sorted = (1..total_rows).all(|i| {
            for col in &cols {
                let ord = col.cmp((0, i - 1), (0, i));
                if ord != std::cmp::Ordering::Equal {
                    return ord == std::cmp::Ordering::Less;
                }
            }
            true
        });
        if already_sorted {
            return Ok(Some(only.clone()));
        }
    }
    let mut order: Vec<(usize, usize)> = Vec::with_capacity(total_rows);
    for (b, batch) in batches.iter().enumerate() {
        order.extend((0..batch.num_rows()).map(|i| (b, i)));
    }
    order.sort_by(|&a, &b| {
        for col in &cols {
            let ord = col.cmp(a, b);
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    });
    let arrays = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(c, field)| take(field.data_type(), batches, c, &order))
        .collect();
    RecordBatch::try_new(schema.clone(), arrays)
        .map(Some)
        .map_err(|_| "sort_batch".into())
}

fn take(
    data_type: &DataType,
    batches: &[&RecordBatch],
    c: usize,
    order: &[(usize, usize)],
) -> ArrayRef {
    fn pick<'a, A: Array, T>(
        arrays: &'a [&'a A],
        order: &'a [(usize, usize)],
        value: impl Fn(&'a A, usize) -> T + 'a,
    ) -> impl Iterator<Item = Option<T>> + 'a {
        order
            .iter()
            .map(move |&(b, i)| arrays[b].is_valid(i).then(|| value(arrays[b], i)))
    }
    match data_type {
        DataType::Utf8 => {
            let arrays: Vec<&StringArray> =
                batches.iter().map(|b| b.column(c).as_string()).collect();
            let data_bytes: usize = arrays
                .iter()
                .map(|a| {
                    let offsets = a.value_offsets();
                    offsets
                        .last()
                        .zip(offsets.first())
                        .map_or(0, |(&end, &start)| {
                            end.saturating_sub(start).max(0) as usize
                        })
                })
                .sum();
            let mut builder = StringBuilder::with_capacity(order.len(), data_bytes);
            for &(b, i) in order {
                if arrays[b].is_valid(i) {
                    builder.append_value(arrays[b].value(i));
                } else {
                    builder.append_null();
                }
            }
            Arc::new(builder.finish())
        }
        DataType::Int64 => {
            let arrays: Vec<&Int64Array> = batches
                .iter()
                .map(|b| b.column(c).as_primitive::<Int64Type>())
                .collect();
            Arc::new(pick(&arrays, order, Int64Array::value).collect::<Int64Array>())
        }
        DataType::Int32 => {
            let arrays: Vec<&Int32Array> = batches
                .iter()
                .map(|b| b.column(c).as_primitive::<Int32Type>())
                .collect();
            Arc::new(pick(&arrays, order, Int32Array::value).collect::<Int32Array>())
        }
        DataType::Float64 => {
            let arrays: Vec<&Float64Array> = batches
                .iter()
                .map(|b| b.column(c).as_primitive::<Float64Type>())
                .collect();
            Arc::new(pick(&arrays, order, Float64Array::value).collect::<Float64Array>())
        }
        DataType::Boolean => {
            let arrays: Vec<&BooleanArray> =
                batches.iter().map(|b| b.column(c).as_boolean()).collect();
            Arc::new(pick(&arrays, order, BooleanArray::value).collect::<BooleanArray>())
        }
        _ => {
            let arrays: Vec<&TimestampMillisecondArray> = batches
                .iter()
                .map(|b| b.column(c).as_primitive::<TimestampMillisecondType>())
                .collect();
            Arc::new(
                pick(&arrays, order, TimestampMillisecondArray::value)
                    .collect::<TimestampMillisecondArray>()
                    .with_timezone("UTC"),
            )
        }
    }
}

/// [`RequestSchema::hash`] of the catalog-only schema.
pub fn schema_hash() -> &'static str {
    RequestSchema::base().hash()
}

/// Strict conversion for operational logs: rows are JSON objects, unknown fields are ignored and
/// type mismatches become null.
pub(crate) fn rows_to_parquet(
    columns: &[Column],
    rows: &[&Map<String, Value>],
) -> Result<Vec<u8>, String> {
    let mut builders: Vec<Builder> = columns.iter().map(|c| Builder::new(c.kind)).collect();
    for row in rows {
        for (builder, column) in builders.iter_mut().zip(columns) {
            builder.push_strict(row.get(column.id));
        }
    }
    let schema = arrow_schema(columns);
    let arrays = builders.iter_mut().map(Builder::finish).collect();
    let batch = RecordBatch::try_new(schema.clone(), arrays).map_err(|_| "record_batch")?;
    write_batches(schema, &[&batch])
}

fn write_batches(schema: SchemaRef, batches: &[&RecordBatch]) -> Result<Vec<u8>, String> {
    write_with_metadata(
        schema,
        batches,
        vec![KeyValue::new(
            "flp_schema".into(),
            SCHEMA_VERSION.to_string(),
        )],
    )
}

pub(crate) fn encode_record_batch(
    schema: SchemaRef,
    batch: &RecordBatch,
    metadata: Vec<KeyValue>,
) -> Result<Vec<u8>, String> {
    write_with_metadata(schema, &[batch], metadata)
}

/// Every Parquet output is ZSTD(1).
pub(crate) fn write_with_metadata(
    schema: SchemaRef,
    batches: &[&RecordBatch],
    metadata: Vec<KeyValue>,
) -> Result<Vec<u8>, String> {
    write_with(schema, batches, metadata, None, false).map(|(bytes, _)| bytes)
}

/// Streaming Parquet writer for summary bundles: writes and flushes one row group at a time
/// so the caller can drop each `RecordBatch` before building the next, keeping Wasm heap bounded.
///
/// It encodes one column at a time. `ArrowWriter` opens a row group's columns together, each with
/// its own zstd contexts (about 140 KiB), and a summary section leaves some hundred of its columns
/// null; those are written here without a codec. `null_counts` marks them in the footer, about
/// seven bytes each, so a reader without a section layout can skip them.
pub(crate) struct SummaryBatchWriter {
    file: SerializedFileWriter<Vec<u8>>,
    schema: SchemaRef,
    codecs: [Arc<WriterProperties>; 2],
    /// Lazily created per column: index 0 when valued, index 1 when all null.
    columns: Vec<[Option<ArrowRowGroupWriterFactory>; 2]>,
}

impl SummaryBatchWriter {
    #[cfg(test)]
    pub(crate) fn try_new(
        schema: SchemaRef,
        metadata: Vec<KeyValue>,
        null_counts: bool,
    ) -> Result<Self, String> {
        Self::try_new_with_zstd_level(schema, metadata, null_counts, 1)
    }

    pub(crate) fn try_new_with_zstd_level(
        schema: SchemaRef,
        metadata: Vec<KeyValue>,
        null_counts: bool,
        zstd_level: i32,
    ) -> Result<Self, String> {
        Self::try_new_with_options(schema, metadata, null_counts, true, zstd_level)
    }

    pub(crate) fn try_new_with_options(
        schema: SchemaRef,
        metadata: Vec<KeyValue>,
        null_counts: bool,
        lean_summary_stats: bool,
        zstd_level: i32,
    ) -> Result<Self, String> {
        let mut properties =
            writer_properties(&schema, metadata, None, lean_summary_stats, zstd_level)?;
        let valued = properties
            .clone()
            .into_builder()
            .set_key_value_metadata(None)
            .build();
        let mut null = valued
            .clone()
            .into_builder()
            .set_compression(Compression::UNCOMPRESSED);
        if null_counts {
            null = null.set_statistics_enabled(EnabledStatistics::Chunk);
        }
        let codecs = [valued, null.build()].map(Arc::new);
        let columns = (0..schema.fields().len()).map(|_| [None, None]).collect();
        add_encoded_arrow_schema_to_metadata(&schema, &mut properties);
        Ok(Self {
            file: file_writer(Vec::new(), &schema, Arc::new(properties))?,
            schema,
            codecs,
            columns,
        })
    }

    pub(crate) fn write_row_group(&mut self, batch: &RecordBatch) -> Result<(), String> {
        self.write_row_group_with(batch.num_rows(), |i, _| Ok(batch.column(i).clone()))
    }

    pub(crate) fn write_row_group_with(
        &mut self,
        num_rows: usize,
        mut col_fn: impl FnMut(usize, &Field) -> Result<ArrayRef, String>,
    ) -> Result<(), String> {
        if num_rows == 0 {
            return Ok(());
        }
        let mut row_group = self.file.next_row_group().map_err(|_| "parquet_write")?;
        for (idx, (field, slots)) in self
            .schema
            .fields()
            .iter()
            .zip(&mut self.columns)
            .enumerate()
        {
            let values = col_fn(idx, field)?;
            if values.len() != num_rows {
                return Err("parquet_write".into());
            }
            let codec_idx = usize::from(values.null_count() == values.len());
            let factory = match &mut slots[codec_idx] {
                Some(factory) => factory,
                slot @ None => {
                    let column = Arc::new(Schema::new(vec![field.clone()]));
                    slot.insert(column_writers(&column, &self.codecs[codec_idx])?)
                }
            };
            let mut writer = factory
                .create_column_writers(0)
                .ok()
                .and_then(|mut writers| writers.pop())
                .ok_or("parquet_writer")?;
            for leaf in compute_leaves(field, &values).map_err(|_| "parquet_write")? {
                writer.write(&leaf).map_err(|_| "parquet_write")?;
            }
            drop(values);
            writer
                .close()
                .and_then(|chunk| chunk.append_to_row_group(&mut row_group))
                .map_err(|_| "parquet_flush")?;
        }
        row_group.close().map_err(|_| "parquet_flush")?;
        Ok(())
    }

    pub(crate) fn append_metadata(&mut self, kv: KeyValue) {
        self.file.append_key_value_metadata(kv);
    }

    pub(crate) fn finish(self) -> Result<Vec<u8>, String> {
        self.file.into_inner().map_err(|_| "parquet_finish".into())
    }
}

fn file_writer<W: std::io::Write + Send>(
    out: W,
    schema: &SchemaRef,
    properties: Arc<WriterProperties>,
) -> Result<SerializedFileWriter<W>, String> {
    let root = ArrowSchemaConverter::new()
        .convert(schema)
        .map_err(|_| "parquet_writer")?
        .root_schema_ptr();
    SerializedFileWriter::new(out, root, properties).map_err(|_| "parquet_writer".into())
}

/// Opens writers for a one-column `schema`, whose chunks fit the same column of a wider file.
fn column_writers(
    schema: &SchemaRef,
    properties: &Arc<WriterProperties>,
) -> Result<ArrowRowGroupWriterFactory, String> {
    let template = file_writer(std::io::sink(), schema, properties.clone())?;
    Ok(ArrowRowGroupWriterFactory::new(&template, schema.clone()))
}

fn writer_properties(
    schema: &SchemaRef,
    metadata: Vec<KeyValue>,
    sorting: Option<Vec<SortingColumn>>,
    lean_summary_stats: bool,
    zstd_level: i32,
) -> Result<WriterProperties, String> {
    let level = ZstdLevel::try_new(zstd_level).map_err(|_| "parquet_zstd_level")?;
    let mut builder = WriterProperties::builder()
        .set_compression(Compression::ZSTD(level))
        .set_max_row_group_row_count(Some(65_536))
        .set_statistics_truncate_length(Some(64))
        .set_key_value_metadata(Some(metadata))
        .set_sorting_columns(sorting);
    if lean_summary_stats {
        // No reader uses the page index; its offsets cost ~10 B per chunk of a footer the
        // browser must fetch whole before reading any summary column.
        builder = builder
            .set_statistics_enabled(EnabledStatistics::None)
            .set_offset_index_disabled(true);
        for name in ["bundle", "bucket", "field"] {
            builder = builder
                .set_column_statistics_enabled(ColumnPath::from(name), EnabledStatistics::Chunk);
        }
    } else {
        builder = builder.set_statistics_enabled(EnabledStatistics::Chunk);
    }
    for field in schema.fields() {
        let name = field.name().as_str();
        let path = ColumnPath::from(name);
        match (name, field.data_type()) {
            ("timestamp", DataType::Timestamp(_, _)) => {
                builder = builder
                    .set_column_dictionary_enabled(path.clone(), false)
                    .set_column_encoding(path, Encoding::DELTA_BINARY_PACKED);
            }
            ("ttfb" | "metric_value" | "metric_delta", DataType::Float64) => {
                builder = builder
                    .set_column_dictionary_enabled(path.clone(), false)
                    .set_column_encoding(path, Encoding::BYTE_STREAM_SPLIT);
            }
            ("fastly_req_id" | "req_id" | "rid" | "tcp_info" | "_extra", DataType::Utf8) => {
                builder = builder.set_column_dictionary_enabled(path, false);
            }
            _ => {}
        }
    }
    Ok(builder.build())
}

fn write_with(
    schema: SchemaRef,
    batches: &[&RecordBatch],
    metadata: Vec<KeyValue>,
    sorting: Option<Vec<SortingColumn>>,
    lean_summary_stats: bool,
) -> Result<(Vec<u8>, ParquetMetaData), String> {
    let properties = writer_properties(&schema, metadata, sorting, lean_summary_stats, 1)?;
    let mut bytes = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut bytes, schema, Some(properties)).map_err(|_| "parquet_writer")?;
    for batch in batches {
        if lean_summary_stats && batch.num_rows() == 0 {
            continue;
        }
        writer.write(batch).map_err(|_| "parquet_write")?;
        if lean_summary_stats {
            writer.flush().map_err(|_| "parquet_flush")?;
        }
    }
    let parquet_meta = writer.finish().map_err(|_| "parquet_finish")?;
    drop(writer);
    Ok((bytes, parquet_meta))
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    #[test]
    fn summary_row_groups_open_no_codec_for_empty_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("bundle", DataType::Utf8, true),
            Field::new("count", DataType::Int64, true),
        ]));
        let batch = |count: Vec<Option<i64>>| {
            let bundle: ArrayRef = Arc::new(StringArray::from(vec!["dims"; count.len()]));
            RecordBatch::try_new(
                schema.clone(),
                vec![bundle, Arc::new(Int64Array::from(count))],
            )
            .unwrap()
        };
        let batches = [batch(vec![None, None]), batch(vec![None, Some(7)])];
        let metadata = vec![KeyValue::new("flp_summary".into(), "3".to_owned())];
        let mut writer = SummaryBatchWriter::try_new(schema.clone(), metadata, true).unwrap();
        for batch in &batches {
            writer.write_row_group(batch).unwrap();
        }
        let file = bytes::Bytes::from(writer.finish().unwrap());
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let zstd = Compression::ZSTD(ZstdLevel::try_new(1).unwrap());
        let codecs: Vec<Compression> = reader
            .metadata()
            .row_groups()
            .iter()
            .flat_map(|group| group.columns().iter().map(|column| column.compression()))
            .collect();
        assert_eq!(codecs, [zstd, Compression::UNCOMPRESSED, zstd, zstd]);
        let nulls = |group: usize| {
            let counts = reader.metadata().row_group(group).column(1).statistics();
            counts.and_then(|counts| counts.null_count_opt())
        };
        assert_eq!((nulls(0), nulls(1)), (Some(2), None));
        assert_eq!(reader.schema().fields(), schema.fields());
        let read: Vec<RecordBatch> = reader
            .with_batch_size(2)
            .build()
            .unwrap()
            .map(|batch| batch.unwrap())
            .collect();
        assert_eq!(
            read.iter().map(RecordBatch::columns).collect::<Vec<_>>(),
            batches.iter().map(RecordBatch::columns).collect::<Vec<_>>()
        );
    }

    #[test]
    fn summary_row_groups_round_trip_with_fast_zstd_level() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("bundle", DataType::Utf8, true),
            Field::new("count", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["dims", "overview", "dims"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(1), None, Some(42)])),
            ],
        )
        .unwrap();
        let metadata = vec![KeyValue::new("flp_summary".into(), "3".to_owned())];
        let mut writer =
            SummaryBatchWriter::try_new_with_zstd_level(schema.clone(), metadata, true, -1)
                .unwrap();
        writer.write_row_group(&batch).unwrap();
        let file = bytes::Bytes::from(writer.finish().unwrap());
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        assert_eq!(reader.schema().fields(), schema.fields());
        let read: Vec<RecordBatch> = reader.build().unwrap().map(|b| b.unwrap()).collect();
        assert_eq!(read.len(), 1);
        assert_eq!(read[0].columns(), batch.columns());
    }

    #[test]
    fn sort_rows_skips_copy_for_single_row_or_already_sorted_batch() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Int64, true),
            Field::new("k", DataType::Utf8, true),
        ]));
        let make = |ts: Vec<Option<i64>>, k: Vec<Option<&str>>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ts)) as ArrayRef,
                    Arc::new(StringArray::from(k)) as ArrayRef,
                ],
            )
            .unwrap()
        };
        let empty = make(vec![], vec![]);
        let single = make(vec![Some(10)], vec![Some("a")]);
        let sorted = make(
            vec![Some(1), Some(1), Some(2), None],
            vec![Some("a"), Some("b"), Some("a"), Some("z")],
        );
        let unsorted = make(vec![Some(2), Some(1)], vec![Some("b"), Some("a")]);

        let out_single = sort_rows(&schema, &[&empty, &single], &[0, 1])
            .unwrap()
            .unwrap();
        assert!(std::sync::Arc::ptr_eq(
            out_single.column(0),
            single.column(0)
        ));

        let out_sorted = sort_rows(&schema, &[&empty, &sorted], &[0, 1])
            .unwrap()
            .unwrap();
        assert!(std::sync::Arc::ptr_eq(
            out_sorted.column(0),
            sorted.column(0)
        ));

        let out_unsorted = sort_rows(&schema, &[&unsorted], &[0, 1]).unwrap().unwrap();
        assert_eq!(
            out_unsorted.column(0).as_primitive::<Int64Type>().values(),
            &[1, 2]
        );
        assert!(sort_rows(&schema, &[&empty], &[0, 1]).unwrap().is_none());
    }

    #[test]
    fn summary_row_groups_with_full_stats_keep_chunk_stats_offset_index_and_metadata() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                true,
            ),
            Field::new("event_id", DataType::Utf8, true),
            Field::new("empty", DataType::Int64, true),
            Field::new("score", DataType::Float64, true),
        ]));
        let metadata = vec![KeyValue::new(
            "flp_schema".into(),
            SCHEMA_VERSION.to_string(),
        )];
        let mut writer =
            SummaryBatchWriter::try_new_with_options(schema.clone(), metadata, true, false, 1)
                .unwrap();
        let mut prev: Option<std::sync::Weak<dyn Array>> = None;
        let mut seen_cols = 0usize;
        writer
            .write_row_group_with(2, |idx, field| {
                assert_eq!(field, schema.field(idx));
                if let Some(weak) = prev.take() {
                    assert!(
                        weak.upgrade().is_none(),
                        "previous column ArrayRef must be dropped before requesting column {idx}"
                    );
                }
                let arr: ArrayRef = match idx {
                    0 => Arc::new(
                        TimestampMillisecondArray::from(vec![
                            Some(1_700_000_000_000),
                            Some(1_700_000_001_000),
                        ])
                        .with_timezone("UTC"),
                    ),
                    1 => Arc::new(StringArray::from(vec![Some("e1"), Some("e2")])),
                    2 => Arc::new(Int64Array::from(vec![None, None])),
                    3 => Arc::new(Float64Array::from(vec![Some(1.5), None])),
                    _ => unreachable!("unexpected column {idx}"),
                };
                prev = Some(Arc::downgrade(&arr));
                seen_cols += 1;
                Ok(arr)
            })
            .unwrap();
        assert_eq!(seen_cols, schema.fields().len());
        assert!(prev.unwrap().upgrade().is_none());

        let file = bytes::Bytes::from(writer.finish().unwrap());
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let meta = reader.metadata();
        assert_eq!(meta.file_metadata().num_rows(), 2);
        let kv = meta.file_metadata().key_value_metadata().unwrap();
        assert!(kv
            .iter()
            .any(|p| p.key == "flp_schema" && p.value.as_deref() == Some(SCHEMA_VERSION)));
        assert!(kv
            .iter()
            .any(|p| p.key == "ARROW:schema" && p.value.as_deref().is_some_and(|v| !v.is_empty())));
        let rg = meta.row_group(0);
        let zstd = Compression::ZSTD(ZstdLevel::try_new(1).unwrap());
        assert_eq!(
            rg.columns()
                .iter()
                .map(|c| c.compression())
                .collect::<Vec<_>>(),
            vec![zstd, zstd, Compression::UNCOMPRESSED, zstd]
        );
        for idx in 0..schema.fields().len() {
            let col = rg.column(idx);
            assert!(
                col.statistics().is_some(),
                "column {idx} missing chunk stats"
            );
            assert!(
                col.offset_index_offset().is_some() && col.offset_index_length().is_some(),
                "column {idx} missing offset index"
            );
        }
        assert!(rg
            .column(0)
            .encodings()
            .any(|e| e == Encoding::DELTA_BINARY_PACKED));
        let read: Vec<RecordBatch> = reader.build().unwrap().map(|b| b.unwrap()).collect();
        assert_eq!(read.len(), 1);
        assert_eq!(read[0].num_rows(), 2);
        assert_eq!(read[0].schema().fields(), schema.fields());
    }

    #[test]
    fn summary_row_groups_with_full_stats_handles_zero_rows() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                true,
            ),
            Field::new("event_id", DataType::Utf8, true),
        ]));
        let metadata = vec![KeyValue::new(
            "flp_schema".into(),
            SCHEMA_VERSION.to_string(),
        )];
        let mut writer =
            SummaryBatchWriter::try_new_with_options(schema.clone(), metadata, true, false, 1)
                .unwrap();
        writer
            .write_row_group_with(0, |_, _| panic!("col_fn must not run for 0 rows"))
            .unwrap();
        let file = bytes::Bytes::from(writer.finish().unwrap());
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let meta = reader.metadata();
        assert_eq!(meta.file_metadata().num_rows(), 0);
        assert_eq!(meta.num_row_groups(), 0);
        assert_eq!(reader.schema().fields(), schema.fields());
        let kv = meta.file_metadata().key_value_metadata().unwrap();
        assert!(kv
            .iter()
            .any(|p| p.key == "flp_schema" && p.value.as_deref() == Some(SCHEMA_VERSION)));
        assert!(kv
            .iter()
            .any(|p| p.key == "ARROW:schema" && p.value.as_deref().is_some_and(|v| !v.is_empty())));
        assert_eq!(reader.build().unwrap().count(), 0);
    }

    #[test]
    fn scoring_schema_hash_is_stable_across_type_aliases() {
        let fields = crate::admin::scoring::scoring_custom_fields();
        let mut committed = fields.clone();
        for field in &mut committed {
            field["committed"] = Value::Bool(true);
        }
        let mut sql_only = committed.clone();
        for field in &mut sql_only {
            field.as_object_mut().unwrap().remove("duckdb_type");
        }
        let schema = |custom_fields| {
            RequestSchema::for_fields(&serde_json::json!({
                "groups": ["A", "C"],
                "custom_fields": custom_fields,
            }))
        };
        let original = schema(fields);
        assert_eq!(original.hash(), "48a14023cce69484");
        assert_eq!(schema(committed).hash(), original.hash());
        assert_eq!(schema(sql_only).hash(), original.hash());
    }

    #[test]
    fn positional_capture_proof_survives_appended_catalog_and_custom_changes() {
        let schema = RequestSchema::for_fields(&serde_json::json!({
            "custom_fields": [{"name": "edge_sid", "duckdb_type": "VARCHAR", "enabled": true}]
        }));
        let builtin_len = schema.wire.len() - schema.custom.len();
        let mut values = vec![Value::Null; builtin_len - 1];
        values.push(Value::String("session".into()));
        values.push(Value::String("removed".into()));
        let marker = format!("{}80:edge_sid,old_field", "00".repeat(31));
        values.push(serde_json::json!({"_fla_source_fields_v1": marker}));
        let line = serde_json::to_vec(&values).unwrap();
        let mut slots = vec![None; schema.kinds.len()];
        assert!(decode_row(&schema, &line, &mut slots));
        assert_eq!(show(&slots[schema.index["edge_sid"]]), "s:session");
        let Some(Raw::Str(marker)) = &slots[schema.index["_fla_source_fields_v1"]] else {
            panic!("missing marker");
        };
        assert_eq!(
            crate::catalog::source_marker_complete_probability_v2(marker),
            Some(false)
        );
    }

    #[test]
    fn positional_source_marker_survives_conversion_without_shifting_custom_fields() {
        let schema = RequestSchema::for_fields(&serde_json::json!({
            "custom_fields": [{"name": "edge_sid", "duckdb_type": "VARCHAR", "enabled": true}]
        }));
        let mut values = vec![Value::Null; schema.wire.len()];
        values[schema.wire.len() - 1] = Value::String("session".into());
        values.push(serde_json::json!({"_fla_source_fields_v1": "01:edge_sid"}));
        let line = serde_json::to_vec(&values).unwrap();
        let mut slots = vec![None; schema.kinds.len()];
        assert!(decode_row(&schema, &line, &mut slots));
        assert_eq!(show(&slots[schema.index["edge_sid"]]), "s:session");
        assert_eq!(
            show(&slots[schema.index["_fla_source_fields_v1"]]),
            "s:01:edge_sid"
        );
    }

    #[test]
    fn positional_source_marker_is_not_a_custom_value_when_schema_changes() {
        let schema = RequestSchema::for_fields(&serde_json::json!({
            "custom_fields": [
                {"name": "edge_sid", "duckdb_type": "VARCHAR", "enabled": true},
                {"name": "other", "duckdb_type": "VARCHAR", "enabled": true}
            ]
        }));
        let mut values = vec![Value::Null; schema.wire.len() - 1];
        values[schema.wire.len() - 2] = Value::String("session".into());
        values.push(serde_json::json!({"_fla_source_fields_v1": "01:edge_sid"}));
        let line = serde_json::to_vec(&values).unwrap();
        let mut slots = vec![None; schema.kinds.len()];
        assert!(decode_row(&schema, &line, &mut slots));
        assert_eq!(show(&slots[schema.index["edge_sid"]]), "s:session");
        assert_eq!(show(&slots[schema.index["other"]]), "absent");
        assert_eq!(
            show(&slots[schema.index["_fla_source_fields_v1"]]),
            "s:01:edge_sid"
        );
    }

    #[test]
    fn positional_source_marker_preserves_known_fields_after_custom_removal() {
        let schema = RequestSchema::for_fields(&serde_json::json!({
            "custom_fields": [{"name": "edge_sid", "duckdb_type": "VARCHAR", "enabled": true}]
        }));
        let builtin_len = schema.wire.len() - schema.custom.len();
        let mut values = vec![Value::Null; builtin_len];
        values.push(Value::String("session".into()));
        values.push(Value::String("old".into()));
        values.push(serde_json::json!({"_fla_source_fields_v1": "01:edge_sid,old_field"}));
        let line = serde_json::to_vec(&values).unwrap();
        let mut slots = vec![None; schema.kinds.len()];
        assert!(decode_row(&schema, &line, &mut slots));
        assert_eq!(show(&slots[schema.index["edge_sid"]]), "s:session");
        assert_eq!(
            show(&slots[schema.index["_fla_source_fields_v1"]]),
            "s:01:edge_sid"
        );
    }

    #[test]
    fn positional_source_marker_survives_removal_of_all_custom_fields() {
        let schema = RequestSchema::base();
        let mut values = vec![Value::Null; schema.wire.len()];
        values.push(Value::String("old".into()));
        values.push(serde_json::json!({"_fla_source_fields_v1": "01:old_field"}));
        let line = serde_json::to_vec(&values).unwrap();
        let mut slots = vec![None; schema.kinds.len()];
        assert!(decode_row(schema, &line, &mut slots));
        assert_eq!(show(&slots[schema.index["_fla_source_fields_v1"]]), "s:01:");
    }

    #[test]
    fn positional_source_marker_preserves_custom_fields_after_catalog_extension() {
        let schema = RequestSchema::for_fields(&serde_json::json!({
            "custom_fields": [{"name": "edge_sid", "duckdb_type": "VARCHAR", "enabled": true}]
        }));
        let builtin_len = schema.wire.len() - schema.custom.len();
        let mut values = vec![Value::Null; builtin_len - 1];
        values.push(Value::String("session".into()));
        values.push(serde_json::json!({"_fla_source_fields_v1": "01:edge_sid"}));
        let line = serde_json::to_vec(&values).unwrap();
        let mut slots = vec![None; schema.kinds.len()];
        assert!(decode_row(&schema, &line, &mut slots));
        assert_eq!(show(&slots[schema.index["edge_sid"]]), "s:session");
        assert_eq!(
            show(&slots[schema.index["_fla_source_fields_v1"]]),
            "s:01:edge_sid"
        );
    }

    #[test]
    fn positional_source_marker_survives_catalog_extension_without_custom_fields() {
        let schema = RequestSchema::base();
        let mut values = vec![Value::Null; schema.wire.len() - 1];
        values.push(serde_json::json!({"_fla_source_fields_v1": "01:"}));
        let line = serde_json::to_vec(&values).unwrap();
        let mut slots = vec![None; schema.kinds.len()];
        assert!(decode_row(schema, &line, &mut slots));
        assert_eq!(show(&slots[schema.index["_fla_source_fields_v1"]]), "s:01:");
    }

    #[test]
    fn removed_custom_values_do_not_fill_new_catalog_slots() {
        let schema = RequestSchema::base();
        let mut values = vec![Value::Null; schema.wire.len() - 1];
        values.push(Value::String("old custom".into()));
        values.push(Value::String("another custom".into()));
        values.push(serde_json::json!({"_fla_source_fields_v1": "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff:old,other"}));
        let line = serde_json::to_vec(&values).unwrap();
        let mut slots = vec![None; schema.kinds.len()];
        assert!(decode_row(schema, &line, &mut slots));
        let last = schema.wire.last().unwrap().unwrap();
        assert_eq!(show(&slots[last]), "absent");
        let Some(Raw::Str(marker)) = &slots[schema.index["_fla_source_fields_v1"]] else {
            panic!("missing marker");
        };
        let bits = hex::decode(marker.split_once(':').unwrap().0).unwrap();
        let field = schema.names[last].as_deref().unwrap();
        let slot = crate::catalog::data()["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["id"] == field)
            .unwrap()["wire_slot"]
            .as_u64()
            .unwrap() as usize;
        assert_eq!(bits[slot / 8] & (1 << (slot % 8)), 0);
    }

    #[test]
    fn removed_custom_values_before_an_early_marker_do_not_fill_catalog_slots() {
        let schema = RequestSchema::base();
        let mut values = vec![Value::Null; schema.wire.len() - 2];
        values.push(Value::String("old custom".into()));
        values.push(serde_json::json!({"_fla_source_fields_v1": "01:old"}));
        let line = serde_json::to_vec(&values).unwrap();
        let mut slots = vec![None; schema.kinds.len()];
        assert!(decode_row(schema, &line, &mut slots));
        let removed_slot = schema.wire[schema.wire.len() - 2].unwrap();
        assert_eq!(show(&slots[removed_slot]), "absent");
        assert_eq!(show(&slots[schema.index["_fla_source_fields_v1"]]), "s:01:");
    }

    #[test]
    fn custom_source_names_cannot_overwrite_catalog_columns() {
        let schema = RequestSchema::for_fields(&serde_json::json!({
            "custom_fields": [{"name": "edge_sid", "duckdb_type": "VARCHAR", "enabled": true}]
        }));
        let mut values = vec![Value::Null; schema.wire.len()];
        let ip = schema.index["ip"];
        let ip_slot = schema
            .wire
            .iter()
            .position(|column| *column == Some(ip))
            .unwrap();
        values[ip_slot] = Value::String("192.0.2.1".into());
        *values.last_mut().unwrap() = Value::String("bad".into());
        values.push(serde_json::json!({"_fla_source_fields_v1": "01:ip"}));
        let line = serde_json::to_vec(&values).unwrap();
        let mut slots = vec![None; schema.kinds.len()];
        assert!(decode_row(&schema, &line, &mut slots));
        assert_eq!(show(&slots[ip]), "s:192.0.2.1");
    }

    #[test]
    fn compact_log_format_marks_enabled_and_disabled_source_fields() {
        let config = serde_json::json!({
            "preset": "full",
            "field_overrides": {"conn_requests": false},
            "custom_fields": [{"name": "edge_sid", "duckdb_type": "VARCHAR", "enabled": true}]
        });
        let format = crate::logging::generate_compact_log_format(&config).unwrap();
        let trailer = format.rsplit_once(",{").expect("source marker").1;
        let trailer: Value =
            serde_json::from_str(&format!("{{{}", &trailer[..trailer.len() - 1])).unwrap();
        let marker = trailer["_fla_source_fields_v1"].as_str().unwrap();
        let (bits, custom) = marker.split_once(':').unwrap();
        let bits = hex::decode(bits).unwrap();
        let slot = |name| {
            crate::catalog::data()["fields"]
                .as_array()
                .unwrap()
                .iter()
                .find(|f| f["id"] == name)
                .unwrap()["wire_slot"]
                .as_u64()
                .unwrap() as usize
        };
        assert_ne!(bits[slot("ip") / 8] & (1 << (slot("ip") % 8)), 0);
        assert_eq!(
            bits[slot("conn_requests") / 8] & (1 << (slot("conn_requests") % 8)),
            0
        );
        assert_eq!(custom, "edge_sid");
    }

    #[test]
    fn compact_log_format_does_not_claim_zero_length_url_capture() {
        let config = serde_json::json!({"preset": "full", "field_limits": {"url": 1}});
        let format = crate::logging::generate_compact_log_format(&config).unwrap();
        let trailer = format.rsplit_once(",{").unwrap().1;
        let trailer: Value =
            serde_json::from_str(&format!("{{{}", &trailer[..trailer.len() - 1])).unwrap();
        let bits = hex::decode(
            trailer["_fla_source_fields_v1"]
                .as_str()
                .unwrap()
                .split_once(':')
                .unwrap()
                .0,
        )
        .unwrap();
        let slot = crate::catalog::data()["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["id"] == "url")
            .unwrap()["wire_slot"]
            .as_u64()
            .unwrap() as usize;
        assert_eq!(bits[slot / 8] & (1 << (slot % 8)), 0);
    }

    const BASE: i64 = 1_700_000_040;

    fn line(fields: &str) -> Vec<u8> {
        format!("{{\"ts_ms\":{},{fields}}}", BASE * 1000 + 7).into_bytes()
    }

    fn with_bytes(prefix: &str, raw: &[u8], suffix: &str) -> Vec<u8> {
        let mut out = line(prefix);
        out.pop();
        out.extend_from_slice(raw);
        out.extend_from_slice(suffix.as_bytes());
        out.push(b'}');
        out
    }

    /// Valid and invalid UTF-8 in known and skipped values, escapes, malformed strings,
    /// repeated and out-of-order keys, and integer limits.
    fn corpus() -> Vec<(Vec<u8>, bool)> {
        vec![
            (line(r#""ip":"a","url":"/café/é","zz":"ü""#), true),
            (
                with_bytes(r#""ip":"b","zz":""#, b"\xff\xfe", r#"","status":200"#),
                true,
            ),
            (with_bytes(r#""ip":"#, b"\"\xff\"", ""), false),
            (with_bytes(r#""ip":"c","#, b"\"\xff\":1", ""), false),
            (
                line(r#""ip":"d","url":"/a\"b\\c\u0041\n","ua":"\ud83d\ude00""#),
                true,
            ),
            (line(r#""\u0069p":"escaped-key","\u0074tl":1.5"#), true),
            (line(r#""ip":"\ud800""#), false),
            (line(r#""ip":"a	b""#), false),
            (line(r#""ip":"\x""#), false),
            (line(r#""zz":"\q","ip":"e""#), false),
            (line(r#""ip":"unterminated"#), false),
            (
                line(r#""ip":"first","status":404,"ip":"last","status":" 503 ""#),
                true,
            ),
            (
                line(r#""url":"/z","status":201,"ipx":"no","ip":"f","host":"h","timestamp":null"#),
                true,
            ),
            (
                line(r#""ip":"g","status":9223372036854775807,"elapsed":9223372036854775808"#),
                true,
            ),
            (
                line(r#""ip":"h","status":-9223372036854775808,"elapsed":18446744073709551616"#),
                true,
            ),
            (
                line(r#""ip":"i","status":1.0,"elapsed":1e2,"edge":1,"is_ipv6":"false""#),
                true,
            ),
            (line(r#""ip":"j","zz":1e400"#), true),
            (line(r#""ip":"k","status":1e400"#), false),
            (line(r#""ip":"l"} "#), false),
        ]
    }

    fn show(value: &Option<Raw<'_>>) -> String {
        match value {
            None => "absent".into(),
            Some(Raw::Str(s)) => format!("s:{s}"),
            Some(Raw::Num(n)) => format!("n:{n}"),
            Some(Raw::Bool(b)) => format!("b:{b}"),
            Some(Raw::Null) => "null".into(),
            Some(Raw::Other | Raw::SourceFields(_)) => "other".into(),
        }
    }

    #[test]
    fn positional_array_decodes_legacy_shipped_gaps_without_shift() {
        let base_wire_len = RequestSchema::base().wire.len();
        let all_customs = serde_json::json!({
            "custom_fields": [
                {"name": "cmcd_bl", "duckdb_type": "BIGINT", "enabled": true},
                {"name": "cmcd_ot", "duckdb_type": "VARCHAR", "enabled": true},
                {"name": "cmcd_sid", "duckdb_type": "VARCHAR", "enabled": true},
                {"name": "edge_score", "duckdb_type": "INTEGER", "enabled": true}
            ]
        });
        let full_schema = RequestSchema::for_fields(&all_customs);
        let two_customs_schema = RequestSchema::for_fields(&serde_json::json!({
            "custom_fields": [
                {"name": "cmcd_bl", "duckdb_type": "BIGINT", "enabled": true},
                {"name": "edge_score", "duckdb_type": "INTEGER", "enabled": true}
            ]
        }));
        let wire_slot_of = |schema: &RequestSchema, field: &str| {
            let col_idx = schema.index[field];
            schema
                .wire
                .iter()
                .position(|slot| *slot == Some(col_idx))
                .expect(field)
        };

        // Legacy 56-slot prefix with 2 trailing custom fields (gaps >= 56 absent).
        {
            let gap_start = 56;
            let gap_len = two_customs_schema.wire.len() - 2 - gap_start;
            let legacy_len = two_customs_schema.wire.len() - gap_len;
            let mut arr: Vec<Value> = vec![Value::Null; legacy_len];
            arr[1] = serde_json::json!(1700000000000_i64);
            arr[gap_start] = serde_json::json!(42);
            arr[gap_start + 1] = serde_json::json!(99);
            let line = serde_json::to_vec(&arr).unwrap();
            let mut slots = vec![None; two_customs_schema.kinds.len()];
            assert!(decode_row(&two_customs_schema, &line, &mut slots));
            let get = |name: &str| &slots[two_customs_schema.index[name]];
            assert_eq!(show(get("tls_cipher")), "absent");
            assert_eq!(show(get("cmcd_bl")), "n:42");
            assert_eq!(show(get("edge_score")), "n:99");
        }

        // Legacy 73-slot prefix (`sample_prob..span_id` + trailing catalog slots absent).
        {
            let gap_start = 73;
            let gap_len = base_wire_len - gap_start;
            let legacy_len = full_schema.wire.len() - gap_len;
            let mut arr: Vec<Value> = vec![Value::Null; legacy_len];
            arr[1] = serde_json::json!(1700000000000_i64);
            arr[gap_start] = serde_json::json!(250);
            arr[gap_start + 1] = serde_json::json!("v");
            arr[gap_start + 2] = serde_json::json!("sim-abc");
            arr[gap_start + 3] = serde_json::json!(75);
            let line = serde_json::to_vec(&arr).unwrap();
            let mut slots = vec![None; full_schema.kinds.len()];
            assert!(decode_row(&full_schema, &line, &mut slots));
            let get = |name: &str| &slots[full_schema.index[name]];
            assert_eq!(show(get("sample_prob")), "absent");
            assert_eq!(show(get("tls_cipher")), "absent");
            assert_eq!(show(get("cmcd_bl")), "n:250");
            assert_eq!(show(get("cmcd_ot")), "s:v");
            assert_eq!(show(get("cmcd_sid")), "s:sim-abc");
            assert_eq!(show(get("edge_score")), "n:75");
        }

        // Legacy 76-slot prefix (`sample_prob..span_id` present, `tls_cipher` + newer tail absent).
        {
            let gap_start = 76;
            let gap_len = base_wire_len - gap_start;
            let legacy_len = full_schema.wire.len() - gap_len;
            let mut arr: Vec<Value> = vec![Value::Null; legacy_len];
            arr[1] = serde_json::json!(1700000000000_i64);
            arr[wire_slot_of(&full_schema, "sample_prob")] = serde_json::json!(0.5);
            arr[wire_slot_of(&full_schema, "trace_id")] = serde_json::json!("trace-1");
            arr[wire_slot_of(&full_schema, "span_id")] = serde_json::json!("span-1");
            arr[gap_start] = serde_json::json!(250);
            arr[gap_start + 1] = serde_json::json!("v");
            arr[gap_start + 2] = serde_json::json!("sim-abc");
            arr[gap_start + 3] = serde_json::json!(75);
            let line = serde_json::to_vec(&arr).unwrap();
            let mut slots = vec![None; full_schema.kinds.len()];
            assert!(decode_row(&full_schema, &line, &mut slots));
            let get = |name: &str| &slots[full_schema.index[name]];
            assert_eq!(show(get("sample_prob")), "n:0.5");
            assert_eq!(show(get("trace_id")), "s:trace-1");
            assert_eq!(show(get("span_id")), "s:span-1");
            assert_eq!(show(get("tls_cipher")), "absent");
            assert_eq!(show(get("cmcd_bl")), "n:250");
            assert_eq!(show(get("cmcd_ot")), "s:v");
            assert_eq!(show(get("cmcd_sid")), "s:sim-abc");
            assert_eq!(show(get("edge_score")), "n:75");
        }

        // Full catalog with 2 of 4 custom fields populated does not alias as a legacy gap.
        {
            let old_wire_len = base_wire_len + 2;
            let mut arr: Vec<Value> = vec![Value::Null; old_wire_len];
            arr[1] = serde_json::json!(1700000000000_i64);
            arr[wire_slot_of(&full_schema, "span_id")] = serde_json::json!("span-75");
            arr[wire_slot_of(&full_schema, "tls_cipher")] =
                serde_json::json!("TLS_AES_128_GCM_SHA256");
            arr[base_wire_len] = serde_json::json!(123);
            arr[base_wire_len + 1] = serde_json::json!("v");
            let line = serde_json::to_vec(&arr).unwrap();
            let mut slots = vec![None; full_schema.kinds.len()];
            assert!(decode_row(&full_schema, &line, &mut slots));
            let get = |name: &str| &slots[full_schema.index[name]];
            assert_eq!(show(get("span_id")), "s:span-75");
            assert_eq!(show(get("tls_cipher")), "s:TLS_AES_128_GCM_SHA256");
            assert_eq!(show(get("cmcd_bl")), "n:123");
            assert_eq!(show(get("cmcd_ot")), "s:v");
            assert_eq!(show(get("cmcd_sid")), "absent");
            assert_eq!(show(get("edge_score")), "absent");
        }
        // 3 of 4 custom fields populated (`80` total slots = 76 + 4) still decodes `tls_cipher` + customs without shifting.
        {
            let old_wire_len = base_wire_len + 3;
            let mut arr: Vec<Value> = vec![Value::Null; old_wire_len];
            arr[1] = serde_json::json!(1700000000000_i64);
            arr[wire_slot_of(&full_schema, "tls_cipher")] =
                serde_json::json!("TLS_AES_128_GCM_SHA256");
            arr[base_wire_len] = serde_json::json!(123);
            arr[base_wire_len + 1] = serde_json::json!("v");
            arr[base_wire_len + 2] = serde_json::json!("sim-abc");
            let line = serde_json::to_vec(&arr).unwrap();
            let mut slots = vec![None; full_schema.kinds.len()];
            assert!(decode_row(&full_schema, &line, &mut slots));
            let get = |name: &str| &slots[full_schema.index[name]];
            assert_eq!(show(get("tls_cipher")), "s:TLS_AES_128_GCM_SHA256");
            assert_eq!(show(get("cmcd_bl")), "n:123");
            assert_eq!(show(get("cmcd_ot")), "s:v");
            assert_eq!(show(get("cmcd_sid")), "s:sim-abc");
            assert_eq!(show(get("edge_score")), "absent");
        }
    }

    #[test]
    fn decode_fast_paths_match_byte_reader_with_hash_lookup() {
        let mut prior = RequestSchema::new(Vec::new());
        prior.names.clear();
        let schema = RequestSchema::base();
        for (line, ok) in corpus() {
            let mut fast = vec![None; schema.kinds.len()];
            let mut slow = vec![None; schema.kinds.len()];
            let fast_ok = decode_row(schema, &line, &mut fast);
            let slow_ok = decode_from(
                serde_json::Deserializer::from_slice(&line),
                &prior,
                slow.as_mut_slice(),
            );
            let text = String::from_utf8_lossy(&line);
            assert_eq!((fast_ok, slow_ok), (ok, ok), "{text}");
            if ok {
                let fast: Vec<_> = fast.iter().map(show).collect();
                let slow: Vec<_> = slow.iter().map(show).collect();
                assert_eq!(fast, slow, "{text}");
            }
        }
    }

    #[test]
    fn child_skips_unassigned_windows_before_allocating_builders() {
        let text = (0..=super::super::MAX_WINDOWS_PER_OBJECT)
            .map(|i| format!("{{\"ts_ms\":{}}}\n", (BASE + 60 * i as i64) * 1000))
            .collect::<String>();
        let data = zstd::stream::encode_all(text.as_bytes(), 1).unwrap();
        let rows = convert_windowed(
            &data,
            60,
            BASE,
            Segment::WHOLE,
            MAX_DECOMPRESSED_BYTES,
            RequestSchema::base(),
            &|| false,
            BASE..BASE + 120,
        )
        .unwrap();
        assert_eq!(rows.rows, 2);
        assert_eq!(
            rows.windows.keys().copied().collect::<Vec<_>>(),
            [BASE, BASE + 60]
        );
    }

    #[test]
    fn convert_keeps_values_and_counts_bad_lines() {
        let lines = corpus();
        let mut text = Vec::new();
        for (line, _) in &lines {
            text.extend_from_slice(line);
            text.push(b'\n');
        }
        let data = zstd::stream::encode_all(&text[..], 1).unwrap();
        let rows = convert_object(&data, 60, BASE).unwrap();
        let bad = lines.iter().filter(|(_, ok)| !ok).count() as u64;
        assert_eq!(
            (rows.lines_read, rows.bad_lines, rows.rows),
            (lines.len() as u64, bad, lines.len() as u64 - bad)
        );
        assert_eq!(rows.windows.keys().copied().collect::<Vec<_>>(), [BASE]);
        let batch = &rows.windows[&BASE];
        let s = |name: &str| -> Vec<Option<String>> {
            let col = batch.column_by_name(name).unwrap().as_string::<i32>();
            col.iter().map(|v| v.map(str::to_owned)).collect()
        };
        let i = |name: &str| -> Vec<Option<i64>> {
            let col = batch
                .column_by_name(name)
                .unwrap()
                .as_primitive::<Int64Type>();
            col.iter().collect()
        };
        let b = |name: &str| -> Vec<Option<bool>> {
            batch
                .column_by_name(name)
                .unwrap()
                .as_boolean()
                .iter()
                .collect()
        };
        let some = |v: &str| Some(v.to_owned());
        assert_eq!(
            s("ip"),
            [
                some("a"),
                some("b"),
                some("d"),
                some("escaped-key"),
                some("last"),
                some("f"),
                some("g"),
                some("h"),
                some("i"),
                some("j"),
            ]
        );
        assert_eq!(
            s("url"),
            [
                some("/café/é"),
                None,
                some("/a\"b\\cA\n"),
                None,
                None,
                some("/z"),
                None,
                None,
                None,
                None,
            ]
        );
        assert_eq!(s("ua")[2], some("\u{1f600}"));
        assert_eq!(s("host")[5], some("h"));
        assert_eq!(
            i("status"),
            [
                None,
                Some(200),
                None,
                None,
                Some(503),
                Some(201),
                Some(i64::MAX),
                Some(i64::MIN),
                None,
                None,
            ]
        );
        assert_eq!(i("elapsed")[6..9], [None, None, None]);
        let ttl = batch
            .column_by_name("ttl")
            .unwrap()
            .as_primitive::<Float64Type>();
        assert_eq!(ttl.iter().nth(3), Some(Some(1.5)));
        assert_eq!((b("edge")[8], b("is_ipv6")[8]), (Some(true), Some(false)));
        let ts = batch
            .column_by_name("timestamp")
            .unwrap()
            .as_primitive::<TimestampMillisecondType>();
        assert_eq!(ts.null_count(), ts.len());
    }

    #[test]
    fn convert_object_range_rejects_too_many_windows_eagerly() {
        let mut text = Vec::new();
        for i in 0..=super::super::MAX_WINDOWS_PER_OBJECT as i64 {
            let ts_ms = (BASE + i * 60) * 1000;
            text.extend_from_slice(
                format!("{{\"ts_ms\":{ts_ms},\"ip\":\"192.0.2.1\"}}").as_bytes(),
            );
            text.push(b'\n');
        }
        let data = zstd::stream::encode_all(&text[..], 1).unwrap();
        let Err(err) = convert_object(&data, 60, BASE) else {
            panic!("expected too_many_windows error");
        };
        assert_eq!(err.code(), "too_many_windows");
    }

    #[test]
    fn sort_batch_for_parquet_preserves_multiset_and_schema() {
        use arrow_array::builder::{Int64Builder, StringBuilder, TimestampMillisecondBuilder};
        use arrow_array::RecordBatch;
        use arrow_schema::{DataType, Field, Schema, TimeUnit};
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("status", DataType::Int64, true),
            Field::new("cache", DataType::Utf8, true),
            Field::new("pop", DataType::Utf8, true),
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                true,
            ),
            Field::new("custom", DataType::Utf8, true),
        ]));

        let mut status = Int64Builder::new();
        let mut cache = StringBuilder::new();
        let mut pop = StringBuilder::new();
        let mut ts = TimestampMillisecondBuilder::new();
        let mut custom = StringBuilder::new();

        let rows = vec![
            (Some(500), Some("MISS"), Some("SJC"), Some(100), Some("a")),
            (Some(200), Some("HIT"), Some("LHR"), Some(200), Some("b")),
            (None, None, None, None, None),
            (Some(503), Some("MISS"), Some("SJC"), Some(150), Some("c")),
            (Some(200), Some("HIT"), Some("SJC"), Some(120), Some("d")),
        ];

        for (s, c, p, t, cu) in &rows {
            status.append_option(*s);
            cache.append_option(*c);
            pop.append_option(*p);
            ts.append_option(*t);
            custom.append_option(*cu);
        }

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(status.finish()),
                Arc::new(cache.finish()),
                Arc::new(pop.finish()),
                Arc::new(ts.finish().with_timezone("UTC")),
                Arc::new(custom.finish()),
            ],
        )
        .unwrap();

        let sorted = super::sort_batch_for_parquet(&batch).unwrap();
        assert_eq!(sorted.schema(), batch.schema());
        assert_eq!(sorted.num_rows(), batch.num_rows());

        fn to_strings(b: &RecordBatch) -> Vec<String> {
            let mut res = Vec::new();
            for i in 0..b.num_rows() {
                let status = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap();
                let cache = b
                    .column(1)
                    .as_any()
                    .downcast_ref::<arrow_array::StringArray>()
                    .unwrap();
                let pop = b
                    .column(2)
                    .as_any()
                    .downcast_ref::<arrow_array::StringArray>()
                    .unwrap();
                let ts = b
                    .column(3)
                    .as_any()
                    .downcast_ref::<arrow_array::TimestampMillisecondArray>()
                    .unwrap();
                let custom = b
                    .column(4)
                    .as_any()
                    .downcast_ref::<arrow_array::StringArray>()
                    .unwrap();

                let s = if status.is_null(i) {
                    "null".to_string()
                } else {
                    status.value(i).to_string()
                };
                let c = if cache.is_null(i) {
                    "null".to_string()
                } else {
                    cache.value(i).to_string()
                };
                let p = if pop.is_null(i) {
                    "null".to_string()
                } else {
                    pop.value(i).to_string()
                };
                let t = if ts.is_null(i) {
                    "null".to_string()
                } else {
                    ts.value(i).to_string()
                };
                let cu = if custom.is_null(i) {
                    "null".to_string()
                } else {
                    custom.value(i).to_string()
                };

                res.push(format!("{},{},{},{},{}", s, c, p, t, cu));
            }
            res
        }

        let mut orig_strings = to_strings(&batch);
        orig_strings.sort();
        let mut sorted_strings = to_strings(&sorted);
        sorted_strings.sort();

        assert_eq!(orig_strings, sorted_strings);
    }

    #[test]
    fn write_parquet_produces_row_group_statistics() {
        use arrow_array::builder::{Int64Builder, StringBuilder, TimestampMillisecondBuilder};
        use arrow_array::RecordBatch;
        use arrow_schema::{DataType, Field, Schema, TimeUnit};
        use bytes::Bytes;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("status", DataType::Int64, true),
            Field::new("cache", DataType::Utf8, true),
            Field::new("pop", DataType::Utf8, true),
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                true,
            ),
        ]));

        let mut status = Int64Builder::new();
        let mut cache = StringBuilder::new();
        let mut pop = StringBuilder::new();
        let mut ts = TimestampMillisecondBuilder::new();

        status.append_value(500);
        cache.append_value("MISS");
        pop.append_value("SJC");
        ts.append_value(100);
        status.append_value(200);
        cache.append_value("HIT");
        pop.append_value("LHR");
        ts.append_value(200);

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(status.finish()),
                Arc::new(cache.finish()),
                Arc::new(pop.finish()),
                Arc::new(ts.finish().with_timezone("UTC")),
            ],
        )
        .unwrap();

        let sorted = super::sort_batch_for_parquet(&batch).unwrap();
        let data = super::write_parquet(&[&sorted]).unwrap();

        let reader = SerializedFileReader::new(Bytes::from(data)).unwrap();
        let metadata = reader.metadata();
        assert_eq!(metadata.num_row_groups(), 1);
        let rg = metadata.row_group(0);

        let status_stats = rg.column(0).statistics().unwrap();
        assert!(status_stats.min_bytes_opt().is_some());
    }

    #[test]
    fn write_parquet_with_metadata_matches_footer_parse() {
        use arrow_array::builder::{Int64Builder, StringBuilder, TimestampMillisecondBuilder};
        use arrow_array::RecordBatch;
        use arrow_schema::{DataType, Field, Schema, TimeUnit};
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("status", DataType::Int64, true),
            Field::new("cache", DataType::Utf8, true),
            Field::new("pop", DataType::Utf8, true),
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                true,
            ),
        ]));
        let mut status = Int64Builder::new();
        let mut cache = StringBuilder::new();
        let mut pop = StringBuilder::new();
        let mut ts = TimestampMillisecondBuilder::new();
        for (s, c, p, t) in [(200, "HIT", "LHR", 100), (500, "MISS", "SJC", 200)] {
            status.append_value(s);
            cache.append_value(c);
            pop.append_value(p);
            ts.append_value(t);
        }
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(status.finish()),
                Arc::new(cache.finish()),
                Arc::new(pop.finish()),
                Arc::new(ts.finish().with_timezone("UTC")),
            ],
        )
        .unwrap();

        let expected_bytes = super::write_parquet(&[&batch]).unwrap();
        let expected_meta = crate::ingest::file_metadata::from_parquet(&expected_bytes).unwrap();
        let (bytes, meta) = super::write_parquet_with_metadata(&[&batch]).unwrap();
        assert_eq!(bytes, expected_bytes);
        assert_eq!(meta, expected_meta);
        assert!(meta.is_some());

        let (empty_bytes, empty_meta) = super::write_parquet_with_metadata(&[]).unwrap();
        assert_eq!(empty_bytes, super::write_parquet(&[]).unwrap());
        assert_eq!(
            empty_meta,
            crate::ingest::file_metadata::from_parquet(&empty_bytes).unwrap()
        );
    }

    #[test]
    fn normalizes_content_type_cc_flags_and_resp_vary_idempotently() {
        for (raw, expected) in [
            ("", ""),
            ("   ", ""),
            ("-", ""),
            ("(null)", ""),
            ("NULL", ""),
            ("None", ""),
            ("unknown", ""),
            ("text/html; charset=utf-8", "html"),
            ("Application/VND.api+JSON", "json"),
            ("application/ndjson", "json"),
            ("application/x-javascript", "js"),
            ("text/typescript", "js"),
            ("text/css", "css"),
            ("image/webp", "image"),
            ("video/mp4", "video"),
            ("application/vnd.apple.mpegurl", "video"),
            ("application/x-mpegurl", "video"),
            ("audio/mpegurl", "video"),
            ("audio/x-mpegurl", "video"),
            ("application/dash+xml", "video"),
            ("application/vnd.ms-sstr+xml", "video"),
            ("audio/mpeg", "audio"),
            ("application/font-woff2", "font"),
            ("application/atom+xml", "xml"),
            ("application/x-www-form-urlencoded", "form"),
            ("multipart/form-data; boundary=abc", "form"),
            ("text/plain", "text"),
            ("application/yaml", "text"),
            ("application/toml", "text"),
            ("application/graphql", "text"),
            ("application/octet-stream", "binary"),
            ("application/protobuf", "binary"),
            ("application/grpc+proto", "binary"),
            ("application/zstd", "binary"),
            ("application/vnd.apache.parquet", "binary"),
            (
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                "binary",
            ),
            ("application/dns-message", "binary"),
            ("application/x-x509-ca-cert", "binary"),
            ("application/x-custom", "other"),
            ("application/x-custom; foo=a+json", "other"),
        ] {
            let got = super::normalize_content_type(raw);
            assert_eq!(got, expected, "{raw}");
            assert_eq!(super::normalize_content_type(got), expected);
        }
        for (raw, expected) in [
            ("", ""),
            ("max-age=60", ""),
            (
                "Public, max-age=300, stale-while-revalidate=60, No-Store",
                "no-store,public,swr",
            ),
            (
                "private, no-cache=\"Set-Cookie\", immutable, must-revalidate",
                "private,no-cache,must-revalidate,immutable",
            ),
            ("private,swr", "private,swr"),
        ] {
            let got = super::normalize_cc_flags(raw);
            assert_eq!(got, expected, "{raw}");
            assert_eq!(super::normalize_cc_flags(&got), expected);
        }
        let long_vary =
            "Accept-Encoding , User-Agent , X-Custom-Header-Name-Exceeding-Sixty-Four-Characters";
        let got_vary = super::normalize_resp_vary(long_vary);
        assert_eq!(got_vary.chars().count(), 64);
        assert!(got_vary.starts_with("accept-encoding,user-agent,x-custom-header"));
        assert_eq!(super::normalize_resp_vary(&got_vary), got_vary);
        assert!(matches!(
            super::normalize_resp_vary(&got_vary),
            std::borrow::Cow::Borrowed(_)
        ));
        assert!(matches!(
            super::normalize_resp_vary("   "),
            std::borrow::Cow::Borrowed("")
        ));
        assert!(matches!(
            super::normalize_resp_vary("accept-encoding,origin"),
            std::borrow::Cow::Borrowed("accept-encoding,origin")
        ));
        assert_eq!(super::normalize_resp_vary("a, "), "a,");
        assert_eq!(super::normalize_resp_vary("X-Σ, Origin"), "x-σ,origin");
        assert!(matches!(
            super::normalize_cc_flags("private,swr"),
            std::borrow::Cow::Borrowed("private,swr")
        ));
        assert!(matches!(
            super::normalize_cc_flags("public, max-age=60"),
            std::borrow::Cow::Borrowed("public")
        ));
        assert!(matches!(
            super::normalize_cc_flags("max-age=60"),
            std::borrow::Cow::Borrowed("")
        ));
        assert!(matches!(
            super::normalize_cc_flags("Public, No-Store"),
            std::borrow::Cow::Owned(_)
        ));

        let schema = super::RequestSchema::base();
        let line = format!(
            "{{\"ts_ms\":{}000,\"content_type\":\"text/html; charset=utf-8\",\"cc_flags\":\"public, stale-while-revalidate=30\",\"resp_vary\":\"Accept-Encoding , Origin\"}}\n",
            BASE
        );
        let data = zstd::stream::encode_all(line.as_bytes(), 1).unwrap();
        let rows = super::convert_windowed(
            &data,
            60,
            BASE,
            super::Segment::WHOLE,
            1024 * 1024,
            schema,
            &|| false,
            ..,
        )
        .unwrap();
        let batch = rows.windows.values().next().unwrap();
        let col_str = |name: &str| {
            batch
                .column(schema.index[name])
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap()
                .value(0)
                .to_owned()
        };
        assert_eq!(col_str("content_type"), "html");
        assert_eq!(col_str("cc_flags"), "public,swr");
        assert_eq!(col_str("resp_vary"), "accept-encoding,origin");
    }

    #[test]
    fn hoisted_slot_buf_never_leaks_across_lines_for_stack_or_heap_schemas() {
        let custom: Vec<super::CustomColumn> = (0..35)
            .map(|i| super::CustomColumn {
                name: format!("c_{i:02}"),
                kind: super::Kind::Utf8,
                slot_only: false,
                legacy_slot: None,
            })
            .collect();
        let wide_schema = super::RequestSchema::new(custom);
        assert!(wide_schema.kinds.len() > 128);
        for (schema, extra_kv) in [
            (super::RequestSchema::base(), ""),
            (&wide_schema, ",\"c_00\":\"leak0\",\"c_34\":\"leak34\""),
        ] {
            let lines = format!(
                "{{\"ts_ms\":{t0}000,\"host\":\"a.example\",\"status\":200,\"cc_flags\":\"public,swr\",\"resp_vary\":\"accept-encoding\"{extra_kv}}}\n\
                 {{\"ts_ms\":{t0}000,\"host\":\"bad.example\",\"status\":500{extra_kv}\n\
                 {{\"ts_ms\":{t_skip}000,\"host\":\"skip.example\",\"status\":404{extra_kv}}}\n\
                 {{\"ts_ms\":{t0}000}}\n",
                t0 = BASE,
                t_skip = BASE + 120,
            );
            let data = zstd::stream::encode_all(lines.as_bytes(), 1).unwrap();
            let rows = super::convert_windowed(
                &data,
                60,
                BASE,
                super::Segment::WHOLE,
                1024 * 1024,
                schema,
                &|| false,
                BASE..BASE + 60,
            )
            .unwrap();
            assert_eq!(rows.bad_lines, 1);
            assert_eq!(rows.rows, 2);
            let batch = rows.windows.values().next().unwrap();
            let host = batch
                .column(schema.index["host"])
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            assert_eq!(host.value(0), "a.example");
            assert!(host.is_null(1));
            let status = batch
                .column(schema.index["status"])
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            assert_eq!(status.value(0), 200);
            assert!(status.is_null(1));
            let cc = batch
                .column(schema.index["cc_flags"])
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            assert_eq!(cc.value(0), "public,swr");
            assert!(cc.is_null(1));
            let vary = batch
                .column(schema.index["resp_vary"])
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            assert_eq!(vary.value(0), "accept-encoding");
            assert!(vary.is_null(1));
            if let Some(&c34) = schema.index.get("c_34") {
                let col = batch
                    .column(c34)
                    .as_any()
                    .downcast_ref::<arrow_array::StringArray>()
                    .unwrap();
                assert_eq!(col.value(0), "leak34");
                assert!(col.is_null(1));
            }
        }
    }
}
