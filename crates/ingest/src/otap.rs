// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Direct-to-Arrow adapter normalizing OTAP (OpenTelemetry Arrow Protocol) metric batches
//! into the canonical `prometheus-ingest` Arrow `RecordBatch` schema.
//!
//! Accepts the multi-table relational OTAP metric batches emitted by
//! [`prometheus/scrape.rs`](https://github.com/prometheus/scrape.rs) and
//! [`open-telemetry/otel-arrow`](https://github.com/open-telemetry/otel-arrow)
//! without protobuf decoding, applying Prometheus OTLP/OTAP attribute promotion,
//! `DATA_POINT_FLAG_NO_RECORDED_VALUE` to `STALE_NAN` translation, HA replica label
//! stripping, and canonical XXH3 `series_id` hashing.

use std::collections::HashMap;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float64Type, Int64Type, TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type,
};
use arrow_array::{Array, ArrayRef, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, TimeUnit};
use prometheus_schema::{ChunkBatchBuilder, STALE_NAN, Sample};

use crate::error::IngestError;
use crate::schema::{IngestBatch, IngestConfig, IngestStats};

/// OTLP/OTAP `DataPointFlags::NoRecordedValue` bit (`1 << 0`), mapped to Prometheus `STALE_NAN`.
pub const DATA_POINT_FLAG_NO_RECORDED_VALUE: u32 = 1;

/// OTAP `AttributeValueType` wire discriminants matching `otel-arrow` `pdata`.
const ATTR_TYPE_EMPTY: u8 = 0;
const ATTR_TYPE_STR: u8 = 1;
const ATTR_TYPE_INT: u8 = 2;
const ATTR_TYPE_DOUBLE: u8 = 3;
const ATTR_TYPE_BOOL: u8 = 4;

/// OTAP field metadata key recording column ID encoding (`"plain"`, `"delta"`, `"quasidelta"`).
const OTAP_ENCODING_METADATA_KEY: &str = "encoding";

/// Metric subset of OTAP `ArrowPayloadType` wire discriminants.
///
/// Values match `opentelemetry.proto.experimental.arrow.v1.ArrowPayloadType` in
/// `open-telemetry/otel-arrow` and `prometheus/scrape.rs`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i32)]
#[non_exhaustive]
pub enum OtapPayloadType {
    /// Resource-level attributes (`ArrowPayloadType::ResourceAttrs = 1`).
    ResourceAttrs = 1,
    /// Instrumentation-scope attributes (`ArrowPayloadType::ScopeAttrs = 2`).
    ScopeAttrs = 2,
    /// Metric descriptor table (`ArrowPayloadType::UnivariateMetrics = 10`).
    UnivariateMetrics = 10,
    /// Scalar gauge/sum data points (`ArrowPayloadType::NumberDataPoints = 11`).
    NumberDataPoints = 11,
    /// Summary data points (`ArrowPayloadType::SummaryDataPoints = 12`).
    SummaryDataPoints = 12,
    /// Explicit-bucket histogram data points (`ArrowPayloadType::HistogramDataPoints = 13`).
    HistogramDataPoints = 13,
    /// Exponential histogram data points (`ArrowPayloadType::ExpHistogramDataPoints = 14`).
    ExpHistogramDataPoints = 14,
    /// Attributes attached to [`Self::NumberDataPoints`] (`ArrowPayloadType::NumberDpAttrs = 15`).
    NumberDpAttrs = 15,
    /// Metric-level metadata attributes (`ArrowPayloadType::MetricAttrs = 26`).
    MetricAttrs = 26,
}

impl OtapPayloadType {
    /// Returns the protobuf `ArrowPayloadType` `i32` wire discriminant.
    #[must_use]
    pub const fn as_i32(self) -> i32 {
        self as i32
    }

    /// Parses an OTAP `ArrowPayloadType` wire discriminant if supported by metric ingestion.
    #[must_use]
    pub const fn from_i32(value: i32) -> Option<Self> {
        match value {
            1 => Some(Self::ResourceAttrs),
            2 => Some(Self::ScopeAttrs),
            10 => Some(Self::UnivariateMetrics),
            11 => Some(Self::NumberDataPoints),
            12 => Some(Self::SummaryDataPoints),
            13 => Some(Self::HistogramDataPoints),
            14 => Some(Self::ExpHistogramDataPoints),
            15 => Some(Self::NumberDpAttrs),
            26 => Some(Self::MetricAttrs),
            _ => None,
        }
    }
}

/// Collection of OTAP metric `RecordBatch` tables representing a single OTAP metrics payload.
#[derive(Clone, Debug, Default)]
pub struct OtapMetricBatch {
    /// Metric descriptors (`ArrowPayloadType::UnivariateMetrics = 10`).
    pub univariate_metrics: Option<RecordBatch>,
    /// Univariate float/int data points (`ArrowPayloadType::NumberDataPoints = 11`).
    pub number_data_points: Option<RecordBatch>,
    /// Data-point label attributes (`ArrowPayloadType::NumberDpAttrs = 15`).
    pub number_dp_attrs: Option<RecordBatch>,
    /// Resource-level attributes (`ArrowPayloadType::ResourceAttrs = 1`).
    pub resource_attrs: Option<RecordBatch>,
    /// Instrumentation-scope attributes (`ArrowPayloadType::ScopeAttrs = 2`).
    pub scope_attrs: Option<RecordBatch>,
    /// Metric-level metadata attributes (`ArrowPayloadType::MetricAttrs = 26`).
    pub metric_attrs: Option<RecordBatch>,
    /// Explicit-bucket histogram data points (counted as skipped histograms in float-only MVP).
    pub histogram_data_points: Option<RecordBatch>,
    /// Exponential histogram data points (counted as skipped histograms in float-only MVP).
    pub exp_histogram_data_points: Option<RecordBatch>,
    /// Summary data points (ignored in float-only MVP).
    pub summary_data_points: Option<RecordBatch>,
}

impl OtapMetricBatch {
    /// Attaches `batch` under the corresponding [`OtapPayloadType`] slot.
    #[must_use]
    pub fn with_table(mut self, kind: OtapPayloadType, batch: RecordBatch) -> Self {
        self.set_table(kind, batch);
        self
    }

    /// Sets the `RecordBatch` for `kind` in place.
    pub fn set_table(&mut self, kind: OtapPayloadType, batch: RecordBatch) {
        match kind {
            OtapPayloadType::ResourceAttrs => self.resource_attrs = Some(batch),
            OtapPayloadType::ScopeAttrs => self.scope_attrs = Some(batch),
            OtapPayloadType::UnivariateMetrics => self.univariate_metrics = Some(batch),
            OtapPayloadType::NumberDataPoints => self.number_data_points = Some(batch),
            OtapPayloadType::SummaryDataPoints => self.summary_data_points = Some(batch),
            OtapPayloadType::HistogramDataPoints => self.histogram_data_points = Some(batch),
            OtapPayloadType::ExpHistogramDataPoints => self.exp_histogram_data_points = Some(batch),
            OtapPayloadType::NumberDpAttrs => self.number_dp_attrs = Some(batch),
            OtapPayloadType::MetricAttrs => self.metric_attrs = Some(batch),
        }
    }

    /// Returns `true` when the batch carries no univariate metric descriptors.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.univariate_metrics
            .as_ref()
            .is_none_or(|b| b.num_rows() == 0)
    }
}

/// Configuration for [`OtapNormalizer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OtapConfig {
    /// Shared canonical schema and HA replica label settings.
    pub ingest: IngestConfig,
    /// Sorted list of OTel resource attribute keys promoted to metric labels (PROM-38).
    promote_resource_attributes: Vec<String>,
    /// When `true`, promotes every resource attribute (except stripped replica labels).
    pub promote_all_resource_attributes: bool,
    /// When `true`, promotes instrumentation scope attributes to metric labels.
    pub promote_scope_attributes: bool,
    /// When `true` (default), derives `job` from `service.namespace` + `service.name`
    /// and `instance` from `service.instance.id` unless already present on the data point.
    pub translate_service_to_job_instance: bool,
}

impl Default for OtapConfig {
    fn default() -> Self {
        Self {
            ingest: IngestConfig::default(),
            promote_resource_attributes: Vec::new(),
            promote_all_resource_attributes: false,
            promote_scope_attributes: false,
            translate_service_to_job_instance: true,
        }
    }
}

impl OtapConfig {
    /// Sets the shared [`IngestConfig`].
    #[must_use]
    pub fn with_ingest(mut self, ingest: IngestConfig) -> Self {
        self.ingest = ingest;
        self
    }

    /// Configures the allowlist of OTel resource attribute keys promoted into metric labels.
    #[must_use]
    pub fn with_promote_resource_attributes<I, S>(mut self, keys: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.promote_resource_attributes = keys.into_iter().map(Into::into).collect();
        self.promote_resource_attributes.sort();
        self.promote_resource_attributes.dedup();
        self
    }

    /// Enables or disables promoting all resource attributes.
    #[must_use]
    pub const fn with_promote_all_resource_attributes(mut self, enable: bool) -> Self {
        self.promote_all_resource_attributes = enable;
        self
    }

    /// Enables or disables promoting instrumentation scope attributes.
    #[must_use]
    pub const fn with_promote_scope_attributes(mut self, enable: bool) -> Self {
        self.promote_scope_attributes = enable;
        self
    }

    /// Enables or disables translating `service.namespace`/`service.name` -> `job`
    /// and `service.instance.id` -> `instance`.
    #[must_use]
    pub const fn with_translate_service_to_job_instance(mut self, enable: bool) -> Self {
        self.translate_service_to_job_instance = enable;
        self
    }

    #[inline]
    fn should_promote_resource_attr(&self, key: &str) -> bool {
        self.promote_all_resource_attributes
            || self
                .promote_resource_attributes
                .binary_search_by(|probe| probe.as_str().cmp(key))
                .is_ok()
    }
}

/// Zero-allocation string lookup over Arrow `Utf8`, `Utf8View`, or `Dictionary<U8|U16|U32, Utf8|Utf8View>`.
enum StringColAccessor<'a> {
    Utf8(&'a arrow_array::StringArray),
    Utf8View(&'a StringViewArray),
    DictU8Utf8(
        &'a arrow_array::DictionaryArray<UInt8Type>,
        &'a arrow_array::StringArray,
    ),
    DictU16Utf8(
        &'a arrow_array::DictionaryArray<UInt16Type>,
        &'a arrow_array::StringArray,
    ),
    DictU32Utf8(
        &'a arrow_array::DictionaryArray<UInt32Type>,
        &'a arrow_array::StringArray,
    ),
    DictU8View(
        &'a arrow_array::DictionaryArray<UInt8Type>,
        &'a StringViewArray,
    ),
    DictU16View(
        &'a arrow_array::DictionaryArray<UInt16Type>,
        &'a StringViewArray,
    ),
    DictU32View(
        &'a arrow_array::DictionaryArray<UInt32Type>,
        &'a StringViewArray,
    ),
}

impl<'a> StringColAccessor<'a> {
    fn try_new(col_name: &str, array: &'a ArrayRef) -> Result<Self, IngestError> {
        match array.data_type() {
            DataType::Utf8 => Ok(Self::Utf8(array.as_string::<i32>())),
            DataType::Utf8View => Ok(Self::Utf8View(array.as_string_view())),
            DataType::Dictionary(k, v) => match (k.as_ref(), v.as_ref()) {
                (DataType::UInt8, DataType::Utf8) => {
                    let dict = array.as_dictionary::<UInt8Type>();
                    Ok(Self::DictU8Utf8(dict, dict.values().as_string::<i32>()))
                }
                (DataType::UInt16, DataType::Utf8) => {
                    let dict = array.as_dictionary::<UInt16Type>();
                    Ok(Self::DictU16Utf8(dict, dict.values().as_string::<i32>()))
                }
                (DataType::UInt32, DataType::Utf8) => {
                    let dict = array.as_dictionary::<UInt32Type>();
                    Ok(Self::DictU32Utf8(dict, dict.values().as_string::<i32>()))
                }
                (DataType::UInt8, DataType::Utf8View) => {
                    let dict = array.as_dictionary::<UInt8Type>();
                    Ok(Self::DictU8View(dict, dict.values().as_string_view()))
                }
                (DataType::UInt16, DataType::Utf8View) => {
                    let dict = array.as_dictionary::<UInt16Type>();
                    Ok(Self::DictU16View(dict, dict.values().as_string_view()))
                }
                (DataType::UInt32, DataType::Utf8View) => {
                    let dict = array.as_dictionary::<UInt32Type>();
                    Ok(Self::DictU32View(dict, dict.values().as_string_view()))
                }
                other => Err(IngestError::InvalidRequest(format!(
                    "unsupported string dictionary type for column {col_name:?}: {other:?}"
                ))),
            },
            other => Err(IngestError::InvalidRequest(format!(
                "expected string or dictionary column for {col_name:?}, got {other:?}"
            ))),
        }
    }

    #[inline]
    fn get(&self, row: usize) -> Option<&'a str> {
        match self {
            Self::Utf8(arr) => arr.is_valid(row).then(|| arr.value(row)),
            Self::Utf8View(arr) => arr.is_valid(row).then(|| arr.value(row)),
            Self::DictU8Utf8(dict, vals) => dict
                .is_valid(row)
                .then(|| vals.value(dict.keys().value(row) as usize)),
            Self::DictU16Utf8(dict, vals) => dict
                .is_valid(row)
                .then(|| vals.value(dict.keys().value(row) as usize)),
            Self::DictU32Utf8(dict, vals) => dict
                .is_valid(row)
                .then(|| vals.value(dict.keys().value(row) as usize)),
            Self::DictU8View(dict, vals) => dict
                .is_valid(row)
                .then(|| vals.value(dict.keys().value(row) as usize)),
            Self::DictU16View(dict, vals) => dict
                .is_valid(row)
                .then(|| vals.value(dict.keys().value(row) as usize)),
            Self::DictU32View(dict, vals) => dict
                .is_valid(row)
                .then(|| vals.value(dict.keys().value(row) as usize)),
        }
    }
}

/// Decodes an OTAP `u16` or `u32` ID column into plain `u32` values, honoring OTAP's
/// `"encoding" = "plain"` vs default delta-encoding metadata convention.
fn decode_id_column(field: &Field, array: &ArrayRef) -> Result<Vec<u32>, IngestError> {
    let is_delta = field
        .metadata()
        .get(OTAP_ENCODING_METADATA_KEY)
        .is_some_and(|enc| enc == "delta");

    let mut out = Vec::with_capacity(array.len());
    match array.data_type() {
        DataType::UInt16 => {
            let arr = array.as_primitive::<UInt16Type>();
            let mut acc: u16 = 0;
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    return Err(IngestError::InvalidRequest(format!(
                        "unexpected null in ID column {:?} at row {i}",
                        field.name()
                    )));
                }
                let raw = arr.value(i);
                if is_delta {
                    acc = acc.wrapping_add(raw);
                    out.push(u32::from(acc));
                } else {
                    out.push(u32::from(raw));
                }
            }
        }
        DataType::UInt32 => {
            let arr = array.as_primitive::<UInt32Type>();
            let mut acc: u32 = 0;
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    return Err(IngestError::InvalidRequest(format!(
                        "unexpected null in ID column {:?} at row {i}",
                        field.name()
                    )));
                }
                let raw = arr.value(i);
                if is_delta {
                    acc = acc.wrapping_add(raw);
                    out.push(acc);
                } else {
                    out.push(raw);
                }
            }
        }
        other => {
            return Err(IngestError::InvalidRequest(format!(
                "expected UInt16 or UInt32 for ID column {:?}, got {other:?}",
                field.name()
            )));
        }
    }
    Ok(out)
}

/// Extracts an optional `id` child column from a nested `Struct` column (for example `resource.id`
/// or `scope.id` in `UnivariateMetrics`).
fn decode_struct_id_column(
    batch: &RecordBatch,
    struct_col_name: &str,
) -> Result<Option<Vec<u32>>, IngestError> {
    let Some((idx, _)) = batch.schema().column_with_name(struct_col_name) else {
        return Ok(None);
    };
    let struct_arr = batch.column(idx).as_struct_opt().ok_or_else(|| {
        IngestError::InvalidRequest(format!("column {struct_col_name:?} must be a Struct"))
    })?;
    let Some(id_col) = struct_arr.column_by_name("id") else {
        return Ok(None);
    };
    let DataType::Struct(fields) = struct_arr.data_type() else {
        unreachable!();
    };
    let id_field = fields
        .iter()
        .find(|f| f.name() == "id")
        .expect("id field exists");
    let ids = decode_id_column(id_field, id_col)?;
    Ok(Some(ids))
}

/// Indexed attribute rows grouped by `parent_id`.
type AttrIndex = HashMap<u32, Vec<(String, String)>>;

/// Parses an OTAP attributes table (`ResourceAttrs`, `ScopeAttrs`, or `NumberDpAttrs`)
/// into a map from `parent_id` to `(key, formatted_value)` pairs.
fn index_attributes_table(batch: &RecordBatch) -> Result<AttrIndex, IngestError> {
    let schema = batch.schema();
    let (pid_idx, pid_field) = schema.column_with_name("parent_id").ok_or_else(|| {
        IngestError::InvalidRequest("attributes table missing parent_id".to_owned())
    })?;
    let parent_ids = decode_id_column(pid_field, batch.column(pid_idx))?;

    let (key_idx, _) = schema
        .column_with_name("key")
        .ok_or_else(|| IngestError::InvalidRequest("attributes table missing key".to_owned()))?;
    let key_col = StringColAccessor::try_new("key", batch.column(key_idx))?;

    let (type_idx, _) = schema
        .column_with_name("type")
        .ok_or_else(|| IngestError::InvalidRequest("attributes table missing type".to_owned()))?;
    let type_col = batch
        .column(type_idx)
        .as_primitive_opt::<UInt8Type>()
        .ok_or_else(|| {
            IngestError::InvalidRequest("attributes table column `type` must be UInt8".to_owned())
        })?;

    let str_col = schema
        .column_with_name("str")
        .map(|(i, _)| StringColAccessor::try_new("str", batch.column(i)))
        .transpose()?;
    let int_col = schema
        .column_with_name("int")
        .and_then(|(i, _)| batch.column(i).as_primitive_opt::<Int64Type>());
    let double_col = schema
        .column_with_name("double")
        .and_then(|(i, _)| batch.column(i).as_primitive_opt::<Float64Type>());
    let bool_col = schema
        .column_with_name("bool")
        .and_then(|(i, _)| batch.column(i).as_boolean_opt());

    let mut index: AttrIndex = HashMap::new();
    for (row, &parent_id) in parent_ids.iter().enumerate() {
        let Some(key) = key_col.get(row) else {
            continue;
        };
        if key.is_empty() || type_col.is_null(row) {
            continue;
        }
        let val_str: Option<String> = match type_col.value(row) {
            ATTR_TYPE_EMPTY => None,
            ATTR_TYPE_STR => str_col.as_ref().and_then(|c| c.get(row)).map(str::to_owned),
            ATTR_TYPE_INT => int_col
                .filter(|c| c.is_valid(row))
                .map(|c| c.value(row).to_string()),
            ATTR_TYPE_DOUBLE => double_col
                .filter(|c| c.is_valid(row))
                .map(|c| c.value(row).to_string()),
            ATTR_TYPE_BOOL => bool_col
                .filter(|c| c.is_valid(row))
                .map(|c| if c.value(row) { "true" } else { "false" }.to_owned()),
            // Map, Slice, and Bytes attributes are skipped when converting to flat Prometheus labels.
            _ => None,
        };
        if let Some(val) = val_str
            && !val.is_empty()
        {
            index
                .entry(parent_id)
                .or_default()
                .push((key.to_owned(), val));
        }
    }
    Ok(index)
}

/// Pre-computed promoted resource labels (plus optional synthetic `job`/`instance`) for a resource ID.
struct PromotedResource {
    labels: Vec<(String, String)>,
}

fn build_promoted_resources(
    raw_resource_attrs: &AttrIndex,
    config: &OtapConfig,
) -> HashMap<u32, PromotedResource> {
    let mut out = HashMap::with_capacity(raw_resource_attrs.len());
    for (&res_id, attrs) in raw_resource_attrs {
        let mut service_name: Option<&str> = None;
        let mut service_namespace: Option<&str> = None;
        let mut service_instance_id: Option<&str> = None;
        let mut labels = Vec::new();

        for (k, v) in attrs {
            match k.as_str() {
                "service.name" => service_name = Some(v.as_str()),
                "service.namespace" => service_namespace = Some(v.as_str()),
                "service.instance.id" => service_instance_id = Some(v.as_str()),
                _ => {}
            }
            if config.should_promote_resource_attr(k)
                && !config.ingest.schema.is_ha_replica_label(k)
            {
                labels.push((k.clone(), v.clone()));
            }
        }

        if config.translate_service_to_job_instance {
            if let Some(svc_name) = service_name
                && !config.ingest.schema.is_ha_replica_label("job")
            {
                let job = match service_namespace {
                    Some(ns) if !ns.is_empty() => format!("{ns}/{svc_name}"),
                    _ => svc_name.to_owned(),
                };
                // Put derived job/instance before promoted attributes so explicit labels override.
                labels.insert(0, ("job".to_owned(), job));
            }
            if let Some(inst) = service_instance_id
                && !config.ingest.schema.is_ha_replica_label("instance")
            {
                labels.insert(0, ("instance".to_owned(), inst.to_owned()));
            }
        }

        out.insert(res_id, PromotedResource { labels });
    }
    out
}

/// Metric metadata resolved from one row of `UnivariateMetrics`.
struct MetricEntry<'a> {
    name: &'a str,
    resource_id: Option<u32>,
    scope_id: Option<u32>,
}

/// Extracts timestamp in milliseconds from `time_unix_nano` (`Timestamp(Nanosecond, _)` or `Int64`).
fn extract_timestamps_ms(batch: &RecordBatch) -> Result<Vec<i64>, IngestError> {
    let Some((idx, _)) = batch.schema().column_with_name("time_unix_nano") else {
        return Ok(vec![0; batch.num_rows()]);
    };
    let col = batch.column(idx);
    let mut out = Vec::with_capacity(batch.num_rows());
    match col.data_type() {
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let arr = col.as_primitive::<TimestampNanosecondType>();
            for i in 0..arr.len() {
                let ns = if arr.is_valid(i) { arr.value(i) } else { 0 };
                out.push(ns.div_euclid(1_000_000));
            }
        }
        DataType::Int64 => {
            let arr = col.as_primitive::<Int64Type>();
            for i in 0..arr.len() {
                let ns = if arr.is_valid(i) { arr.value(i) } else { 0 };
                out.push(ns.div_euclid(1_000_000));
            }
        }
        other => {
            return Err(IngestError::InvalidRequest(format!(
                "unsupported time_unix_nano column type: {other:?}"
            )));
        }
    }
    Ok(out)
}

/// Reusable OTAP-to-Arrow normalizer.
///
/// Joins `UnivariateMetrics`, `NumberDataPoints`, `NumberDpAttrs`, `ResourceAttrs`, and
/// `ScopeAttrs` directly into canonical flat `IngestBatch` Arrow batches without protobuf
/// decoding.
pub struct OtapNormalizer {
    config: OtapConfig,
}

impl Default for OtapNormalizer {
    fn default() -> Self {
        Self::new(OtapConfig::default())
    }
}

impl OtapNormalizer {
    /// Creates a new OTAP normalizer with the given configuration.
    #[must_use]
    pub fn new(config: OtapConfig) -> Self {
        Self { config }
    }

    /// Returns a reference to the normalizer configuration.
    #[must_use]
    pub const fn config(&self) -> &OtapConfig {
        &self.config
    }

    /// Normalizes an [`OtapMetricBatch`] directly into a canonical [`IngestBatch`].
    pub fn normalize(&mut self, otap: &OtapMetricBatch) -> Result<IngestBatch, IngestError> {
        let skipped_histograms = otap
            .histogram_data_points
            .as_ref()
            .map_or(0, |b| b.num_rows() as u64)
            + otap
                .exp_histogram_data_points
                .as_ref()
                .map_or(0, |b| b.num_rows() as u64);

        let empty_result =
            |skipped_histograms: u64, cfg: &IngestConfig| -> Result<IngestBatch, IngestError> {
                let built = ChunkBatchBuilder::new(cfg.schema.clone()).finish()?;
                Ok(IngestBatch {
                    batch: built.batch,
                    meta: built.meta,
                    stats: IngestStats {
                        skipped_histograms,
                        ..IngestStats::default()
                    },
                })
            };

        let Some(metrics_batch) = otap.univariate_metrics.as_ref() else {
            return empty_result(skipped_histograms, &self.config.ingest);
        };

        let Some(dp_batch) = otap.number_data_points.as_ref() else {
            return empty_result(skipped_histograms, &self.config.ingest);
        };

        if metrics_batch.num_rows() == 0 || dp_batch.num_rows() == 0 {
            return empty_result(skipped_histograms, &self.config.ingest);
        }

        // 1. Index UnivariateMetrics by `id`.
        let m_schema = metrics_batch.schema();
        let (m_id_idx, m_id_field) = m_schema.column_with_name("id").ok_or_else(|| {
            IngestError::InvalidRequest("UnivariateMetrics missing required `id` column".to_owned())
        })?;
        let metric_ids = decode_id_column(m_id_field, metrics_batch.column(m_id_idx))?;

        let (m_name_idx, _) = m_schema.column_with_name("name").ok_or_else(|| {
            IngestError::InvalidRequest(
                "UnivariateMetrics missing required `name` column".to_owned(),
            )
        })?;
        let metric_names = StringColAccessor::try_new("name", metrics_batch.column(m_name_idx))?;
        let resource_ids = decode_struct_id_column(metrics_batch, "resource")?;
        let scope_ids = decode_struct_id_column(metrics_batch, "scope")?;

        let mut metrics_by_id: HashMap<u32, MetricEntry<'_>> =
            HashMap::with_capacity(metrics_batch.num_rows());
        for row in 0..metrics_batch.num_rows() {
            let name = metric_names.get(row).ok_or_else(|| {
                IngestError::InvalidRequest(format!("UnivariateMetrics row {row} has null name"))
            })?;
            if name.is_empty() {
                return Err(IngestError::InvalidRequest(format!(
                    "UnivariateMetrics row {row} has empty name"
                )));
            }
            metrics_by_id.insert(
                metric_ids[row],
                MetricEntry {
                    name,
                    resource_id: resource_ids.as_ref().map(|ids| ids[row]),
                    scope_id: scope_ids.as_ref().map(|ids| ids[row]),
                },
            );
        }

        // 2. Index attribute tables by parent_id.
        let promoted_resources = match otap.resource_attrs.as_ref() {
            Some(b) if b.num_rows() > 0 => {
                let raw = index_attributes_table(b)?;
                build_promoted_resources(&raw, &self.config)
            }
            _ => HashMap::new(),
        };
        let scope_attrs = if self.config.promote_scope_attributes {
            match otap.scope_attrs.as_ref() {
                Some(b) if b.num_rows() > 0 => index_attributes_table(b)?,
                _ => HashMap::new(),
            }
        } else {
            HashMap::new()
        };
        let dp_attrs = match otap.number_dp_attrs.as_ref() {
            Some(b) if b.num_rows() > 0 => index_attributes_table(b)?,
            _ => HashMap::new(),
        };

        // 3. Extract NumberDataPoints columns.
        let dp_schema = dp_batch.schema();
        let (dp_pid_idx, dp_pid_field) =
            dp_schema.column_with_name("parent_id").ok_or_else(|| {
                IngestError::InvalidRequest(
                    "NumberDataPoints missing required `parent_id` column".to_owned(),
                )
            })?;
        let dp_parent_ids = decode_id_column(dp_pid_field, dp_batch.column(dp_pid_idx))?;
        let dp_ids = dp_schema
            .column_with_name("id")
            .map(|(i, f)| decode_id_column(f, dp_batch.column(i)))
            .transpose()?;

        let timestamps_ms = extract_timestamps_ms(dp_batch)?;
        let double_col = dp_schema
            .column_with_name("double_value")
            .map(|(i, _)| {
                dp_batch
                    .column(i)
                    .as_primitive_opt::<Float64Type>()
                    .ok_or_else(|| {
                        IngestError::InvalidRequest(
                            "NumberDataPoints `double_value` must be Float64".to_owned(),
                        )
                    })
            })
            .transpose()?;
        let int_col = dp_schema
            .column_with_name("int_value")
            .map(|(i, _)| {
                dp_batch
                    .column(i)
                    .as_primitive_opt::<Int64Type>()
                    .ok_or_else(|| {
                        IngestError::InvalidRequest(
                            "NumberDataPoints `int_value` must be Int64".to_owned(),
                        )
                    })
            })
            .transpose()?;
        let flags_col = dp_schema
            .column_with_name("flags")
            .map(|(i, _)| {
                dp_batch
                    .column(i)
                    .as_primitive_opt::<UInt32Type>()
                    .ok_or_else(|| {
                        IngestError::InvalidRequest(
                            "NumberDataPoints `flags` must be UInt32".to_owned(),
                        )
                    })
            })
            .transpose()?;

        // 4. Normalize each data point into the canonical `chunk_hot_variant_v1` Arrow schema.
        let mut builder = ChunkBatchBuilder::new(self.config.ingest.schema.clone());

        let mut merged_labels: Vec<(&str, &str)> = Vec::new();
        let mut dedup_labels: Vec<(&str, &str)> = Vec::new();
        let mut stats = IngestStats {
            skipped_histograms,
            ..IngestStats::default()
        };

        for row in 0..dp_batch.num_rows() {
            let metric_id = dp_parent_ids[row];
            let metric = metrics_by_id.get(&metric_id).ok_or_else(|| {
                IngestError::InvalidRequest(format!(
                    "NumberDataPoints row {row} references unknown metric parent_id {metric_id}"
                ))
            })?;

            let flags = flags_col
                .filter(|c| c.is_valid(row))
                .map_or(0, |c| c.value(row));
            let value = if (flags & DATA_POINT_FLAG_NO_RECORDED_VALUE) != 0 {
                STALE_NAN
            } else if let Some(v) = double_col.filter(|c| c.is_valid(row)).map(|c| c.value(row)) {
                v
            } else if let Some(v) = int_col.filter(|c| c.is_valid(row)).map(|c| c.value(row)) {
                v as f64
            } else {
                return Err(IngestError::InvalidRequest(format!(
                    "NumberDataPoints row {row} has neither double_value, int_value, nor NO_RECORDED_VALUE flag"
                )));
            };

            // Merge labels in ascending precedence: resource -> scope -> data point.
            // Later entries overwrite earlier entries with the same key.
            merged_labels.clear();
            if let Some(res_id) = metric.resource_id
                && let Some(res) = promoted_resources.get(&res_id)
            {
                for (k, v) in &res.labels {
                    merged_labels.push((k.as_str(), v.as_str()));
                }
            }
            if let Some(sc_id) = metric.scope_id
                && let Some(attrs) = scope_attrs.get(&sc_id)
            {
                for (k, v) in attrs {
                    if !self.config.ingest.schema.is_ha_replica_label(k) {
                        merged_labels.push((k.as_str(), v.as_str()));
                    }
                }
            }
            if let Some(ids) = dp_ids.as_ref()
                && let Some(attrs) = dp_attrs.get(&ids[row])
            {
                for (k, v) in attrs {
                    if !self.config.ingest.schema.is_ha_replica_label(k) {
                        merged_labels.push((k.as_str(), v.as_str()));
                    }
                }
            }

            // Stable sort by key and keep the last value per key so data-point attributes
            // override scope/resource attributes deterministically.
            merged_labels.sort_by(|a, b| a.0.cmp(b.0));
            dedup_labels.clear();
            for &(k, v) in &merged_labels {
                if let Some(last) = dedup_labels.last_mut()
                    && last.0 == k
                {
                    last.1 = v;
                } else {
                    dedup_labels.push((k, v));
                }
            }

            builder.push_series(
                metric.name,
                dedup_labels.iter().copied(),
                [Sample::new(timestamps_ms[row], value)],
            )?;
            stats.written_samples += 1;
        }

        stats.series = stats.written_samples;
        let built = builder.finish()?;
        Ok(IngestBatch {
            batch: built.batch,
            meta: built.meta,
            stats,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    use arrow_array::types::{TimestampMillisecondType, UInt64Type};
    use arrow_array::{
        BooleanArray, DictionaryArray, Float64Array, Int64Array, StringArray, StructArray,
        TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array,
    };
    use arrow_schema::{Fields, Schema};
    use parquet_variant::Variant;
    use parquet_variant_compute::VariantArray;
    use prometheus_schema::{is_stale_nan, validate_schema};

    use super::*;

    fn plain_meta() -> HashMap<String, String> {
        HashMap::from([("encoding".to_owned(), "plain".to_owned())])
    }

    fn delta_meta() -> HashMap<String, String> {
        HashMap::from([("encoding".to_owned(), "delta".to_owned())])
    }

    fn build_univariate_metrics(names: &[&str], res_ids: &[u16], delta_ids: bool) -> RecordBatch {
        let meta = if delta_ids {
            delta_meta()
        } else {
            plain_meta()
        };
        let ids: Vec<u16> = if delta_ids {
            (0..names.len())
                .map(|i| if i == 0 { 0 } else { 1 })
                .collect()
        } else {
            (0..names.len() as u16).collect()
        };
        let res_fields = Fields::from(vec![
            Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
        ]);
        let res_struct = StructArray::new(
            res_fields.clone(),
            vec![Arc::new(UInt16Array::from(res_ids.to_vec())) as ArrayRef],
            None,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt16, false).with_metadata(meta),
            Field::new("resource", DataType::Struct(res_fields), false),
            Field::new("metric_type", DataType::UInt8, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt16Array::from(ids)),
                Arc::new(res_struct),
                Arc::new(UInt8Array::from(vec![2u8; names.len()])),
                Arc::new(StringArray::from(names.to_vec())),
            ],
        )
        .unwrap()
    }

    #[test]
    fn normalizes_scrape_rs_style_dict_attrs_stale_nan_and_resource_promotion() {
        let metrics =
            build_univariate_metrics(&["http_requests_total", "cpu.usage"], &[0, 0], true);

        let dp_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt32, false).with_metadata(plain_meta()),
            Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
            Field::new(
                "time_unix_nano",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new("double_value", DataType::Float64, true),
            Field::new("int_value", DataType::Int64, true),
            Field::new("flags", DataType::UInt32, false),
        ]));
        let dp = RecordBatch::try_new(
            dp_schema,
            vec![
                Arc::new(UInt32Array::from(vec![0u32, 1, 2])),
                Arc::new(UInt16Array::from(vec![0u16, 0, 1])),
                Arc::new(
                    TimestampNanosecondArray::from(vec![
                        1_700_000_000_000_000_000i64,
                        1_700_000_015_000_000_000,
                        1_700_000_030_000_000_000,
                    ])
                    .with_timezone("UTC"),
                ),
                Arc::new(Float64Array::from(vec![Some(42.5), None, None])),
                Arc::new(Int64Array::from(vec![None, None, Some(7)])),
                Arc::new(UInt32Array::from(vec![
                    0u32,
                    DATA_POINT_FLAG_NO_RECORDED_VALUE,
                    0,
                ])),
            ],
        )
        .unwrap();

        // Data-point attributes using scrape.rs's Dict(UInt8, Utf8) keys and Dict(UInt16, Utf8) values.
        let key_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8, 1, 0, 2]),
            Arc::new(StringArray::from(vec!["method", "replica", "core"])),
        )
        .unwrap();
        let val_dict = DictionaryArray::<UInt16Type>::try_new(
            UInt16Array::from(vec![0u16, 1, 0, 2]),
            Arc::new(StringArray::from(vec!["GET", "ha-a", "0"])),
        )
        .unwrap();
        let dp_attrs_schema = Arc::new(Schema::new(vec![
            Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
            Field::new("key", key_dict.data_type().clone(), false),
            Field::new("type", DataType::UInt8, false),
            Field::new("str", val_dict.data_type().clone(), true),
        ]));
        let dp_attrs = RecordBatch::try_new(
            dp_attrs_schema,
            vec![
                Arc::new(UInt32Array::from(vec![0u32, 0, 1, 2])),
                Arc::new(key_dict),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR; 4])),
                Arc::new(val_dict),
            ],
        )
        .unwrap();

        // Resource attributes including service.namespace/service.name -> job, promoted attr, and bool/int attrs.
        let res_attrs_schema = Arc::new(Schema::new(vec![
            Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
            Field::new("key", DataType::Utf8, false),
            Field::new("type", DataType::UInt8, false),
            Field::new("str", DataType::Utf8, true),
            Field::new("int", DataType::Int64, true),
            Field::new("bool", DataType::Boolean, true),
        ]));
        let res_attrs = RecordBatch::try_new(
            res_attrs_schema,
            vec![
                Arc::new(UInt16Array::from(vec![0u16, 0, 0, 0, 0])),
                Arc::new(StringArray::from(vec![
                    "service.namespace",
                    "service.name",
                    "cloud.region",
                    "host.cpus",
                    "ignored.attr",
                ])),
                Arc::new(UInt8Array::from(vec![
                    ATTR_TYPE_STR,
                    ATTR_TYPE_STR,
                    ATTR_TYPE_STR,
                    ATTR_TYPE_INT,
                    ATTR_TYPE_BOOL,
                ])),
                Arc::new(StringArray::from(vec![
                    Some("prod"),
                    Some("checkout"),
                    Some("us-east1"),
                    None,
                    None,
                ])),
                Arc::new(Int64Array::from(vec![None, None, None, Some(16), None])),
                Arc::new(BooleanArray::from(vec![None, None, None, None, Some(true)])),
            ],
        )
        .unwrap();

        let otap = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, metrics)
            .with_table(OtapPayloadType::NumberDataPoints, dp)
            .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs)
            .with_table(OtapPayloadType::ResourceAttrs, res_attrs);

        let cfg = OtapConfig::default()
            .with_ingest(
                IngestConfig::default()
                    .with_replica_labels(["replica"])
                    .unwrap(),
            )
            .with_promote_resource_attributes(["cloud.region", "host.cpus"]);
        let mut norm = OtapNormalizer::new(cfg);
        let out = norm.normalize(&otap).unwrap();

        assert_eq!(out.stats.written_samples, 3);
        assert_eq!(out.batch.num_rows(), 3);
        let hot_labels = validate_schema(out.batch.schema().as_ref()).unwrap();

        let va = VariantArray::try_new(out.batch.column(4).as_ref()).unwrap();
        let metadata = va.metadata_column().as_binary_view();
        let residual_val = va.value_column().as_binary_view();
        let typed_struct = va.typed_value_column().map(|t| t.as_struct());

        let decode_labels = |row: usize| -> BTreeMap<String, String> {
            let mut m = BTreeMap::new();
            if let Some(typed) = typed_struct
                && !typed.is_null(row)
            {
                for key in &hot_labels {
                    let hs = typed.column_by_name(key).unwrap().as_struct();
                    let sv = hs.column_by_name("typed_value").unwrap().as_string_view();
                    if !hs.is_null(row) && !sv.is_null(row) && !sv.value(row).is_empty() {
                        m.insert(key.clone(), sv.value(row).to_owned());
                    }
                }
            }
            if !residual_val.is_null(row) {
                let v = Variant::try_new(metadata.value(row), residual_val.value(row)).unwrap();
                if let Some(obj) = v.as_object() {
                    for (k, val) in obj.iter() {
                        if let Some(s) = val.as_string()
                            && !s.is_empty()
                        {
                            m.insert(k.to_owned(), s.to_owned());
                        }
                    }
                }
            }
            m
        };

        // Canonical sort order places `"api.requests.total"` (row 0) before `"http_requests_total"`
        // (rows 1 and 2, which share identical canonical `series_id` after replica stripping).
        let ids = out.batch.column(1).as_primitive::<UInt64Type>();
        assert_eq!(ids.value(1), ids.value(2));
        assert_ne!(ids.value(0), ids.value(1));

        let samples = out.batch.column(5).as_list::<i32>();
        let inner = samples.values().as_struct();
        let ts = inner.column(0).as_primitive::<TimestampMillisecondType>();
        let vals = inner.column(1).as_primitive::<Float64Type>();
        assert_eq!(ts.value(0), 1_700_000_030_000);
        assert_eq!(ts.value(1), 1_700_000_000_000);
        assert_eq!(ts.value(2), 1_700_000_015_000);
        assert_eq!(vals.value(0), 7.0);
        assert_eq!(vals.value(1), 42.5);
        assert!(is_stale_nan(vals.value(2)));

        let l0 = decode_labels(0);
        assert_eq!(l0.get("host.cpus").map(String::as_str), Some("16"));
        let l1 = decode_labels(1);
        assert!(!l1.contains_key("replica"));
        assert!(!l1.contains_key("ignored.attr"));
        assert_eq!(l1.get("job").map(String::as_str), Some("prod/checkout"));
    }
}
