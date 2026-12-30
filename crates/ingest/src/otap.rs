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

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float64Type, Int32Type, Int64Type, TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type,
    UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, DictionaryArray, Float64Array,
    Int32Array, Int64Array, RecordBatch, StringArray, StringViewArray, TimestampNanosecondArray,
    UInt8Array, UInt16Array, UInt32Array,
};
use arrow_schema::{DataType, Field, TimeUnit};
use prometheus_schema::{COL_NAME, ChunkBatchBuilder, PromBatch, STALE_NAN, Sample};

use crate::decompress::DEFAULT_MAX_BODY_BYTES;
use crate::error::IngestError;
use crate::rw2::DEFAULT_MAX_EXPANDED_LABEL_BYTES;
use crate::schema::{IngestConfig, IngestStats};

/// Default maximum emitted samples accepted in a single OTAP batch (each scalar data point
/// counts as 1 sample; each summary data point counts as `2 + quantiles`).
pub const DEFAULT_MAX_OTAP_SAMPLES_PER_BATCH: usize = 1_000_000;
/// Default maximum normalized labels allowed on a single OTAP series.
pub const DEFAULT_MAX_OTAP_LABELS_PER_SERIES: usize = 1_024;
/// Default maximum cumulative normalized label entries emitted by a single OTAP batch.
pub const DEFAULT_MAX_OTAP_TOTAL_LABELS_PER_BATCH: usize = 4_000_000;

/// OTLP/OTAP `DataPointFlags::NoRecordedValue` bit (`1 << 0`), mapped to Prometheus `STALE_NAN`.
pub const DATA_POINT_FLAG_NO_RECORDED_VALUE: u32 = 1;

/// OTAP `AttributeValueType` wire discriminants matching `otel-arrow` `pdata`.
const ATTR_TYPE_EMPTY: u8 = 0;
const ATTR_TYPE_STR: u8 = 1;
const ATTR_TYPE_INT: u8 = 2;
const ATTR_TYPE_DOUBLE: u8 = 3;
const ATTR_TYPE_BOOL: u8 = 4;
const ATTR_TYPE_BYTES: u8 = 7;

/// OTAP field metadata key recording column ID encoding (`"plain"`, `"delta"`, `"quasidelta"`).
const OTAP_ENCODING_METADATA_KEY: &str = "encoding";

/// Maximum packed attribute index entries retained between calls on [`OtapNormalizer`] (1 MiB).
///
/// Sized above typical 1,000x16 OTAP batches (96k attributes) to avoid per-batch reallocations
/// while still trimming memory after traffic spikes.
const MAX_RETAINED_ATTR_INDEX: usize = 131_072;
/// Maximum counting-sort bucket array entries retained between calls on [`OtapNormalizer`] (256 KiB).
const MAX_RETAINED_ATTR_COUNTS: usize = 65_536;
/// Maximum `parent_id` span eligible for O(N + K) counting sort before falling back to `sort_unstable`.
const MAX_COUNTING_SORT_SPAN: u64 = 262_144;
/// Maximum per-series sample scratch capacity retained between calls on [`OtapNormalizer`].
const MAX_RETAINED_SAMPLES: usize = 4_096;
/// Maximum formatted numeric attribute buffer bytes retained between calls on [`OtapNormalizer`].
const MAX_RETAINED_FMT_BYTES: usize = 4_096;
/// Maximum dictionary key replica flag entries retained between calls on [`OtapNormalizer`].
const MAX_RETAINED_KEY_FLAGS: usize = 4_096;

/// Dense metric table upper bound to prevent memory blowup on sparse IDs.
const MAX_DENSE_METRIC_ID: usize = 65_536;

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
    /// Attributes attached to [`Self::SummaryDataPoints`] (`ArrowPayloadType::SummaryDpAttrs = 16`).
    SummaryDpAttrs = 16,
    /// Attributes attached to [`Self::HistogramDataPoints`] (`ArrowPayloadType::HistogramDpAttrs = 17`).
    HistogramDpAttrs = 17,
    /// Attributes attached to [`Self::ExpHistogramDataPoints`] (`ArrowPayloadType::ExpHistogramDpAttrs = 18`).
    ExpHistogramDpAttrs = 18,
    /// Exemplars attached to [`Self::NumberDataPoints`] (`ArrowPayloadType::NumberDpExemplars = 19`).
    NumberDpExemplars = 19,
    /// Exemplars attached to [`Self::HistogramDataPoints`] (`ArrowPayloadType::HistogramDpExemplars = 20`).
    HistogramDpExemplars = 20,
    /// Exemplars attached to [`Self::ExpHistogramDataPoints`] (`ArrowPayloadType::ExpHistogramDpExemplars = 21`).
    ExpHistogramDpExemplars = 21,
    /// Attributes attached to [`Self::NumberDpExemplars`] (`ArrowPayloadType::NumberDpExemplarAttrs = 22`).
    NumberDpExemplarAttrs = 22,
    /// Attributes attached to [`Self::HistogramDpExemplars`] (`ArrowPayloadType::HistogramDpExemplarAttrs = 23`).
    HistogramDpExemplarAttrs = 23,
    /// Attributes attached to [`Self::ExpHistogramDpExemplars`] (`ArrowPayloadType::ExpHistogramDpExemplarAttrs = 24`).
    ExpHistogramDpExemplarAttrs = 24,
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
            16 => Some(Self::SummaryDpAttrs),
            17 => Some(Self::HistogramDpAttrs),
            18 => Some(Self::ExpHistogramDpAttrs),
            19 => Some(Self::NumberDpExemplars),
            20 => Some(Self::HistogramDpExemplars),
            21 => Some(Self::ExpHistogramDpExemplars),
            22 => Some(Self::NumberDpExemplarAttrs),
            23 => Some(Self::HistogramDpExemplarAttrs),
            24 => Some(Self::ExpHistogramDpExemplarAttrs),
            26 => Some(Self::MetricAttrs),
            _ => None,
        }
    }
}

/// Collection of OTAP metric `RecordBatch` tables representing a single OTAP metrics payload.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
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
    /// Summary data points (`ArrowPayloadType::SummaryDataPoints = 12`).
    pub summary_data_points: Option<RecordBatch>,
    /// Summary data-point attributes (`ArrowPayloadType::SummaryDpAttrs = 16`).
    pub summary_dp_attrs: Option<RecordBatch>,
    /// Explicit-bucket histogram data-point attributes (ignored in float-only MVP).
    pub histogram_dp_attrs: Option<RecordBatch>,
    /// Exponential histogram data-point attributes (ignored in float-only MVP).
    pub exp_histogram_dp_attrs: Option<RecordBatch>,
    /// Scalar data-point exemplars (counted as skipped exemplars in float-only MVP).
    pub number_dp_exemplars: Option<RecordBatch>,
    /// Explicit-bucket histogram exemplars (counted as skipped exemplars in float-only MVP).
    pub histogram_dp_exemplars: Option<RecordBatch>,
    /// Exponential histogram exemplars (counted as skipped exemplars in float-only MVP).
    pub exp_histogram_dp_exemplars: Option<RecordBatch>,
    /// Scalar exemplar attributes (ignored in float-only MVP).
    pub number_dp_exemplar_attrs: Option<RecordBatch>,
    /// Explicit-bucket histogram exemplar attributes (ignored in float-only MVP).
    pub histogram_dp_exemplar_attrs: Option<RecordBatch>,
    /// Exponential histogram exemplar attributes (ignored in float-only MVP).
    pub exp_histogram_dp_exemplar_attrs: Option<RecordBatch>,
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
            OtapPayloadType::SummaryDpAttrs => self.summary_dp_attrs = Some(batch),
            OtapPayloadType::HistogramDpAttrs => self.histogram_dp_attrs = Some(batch),
            OtapPayloadType::ExpHistogramDpAttrs => self.exp_histogram_dp_attrs = Some(batch),
            OtapPayloadType::NumberDpExemplars => self.number_dp_exemplars = Some(batch),
            OtapPayloadType::HistogramDpExemplars => self.histogram_dp_exemplars = Some(batch),
            OtapPayloadType::ExpHistogramDpExemplars => {
                self.exp_histogram_dp_exemplars = Some(batch)
            }
            OtapPayloadType::NumberDpExemplarAttrs => self.number_dp_exemplar_attrs = Some(batch),
            OtapPayloadType::HistogramDpExemplarAttrs => {
                self.histogram_dp_exemplar_attrs = Some(batch)
            }
            OtapPayloadType::ExpHistogramDpExemplarAttrs => {
                self.exp_histogram_dp_exemplar_attrs = Some(batch)
            }
            OtapPayloadType::MetricAttrs => self.metric_attrs = Some(batch),
        }
    }

    /// Returns the attached `RecordBatch` for `kind`, if present.
    #[must_use]
    pub fn table(&self, kind: OtapPayloadType) -> Option<&RecordBatch> {
        match kind {
            OtapPayloadType::ResourceAttrs => self.resource_attrs.as_ref(),
            OtapPayloadType::ScopeAttrs => self.scope_attrs.as_ref(),
            OtapPayloadType::UnivariateMetrics => self.univariate_metrics.as_ref(),
            OtapPayloadType::NumberDataPoints => self.number_data_points.as_ref(),
            OtapPayloadType::SummaryDataPoints => self.summary_data_points.as_ref(),
            OtapPayloadType::HistogramDataPoints => self.histogram_data_points.as_ref(),
            OtapPayloadType::ExpHistogramDataPoints => self.exp_histogram_data_points.as_ref(),
            OtapPayloadType::NumberDpAttrs => self.number_dp_attrs.as_ref(),
            OtapPayloadType::SummaryDpAttrs => self.summary_dp_attrs.as_ref(),
            OtapPayloadType::HistogramDpAttrs => self.histogram_dp_attrs.as_ref(),
            OtapPayloadType::ExpHistogramDpAttrs => self.exp_histogram_dp_attrs.as_ref(),
            OtapPayloadType::NumberDpExemplars => self.number_dp_exemplars.as_ref(),
            OtapPayloadType::HistogramDpExemplars => self.histogram_dp_exemplars.as_ref(),
            OtapPayloadType::ExpHistogramDpExemplars => self.exp_histogram_dp_exemplars.as_ref(),
            OtapPayloadType::NumberDpExemplarAttrs => self.number_dp_exemplar_attrs.as_ref(),
            OtapPayloadType::HistogramDpExemplarAttrs => self.histogram_dp_exemplar_attrs.as_ref(),
            OtapPayloadType::ExpHistogramDpExemplarAttrs => {
                self.exp_histogram_dp_exemplar_attrs.as_ref()
            }
            OtapPayloadType::MetricAttrs => self.metric_attrs.as_ref(),
        }
    }

    /// Returns `true` if a table is already attached for `kind`.
    #[must_use]
    pub fn has_table(&self, kind: OtapPayloadType) -> bool {
        self.table(kind).is_some()
    }

    /// Iterates over every populated `(OtapPayloadType, &RecordBatch)` table in canonical order.
    pub fn iter_tables(&self) -> impl Iterator<Item = (OtapPayloadType, &RecordBatch)> {
        [
            (OtapPayloadType::ResourceAttrs, self.resource_attrs.as_ref()),
            (OtapPayloadType::ScopeAttrs, self.scope_attrs.as_ref()),
            (
                OtapPayloadType::UnivariateMetrics,
                self.univariate_metrics.as_ref(),
            ),
            (
                OtapPayloadType::NumberDataPoints,
                self.number_data_points.as_ref(),
            ),
            (
                OtapPayloadType::NumberDpAttrs,
                self.number_dp_attrs.as_ref(),
            ),
            (OtapPayloadType::MetricAttrs, self.metric_attrs.as_ref()),
            (
                OtapPayloadType::HistogramDataPoints,
                self.histogram_data_points.as_ref(),
            ),
            (
                OtapPayloadType::HistogramDpAttrs,
                self.histogram_dp_attrs.as_ref(),
            ),
            (
                OtapPayloadType::ExpHistogramDataPoints,
                self.exp_histogram_data_points.as_ref(),
            ),
            (
                OtapPayloadType::ExpHistogramDpAttrs,
                self.exp_histogram_dp_attrs.as_ref(),
            ),
            (
                OtapPayloadType::SummaryDataPoints,
                self.summary_data_points.as_ref(),
            ),
            (
                OtapPayloadType::SummaryDpAttrs,
                self.summary_dp_attrs.as_ref(),
            ),
            (
                OtapPayloadType::NumberDpExemplars,
                self.number_dp_exemplars.as_ref(),
            ),
            (
                OtapPayloadType::NumberDpExemplarAttrs,
                self.number_dp_exemplar_attrs.as_ref(),
            ),
            (
                OtapPayloadType::HistogramDpExemplars,
                self.histogram_dp_exemplars.as_ref(),
            ),
            (
                OtapPayloadType::HistogramDpExemplarAttrs,
                self.histogram_dp_exemplar_attrs.as_ref(),
            ),
            (
                OtapPayloadType::ExpHistogramDpExemplars,
                self.exp_histogram_dp_exemplars.as_ref(),
            ),
            (
                OtapPayloadType::ExpHistogramDpExemplarAttrs,
                self.exp_histogram_dp_exemplar_attrs.as_ref(),
            ),
        ]
        .into_iter()
        .filter_map(|(kind, batch)| batch.map(|b| (kind, b)))
    }

    /// Returns `true` when the batch carries no metric descriptors, data points, or exemplars.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        [
            self.univariate_metrics.as_ref(),
            self.number_data_points.as_ref(),
            self.histogram_data_points.as_ref(),
            self.exp_histogram_data_points.as_ref(),
            self.summary_data_points.as_ref(),
            self.number_dp_exemplars.as_ref(),
            self.histogram_dp_exemplars.as_ref(),
            self.exp_histogram_dp_exemplars.as_ref(),
        ]
        .into_iter()
        .flatten()
        .all(|b| b.num_rows() == 0)
    }
}

/// Configuration for [`OtapNormalizer`] and Arrow Flight OTAP ingestion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OtapConfig {
    /// Shared canonical schema and HA replica label settings.
    ingest: IngestConfig,
    /// Sorted list of OTel resource attribute keys promoted to metric labels (PROM-38).
    promote_resource_attributes: Vec<String>,
    /// When `true`, promotes every resource attribute (except stripped replica labels).
    promote_all_resource_attributes: bool,
    /// When `true`, promotes instrumentation scope metadata (`otel_scope_name`,
    /// `otel_scope_version`, `otel_scope_schema_url`, and `otel_scope_<attr>`) to metric labels,
    /// matching Go Prometheus `OTLPConfig.PromoteScopeMetadata`.
    promote_scope_metadata: bool,
    /// When `true` (default), derives `job` from `service.namespace` + `service.name`
    /// and `instance` from `service.instance.id`.
    translate_service_to_job_instance: bool,
    /// Maximum cumulative buffered bytes per Arrow Flight OTAP batch.
    max_batch_bytes: usize,
    /// Maximum emitted samples allowed per OTAP batch (scalar points plus `2 + quantiles` per
    /// summary point).
    max_samples_per_batch: usize,
    /// Maximum normalized labels allowed on a single series.
    max_labels_per_series: usize,
    /// Maximum cumulative normalized labels allowed across all series in a batch.
    max_total_labels_per_batch: usize,
    /// Maximum total expanded label bytes across all emitted chunks in a single batch.
    max_expanded_label_bytes: usize,
}

impl Default for OtapConfig {
    fn default() -> Self {
        Self {
            ingest: IngestConfig::default(),
            promote_resource_attributes: Vec::new(),
            promote_all_resource_attributes: false,
            promote_scope_metadata: false,
            translate_service_to_job_instance: true,
            max_batch_bytes: DEFAULT_MAX_BODY_BYTES,
            max_samples_per_batch: DEFAULT_MAX_OTAP_SAMPLES_PER_BATCH,
            max_labels_per_series: DEFAULT_MAX_OTAP_LABELS_PER_SERIES,
            max_total_labels_per_batch: DEFAULT_MAX_OTAP_TOTAL_LABELS_PER_BATCH,
            max_expanded_label_bytes: DEFAULT_MAX_EXPANDED_LABEL_BYTES,
        }
    }
}

impl OtapConfig {
    /// Returns the shared [`IngestConfig`].
    #[must_use]
    pub const fn ingest(&self) -> &IngestConfig {
        &self.ingest
    }

    /// Sets the shared [`IngestConfig`], rejecting overlap with promoted resource attributes.
    pub fn with_ingest(mut self, ingest: IngestConfig) -> Result<Self, IngestError> {
        for key in &self.promote_resource_attributes {
            if ingest.is_replica_label(key) {
                return Err(IngestError::InvalidConfig(format!(
                    "resource attribute `{key}` cannot be in both promote_resource_attributes and replica_labels"
                )));
            }
        }
        self.ingest = ingest;
        Ok(self)
    }

    /// Configures the allowlist of OTel resource attribute keys promoted into metric labels.
    pub fn with_promote_resource_attributes<I, S>(mut self, keys: I) -> Result<Self, IngestError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut set = BTreeSet::new();
        for key in keys {
            let key = key.into();
            if key.is_empty() {
                return Err(IngestError::InvalidConfig(
                    "promoted resource attribute name must not be empty".to_owned(),
                ));
            }
            if key == COL_NAME {
                return Err(IngestError::InvalidConfig(
                    "`__name__` must not be in promote_resource_attributes".to_owned(),
                ));
            }
            if self.ingest.is_replica_label(&key) {
                return Err(IngestError::InvalidConfig(format!(
                    "resource attribute `{key}` cannot be in both promote_resource_attributes and replica_labels"
                )));
            }
            set.insert(key);
        }
        if self.promote_all_resource_attributes && !set.is_empty() {
            return Err(IngestError::InvalidConfig(
                "promote_resource_attributes cannot be set when promote_all_resource_attributes is enabled"
                    .to_owned(),
            ));
        }
        self.promote_resource_attributes = set.into_iter().collect();
        Ok(self)
    }

    /// Returns the sorted allowlist of promoted resource attribute keys.
    #[must_use]
    pub fn promote_resource_attributes(&self) -> &[String] {
        &self.promote_resource_attributes
    }

    /// Enables or disables promoting all resource attributes.
    pub fn with_promote_all_resource_attributes(
        mut self,
        enable: bool,
    ) -> Result<Self, IngestError> {
        if enable && !self.promote_resource_attributes.is_empty() {
            return Err(IngestError::InvalidConfig(
                "promote_all_resource_attributes cannot be enabled with a non-empty promote_resource_attributes allowlist"
                    .to_owned(),
            ));
        }
        self.promote_all_resource_attributes = enable;
        Ok(self)
    }

    /// Returns whether all resource attributes are promoted.
    #[must_use]
    pub const fn promote_all_resource_attributes(&self) -> bool {
        self.promote_all_resource_attributes
    }

    /// Enables or disables promoting instrumentation scope metadata (`otel_scope_*` labels),
    /// matching Go Prometheus `OTLPConfig.PromoteScopeMetadata`.
    #[must_use]
    pub const fn with_promote_scope_metadata(mut self, enable: bool) -> Self {
        self.promote_scope_metadata = enable;
        self
    }

    /// Returns whether instrumentation scope metadata (`otel_scope_*`) is promoted.
    #[must_use]
    pub const fn promote_scope_metadata(&self) -> bool {
        self.promote_scope_metadata
    }

    /// Enables or disables translating `service.namespace`/`service.name` -> `job`
    /// and `service.instance.id` -> `instance`.
    #[must_use]
    pub const fn with_translate_service_to_job_instance(mut self, enable: bool) -> Self {
        self.translate_service_to_job_instance = enable;
        self
    }

    /// Returns whether `service.*` resource attributes are translated to `job` and `instance`.
    #[must_use]
    pub const fn translate_service_to_job_instance(&self) -> bool {
        self.translate_service_to_job_instance
    }

    /// Sets the maximum cumulative buffered byte size per Arrow Flight OTAP batch.
    pub fn with_max_batch_bytes(mut self, max_bytes: usize) -> Result<Self, IngestError> {
        if max_bytes == 0 {
            return Err(IngestError::InvalidConfig(
                "max_batch_bytes must be greater than zero".to_owned(),
            ));
        }
        self.max_batch_bytes = max_bytes;
        Ok(self)
    }

    /// Returns the maximum cumulative buffered byte size per Arrow Flight OTAP batch.
    #[must_use]
    pub const fn max_batch_bytes(&self) -> usize {
        self.max_batch_bytes
    }

    /// Sets the maximum emitted samples accepted in a single OTAP batch (each scalar data point
    /// counts as 1 sample; each summary data point counts as `2 + quantiles`).
    pub fn with_max_samples_per_batch(mut self, max_samples: usize) -> Result<Self, IngestError> {
        if max_samples == 0 {
            return Err(IngestError::InvalidConfig(
                "max_samples_per_batch must be greater than zero".to_owned(),
            ));
        }
        self.max_samples_per_batch = max_samples;
        Ok(self)
    }

    /// Returns the maximum emitted samples accepted in a single OTAP batch.
    #[must_use]
    pub const fn max_samples_per_batch(&self) -> usize {
        self.max_samples_per_batch
    }

    /// Sets the maximum normalized labels allowed on a single series.
    pub fn with_max_labels_per_series(mut self, max_labels: usize) -> Result<Self, IngestError> {
        if max_labels == 0 {
            return Err(IngestError::InvalidConfig(
                "max_labels_per_series must be greater than zero".to_owned(),
            ));
        }
        self.max_labels_per_series = max_labels;
        Ok(self)
    }

    /// Returns the maximum normalized labels allowed on a single series.
    #[must_use]
    pub const fn max_labels_per_series(&self) -> usize {
        self.max_labels_per_series
    }

    /// Sets the maximum cumulative normalized label entries emitted by a single OTAP batch.
    pub fn with_max_total_labels_per_batch(
        mut self,
        max_total_labels: usize,
    ) -> Result<Self, IngestError> {
        if max_total_labels == 0 {
            return Err(IngestError::InvalidConfig(
                "max_total_labels_per_batch must be greater than zero".to_owned(),
            ));
        }
        self.max_total_labels_per_batch = max_total_labels;
        Ok(self)
    }

    /// Returns the maximum cumulative normalized label entries emitted by a single OTAP batch.
    #[must_use]
    pub const fn max_total_labels_per_batch(&self) -> usize {
        self.max_total_labels_per_batch
    }

    /// Sets the maximum total expanded label bytes across emitted chunks in one batch,
    /// preventing dictionary-encoded attribute fan-out amplification.
    pub fn with_max_expanded_label_bytes(mut self, max_bytes: usize) -> Result<Self, IngestError> {
        if max_bytes == 0 {
            return Err(IngestError::InvalidConfig(
                "max_expanded_label_bytes must be greater than zero".to_owned(),
            ));
        }
        self.max_expanded_label_bytes = max_bytes;
        Ok(self)
    }

    /// Returns the maximum total expanded label bytes allowed per batch.
    #[must_use]
    pub const fn max_expanded_label_bytes(&self) -> usize {
        self.max_expanded_label_bytes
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
    Utf8(&'a StringArray),
    Utf8View(&'a StringViewArray),
    DictU8Utf8(&'a DictionaryArray<UInt8Type>, &'a StringArray),
    DictU16Utf8(&'a DictionaryArray<UInt16Type>, &'a StringArray),
    DictU32Utf8(&'a DictionaryArray<UInt32Type>, &'a StringArray),
    DictU8View(&'a DictionaryArray<UInt8Type>, &'a StringViewArray),
    DictU16View(&'a DictionaryArray<UInt16Type>, &'a StringViewArray),
    DictU32View(&'a DictionaryArray<UInt32Type>, &'a StringViewArray),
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
            Self::DictU8Utf8(dict, vals) => dict.is_valid(row).then(|| {
                let idx = dict.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
            Self::DictU16Utf8(dict, vals) => dict.is_valid(row).then(|| {
                let idx = dict.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
            Self::DictU32Utf8(dict, vals) => dict.is_valid(row).then(|| {
                let idx = dict.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
            Self::DictU8View(dict, vals) => dict.is_valid(row).then(|| {
                let idx = dict.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
            Self::DictU16View(dict, vals) => dict.is_valid(row).then(|| {
                let idx = dict.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
            Self::DictU32View(dict, vals) => dict.is_valid(row).then(|| {
                let idx = dict.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
        }
    }

    /// Returns `true` when rows `a` and `b` are both non-null and hold equal strings.
    ///
    /// Fast-paths dictionary columns with a single integer key comparison before dereferencing
    /// dictionary values.
    #[inline]
    fn eq_valid_rows(&self, a: usize, b: usize) -> bool {
        match self {
            Self::Utf8(arr) => arr.is_valid(a) && arr.is_valid(b) && arr.value(a) == arr.value(b),
            Self::Utf8View(arr) => {
                arr.is_valid(a) && arr.is_valid(b) && arr.value(a) == arr.value(b)
            }
            Self::DictU8Utf8(dict, vals) => {
                if !dict.is_valid(a) || !dict.is_valid(b) {
                    return false;
                }
                let ka = dict.keys().value(a) as usize;
                let kb = dict.keys().value(b) as usize;
                if ka == kb {
                    return vals.is_valid(ka);
                }
                vals.is_valid(ka) && vals.is_valid(kb) && vals.value(ka) == vals.value(kb)
            }
            Self::DictU16Utf8(dict, vals) => {
                if !dict.is_valid(a) || !dict.is_valid(b) {
                    return false;
                }
                let ka = dict.keys().value(a) as usize;
                let kb = dict.keys().value(b) as usize;
                if ka == kb {
                    return vals.is_valid(ka);
                }
                vals.is_valid(ka) && vals.is_valid(kb) && vals.value(ka) == vals.value(kb)
            }
            Self::DictU32Utf8(dict, vals) => {
                if !dict.is_valid(a) || !dict.is_valid(b) {
                    return false;
                }
                let ka = dict.keys().value(a) as usize;
                let kb = dict.keys().value(b) as usize;
                if ka == kb {
                    return vals.is_valid(ka);
                }
                vals.is_valid(ka) && vals.is_valid(kb) && vals.value(ka) == vals.value(kb)
            }
            Self::DictU8View(dict, vals) => {
                if !dict.is_valid(a) || !dict.is_valid(b) {
                    return false;
                }
                let ka = dict.keys().value(a) as usize;
                let kb = dict.keys().value(b) as usize;
                if ka == kb {
                    return vals.is_valid(ka);
                }
                vals.is_valid(ka) && vals.is_valid(kb) && vals.value(ka) == vals.value(kb)
            }
            Self::DictU16View(dict, vals) => {
                if !dict.is_valid(a) || !dict.is_valid(b) {
                    return false;
                }
                let ka = dict.keys().value(a) as usize;
                let kb = dict.keys().value(b) as usize;
                if ka == kb {
                    return vals.is_valid(ka);
                }
                vals.is_valid(ka) && vals.is_valid(kb) && vals.value(ka) == vals.value(kb)
            }
            Self::DictU32View(dict, vals) => {
                if !dict.is_valid(a) || !dict.is_valid(b) {
                    return false;
                }
                let ka = dict.keys().value(a) as usize;
                let kb = dict.keys().value(b) as usize;
                if ka == kb {
                    return vals.is_valid(ka);
                }
                vals.is_valid(ka) && vals.is_valid(kb) && vals.value(ka) == vals.value(kb)
            }
        }
    }

    /// Precomputes `pred` for every dictionary entry into `flags` and returns `true` when this
    /// column is dictionary-encoded.
    fn precompute_dict_flags(&self, flags: &mut Vec<bool>, pred: impl Fn(&str) -> bool) -> bool {
        flags.clear();
        match self {
            Self::Utf8(_) | Self::Utf8View(_) => false,
            Self::DictU8Utf8(_, vals) | Self::DictU16Utf8(_, vals) | Self::DictU32Utf8(_, vals) => {
                flags.reserve(vals.len());
                for i in 0..vals.len() {
                    flags.push(vals.is_valid(i) && pred(vals.value(i)));
                }
                true
            }
            Self::DictU8View(_, vals) | Self::DictU16View(_, vals) | Self::DictU32View(_, vals) => {
                flags.reserve(vals.len());
                for i in 0..vals.len() {
                    flags.push(vals.is_valid(i) && pred(vals.value(i)));
                }
                true
            }
        }
    }

    /// Looks up a precomputed dictionary flag for `row` in O(1), returning `None` if `row` is null
    /// or the column is not dictionary-encoded.
    #[inline]
    fn dict_flag(&self, row: usize, flags: &[bool]) -> Option<bool> {
        let idx = match self {
            Self::Utf8(_) | Self::Utf8View(_) => return None,
            Self::DictU8Utf8(d, _) | Self::DictU8View(d, _) => {
                d.is_valid(row).then(|| d.keys().value(row) as usize)?
            }
            Self::DictU16Utf8(d, _) | Self::DictU16View(d, _) => {
                d.is_valid(row).then(|| d.keys().value(row) as usize)?
            }
            Self::DictU32Utf8(d, _) | Self::DictU32View(d, _) => {
                d.is_valid(row).then(|| d.keys().value(row) as usize)?
            }
        };
        flags.get(idx).copied()
    }
}

/// Zero-allocation integer lookup over Arrow `Int64` or `Dictionary<U8|U16|U32, Int64>`.
enum Int64ColAccessor<'a> {
    Plain(&'a Int64Array),
    DictU8(&'a DictionaryArray<UInt8Type>, &'a Int64Array),
    DictU16(&'a DictionaryArray<UInt16Type>, &'a Int64Array),
    DictU32(&'a DictionaryArray<UInt32Type>, &'a Int64Array),
}

impl<'a> Int64ColAccessor<'a> {
    fn try_new(col_name: &str, array: &'a ArrayRef) -> Result<Self, IngestError> {
        match array.data_type() {
            DataType::Int64 => Ok(Self::Plain(array.as_primitive::<Int64Type>())),
            DataType::Dictionary(k, v) if matches!(v.as_ref(), DataType::Int64) => match k.as_ref()
            {
                DataType::UInt8 => {
                    let d = array.as_dictionary::<UInt8Type>();
                    Ok(Self::DictU8(d, d.values().as_primitive::<Int64Type>()))
                }
                DataType::UInt16 => {
                    let d = array.as_dictionary::<UInt16Type>();
                    Ok(Self::DictU16(d, d.values().as_primitive::<Int64Type>()))
                }
                DataType::UInt32 => {
                    let d = array.as_dictionary::<UInt32Type>();
                    Ok(Self::DictU32(d, d.values().as_primitive::<Int64Type>()))
                }
                other => Err(IngestError::InvalidRequest(format!(
                    "unsupported int dictionary key type for column {col_name:?}: {other:?}"
                ))),
            },
            other => Err(IngestError::InvalidRequest(format!(
                "expected Int64 or Int64 dictionary column for {col_name:?}, got {other:?}"
            ))),
        }
    }

    #[inline]
    fn get(&self, row: usize) -> Option<i64> {
        match self {
            Self::Plain(arr) => arr.is_valid(row).then(|| arr.value(row)),
            Self::DictU8(d, vals) => d.is_valid(row).then(|| {
                let idx = d.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
            Self::DictU16(d, vals) => d.is_valid(row).then(|| {
                let idx = d.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
            Self::DictU32(d, vals) => d.is_valid(row).then(|| {
                let idx = d.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
        }
    }

    #[inline]
    fn eq_valid_rows(&self, a: usize, b: usize) -> bool {
        match (self.get(a), self.get(b)) {
            (Some(va), Some(vb)) => va == vb,
            _ => false,
        }
    }
}

/// Optional binary column accessor used to compare `ATTR_TYPE_BYTES` rows in quasi-delta decoding.
enum BinaryColAccessor<'a> {
    Binary(&'a BinaryArray),
    BinaryView(&'a BinaryViewArray),
    DictU8(&'a DictionaryArray<UInt8Type>, &'a BinaryArray),
    DictU16(&'a DictionaryArray<UInt16Type>, &'a BinaryArray),
    DictU32(&'a DictionaryArray<UInt32Type>, &'a BinaryArray),
}

impl<'a> BinaryColAccessor<'a> {
    fn try_new(col_name: &str, array: &'a ArrayRef) -> Result<Self, IngestError> {
        match array.data_type() {
            DataType::Binary => Ok(Self::Binary(array.as_binary::<i32>())),
            DataType::BinaryView => Ok(Self::BinaryView(array.as_binary_view())),
            DataType::Dictionary(k, v) if matches!(v.as_ref(), DataType::Binary) => {
                match k.as_ref() {
                    DataType::UInt8 => {
                        let d = array.as_dictionary::<UInt8Type>();
                        Ok(Self::DictU8(d, d.values().as_binary::<i32>()))
                    }
                    DataType::UInt16 => {
                        let d = array.as_dictionary::<UInt16Type>();
                        Ok(Self::DictU16(d, d.values().as_binary::<i32>()))
                    }
                    DataType::UInt32 => {
                        let d = array.as_dictionary::<UInt32Type>();
                        Ok(Self::DictU32(d, d.values().as_binary::<i32>()))
                    }
                    other => Err(IngestError::InvalidRequest(format!(
                        "unsupported binary dictionary key type for column {col_name:?}: {other:?}"
                    ))),
                }
            }
            other => Err(IngestError::InvalidRequest(format!(
                "expected Binary, BinaryView, or Binary dictionary column for {col_name:?}, got {other:?}"
            ))),
        }
    }

    #[inline]
    fn get(&self, row: usize) -> Option<&'a [u8]> {
        match self {
            Self::Binary(arr) => arr.is_valid(row).then(|| arr.value(row)),
            Self::BinaryView(arr) => arr.is_valid(row).then(|| arr.value(row)),
            Self::DictU8(d, vals) => d.is_valid(row).then(|| {
                let idx = d.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
            Self::DictU16(d, vals) => d.is_valid(row).then(|| {
                let idx = d.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
            Self::DictU32(d, vals) => d.is_valid(row).then(|| {
                let idx = d.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
        }
    }

    #[inline]
    fn eq_valid_rows(&self, a: usize, b: usize) -> bool {
        match self {
            Self::Binary(arr) => arr.is_valid(a) && arr.is_valid(b) && arr.value(a) == arr.value(b),
            Self::BinaryView(arr) => {
                arr.is_valid(a) && arr.is_valid(b) && arr.value(a) == arr.value(b)
            }
            Self::DictU8(d, vals) => {
                if !d.is_valid(a) || !d.is_valid(b) {
                    return false;
                }
                let ka = d.keys().value(a) as usize;
                let kb = d.keys().value(b) as usize;
                if ka == kb {
                    return vals.is_valid(ka);
                }
                vals.is_valid(ka) && vals.is_valid(kb) && vals.value(ka) == vals.value(kb)
            }
            Self::DictU16(d, vals) => {
                if !d.is_valid(a) || !d.is_valid(b) {
                    return false;
                }
                let ka = d.keys().value(a) as usize;
                let kb = d.keys().value(b) as usize;
                if ka == kb {
                    return vals.is_valid(ka);
                }
                vals.is_valid(ka) && vals.is_valid(kb) && vals.value(ka) == vals.value(kb)
            }
            Self::DictU32(d, vals) => {
                if !d.is_valid(a) || !d.is_valid(b) {
                    return false;
                }
                let ka = d.keys().value(a) as usize;
                let kb = d.keys().value(b) as usize;
                if ka == kb {
                    return vals.is_valid(ka);
                }
                vals.is_valid(ka) && vals.is_valid(kb) && vals.value(ka) == vals.value(kb)
            }
        }
    }
}

/// Accessor for attribute `parent_id` columns supporting primitive `UInt16`/`UInt32` and
/// OTAP's `Dictionary<UInt8|UInt16, UInt16|UInt32>` columns.
enum ParentIdCol<'a> {
    U16(&'a UInt16Array),
    U32(&'a UInt32Array),
    DictU8U16(&'a DictionaryArray<UInt8Type>, &'a UInt16Array),
    DictU16U16(&'a DictionaryArray<UInt16Type>, &'a UInt16Array),
    DictU8U32(&'a DictionaryArray<UInt8Type>, &'a UInt32Array),
    DictU16U32(&'a DictionaryArray<UInt16Type>, &'a UInt32Array),
}

impl<'a> ParentIdCol<'a> {
    fn try_new(col_name: &str, array: &'a ArrayRef) -> Result<Self, IngestError> {
        match array.data_type() {
            DataType::UInt16 => Ok(Self::U16(array.as_primitive::<UInt16Type>())),
            DataType::UInt32 => Ok(Self::U32(array.as_primitive::<UInt32Type>())),
            DataType::Dictionary(k, v) => match (k.as_ref(), v.as_ref()) {
                (DataType::UInt8, DataType::UInt16) => {
                    let d = array.as_dictionary::<UInt8Type>();
                    Ok(Self::DictU8U16(d, d.values().as_primitive::<UInt16Type>()))
                }
                (DataType::UInt16, DataType::UInt16) => {
                    let d = array.as_dictionary::<UInt16Type>();
                    Ok(Self::DictU16U16(d, d.values().as_primitive::<UInt16Type>()))
                }
                (DataType::UInt8, DataType::UInt32) => {
                    let d = array.as_dictionary::<UInt8Type>();
                    Ok(Self::DictU8U32(d, d.values().as_primitive::<UInt32Type>()))
                }
                (DataType::UInt16, DataType::UInt32) => {
                    let d = array.as_dictionary::<UInt16Type>();
                    Ok(Self::DictU16U32(d, d.values().as_primitive::<UInt32Type>()))
                }
                other => Err(IngestError::InvalidRequest(format!(
                    "unsupported dictionary type for ID column {col_name:?}: {other:?}"
                ))),
            },
            other => Err(IngestError::InvalidRequest(format!(
                "expected UInt16, UInt32, or UInt16/UInt32 dictionary for ID column {col_name:?}, got {other:?}"
            ))),
        }
    }

    #[inline]
    const fn is_u16(&self) -> bool {
        matches!(
            self,
            Self::U16(_) | Self::DictU8U16(..) | Self::DictU16U16(..)
        )
    }

    #[inline]
    const fn is_primitive(&self) -> bool {
        matches!(self, Self::U16(_) | Self::U32(_))
    }

    #[inline]
    fn get_raw(&self, row: usize) -> Option<u32> {
        match self {
            Self::U16(a) => a.is_valid(row).then(|| u32::from(a.value(row))),
            Self::U32(a) => a.is_valid(row).then(|| a.value(row)),
            Self::DictU8U16(d, vals) => d.is_valid(row).then(|| {
                let idx = d.keys().value(row) as usize;
                vals.is_valid(idx).then(|| u32::from(vals.value(idx)))
            })?,
            Self::DictU16U16(d, vals) => d.is_valid(row).then(|| {
                let idx = d.keys().value(row) as usize;
                vals.is_valid(idx).then(|| u32::from(vals.value(idx)))
            })?,
            Self::DictU8U32(d, vals) => d.is_valid(row).then(|| {
                let idx = d.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
            Self::DictU16U32(d, vals) => d.is_valid(row).then(|| {
                let idx = d.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
        }
    }
}

/// OTAP column encoding for non-attribute ID columns (`id`, `resource.id`, `scope.id`,
/// `NumberDataPoints.parent_id`).
///
/// Per `open-telemetry/otel-arrow`, omitting `"encoding"` metadata implies delta encoding
/// (matching the Go OTAP exporter), while `"plain"` marks unencoded values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IdEncoding {
    Plain,
    Delta,
}

fn parse_id_encoding(field: &Field) -> Result<IdEncoding, IngestError> {
    match field
        .metadata()
        .get(OTAP_ENCODING_METADATA_KEY)
        .map(String::as_str)
    {
        Some("plain") => Ok(IdEncoding::Plain),
        Some("delta") | None => Ok(IdEncoding::Delta),
        Some(other) => Err(IngestError::InvalidRequest(format!(
            "unsupported encoding {other:?} on ID column {:?}",
            field.name()
        ))),
    }
}

/// OTAP column encoding for attribute `parent_id` columns (`ResourceAttrs`, `ScopeAttrs`,
/// `NumberDpAttrs`).
///
/// Per `open-telemetry/otel-arrow`, omitting `"encoding"` metadata on attribute `parent_id`
/// columns implies quasi-delta encoding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AttrParentEncoding {
    Plain,
    Delta,
    QuasiDelta,
}

fn parse_attr_parent_encoding(field: &Field) -> Result<AttrParentEncoding, IngestError> {
    match field
        .metadata()
        .get(OTAP_ENCODING_METADATA_KEY)
        .map(String::as_str)
    {
        Some("plain") => Ok(AttrParentEncoding::Plain),
        Some("delta") => Ok(AttrParentEncoding::Delta),
        Some("quasidelta") | None => Ok(AttrParentEncoding::QuasiDelta),
        Some(other) => Err(IngestError::InvalidRequest(format!(
            "unsupported encoding {other:?} on attribute parent_id column {:?}",
            field.name()
        ))),
    }
}

/// Zero-allocation sequential reader for plain or delta-encoded `UInt16` / `UInt32` ID columns.
enum IdReader<'a> {
    PlainU16(&'a UInt16Array),
    PlainU32(&'a UInt32Array),
    DeltaU16 { arr: &'a UInt16Array, acc: u16 },
    DeltaU32 { arr: &'a UInt32Array, acc: u32 },
}

impl<'a> IdReader<'a> {
    fn try_new(field: &Field, array: &'a ArrayRef) -> Result<Self, IngestError> {
        let encoding = parse_id_encoding(field)?;
        Self::try_new_with_encoding(field, array, encoding)
    }

    fn try_new_with_encoding(
        field: &Field,
        array: &'a ArrayRef,
        encoding: IdEncoding,
    ) -> Result<Self, IngestError> {
        match (array.data_type(), encoding) {
            (DataType::UInt16, IdEncoding::Plain) => {
                Ok(Self::PlainU16(array.as_primitive::<UInt16Type>()))
            }
            (DataType::UInt32, IdEncoding::Plain) => {
                Ok(Self::PlainU32(array.as_primitive::<UInt32Type>()))
            }
            (DataType::UInt16, IdEncoding::Delta) => Ok(Self::DeltaU16 {
                arr: array.as_primitive::<UInt16Type>(),
                acc: 0,
            }),
            (DataType::UInt32, IdEncoding::Delta) => Ok(Self::DeltaU32 {
                arr: array.as_primitive::<UInt32Type>(),
                acc: 0,
            }),
            (other, _) => Err(IngestError::InvalidRequest(format!(
                "expected UInt16 or UInt32 for ID column {:?}, got {other:?}",
                field.name()
            ))),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::PlainU16(a) | Self::DeltaU16 { arr: a, .. } => a.len(),
            Self::PlainU32(a) | Self::DeltaU32 { arr: a, .. } => a.len(),
        }
    }

    /// Reads the next sequential row (caller must invoke in ascending `0..len` order).
    #[inline]
    fn next_required(&mut self, row: usize, col_name: &str) -> Result<u32, IngestError> {
        match self {
            Self::PlainU16(arr) => {
                if arr.is_null(row) {
                    return Err(IngestError::InvalidRequest(format!(
                        "unexpected null in ID column {col_name:?} at row {row}"
                    )));
                }
                Ok(u32::from(arr.value(row)))
            }
            Self::PlainU32(arr) => {
                if arr.is_null(row) {
                    return Err(IngestError::InvalidRequest(format!(
                        "unexpected null in ID column {col_name:?} at row {row}"
                    )));
                }
                Ok(arr.value(row))
            }
            Self::DeltaU16 { arr, acc } => {
                if arr.is_null(row) {
                    return Err(IngestError::InvalidRequest(format!(
                        "unexpected null in ID column {col_name:?} at row {row}"
                    )));
                }
                *acc = acc.wrapping_add(arr.value(row));
                Ok(u32::from(*acc))
            }
            Self::DeltaU32 { arr, acc } => {
                if arr.is_null(row) {
                    return Err(IngestError::InvalidRequest(format!(
                        "unexpected null in ID column {col_name:?} at row {row}"
                    )));
                }
                *acc = acc.wrapping_add(arr.value(row));
                Ok(*acc)
            }
        }
    }

    /// Reads an optional ID at `row` (returning `None` on nulls without advancing delta state).
    #[inline]
    fn next_optional(&mut self, row: usize) -> Option<u32> {
        match self {
            Self::PlainU16(arr) => arr.is_valid(row).then(|| u32::from(arr.value(row))),
            Self::PlainU32(arr) => arr.is_valid(row).then(|| arr.value(row)),
            Self::DeltaU16 { arr, acc } => arr.is_valid(row).then(|| {
                *acc = acc.wrapping_add(arr.value(row));
                u32::from(*acc)
            }),
            Self::DeltaU32 { arr, acc } => arr.is_valid(row).then(|| {
                *acc = acc.wrapping_add(arr.value(row));
                *acc
            }),
        }
    }

    /// Returns `true` if the decoded ID sequence has no nulls and is strictly increasing.
    fn is_strictly_increasing_no_nulls(&self) -> bool {
        match self {
            Self::PlainU16(arr) => {
                arr.null_count() == 0 && arr.values().windows(2).all(|w| w[0] < w[1])
            }
            Self::PlainU32(arr) => {
                arr.null_count() == 0 && arr.values().windows(2).all(|w| w[0] < w[1])
            }
            Self::DeltaU16 { arr, .. } => {
                if arr.null_count() != 0 {
                    return false;
                }
                let vals = arr.values();
                let Some((&first, rest)) = vals.split_first() else {
                    return true;
                };
                let mut acc = first;
                for &d in rest {
                    if d == 0 {
                        return false;
                    }
                    let (next, overflow) = acc.overflowing_add(d);
                    if overflow {
                        return false;
                    }
                    acc = next;
                }
                true
            }
            Self::DeltaU32 { arr, .. } => {
                if arr.null_count() != 0 {
                    return false;
                }
                let vals = arr.values();
                let Some((&first, rest)) = vals.split_first() else {
                    return true;
                };
                let mut acc = first;
                for &d in rest {
                    if d == 0 {
                        return false;
                    }
                    let (next, overflow) = acc.overflowing_add(d);
                    if overflow {
                        return false;
                    }
                    acc = next;
                }
                true
            }
        }
    }

    /// Returns `true` if the decoded ID sequence has no nulls and is monotonically non-decreasing.
    fn is_non_decreasing_no_nulls(&self) -> bool {
        match self {
            Self::PlainU16(arr) => {
                arr.null_count() == 0 && arr.values().windows(2).all(|w| w[0] <= w[1])
            }
            Self::PlainU32(arr) => {
                arr.null_count() == 0 && arr.values().windows(2).all(|w| w[0] <= w[1])
            }
            Self::DeltaU16 { arr, .. } => {
                if arr.null_count() != 0 {
                    return false;
                }
                let vals = arr.values();
                let Some((&first, rest)) = vals.split_first() else {
                    return true;
                };
                let mut acc = first;
                for &d in rest {
                    let (next, overflow) = acc.overflowing_add(d);
                    if overflow {
                        return false;
                    }
                    acc = next;
                }
                true
            }
            Self::DeltaU32 { arr, .. } => {
                if arr.null_count() != 0 {
                    return false;
                }
                let vals = arr.values();
                let Some((&first, rest)) = vals.split_first() else {
                    return true;
                };
                let mut acc = first;
                for &d in rest {
                    let (next, overflow) = acc.overflowing_add(d);
                    if overflow {
                        return false;
                    }
                    acc = next;
                }
                true
            }
        }
    }
}

/// Optional nested `struct.id` reader (for `resource.id` and `scope.id` on `UnivariateMetrics`).
struct StructIdReader<'a> {
    struct_arr: &'a arrow_array::StructArray,
    id_reader: IdReader<'a>,
}

impl<'a> StructIdReader<'a> {
    fn try_new(batch: &'a RecordBatch, struct_col_name: &str) -> Result<Option<Self>, IngestError> {
        let Some((idx, _)) = batch.schema_ref().column_with_name(struct_col_name) else {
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
        let id_reader = IdReader::try_new(id_field, id_col)?;
        Ok(Some(Self {
            struct_arr,
            id_reader,
        }))
    }

    #[inline]
    fn next(&mut self, row: usize) -> Option<u32> {
        if self.struct_arr.is_null(row) {
            return None;
        }
        self.id_reader.next_optional(row)
    }
}

/// Zero-allocation reader for `NumberDataPoints.time_unix_nano`.
enum TimestampReader<'a> {
    Absent,
    TimestampNs(&'a TimestampNanosecondArray),
    Int64(&'a Int64Array),
}

impl<'a> TimestampReader<'a> {
    fn try_new(batch: &'a RecordBatch) -> Result<Self, IngestError> {
        let Some((idx, _)) = batch.schema_ref().column_with_name("time_unix_nano") else {
            return Ok(Self::Absent);
        };
        let col = batch.column(idx);
        match col.data_type() {
            DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(Self::TimestampNs(
                col.as_primitive::<TimestampNanosecondType>(),
            )),
            DataType::Int64 => Ok(Self::Int64(col.as_primitive::<Int64Type>())),
            other => Err(IngestError::InvalidRequest(format!(
                "unsupported time_unix_nano column type: {other:?}"
            ))),
        }
    }

    #[inline]
    fn get_ms(&self, row: usize) -> i64 {
        let ns = match self {
            Self::Absent => 0,
            Self::TimestampNs(arr) => {
                if arr.is_valid(row) {
                    arr.value(row)
                } else {
                    0
                }
            }
            Self::Int64(arr) => {
                if arr.is_valid(row) {
                    arr.value(row)
                } else {
                    0
                }
            }
        };
        ns.div_euclid(1_000_000)
    }
}

/// Formats an `f64` quantile label value matching Go `strconv.FormatFloat(q, 'f', -1, 64)` as used
/// by Prometheus `storage/remote/otlptranslator/prometheusremotewrite/helper.go`
/// (`addSummaryDataPoints`).
///
/// Rust's `Display` emits the shortest decimal but breaks exact midpoints away from zero (e.g.
/// `0x3fe0001000000000` -> `"0.5000076293945313"`), whereas Go breaks them to even
/// (`"0.5000076293945312"`). Formatting again with that number of decimals rounds to even. Values
/// without a fractional part never have such a midpoint.
fn write_go_quantile_f64(out: &mut String, q: f64) {
    if q.is_infinite() {
        out.push_str(if q > 0.0 { "+Inf" } else { "-Inf" });
        return;
    }
    let start = out.len();
    let _ = write!(out, "{q}");
    if let Some(dot) = out[start..].find('.') {
        let prec = out.len() - start - dot - 1;
        let end = out.len();
        let _ = write!(out, "{q:.prec$}");
        // Next to a power of two, the even neighbor can parse to a different float.
        if out[end..] != out[start..end] && out[end..].parse() == Ok(q) {
            out.drain(start..end);
        } else {
            out.truncate(end);
        }
    }
}

/// Formats an `f64` matching Go OpenTelemetry `pcommon.Value.AsString` (ES6-style cutoffs below
/// `1e-6` and at/above `1e21`, `+` on positive exponents, unpadded single-digit negative
/// exponents, and `NaN` / `Infinity` / `-Infinity`).
fn write_otlp_f64(out: &mut String, v: f64) {
    if v.is_nan() {
        out.push_str("NaN");
    } else if v.is_infinite() {
        out.push_str(if v.is_sign_positive() {
            "Infinity"
        } else {
            "-Infinity"
        });
    } else {
        let abs = v.abs();
        if abs != 0.0 && !(1e-6..1e21).contains(&abs) {
            let start = out.len();
            let _ = write!(out, "{v:e}");
            if abs >= 1e21
                && let Some(rel_e) = out[start..].find('e')
            {
                // Rust `{:e}` omits `+` on positive exponents (`1e21`); Go emits `1e+21`.
                out.insert(start + rel_e + 1, '+');
            }
        } else {
            let _ = write!(out, "{v}");
        }
    }
}

/// Appends RFC 4648 standard Base64 (`+`, `/`, `=` padding) matching Go
/// `base64.StdEncoding.EncodeToString` without adding a crate dependency.
fn write_base64_std(out: &mut String, bytes: &[u8]) {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    out.reserve(bytes.len().div_ceil(3) * 4);
    let (chunks, rem) = bytes.as_chunks::<3>();
    for &[a, b, c] in chunks {
        let n = (u32::from(a) << 16) | (u32::from(b) << 8) | u32::from(c);
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 6) & 0x3f) as usize] as char);
        out.push(TABLE[(n & 0x3f) as usize] as char);
    }
    match rem {
        [a] => {
            let n = u32::from(*a) << 16;
            out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
            out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
            out.push('=');
            out.push('=');
        }
        [a, b] => {
            let n = (u32::from(*a) << 16) | (u32::from(*b) << 8);
            out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
            out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
            out.push(TABLE[((n >> 6) & 0x3f) as usize] as char);
            out.push('=');
        }
        _ => {}
    }
}

/// Label value referencing either borrowed Arrow string memory or the reusable numeric scratch
/// formatting buffer on [`OtapNormalizer`].
#[derive(Clone, Copy)]
enum LabelVal<'a> {
    Borrowed(&'a str),
    Arena(usize, usize),
}

impl<'a> LabelVal<'a> {
    #[inline]
    fn as_str<'b>(&'b self, fmt_buf: &'b str) -> &'b str
    where
        'a: 'b,
    {
        match *self {
            Self::Borrowed(s) => s,
            Self::Arena(start, end) => &fmt_buf[start..end],
        }
    }
}

/// Borrowed view over an OTAP attributes `RecordBatch` (`ResourceAttrs`, `ScopeAttrs`, or
/// `NumberDpAttrs`) supporting plain, delta, and quasi-delta `parent_id` decoding without
/// per-attribute `String` allocations.
struct AttrTable<'a> {
    parent_id_field: &'a Field,
    parent_id_arr: &'a ArrayRef,
    parent_id_col: ParentIdCol<'a>,
    encoding: AttrParentEncoding,
    key: StringColAccessor<'a>,
    attr_type: &'a UInt8Array,
    str_col: Option<StringColAccessor<'a>>,
    int_col: Option<Int64ColAccessor<'a>>,
    double_col: Option<&'a Float64Array>,
    bool_col: Option<&'a BooleanArray>,
    bytes_col: Option<BinaryColAccessor<'a>>,
    num_rows: usize,
}

impl<'a> AttrTable<'a> {
    fn try_new(batch: &'a RecordBatch) -> Result<Self, IngestError> {
        let schema = batch.schema_ref();
        let (pid_idx, pid_field) = schema.column_with_name("parent_id").ok_or_else(|| {
            IngestError::InvalidRequest("attributes table missing parent_id".to_owned())
        })?;
        let parent_id_arr = batch.column(pid_idx);
        let parent_id_col = ParentIdCol::try_new(pid_field.name(), parent_id_arr)?;
        let encoding = parse_attr_parent_encoding(pid_field)?;

        let (key_idx, _) = schema.column_with_name("key").ok_or_else(|| {
            IngestError::InvalidRequest("attributes table missing key".to_owned())
        })?;
        let key = StringColAccessor::try_new("key", batch.column(key_idx))?;

        let (type_idx, _) = schema.column_with_name("type").ok_or_else(|| {
            IngestError::InvalidRequest("attributes table missing type".to_owned())
        })?;
        let attr_type = batch
            .column(type_idx)
            .as_primitive_opt::<UInt8Type>()
            .ok_or_else(|| {
                IngestError::InvalidRequest(
                    "attributes table column `type` must be UInt8".to_owned(),
                )
            })?;

        let str_col = schema
            .column_with_name("str")
            .map(|(i, _)| StringColAccessor::try_new("str", batch.column(i)))
            .transpose()?;
        let int_col = schema
            .column_with_name("int")
            .map(|(i, _)| Int64ColAccessor::try_new("int", batch.column(i)))
            .transpose()?;
        let double_col = schema
            .column_with_name("double")
            .map(|(i, _)| {
                batch
                    .column(i)
                    .as_primitive_opt::<Float64Type>()
                    .ok_or_else(|| {
                        IngestError::InvalidRequest(
                            "attributes table column `double` must be Float64".to_owned(),
                        )
                    })
            })
            .transpose()?;
        let bool_col = schema
            .column_with_name("bool")
            .map(|(i, _)| {
                batch.column(i).as_boolean_opt().ok_or_else(|| {
                    IngestError::InvalidRequest(
                        "attributes table column `bool` must be Boolean".to_owned(),
                    )
                })
            })
            .transpose()?;
        let bytes_col = schema
            .column_with_name("bytes")
            .map(|(i, _)| BinaryColAccessor::try_new("bytes", batch.column(i)))
            .transpose()?;

        Ok(Self {
            parent_id_field: pid_field,
            parent_id_arr,
            parent_id_col,
            encoding,
            key,
            attr_type,
            str_col,
            int_col,
            double_col,
            bool_col,
            bytes_col,
            num_rows: batch.num_rows(),
        })
    }

    /// Returns `true` when rows `a` and `b` carry identical `(type, key, non-null value)`.
    ///
    /// When `bit_exact_doubles` is `true` (series coalescing), `ATTR_TYPE_DOUBLE` compares raw
    /// IEEE-754 bit patterns so `-0.0` (`"-0"`) and `0.0` (`"0"`) never coalesce; when `false`
    /// (quasi-delta decoding), it uses IEEE-754 `==` matching `otel-arrow`.
    #[inline]
    fn same_attr_row(&self, a: usize, b: usize, bit_exact_doubles: bool) -> bool {
        if self.attr_type.is_null(a) || self.attr_type.is_null(b) {
            return false;
        }
        let ta = self.attr_type.value(a);
        if ta != self.attr_type.value(b) || !self.key.eq_valid_rows(a, b) {
            return false;
        }
        match ta {
            ATTR_TYPE_STR => self.str_col.as_ref().is_some_and(|c| c.eq_valid_rows(a, b)),
            ATTR_TYPE_INT => self.int_col.as_ref().is_some_and(|c| c.eq_valid_rows(a, b)),
            ATTR_TYPE_DOUBLE => self.double_col.is_some_and(|c| {
                c.is_valid(a)
                    && c.is_valid(b)
                    && if bit_exact_doubles {
                        c.value(a).to_bits() == c.value(b).to_bits()
                    } else {
                        c.value(a) == c.value(b)
                    }
            }),
            ATTR_TYPE_BOOL => self
                .bool_col
                .is_some_and(|c| c.is_valid(a) && c.is_valid(b) && c.value(a) == c.value(b)),
            ATTR_TYPE_BYTES => self
                .bytes_col
                .as_ref()
                .is_some_and(|c| c.eq_valid_rows(a, b)),
            // Empty, Map, and Slice rows break quasi-delta runs (matching otel-arrow).
            _ => false,
        }
    }

    /// Reads `(key, value)` at `row`, writing formatted numeric values into `fmt_buf`.
    #[inline]
    fn read_label(&self, row: usize, fmt_buf: &mut String) -> Option<(&'a str, LabelVal<'a>)> {
        let key = self.key.get(row)?;
        if key.is_empty() || self.attr_type.is_null(row) {
            return None;
        }
        let val = match self.attr_type.value(row) {
            ATTR_TYPE_EMPTY => return None,
            ATTR_TYPE_STR => {
                let s = self.str_col.as_ref()?.get(row)?;
                if s.is_empty() {
                    return None;
                }
                LabelVal::Borrowed(s)
            }
            ATTR_TYPE_INT => {
                let v = self.int_col.as_ref()?.get(row)?;
                let start = fmt_buf.len();
                let _ = write!(fmt_buf, "{v}");
                LabelVal::Arena(start, fmt_buf.len())
            }
            ATTR_TYPE_DOUBLE => {
                let c = self.double_col?;
                if !c.is_valid(row) {
                    return None;
                }
                let start = fmt_buf.len();
                write_otlp_f64(fmt_buf, c.value(row));
                LabelVal::Arena(start, fmt_buf.len())
            }
            ATTR_TYPE_BOOL => {
                let c = self.bool_col?;
                if !c.is_valid(row) {
                    return None;
                }
                LabelVal::Borrowed(if c.value(row) { "true" } else { "false" })
            }
            ATTR_TYPE_BYTES => {
                let bytes = self.bytes_col.as_ref()?.get(row)?;
                if bytes.is_empty() {
                    return None;
                }
                let start = fmt_buf.len();
                write_base64_std(fmt_buf, bytes);
                LabelVal::Arena(start, fmt_buf.len())
            }
            // CBOR-encoded Map (5) and Slice (6) attributes (`ser` column) are skipped in MVP.
            _ => return None,
        };
        Some((key, val))
    }

    /// Reads `(key, Cow<'a, str>)` for small metadata tables (`ResourceAttrs`, `ScopeAttrs`).
    ///
    /// Preserves empty string values so `build_promoted_resources` can distinguish an explicit
    /// empty `service.namespace=""` (`job="/<service.name>"`) from an absent attribute, matching
    /// Go `setResourceContext`. Callers filter empty values before emitting Prometheus labels.
    fn read_cow(&self, row: usize) -> Option<(&'a str, Cow<'a, str>)> {
        let key = self.key.get(row)?;
        if key.is_empty() || self.attr_type.is_null(row) {
            return None;
        }
        let val = match self.attr_type.value(row) {
            ATTR_TYPE_EMPTY => Cow::Borrowed(""),
            ATTR_TYPE_STR => Cow::Borrowed(self.str_col.as_ref()?.get(row)?),
            ATTR_TYPE_INT => Cow::Owned(self.int_col.as_ref()?.get(row)?.to_string()),
            ATTR_TYPE_DOUBLE => {
                let c = self.double_col?;
                if !c.is_valid(row) {
                    return None;
                }
                let mut s = String::new();
                write_otlp_f64(&mut s, c.value(row));
                Cow::Owned(s)
            }
            ATTR_TYPE_BOOL => {
                let c = self.bool_col?;
                if !c.is_valid(row) {
                    return None;
                }
                Cow::Borrowed(if c.value(row) { "true" } else { "false" })
            }
            ATTR_TYPE_BYTES => {
                let bytes = self.bytes_col.as_ref()?.get(row)?;
                if bytes.is_empty() {
                    Cow::Borrowed("")
                } else {
                    let mut s = String::new();
                    write_base64_std(&mut s, bytes);
                    Cow::Owned(s)
                }
            }
            // CBOR-encoded Map (5) and Slice (6) attributes (`ser` column) are skipped in MVP.
            _ => return None,
        };
        Some((key, val))
    }

    /// Decodes all `parent_id` values into `out` as packed `(u64::from(parent_id) << 32) | row`,
    /// returning `(min_pid, max_pid, already_sorted)`.
    fn fill_packed_index(&self, out: &mut Vec<u64>) -> Result<(u32, u32, bool), IngestError> {
        if u32::try_from(self.num_rows).is_err() {
            return Err(IngestError::InvalidRequest(
                "attributes table exceeds u32::MAX rows".to_owned(),
            ));
        }
        out.clear();
        out.reserve(self.num_rows);

        let is_u16 = self.parent_id_col.is_u16();
        let wrap_add = |acc: u32, raw: u32| -> u32 {
            if is_u16 {
                u32::from((acc as u16).wrapping_add(raw as u16))
            } else {
                acc.wrapping_add(raw)
            }
        };

        let mut prev = 0u32;
        let mut min_pid = u32::MAX;
        let mut max_pid = 0u32;
        let mut sorted = true;
        for row in 0..self.num_rows {
            let raw = self.parent_id_col.get_raw(row).ok_or_else(|| {
                IngestError::InvalidRequest(format!(
                    "unexpected null in ID column \"parent_id\" at row {row}"
                ))
            })?;
            let pid = match self.encoding {
                AttrParentEncoding::Plain => raw,
                AttrParentEncoding::Delta => wrap_add(prev, raw),
                AttrParentEncoding::QuasiDelta => {
                    if row > 0 && self.same_attr_row(row - 1, row, false) {
                        wrap_add(prev, raw)
                    } else {
                        raw
                    }
                }
            };
            if row > 0 && pid < prev {
                sorted = false;
            }
            min_pid = min_pid.min(pid);
            max_pid = max_pid.max(pid);
            prev = pid;
            out.push((u64::from(pid) << 32) | (row as u64));
        }
        Ok((min_pid, max_pid, sorted))
    }

    /// Returns a sequential `IdReader` when `parent_id` is a primitive plain or delta column.
    fn plain_or_delta_pid_reader(&self) -> Result<Option<IdReader<'a>>, IngestError> {
        if !self.parent_id_col.is_primitive() {
            return Ok(None);
        }
        let enc = match self.encoding {
            AttrParentEncoding::Plain => IdEncoding::Plain,
            AttrParentEncoding::Delta => IdEncoding::Delta,
            AttrParentEncoding::QuasiDelta => return Ok(None),
        };
        IdReader::try_new_with_encoding(self.parent_id_field, self.parent_id_arr, enc).map(Some)
    }
}

/// Indexed attribute rows grouped by `parent_id` using zero-copy borrowed strings where possible.
type CowAttrIndex<'a> = HashMap<u32, Vec<(&'a str, Cow<'a, str>)>>;

fn index_small_attributes_table<'a>(
    batch: &'a RecordBatch,
) -> Result<CowAttrIndex<'a>, IngestError> {
    let table = AttrTable::try_new(batch)?;
    let mut packed = Vec::new();
    table.fill_packed_index(&mut packed)?;

    let mut index: CowAttrIndex<'a> = HashMap::new();
    for entry in packed {
        let pid = (entry >> 32) as u32;
        let row = (entry & 0xffff_ffff) as usize;
        if let Some(kv) = table.read_cow(row) {
            index.entry(pid).or_default().push(kv);
        }
    }
    Ok(index)
}

/// Pre-computed promoted resource labels and derived `job`/`instance` for a resource ID.
///
/// Kept separate because Go Prometheus `storage/remote/otlptranslator/prometheusremotewrite/helper.go`
/// applies promoted resource attributes with set-if-absent precedence (data-point attributes win)
/// and derived `job`/`instance` with overwrite precedence (derived values win).
struct PromotedResource<'a> {
    promoted: Vec<(&'a str, Cow<'a, str>)>,
    job: Option<String>,
    instance: Option<String>,
}

fn build_promoted_resources<'a>(
    raw_resource_attrs: &CowAttrIndex<'a>,
    config: &OtapConfig,
) -> HashMap<u32, PromotedResource<'a>> {
    let mut out = HashMap::with_capacity(raw_resource_attrs.len());
    for (&res_id, attrs) in raw_resource_attrs {
        let mut service_name: Option<&str> = None;
        let mut service_namespace: Option<&str> = None;
        let mut service_instance_id: Option<&str> = None;

        for (k, v) in attrs {
            match *k {
                "service.name" => service_name = Some(v.as_ref()),
                "service.namespace" => service_namespace = Some(v.as_ref()),
                "service.instance.id" => service_instance_id = Some(v.as_ref()),
                _ => {}
            }
        }

        let mut job = None;
        let mut instance = None;
        if config.translate_service_to_job_instance {
            if let Some(inst) = service_instance_id
                && !inst.is_empty()
                && !config.ingest.is_replica_label("instance")
            {
                instance = Some(inst.to_owned());
            }
            if let Some(svc_name) = service_name
                && !config.ingest.is_replica_label("job")
            {
                // Match Go `setResourceContext`: presence of `service.namespace` prefixes `<ns>/`
                // even when `<ns>` is empty (`"/<service.name>"`), while empty final `job` is dropped.
                let derived = match service_namespace {
                    Some(ns) => format!("{ns}/{svc_name}"),
                    None => svc_name.to_owned(),
                };
                if !derived.is_empty() {
                    job = Some(derived);
                }
            }
        }

        let mut promoted: Vec<(&'a str, Cow<'a, str>)> = Vec::new();
        for (k, v) in attrs {
            if !v.is_empty()
                && config.should_promote_resource_attr(k)
                && !config.ingest.is_replica_label(k)
            {
                promoted.push((*k, v.clone()));
            }
        }

        out.insert(
            res_id,
            PromotedResource {
                promoted,
                job,
                instance,
            },
        );
    }
    out
}

/// Pre-prefixed `otel_scope_<key>` attributes grouped by `scope.id`.
type ScopeAttrIndex<'a> = HashMap<u32, Vec<(String, Cow<'a, str>)>>;

fn build_scope_attrs<'a>(
    raw_scope_attrs: &CowAttrIndex<'a>,
    ingest: &IngestConfig,
) -> ScopeAttrIndex<'a> {
    let mut out = HashMap::with_capacity(raw_scope_attrs.len());
    for (&scope_id, attrs) in raw_scope_attrs {
        let mut prefixed = Vec::with_capacity(attrs.len());
        for (k, v) in attrs {
            if v.is_empty() {
                continue;
            }
            let label = format!("otel_scope_{k}");
            if !ingest.is_replica_label(&label) {
                prefixed.push((label, v.clone()));
            }
        }
        out.insert(scope_id, prefixed);
    }
    out
}

/// OTLP `AggregationTemporality::Delta` wire value (`1`).
const AGGREGATION_TEMPORALITY_DELTA: i32 = 1;

/// Zero-allocation `Int32` lookup over Arrow `Int32` or `Dictionary<U8|U16, Int32>`.
enum Int32ColAccessor<'a> {
    Plain(&'a Int32Array),
    DictU8(&'a DictionaryArray<UInt8Type>, &'a Int32Array),
    DictU16(&'a DictionaryArray<UInt16Type>, &'a Int32Array),
}

impl<'a> Int32ColAccessor<'a> {
    fn try_new(col_name: &str, array: &'a ArrayRef) -> Result<Self, IngestError> {
        match array.data_type() {
            DataType::Int32 => Ok(Self::Plain(array.as_primitive::<Int32Type>())),
            DataType::Dictionary(k, v) if matches!(v.as_ref(), DataType::Int32) => match k.as_ref()
            {
                DataType::UInt8 => {
                    let d = array.as_dictionary::<UInt8Type>();
                    Ok(Self::DictU8(d, d.values().as_primitive::<Int32Type>()))
                }
                DataType::UInt16 => {
                    let d = array.as_dictionary::<UInt16Type>();
                    Ok(Self::DictU16(d, d.values().as_primitive::<Int32Type>()))
                }
                other => Err(IngestError::InvalidRequest(format!(
                    "unsupported Int32 dictionary key type for column {col_name:?}: {other:?}"
                ))),
            },
            other => Err(IngestError::InvalidRequest(format!(
                "expected Int32 or Int32 dictionary column for {col_name:?}, got {other:?}"
            ))),
        }
    }

    #[inline]
    fn get(&self, row: usize) -> Option<i32> {
        match self {
            Self::Plain(arr) => arr.is_valid(row).then(|| arr.value(row)),
            Self::DictU8(d, vals) => d.is_valid(row).then(|| {
                let idx = d.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
            Self::DictU16(d, vals) => d.is_valid(row).then(|| {
                let idx = d.keys().value(row) as usize;
                vals.is_valid(idx).then(|| vals.value(idx))
            })?,
        }
    }
}

/// Metric metadata resolved from one row of `UnivariateMetrics`.
#[derive(Clone, Copy)]
struct MetricEntry<'a> {
    name: &'a str,
    resource_id: Option<u32>,
    scope_id: Option<u32>,
    scope_name: Option<&'a str>,
    scope_version: Option<&'a str>,
    scope_schema_url: Option<&'a str>,
    is_delta_temporality: bool,
}

/// Fast dense-or-sparse lookup for `UnivariateMetrics` rows keyed by `id`.
enum MetricTable<'a> {
    Dense(Vec<Option<MetricEntry<'a>>>),
    Sparse(HashMap<u32, MetricEntry<'a>>),
}

impl<'a> MetricTable<'a> {
    fn from_batch(metrics_batch: &'a RecordBatch) -> Result<Self, IngestError> {
        let m_schema = metrics_batch.schema_ref();
        let (m_id_idx, m_id_field) = m_schema.column_with_name("id").ok_or_else(|| {
            IngestError::InvalidRequest("UnivariateMetrics missing required `id` column".to_owned())
        })?;
        let mut id_reader = IdReader::try_new(m_id_field, metrics_batch.column(m_id_idx))?;

        let (m_name_idx, _) = m_schema.column_with_name("name").ok_or_else(|| {
            IngestError::InvalidRequest(
                "UnivariateMetrics missing required `name` column".to_owned(),
            )
        })?;
        let metric_names = StringColAccessor::try_new("name", metrics_batch.column(m_name_idx))?;
        let temporality = m_schema
            .column_with_name("aggregation_temporality")
            .map(|(i, _)| {
                Int32ColAccessor::try_new("aggregation_temporality", metrics_batch.column(i))
            })
            .transpose()?;
        let mut resource_ids = StructIdReader::try_new(metrics_batch, "resource")?;
        let mut scope_ids = StructIdReader::try_new(metrics_batch, "scope")?;

        let scope_struct = m_schema
            .column_with_name("scope")
            .map(|(i, _)| {
                metrics_batch.column(i).as_struct_opt().ok_or_else(|| {
                    IngestError::InvalidRequest("column \"scope\" must be a Struct".to_owned())
                })
            })
            .transpose()?;
        let scope_names = scope_struct
            .and_then(|s| s.column_by_name("name"))
            .map(|c| StringColAccessor::try_new("scope.name", c))
            .transpose()?;
        let scope_versions = scope_struct
            .and_then(|s| s.column_by_name("version"))
            .map(|c| StringColAccessor::try_new("scope.version", c))
            .transpose()?;
        let scope_schema_urls = m_schema
            .column_with_name("schema_url")
            .map(|(i, _)| StringColAccessor::try_new("schema_url", metrics_batch.column(i)))
            .transpose()?;

        let num_rows = metrics_batch.num_rows();
        let mut entries = Vec::with_capacity(num_rows);
        let mut max_id = 0u32;

        for row in 0..num_rows {
            // Always advance nested struct ID readers per row so delta accumulators stay aligned.
            let resource_id = resource_ids.as_mut().and_then(|r| r.next(row));
            let scope_id = scope_ids.as_mut().and_then(|r| r.next(row));
            let name = metric_names.get(row).ok_or_else(|| {
                IngestError::InvalidRequest(format!("UnivariateMetrics row {row} has null name"))
            })?;
            if name.is_empty() {
                return Err(IngestError::InvalidRequest(format!(
                    "UnivariateMetrics row {row} has empty name"
                )));
            }
            // OTAP allows null `UnivariateMetrics.id` on metrics without child data points.
            let Some(id) = id_reader.next_optional(row) else {
                continue;
            };
            max_id = max_id.max(id);
            let scope_valid = scope_struct.is_some_and(|s| s.is_valid(row));
            let scope_name = if scope_valid {
                scope_names
                    .as_ref()
                    .and_then(|c| c.get(row))
                    .filter(|s| !s.is_empty())
            } else {
                None
            };
            let scope_version = if scope_valid {
                scope_versions
                    .as_ref()
                    .and_then(|c| c.get(row))
                    .filter(|s| !s.is_empty())
            } else {
                None
            };
            let scope_schema_url = scope_schema_urls
                .as_ref()
                .and_then(|c| c.get(row))
                .filter(|s| !s.is_empty());
            let is_delta_temporality = temporality
                .as_ref()
                .and_then(|t| t.get(row))
                .is_some_and(|v| v == AGGREGATION_TEMPORALITY_DELTA);
            entries.push((
                id,
                MetricEntry {
                    name,
                    resource_id,
                    scope_id,
                    scope_name,
                    scope_version,
                    scope_schema_url,
                    is_delta_temporality,
                },
            ));
        }

        let max_id_usize = max_id as usize;
        if max_id_usize < MAX_DENSE_METRIC_ID && max_id_usize <= num_rows.saturating_mul(4).max(64)
        {
            let mut dense = vec![None; max_id_usize + 1];
            for (id, entry) in entries {
                if dense[id as usize].replace(entry).is_some() {
                    return Err(IngestError::InvalidRequest(format!(
                        "duplicate UnivariateMetrics id {id}"
                    )));
                }
            }
            Ok(Self::Dense(dense))
        } else {
            let mut sparse = HashMap::with_capacity(num_rows);
            for (id, entry) in entries {
                if sparse.insert(id, entry).is_some() {
                    return Err(IngestError::InvalidRequest(format!(
                        "duplicate UnivariateMetrics id {id}"
                    )));
                }
            }
            Ok(Self::Sparse(sparse))
        }
    }

    #[inline]
    fn get(&self, id: u32) -> Option<MetricEntry<'a>> {
        match self {
            Self::Dense(v) => v.get(id as usize).copied().flatten(),
            Self::Sparse(m) => m.get(&id).copied(),
        }
    }
}

/// Strategy for joining `NumberDpAttrs` rows to `NumberDataPoints.id`.
enum DpAttrLookup<'a> {
    /// No `NumberDpAttrs` table (or empty).
    None,
    /// Zero-allocation two-pointer streaming join when `NumberDataPoints.id` is strictly
    /// increasing and `NumberDpAttrs.parent_id` is plain/delta and non-decreasing.
    Streaming {
        table: AttrTable<'a>,
        pid_reader: IdReader<'a>,
        cursor: usize,
        current_pid: Option<u32>,
    },
    /// Reusable packed `(parent_id << 32) | attr_row_idx` index for quasi-delta or unsorted
    /// tables. Uses a linear cursor when `dp_ids` is strictly increasing, binary search otherwise.
    Indexed {
        table: AttrTable<'a>,
        dp_ids_strictly_increasing: bool,
        cursor: usize,
    },
}

/// Reference to the attribute rows belonging to a single data point, avoiding heap allocation.
#[derive(Clone, Copy, Default)]
enum AttrSlice {
    #[default]
    Empty,
    /// Direct row range in `NumberDpAttrs` (streaming path).
    Direct(usize, usize),
    /// Range into `OtapNormalizer::dp_attr_index` (indexed path).
    Indexed(usize, usize),
}

impl AttrSlice {
    #[inline]
    fn len(self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Direct(s, e) | Self::Indexed(s, e) => e - s,
        }
    }

    #[inline]
    fn attr_row(self, offset: usize, index: &[u64]) -> usize {
        match self {
            Self::Empty => unreachable!(),
            Self::Direct(s, _) => s + offset,
            Self::Indexed(s, _) => (index[s + offset] & 0xffff_ffff) as usize,
        }
    }
}

impl<'a> DpAttrLookup<'a> {
    fn try_new(
        dp_attrs_batch: Option<&'a RecordBatch>,
        dp_ids_strictly_increasing: bool,
        index_scratch: &mut Vec<u64>,
        sort_scratch: &mut Vec<u64>,
        counts_scratch: &mut Vec<u32>,
    ) -> Result<Self, IngestError> {
        let Some(batch) = dp_attrs_batch else {
            return Ok(Self::None);
        };
        if batch.num_rows() == 0 {
            return Ok(Self::None);
        }

        let table = AttrTable::try_new(batch)?;
        if dp_ids_strictly_increasing
            && let Some(mut pid_reader) = table.plain_or_delta_pid_reader()?
            && pid_reader.is_non_decreasing_no_nulls()
        {
            let first = pid_reader.next_required(0, "parent_id")?;
            return Ok(Self::Streaming {
                table,
                pid_reader,
                cursor: 0,
                current_pid: Some(first),
            });
        }

        let (min_pid, max_pid, sorted) = table.fill_packed_index(index_scratch)?;
        if !sorted {
            let span = u64::from(max_pid) - u64::from(min_pid) + 1;
            if span <= MAX_COUNTING_SORT_SPAN
                && span <= (index_scratch.len() as u64).saturating_mul(2).max(1_024)
            {
                // Linear O(N + K) counting sort for dense parent_id ranges (e.g. quasi-delta
                // attributes sorted by key/value), preserving ascending row order per parent_id.
                let span = span as usize;
                counts_scratch.clear();
                counts_scratch.resize(span, 0);
                for &entry in index_scratch.iter() {
                    let bucket = ((entry >> 32) as u32 - min_pid) as usize;
                    counts_scratch[bucket] += 1;
                }
                let mut offset = 0u32;
                for c in counts_scratch.iter_mut() {
                    let count = *c;
                    *c = offset;
                    offset += count;
                }
                sort_scratch.resize(index_scratch.len(), 0);
                for &entry in index_scratch.iter() {
                    let bucket = ((entry >> 32) as u32 - min_pid) as usize;
                    let dst = counts_scratch[bucket] as usize;
                    counts_scratch[bucket] = (dst + 1) as u32;
                    sort_scratch[dst] = entry;
                }
                std::mem::swap(index_scratch, sort_scratch);
            } else {
                index_scratch.sort_unstable();
            }
        }
        Ok(Self::Indexed {
            table,
            dp_ids_strictly_increasing,
            cursor: 0,
        })
    }

    fn table(&self) -> Option<&AttrTable<'a>> {
        match self {
            Self::None => None,
            Self::Streaming { table, .. } | Self::Indexed { table, .. } => Some(table),
        }
    }

    #[inline]
    fn lookup(&mut self, dp_id: u32, index: &[u64]) -> Result<AttrSlice, IngestError> {
        match self {
            Self::None => Ok(AttrSlice::Empty),
            Self::Streaming {
                pid_reader,
                cursor,
                current_pid,
                ..
            } => {
                let len = pid_reader.len();
                while let Some(pid) = *current_pid {
                    if pid < dp_id {
                        *cursor += 1;
                        *current_pid = if *cursor < len {
                            Some(pid_reader.next_required(*cursor, "parent_id")?)
                        } else {
                            None
                        };
                    } else {
                        break;
                    }
                }
                let start = *cursor;
                while let Some(pid) = *current_pid {
                    if pid == dp_id {
                        *cursor += 1;
                        *current_pid = if *cursor < len {
                            Some(pid_reader.next_required(*cursor, "parent_id")?)
                        } else {
                            None
                        };
                    } else {
                        break;
                    }
                }
                if start == *cursor {
                    Ok(AttrSlice::Empty)
                } else {
                    Ok(AttrSlice::Direct(start, *cursor))
                }
            }
            Self::Indexed {
                dp_ids_strictly_increasing,
                cursor,
                ..
            } => {
                let target_pid = u64::from(dp_id);
                let (start, end) = if *dp_ids_strictly_increasing {
                    while *cursor < index.len() && (index[*cursor] >> 32) < target_pid {
                        *cursor += 1;
                    }
                    let start = *cursor;
                    while *cursor < index.len() && (index[*cursor] >> 32) == target_pid {
                        *cursor += 1;
                    }
                    (start, *cursor)
                } else {
                    let target = target_pid << 32;
                    let start = index.partition_point(|&entry| entry < target);
                    let mut end = start;
                    while end < index.len() && (index[end] >> 32) == target_pid {
                        end += 1;
                    }
                    (start, end)
                };
                if start == end {
                    Ok(AttrSlice::Empty)
                } else {
                    Ok(AttrSlice::Indexed(start, end))
                }
            }
        }
    }

    /// Returns `true` when two data points carry identical raw attribute rows in the same order.
    #[inline]
    fn same_attrs(&self, a: AttrSlice, b: AttrSlice, index: &[u64]) -> bool {
        let len = a.len();
        if len != b.len() {
            return false;
        }
        if len == 0 {
            return true;
        }
        let Some(table) = self.table() else {
            return true;
        };
        for i in 0..len {
            let ra = a.attr_row(i, index);
            let rb = b.attr_row(i, index);
            if !table.same_attr_row(ra, rb, true) {
                return false;
            }
        }
        true
    }
}

struct DpLabelContext<'a, 'b> {
    config: &'b OtapConfig,
    promoted_resources: &'a HashMap<u32, PromotedResource<'a>>,
    scope_attrs: &'a ScopeAttrIndex<'a>,
    dp_attr_lookup: &'b DpAttrLookup<'a>,
    dp_attr_index: &'b [u64],
    has_replica_labels: bool,
    use_dict_replica_flags: bool,
    dp_key_replica_flags: &'b [bool],
}

impl<'a> DpLabelContext<'a, '_> {
    /// Merges resource, data-point, derived `job`/`instance`, and `otel_scope_*` labels in Go
    /// Prometheus precedence order, then sorts and deduplicates `out_labels` in place.
    fn resolve_base_labels(
        &self,
        metric: MetricEntry<'a>,
        attr_slice: AttrSlice,
        fmt_buf: &mut String,
        out_labels: &mut Vec<(&'a str, LabelVal<'a>)>,
    ) {
        fmt_buf.clear();
        out_labels.clear();
        let mut is_sorted_unique = true;
        let mut prev_key: Option<&str> = None;

        #[inline]
        fn push_label<'b>(
            labels: &mut Vec<(&'b str, LabelVal<'b>)>,
            prev_key: &mut Option<&'b str>,
            is_sorted_unique: &mut bool,
            k: &'b str,
            v: LabelVal<'b>,
        ) {
            if k == COL_NAME {
                return;
            }
            if let Some(prev) = *prev_key
                && k <= prev
            {
                *is_sorted_unique = false;
            }
            *prev_key = Some(k);
            labels.push((k, v));
        }

        // Merge labels in ascending precedence matching Go Prometheus
        // `storage/remote/otlptranslator/prometheusremotewrite/helper.go`:
        // 1. promoted resource attributes (lowest; overridden by data-point attributes),
        // 2. data-point attributes,
        // 3. derived `job`/`instance` from `service.*` (overwrite),
        // 4. `otel_scope_*` metadata and attributes (highest; overwrite).
        let res_entry = metric
            .resource_id
            .and_then(|res_id| self.promoted_resources.get(&res_id));
        if let Some(res) = res_entry {
            for (k, v) in &res.promoted {
                push_label(
                    out_labels,
                    &mut prev_key,
                    &mut is_sorted_unique,
                    k,
                    LabelVal::Borrowed(v.as_ref()),
                );
            }
        }
        if let Some(table) = self.dp_attr_lookup.table() {
            let attr_len = attr_slice.len();
            for offset in 0..attr_len {
                let attr_row = attr_slice.attr_row(offset, self.dp_attr_index);
                if self.has_replica_labels {
                    let is_replica = if self.use_dict_replica_flags {
                        table
                            .key
                            .dict_flag(attr_row, self.dp_key_replica_flags)
                            .unwrap_or(false)
                    } else {
                        table
                            .key
                            .get(attr_row)
                            .is_some_and(|k| self.config.ingest.is_replica_label(k))
                    };
                    if is_replica {
                        continue;
                    }
                }
                if let Some((k, v)) = table.read_label(attr_row, fmt_buf) {
                    push_label(out_labels, &mut prev_key, &mut is_sorted_unique, k, v);
                }
            }
        }
        if let Some(res) = res_entry {
            if let Some(job) = res.job.as_deref() {
                push_label(
                    out_labels,
                    &mut prev_key,
                    &mut is_sorted_unique,
                    "job",
                    LabelVal::Borrowed(job),
                );
            }
            if let Some(inst) = res.instance.as_deref() {
                push_label(
                    out_labels,
                    &mut prev_key,
                    &mut is_sorted_unique,
                    "instance",
                    LabelVal::Borrowed(inst),
                );
            }
        }
        let mut has_empty_override = false;
        if self.config.promote_scope_metadata {
            let sc_attrs = metric
                .scope_id
                .and_then(|sc_id| self.scope_attrs.get(&sc_id))
                .map(Vec::as_slice);
            let has_scope_attrs = sc_attrs.is_some_and(|a| !a.is_empty());
            // Match Go `setScopeContext` / `createAttributes`: for a named scope, reserved
            // `otel_scope_*` fields always overwrite conflicting data-point or resource attributes,
            // and an empty value deletes any colliding label. Go promotes nothing for an unnamed
            // scope; attributes attached to one are still promoted here, but its missing fields
            // must not delete labels.
            if metric.scope_name.is_some() || has_scope_attrs {
                if let Some(attrs) = sc_attrs {
                    for (k, v) in attrs {
                        push_label(
                            out_labels,
                            &mut prev_key,
                            &mut is_sorted_unique,
                            k.as_str(),
                            LabelVal::Borrowed(v.as_ref()),
                        );
                    }
                }
                for (label_name, val) in [
                    ("otel_scope_name", metric.scope_name.unwrap_or("")),
                    ("otel_scope_version", metric.scope_version.unwrap_or("")),
                    (
                        "otel_scope_schema_url",
                        metric.scope_schema_url.unwrap_or(""),
                    ),
                ] {
                    if !self.config.ingest.is_replica_label(label_name) {
                        if val.is_empty() {
                            if metric.scope_name.is_none() {
                                continue;
                            }
                            has_empty_override = true;
                        }
                        push_label(
                            out_labels,
                            &mut prev_key,
                            &mut is_sorted_unique,
                            label_name,
                            LabelVal::Borrowed(val),
                        );
                    }
                }
            }
        }

        // Only sort and deduplicate in-place when labels were not already strictly sorted.
        // Stable sort preserves ascending precedence (later entries overwrite earlier ones).
        if !is_sorted_unique {
            out_labels.sort_by(|a, b| a.0.cmp(b.0));
            let mut write = 0usize;
            for read in 0..out_labels.len() {
                let item = out_labels[read];
                if write > 0 && out_labels[write - 1].0 == item.0 {
                    out_labels[write - 1] = item;
                } else {
                    out_labels[write] = item;
                    write += 1;
                }
            }
            out_labels.truncate(write);
        }
        if has_empty_override {
            let fmt_str = fmt_buf.as_str();
            out_labels.retain(|(_, v)| !v.as_str(fmt_str).is_empty());
        }
    }
}

/// Validated Arrow column views for the optional `SummaryDataPoints.quantile` list-of-structs.
#[derive(Clone, Copy)]
struct SummaryQuantileCols<'a> {
    list: &'a arrow_array::ListArray,
    struct_arr: &'a arrow_array::StructArray,
    quantile: Option<&'a Float64Array>,
    value: Option<&'a Float64Array>,
}

impl<'a> SummaryQuantileCols<'a> {
    fn try_from_batch(summary_batch: &'a RecordBatch) -> Result<Option<Self>, IngestError> {
        summary_batch
            .schema_ref()
            .column_with_name("quantile")
            .map(|(i, _)| {
                let list = summary_batch
                    .column(i)
                    .as_list_opt::<i32>()
                    .ok_or_else(|| {
                        IngestError::InvalidRequest(
                            "SummaryDataPoints `quantile` must be List".to_owned(),
                        )
                    })?;
                let struct_arr = list.values().as_struct_opt().ok_or_else(|| {
                    IngestError::InvalidRequest(
                        "SummaryDataPoints `quantile` list elements must be Struct".to_owned(),
                    )
                })?;
                let quantile = struct_arr
                    .column_by_name("quantile")
                    .map(|c| {
                        c.as_primitive_opt::<Float64Type>().ok_or_else(|| {
                            IngestError::InvalidRequest(
                                "SummaryDataPoints `quantile.quantile` must be Float64".to_owned(),
                            )
                        })
                    })
                    .transpose()?;
                let value = struct_arr
                    .column_by_name("value")
                    .map(|c| {
                        c.as_primitive_opt::<Float64Type>().ok_or_else(|| {
                            IngestError::InvalidRequest(
                                "SummaryDataPoints `quantile.value` must be Float64".to_owned(),
                            )
                        })
                    })
                    .transpose()?;
                Ok(Self {
                    list,
                    struct_arr,
                    quantile,
                    value,
                })
            })
            .transpose()
    }

    #[inline]
    fn row_range(&self, row: usize) -> (usize, usize) {
        if self.list.is_valid(row) {
            let offsets = self.list.value_offsets();
            (offsets[row] as usize, offsets[row + 1] as usize)
        } else {
            (0, 0)
        }
    }
}

/// Computes the combined sample budget (`NumberDataPoints` rows + `2 + valid quantiles` per
/// `SummaryDataPoints` row) upfront before indexing attributes or building output chunks, rejecting
/// oversized batches with zero staging allocations.
fn check_combined_sample_limit(
    dp_rows: usize,
    summary_rows: usize,
    summary_quantiles: Option<SummaryQuantileCols<'_>>,
    max_samples: usize,
) -> Result<(), IngestError> {
    let base_samples = dp_rows.saturating_add(summary_rows.saturating_mul(2));
    if base_samples > max_samples {
        return Err(IngestError::PayloadTooLarge { limit: max_samples });
    }
    let Some(qcols) = summary_quantiles else {
        return Ok(());
    };
    let offsets = qcols.list.value_offsets();
    if qcols.list.null_count() == 0 {
        let q_total = (offsets[summary_rows] - offsets[0]) as usize;
        if base_samples.saturating_add(q_total) > max_samples {
            return Err(IngestError::PayloadTooLarge { limit: max_samples });
        }
    } else {
        let mut total = base_samples;
        for row in 0..summary_rows {
            if qcols.list.is_valid(row) {
                total = total.saturating_add((offsets[row + 1] - offsets[row]) as usize);
                if total > max_samples {
                    return Err(IngestError::PayloadTooLarge { limit: max_samples });
                }
            }
        }
    }
    Ok(())
}

/// Mutable batch-wide accounting counters updated while pushing series into [`ChunkBatchBuilder`].
struct EmitBudget {
    max_labels_per_series: usize,
    max_total_labels_per_batch: usize,
    max_expanded_label_bytes: usize,
    chunk_cap: Option<usize>,
    total_labels: usize,
    expanded_label_bytes: usize,
}

impl EmitBudget {
    fn new(config: &OtapConfig) -> Self {
        Self {
            max_labels_per_series: config.max_labels_per_series,
            max_total_labels_per_batch: config.max_total_labels_per_batch,
            max_expanded_label_bytes: config.max_expanded_label_bytes,
            chunk_cap: config.ingest.schema().max_samples_per_chunk(),
            total_labels: 0,
            expanded_label_bytes: 0,
        }
    }

    /// Checks per-series label count, cumulative label count, and chunk-multiplied expanded label
    /// bytes, then pushes one coalesced series to `builder`.
    #[allow(clippy::too_many_arguments)]
    fn push_series<'a, L>(
        &mut self,
        builder: &mut ChunkBatchBuilder,
        stats: &mut IngestStats,
        name: &str,
        label_count: usize,
        series_label_bytes: usize,
        labels: L,
        samples: &mut Vec<Sample>,
    ) -> Result<(), IngestError>
    where
        L: IntoIterator<Item = (&'a str, &'a str)>,
    {
        if label_count > self.max_labels_per_series {
            return Err(IngestError::PayloadTooLarge {
                limit: self.max_labels_per_series,
            });
        }
        self.total_labels = self.total_labels.saturating_add(label_count);
        if self.total_labels > self.max_total_labels_per_batch {
            return Err(IngestError::PayloadTooLarge {
                limit: self.max_total_labels_per_batch,
            });
        }
        let chunks = self.chunk_cap.map_or(1, |cap| samples.len().div_ceil(cap));
        self.expanded_label_bytes = self
            .expanded_label_bytes
            .saturating_add(series_label_bytes.saturating_mul(chunks));
        if self.expanded_label_bytes > self.max_expanded_label_bytes {
            return Err(IngestError::PayloadTooLarge {
                limit: self.max_expanded_label_bytes,
            });
        }
        builder.push_series(name, labels, samples.drain(..))?;
        stats.series += 1;
        Ok(())
    }
}

/// Reusable OTAP-to-Arrow normalizer.
///
/// Joins `UnivariateMetrics`, `NumberDataPoints`, `NumberDpAttrs`, `SummaryDataPoints`,
/// `SummaryDpAttrs`, `ResourceAttrs`, and `ScopeAttrs` directly into canonical
/// `chunk_hot_variant_v1` [`PromBatch`] Arrow batches without protobuf decoding, recycling bounded
/// internal scratch buffers across calls.
pub struct OtapNormalizer {
    config: OtapConfig,
    /// Reusable packed `(parent_id << 32) | attr_row_idx` scratch for out-of-order / quasi-delta
    /// `NumberDpAttrs`.
    dp_attr_index: Vec<u64>,
    /// Reusable scatter destination buffer for linear counting sort of `dp_attr_index`.
    dp_attr_sort_scratch: Vec<u64>,
    /// Reusable bucket counts for linear counting sort of `dp_attr_index`.
    dp_attr_counts: Vec<u32>,
    /// Reusable sample scratch buffer for coalescing consecutive data points of the same series.
    pending_samples: Vec<Sample>,
    /// Reusable formatting arena for non-string (`int`, `double`) attribute values.
    fmt_buf: String,
    /// Reusable per-dictionary-entry replica-label flag cache for `NumberDpAttrs.key`.
    dp_key_replica_flags: Vec<bool>,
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
        Self {
            config,
            dp_attr_index: Vec::new(),
            dp_attr_sort_scratch: Vec::new(),
            dp_attr_counts: Vec::new(),
            pending_samples: Vec::new(),
            fmt_buf: String::new(),
            dp_key_replica_flags: Vec::new(),
        }
    }

    /// Returns a reference to the normalizer configuration.
    #[must_use]
    pub const fn config(&self) -> &OtapConfig {
        &self.config
    }

    /// Clears and caps retained scratch buffers so idle normalizers hold no payload data and
    /// traffic spikes cannot pin unbounded capacities.
    fn reset_scratch(&mut self) {
        self.dp_attr_index.clear();
        if self.dp_attr_index.capacity() > MAX_RETAINED_ATTR_INDEX {
            self.dp_attr_index.shrink_to(MAX_RETAINED_ATTR_INDEX);
        }
        self.dp_attr_sort_scratch.clear();
        if self.dp_attr_sort_scratch.capacity() > MAX_RETAINED_ATTR_INDEX {
            self.dp_attr_sort_scratch.shrink_to(MAX_RETAINED_ATTR_INDEX);
        }
        self.dp_attr_counts.clear();
        if self.dp_attr_counts.capacity() > MAX_RETAINED_ATTR_COUNTS {
            self.dp_attr_counts.shrink_to(MAX_RETAINED_ATTR_COUNTS);
        }
        self.pending_samples.clear();
        if self.pending_samples.capacity() > MAX_RETAINED_SAMPLES {
            self.pending_samples.shrink_to(MAX_RETAINED_SAMPLES);
        }
        self.fmt_buf.clear();
        if self.fmt_buf.capacity() > MAX_RETAINED_FMT_BYTES {
            self.fmt_buf.shrink_to(MAX_RETAINED_FMT_BYTES);
        }
        self.dp_key_replica_flags.clear();
        if self.dp_key_replica_flags.capacity() > MAX_RETAINED_KEY_FLAGS {
            self.dp_key_replica_flags.shrink_to(MAX_RETAINED_KEY_FLAGS);
        }
    }

    /// Normalizes an [`OtapMetricBatch`] directly into a canonical [`PromBatch`] and [`IngestStats`].
    pub fn normalize(
        &mut self,
        otap: &OtapMetricBatch,
    ) -> Result<(PromBatch, IngestStats), IngestError> {
        let result = self.normalize_inner(otap);
        self.reset_scratch();
        result
    }

    fn normalize_inner(
        &mut self,
        otap: &OtapMetricBatch,
    ) -> Result<(PromBatch, IngestStats), IngestError> {
        let skipped_histograms = otap
            .histogram_data_points
            .as_ref()
            .map_or(0, |b| b.num_rows() as u64)
            + otap
                .exp_histogram_data_points
                .as_ref()
                .map_or(0, |b| b.num_rows() as u64);
        let skipped_exemplars = otap
            .number_dp_exemplars
            .as_ref()
            .map_or(0, |b| b.num_rows() as u64)
            + otap
                .histogram_dp_exemplars
                .as_ref()
                .map_or(0, |b| b.num_rows() as u64)
            + otap
                .exp_histogram_dp_exemplars
                .as_ref()
                .map_or(0, |b| b.num_rows() as u64);

        let empty_result = |skipped_histograms: u64,
                            skipped_exemplars: u64,
                            cfg: &IngestConfig|
         -> Result<(PromBatch, IngestStats), IngestError> {
            let built = ChunkBatchBuilder::new(cfg.schema().clone()).finish()?;
            Ok((
                built,
                IngestStats {
                    skipped_histograms,
                    skipped_exemplars,
                    ..IngestStats::default()
                },
            ))
        };

        let dp_batch = otap
            .number_data_points
            .as_ref()
            .filter(|b| b.num_rows() > 0);
        let summary_batch = otap
            .summary_data_points
            .as_ref()
            .filter(|b| b.num_rows() > 0);
        let metrics_batch = otap
            .univariate_metrics
            .as_ref()
            .filter(|b| b.num_rows() > 0);

        let Some(metrics_batch) = metrics_batch else {
            if dp_batch.is_some() || summary_batch.is_some() || skipped_histograms > 0 {
                return Err(IngestError::InvalidRequest(
                    "data points present without UnivariateMetrics".to_owned(),
                ));
            }
            return empty_result(skipped_histograms, skipped_exemplars, &self.config.ingest);
        };

        // 1. Always validate and index UnivariateMetrics by `id`, including on histogram-only
        //    batches (matching Rw2Decoder validation of histogram-only series).
        let metrics_by_id = MetricTable::from_batch(metrics_batch)?;

        if dp_batch.is_none() && summary_batch.is_none() {
            return empty_result(skipped_histograms, skipped_exemplars, &self.config.ingest);
        }

        // Enforce the combined sample cap upfront before indexing attributes or building chunks so
        // oversized batches fail fast with zero staging allocations.
        let summary_quantiles = summary_batch
            .map(SummaryQuantileCols::try_from_batch)
            .transpose()?
            .flatten();
        check_combined_sample_limit(
            dp_batch.map_or(0, RecordBatch::num_rows),
            summary_batch.map_or(0, RecordBatch::num_rows),
            summary_quantiles,
            self.config.max_samples_per_batch,
        )?;

        // 2. Index small metadata attribute tables (`ResourceAttrs` and `ScopeAttrs`).
        let promoted_resources = match otap.resource_attrs.as_ref() {
            Some(b) if b.num_rows() > 0 => {
                let raw = index_small_attributes_table(b)?;
                build_promoted_resources(&raw, &self.config)
            }
            _ => HashMap::new(),
        };
        let scope_attrs = if self.config.promote_scope_metadata {
            match otap.scope_attrs.as_ref() {
                Some(b) if b.num_rows() > 0 => {
                    let raw = index_small_attributes_table(b)?;
                    build_scope_attrs(&raw, &self.config.ingest)
                }
                _ => HashMap::new(),
            }
        } else {
            HashMap::new()
        };

        let mut builder = ChunkBatchBuilder::new(self.config.ingest.schema().clone());
        let mut stats = IngestStats {
            skipped_histograms,
            skipped_exemplars,
            ..IngestStats::default()
        };
        let mut budget = EmitBudget::new(&self.config);

        // 3. Normalize `NumberDataPoints` (if present).
        if let Some(dp_batch) = dp_batch {
            self.normalize_number_data_points(
                dp_batch,
                otap.number_dp_attrs.as_ref(),
                &metrics_by_id,
                &promoted_resources,
                &scope_attrs,
                &mut builder,
                &mut stats,
                &mut budget,
            )?;
        }

        // 4. Normalize `SummaryDataPoints` (if present) into `_sum`, `_count`, and `quantile` series.
        if let Some(summary_batch) = summary_batch {
            self.normalize_summary_data_points(
                summary_batch,
                otap.summary_dp_attrs.as_ref(),
                summary_quantiles,
                &metrics_by_id,
                &promoted_resources,
                &scope_attrs,
                &mut builder,
                &mut stats,
                &mut budget,
            )?;
        }

        let built = builder.finish()?;
        // Derive written_samples from the finalized batch because ChunkBatchBuilder deduplicates
        // identical timestamps within a coalesced series run (matching Rw2Decoder).
        stats.written_samples = built.meta.sample_count;
        Ok((built, stats))
    }

    #[allow(clippy::too_many_arguments)]
    fn normalize_number_data_points<'a>(
        &mut self,
        dp_batch: &'a RecordBatch,
        dp_attrs_batch: Option<&'a RecordBatch>,
        metrics_by_id: &MetricTable<'a>,
        promoted_resources: &'a HashMap<u32, PromotedResource<'a>>,
        scope_attrs: &'a ScopeAttrIndex<'a>,
        builder: &mut ChunkBatchBuilder,
        stats: &mut IngestStats,
        budget: &mut EmitBudget,
    ) -> Result<(), IngestError> {
        let dp_schema = dp_batch.schema_ref();
        let (dp_pid_idx, dp_pid_field) =
            dp_schema.column_with_name("parent_id").ok_or_else(|| {
                IngestError::InvalidRequest(
                    "NumberDataPoints missing required `parent_id` column".to_owned(),
                )
            })?;
        let mut dp_parent_ids = IdReader::try_new(dp_pid_field, dp_batch.column(dp_pid_idx))?;
        let mut dp_ids = dp_schema
            .column_with_name("id")
            .map(|(i, f)| IdReader::try_new(f, dp_batch.column(i)))
            .transpose()?;
        if dp_ids.is_none() && dp_attrs_batch.is_some_and(|b| b.num_rows() > 0) {
            return Err(IngestError::InvalidRequest(
                "NumberDpAttrs present but NumberDataPoints is missing `id` column".to_owned(),
            ));
        }

        let dp_ids_strictly_increasing = dp_ids
            .as_ref()
            .is_some_and(IdReader::is_strictly_increasing_no_nulls);
        let mut dp_attr_lookup = DpAttrLookup::try_new(
            dp_attrs_batch,
            dp_ids_strictly_increasing,
            &mut self.dp_attr_index,
            &mut self.dp_attr_sort_scratch,
            &mut self.dp_attr_counts,
        )?;

        // Precompute O(1) dictionary-entry replica flags once per batch when replica stripping is active.
        let has_replica_labels = !self.config.ingest.replica_labels().is_empty();
        let use_dict_replica_flags =
            if has_replica_labels && let Some(table) = dp_attr_lookup.table() {
                table
                    .key
                    .precompute_dict_flags(&mut self.dp_key_replica_flags, |k| {
                        self.config.ingest.is_replica_label(k)
                    })
            } else {
                self.dp_key_replica_flags.clear();
                false
            };

        let timestamps = TimestampReader::try_new(dp_batch)?;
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

        // Stream data points into `ChunkBatchBuilder`, coalescing consecutive data points that
        // belong to the same `(metric_id, raw_dp_attrs)` series run into a single chunk push.
        let mut pending_metric_id: Option<u32> = None;
        let mut pending_metric_name: &str = "";
        let mut pending_attr_slice = AttrSlice::Empty;
        let mut pending_labels: Vec<(&'a str, LabelVal<'a>)> = Vec::with_capacity(16);
        let mut pending_label_bytes = 0usize;
        self.pending_samples.clear();
        self.fmt_buf.clear();

        let num_dp_rows = dp_batch.num_rows();
        // Duplicate `NumberDataPoints.id` values allow relational join amplification (many data
        // points multiplying one large attribute group). Strictly increasing IDs are already
        // unique at zero cost; only non-increasing IDs need a seen-ID check.
        let mut seen_dp_ids: Option<HashSet<u32>> =
            if dp_ids.is_some() && !dp_ids_strictly_increasing {
                Some(HashSet::with_capacity(num_dp_rows))
            } else {
                None
            };

        for row in 0..num_dp_rows {
            let metric_id = dp_parent_ids.next_required(row, "parent_id")?;
            // OTAP allows nullable `NumberDataPoints.id` on data points without child attributes.
            let dp_id = dp_ids.as_mut().and_then(|r| r.next_optional(row));
            if let Some(id) = dp_id
                && let Some(seen) = seen_dp_ids.as_mut()
                && !seen.insert(id)
            {
                return Err(IngestError::InvalidRequest(format!(
                    "duplicate NumberDataPoints id {id} at row {row}"
                )));
            }

            // Resolve new metric IDs before touching the active series run so delta-temporality
            // metrics are skipped individually without dropping cumulative metrics in the same
            // batch (matching Go `metrics_to_prw.go`).
            let new_metric = if pending_metric_id == Some(metric_id) {
                None
            } else {
                let metric = metrics_by_id.get(metric_id).ok_or_else(|| {
                    IngestError::InvalidRequest(format!(
                        "NumberDataPoints row {row} references unknown metric parent_id {metric_id}"
                    ))
                })?;
                if metric.is_delta_temporality {
                    stats.skipped_delta_samples += 1;
                    continue;
                }
                Some(metric)
            };

            let attr_slice = match dp_id {
                Some(id) => dp_attr_lookup.lookup(id, &self.dp_attr_index)?,
                None => AttrSlice::Empty,
            };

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
            let sample = Sample::new(timestamps.get_ms(row), value);

            // Fast path: consecutive data points for the same metric with identical raw attributes
            // append directly to the current chunk without re-merging, sorting, or hashing labels.
            if new_metric.is_none()
                && dp_attr_lookup.same_attrs(pending_attr_slice, attr_slice, &self.dp_attr_index)
            {
                self.pending_samples.push(sample);
                continue;
            }

            // Flush previous series run before starting a new one.
            if pending_metric_id.is_some() {
                let fmt_buf = self.fmt_buf.as_str();
                budget.push_series(
                    builder,
                    stats,
                    pending_metric_name,
                    pending_labels.len(),
                    pending_label_bytes,
                    pending_labels.iter().map(|(k, v)| (*k, v.as_str(fmt_buf))),
                    &mut self.pending_samples,
                )?;
            }

            let metric = match new_metric {
                Some(m) => m,
                None => metrics_by_id
                    .get(metric_id)
                    .expect("active pending_metric_id already resolved"),
            };

            let label_ctx = DpLabelContext {
                config: &self.config,
                promoted_resources,
                scope_attrs,
                dp_attr_lookup: &dp_attr_lookup,
                dp_attr_index: &self.dp_attr_index,
                has_replica_labels,
                use_dict_replica_flags,
                dp_key_replica_flags: &self.dp_key_replica_flags,
            };
            label_ctx.resolve_base_labels(
                metric,
                attr_slice,
                &mut self.fmt_buf,
                &mut pending_labels,
            );

            // Fail fast on per-series label/byte caps before accumulating samples for this run.
            if pending_labels.len() > budget.max_labels_per_series {
                return Err(IngestError::PayloadTooLarge {
                    limit: budget.max_labels_per_series,
                });
            }
            let fmt_buf = self.fmt_buf.as_str();
            pending_label_bytes = metric.name.len();
            for (k, v) in &pending_labels {
                pending_label_bytes = pending_label_bytes
                    .saturating_add(k.len())
                    .saturating_add(v.as_str(fmt_buf).len());
            }
            if budget
                .expanded_label_bytes
                .saturating_add(pending_label_bytes)
                > budget.max_expanded_label_bytes
            {
                return Err(IngestError::PayloadTooLarge {
                    limit: budget.max_expanded_label_bytes,
                });
            }

            pending_metric_id = Some(metric_id);
            pending_metric_name = metric.name;
            pending_attr_slice = attr_slice;
            self.pending_samples.push(sample);
        }

        // Flush final series run.
        if pending_metric_id.is_some() {
            let fmt_buf = self.fmt_buf.as_str();
            budget.push_series(
                builder,
                stats,
                pending_metric_name,
                pending_labels.len(),
                pending_label_bytes,
                pending_labels.iter().map(|(k, v)| (*k, v.as_str(fmt_buf))),
                &mut self.pending_samples,
            )?;
        }
        Ok(())
    }

    /// Converts OTAP `SummaryDataPoints` (and optional `SummaryDpAttrs`) into Prometheus
    /// `<name>_sum`, `<name>_count`, and `<name>{quantile="..."}` series matching Go
    /// `storage/remote/otlptranslator/prometheusremotewrite/helper.go` (`addSummaryDataPoints`),
    /// coalescing consecutive points that share `(metric_id, raw_dp_attrs)` into one chunk push
    /// per output series.
    #[allow(clippy::too_many_arguments)]
    fn normalize_summary_data_points<'a>(
        &mut self,
        summary_batch: &'a RecordBatch,
        summary_attrs_batch: Option<&'a RecordBatch>,
        quantile_cols: Option<SummaryQuantileCols<'a>>,
        metrics_by_id: &MetricTable<'a>,
        promoted_resources: &'a HashMap<u32, PromotedResource<'a>>,
        scope_attrs: &'a ScopeAttrIndex<'a>,
        builder: &mut ChunkBatchBuilder,
        stats: &mut IngestStats,
        budget: &mut EmitBudget,
    ) -> Result<(), IngestError> {
        let s_schema = summary_batch.schema_ref();
        let (s_pid_idx, s_pid_field) = s_schema.column_with_name("parent_id").ok_or_else(|| {
            IngestError::InvalidRequest(
                "SummaryDataPoints missing required `parent_id` column".to_owned(),
            )
        })?;
        let mut s_parent_ids = IdReader::try_new(s_pid_field, summary_batch.column(s_pid_idx))?;
        let mut s_ids = s_schema
            .column_with_name("id")
            .map(|(i, f)| IdReader::try_new(f, summary_batch.column(i)))
            .transpose()?;
        if s_ids.is_none() && summary_attrs_batch.is_some_and(|b| b.num_rows() > 0) {
            return Err(IngestError::InvalidRequest(
                "SummaryDpAttrs present but SummaryDataPoints is missing `id` column".to_owned(),
            ));
        }

        let s_ids_strictly_increasing = s_ids
            .as_ref()
            .is_some_and(IdReader::is_strictly_increasing_no_nulls);
        let mut dp_attr_lookup = DpAttrLookup::try_new(
            summary_attrs_batch,
            s_ids_strictly_increasing,
            &mut self.dp_attr_index,
            &mut self.dp_attr_sort_scratch,
            &mut self.dp_attr_counts,
        )?;

        let has_replica_labels = !self.config.ingest.replica_labels().is_empty();
        let use_dict_replica_flags =
            if has_replica_labels && let Some(table) = dp_attr_lookup.table() {
                table
                    .key
                    .precompute_dict_flags(&mut self.dp_key_replica_flags, |k| {
                        self.config.ingest.is_replica_label(k)
                    })
            } else {
                self.dp_key_replica_flags.clear();
                false
            };

        let timestamps = TimestampReader::try_new(summary_batch)?;
        let count_col = s_schema
            .column_with_name("count")
            .map(|(i, _)| {
                summary_batch
                    .column(i)
                    .as_primitive_opt::<UInt64Type>()
                    .ok_or_else(|| {
                        IngestError::InvalidRequest(
                            "SummaryDataPoints `count` must be UInt64".to_owned(),
                        )
                    })
            })
            .transpose()?;
        let sum_col = s_schema
            .column_with_name("sum")
            .map(|(i, _)| {
                summary_batch
                    .column(i)
                    .as_primitive_opt::<Float64Type>()
                    .ok_or_else(|| {
                        IngestError::InvalidRequest(
                            "SummaryDataPoints `sum` must be Float64".to_owned(),
                        )
                    })
            })
            .transpose()?;
        let flags_col = s_schema
            .column_with_name("flags")
            .map(|(i, _)| {
                summary_batch
                    .column(i)
                    .as_primitive_opt::<UInt32Type>()
                    .ok_or_else(|| {
                        IngestError::InvalidRequest(
                            "SummaryDataPoints `flags` must be UInt32".to_owned(),
                        )
                    })
            })
            .transpose()?;

        let num_rows = summary_batch.num_rows();
        let mut seen_dp_ids: Option<HashSet<u32>> = if s_ids.is_some() && !s_ids_strictly_increasing
        {
            Some(HashSet::with_capacity(num_rows))
        } else {
            None
        };

        let strip_quantile = self.config.ingest.is_replica_label("quantile");
        let mut pending_metric_id: Option<u32> = None;
        let mut pending_metric_name: &str = "";
        let mut pending_attr_slice = AttrSlice::Empty;
        let mut pending_labels: Vec<(&'a str, LabelVal<'a>)> = Vec::with_capacity(16);
        let mut pending_base_label_bytes = 0usize;
        let mut pending_sum_samples: Vec<Sample> = Vec::new();
        let mut pending_count_samples: Vec<Sample> = Vec::new();
        // Per-quantile coalesced sample runs keyed by canonical IEEE-754 bits (NaN canonicalized
        // so all NaNs share `"NaN"`, while `-0.0` and `0.0` stay distinct).
        let mut pending_quantiles: Vec<(u64, Vec<Sample>)> = Vec::new();
        let mut pending_quantile_index: HashMap<u64, usize> = HashMap::new();
        let mut name_buf = String::new();
        let mut quantile_buf = String::new();

        #[allow(clippy::too_many_arguments)]
        let flush_summary_run = |builder: &mut ChunkBatchBuilder,
                                 stats: &mut IngestStats,
                                 budget: &mut EmitBudget,
                                 metric_name: &str,
                                 base_labels: &[(&str, LabelVal<'_>)],
                                 base_label_bytes: usize,
                                 fmt_buf: &str,
                                 sum_samples: &mut Vec<Sample>,
                                 count_samples: &mut Vec<Sample>,
                                 quantiles: &mut Vec<(u64, Vec<Sample>)>,
                                 quantile_index: &mut HashMap<u64, usize>,
                                 name_buf: &mut String,
                                 quantile_buf: &mut String|
         -> Result<(), IngestError> {
            // 1. `<name>_sum`
            name_buf.clear();
            name_buf.push_str(metric_name);
            name_buf.push_str("_sum");
            budget.push_series(
                builder,
                stats,
                name_buf,
                base_labels.len(),
                name_buf.len().saturating_add(base_label_bytes),
                base_labels.iter().map(|(k, v)| (*k, v.as_str(fmt_buf))),
                sum_samples,
            )?;

            // 2. `<name>_count`
            name_buf.clear();
            name_buf.push_str(metric_name);
            name_buf.push_str("_count");
            budget.push_series(
                builder,
                stats,
                name_buf,
                base_labels.len(),
                name_buf.len().saturating_add(base_label_bytes),
                base_labels.iter().map(|(k, v)| (*k, v.as_str(fmt_buf))),
                count_samples,
            )?;

            // 3. `<name>{quantile="..."}` (or `<name>` when `quantile` is a replica label)
            quantile_index.clear();
            if quantiles.is_empty() {
                return Ok(());
            }
            let existing_quantile_pos = base_labels.binary_search_by_key(&"quantile", |(k, _)| *k);
            for (q_bits, mut q_samples) in quantiles.drain(..) {
                if strip_quantile {
                    budget.push_series(
                        builder,
                        stats,
                        metric_name,
                        base_labels.len(),
                        metric_name.len().saturating_add(base_label_bytes),
                        base_labels.iter().map(|(k, v)| (*k, v.as_str(fmt_buf))),
                        &mut q_samples,
                    )?;
                } else {
                    quantile_buf.clear();
                    write_go_quantile_f64(quantile_buf, f64::from_bits(q_bits));
                    let q_str = quantile_buf.as_str();
                    let (series_label_count, series_bytes, replace_idx, insert_idx) =
                        match existing_quantile_pos {
                            Ok(pos) => {
                                let old_len = base_labels[pos].1.as_str(fmt_buf).len();
                                let bytes = metric_name
                                    .len()
                                    .saturating_add(base_label_bytes.saturating_sub(old_len))
                                    .saturating_add(q_str.len());
                                (base_labels.len(), bytes, Some(pos), pos)
                            }
                            Err(pos) => {
                                let bytes = metric_name
                                    .len()
                                    .saturating_add(base_label_bytes)
                                    .saturating_add("quantile".len())
                                    .saturating_add(q_str.len());
                                (base_labels.len() + 1, bytes, None, pos)
                            }
                        };
                    let before = base_labels[..insert_idx]
                        .iter()
                        .map(|(k, v)| (*k, v.as_str(fmt_buf)));
                    let after_start = if replace_idx.is_some() {
                        insert_idx + 1
                    } else {
                        insert_idx
                    };
                    let after = base_labels[after_start..]
                        .iter()
                        .map(|(k, v)| (*k, v.as_str(fmt_buf)));
                    budget.push_series(
                        builder,
                        stats,
                        metric_name,
                        series_label_count,
                        series_bytes,
                        before
                            .chain(std::iter::once(("quantile", q_str)))
                            .chain(after),
                        &mut q_samples,
                    )?;
                }
            }
            Ok(())
        };

        for row in 0..num_rows {
            let metric_id = s_parent_ids.next_required(row, "parent_id")?;
            let dp_id = s_ids.as_mut().and_then(|r| r.next_optional(row));
            if let Some(id) = dp_id
                && let Some(seen) = seen_dp_ids.as_mut()
                && !seen.insert(id)
            {
                return Err(IngestError::InvalidRequest(format!(
                    "duplicate SummaryDataPoints id {id} at row {row}"
                )));
            }

            let new_metric = if pending_metric_id == Some(metric_id) {
                None
            } else {
                let metric = metrics_by_id.get(metric_id).ok_or_else(|| {
                    IngestError::InvalidRequest(format!(
                        "SummaryDataPoints row {row} references unknown metric parent_id {metric_id}"
                    ))
                })?;
                Some(metric)
            };

            let attr_slice = match dp_id {
                Some(id) => dp_attr_lookup.lookup(id, &self.dp_attr_index)?,
                None => AttrSlice::Empty,
            };

            let same_run = new_metric.is_none()
                && dp_attr_lookup.same_attrs(pending_attr_slice, attr_slice, &self.dp_attr_index);

            if !same_run {
                if pending_metric_id.is_some() {
                    flush_summary_run(
                        builder,
                        stats,
                        budget,
                        pending_metric_name,
                        &pending_labels,
                        pending_base_label_bytes,
                        self.fmt_buf.as_str(),
                        &mut pending_sum_samples,
                        &mut pending_count_samples,
                        &mut pending_quantiles,
                        &mut pending_quantile_index,
                        &mut name_buf,
                        &mut quantile_buf,
                    )?;
                }

                let metric = match new_metric {
                    Some(m) => m,
                    None => metrics_by_id
                        .get(metric_id)
                        .expect("active pending_metric_id already resolved"),
                };

                let label_ctx = DpLabelContext {
                    config: &self.config,
                    promoted_resources,
                    scope_attrs,
                    dp_attr_lookup: &dp_attr_lookup,
                    dp_attr_index: &self.dp_attr_index,
                    has_replica_labels,
                    use_dict_replica_flags,
                    dp_key_replica_flags: &self.dp_key_replica_flags,
                };
                label_ctx.resolve_base_labels(
                    metric,
                    attr_slice,
                    &mut self.fmt_buf,
                    &mut pending_labels,
                );

                if pending_labels.len() > budget.max_labels_per_series {
                    return Err(IngestError::PayloadTooLarge {
                        limit: budget.max_labels_per_series,
                    });
                }

                let fmt_buf = self.fmt_buf.as_str();
                pending_base_label_bytes = 0usize;
                for (k, v) in &pending_labels {
                    pending_base_label_bytes = pending_base_label_bytes
                        .saturating_add(k.len())
                        .saturating_add(v.as_str(fmt_buf).len());
                }

                pending_metric_id = Some(metric_id);
                pending_metric_name = metric.name;
                pending_attr_slice = attr_slice;
            }

            let ts_ms = timestamps.get_ms(row);
            let flags = flags_col
                .filter(|c| c.is_valid(row))
                .map_or(0, |c| c.value(row));
            let no_recorded_value = (flags & DATA_POINT_FLAG_NO_RECORDED_VALUE) != 0;

            let sum_val = if no_recorded_value {
                STALE_NAN
            } else {
                sum_col
                    .filter(|c| c.is_valid(row))
                    .map_or(0.0, |c| c.value(row))
            };
            let count_val = if no_recorded_value {
                STALE_NAN
            } else {
                count_col
                    .filter(|c| c.is_valid(row))
                    .map_or(0.0, |c| c.value(row) as f64)
            };

            pending_sum_samples.push(Sample::new(ts_ms, sum_val));
            pending_count_samples.push(Sample::new(ts_ms, count_val));

            if let Some(qcols) = quantile_cols {
                let (q_start, q_end) = qcols.row_range(row);
                for q_idx in q_start..q_end {
                    let (q, raw_val) = if qcols.struct_arr.is_null(q_idx) {
                        (0.0, 0.0)
                    } else {
                        (
                            qcols
                                .quantile
                                .filter(|c| c.is_valid(q_idx))
                                .map_or(0.0, |c| c.value(q_idx)),
                            qcols
                                .value
                                .filter(|c| c.is_valid(q_idx))
                                .map_or(0.0, |c| c.value(q_idx)),
                        )
                    };
                    let sample = Sample::new(
                        ts_ms,
                        if no_recorded_value {
                            STALE_NAN
                        } else {
                            raw_val
                        },
                    );
                    let q_key = if strip_quantile {
                        0u64
                    } else if q.is_nan() {
                        f64::NAN.to_bits()
                    } else {
                        q.to_bits()
                    };
                    let slot = if pending_quantile_index.is_empty() {
                        if let Some(pos) = pending_quantiles.iter().position(|(k, _)| *k == q_key) {
                            pos
                        } else {
                            let pos = pending_quantiles.len();
                            pending_quantiles.push((q_key, Vec::new()));
                            if pending_quantiles.len() > 16 {
                                for (i, &(k, _)) in pending_quantiles.iter().enumerate() {
                                    pending_quantile_index.insert(k, i);
                                }
                            }
                            pos
                        }
                    } else if let Some(&pos) = pending_quantile_index.get(&q_key) {
                        pos
                    } else {
                        let pos = pending_quantiles.len();
                        pending_quantiles.push((q_key, Vec::new()));
                        pending_quantile_index.insert(q_key, pos);
                        pos
                    };
                    pending_quantiles[slot].1.push(sample);
                }
            }
        }

        if pending_metric_id.is_some() {
            flush_summary_run(
                builder,
                stats,
                budget,
                pending_metric_name,
                &pending_labels,
                pending_base_label_bytes,
                self.fmt_buf.as_str(),
                &mut pending_sum_samples,
                &mut pending_count_samples,
                &mut pending_quantiles,
                &mut pending_quantile_index,
                &mut name_buf,
                &mut quantile_buf,
            )?;
        }

        Ok(())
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

    fn quasidelta_meta() -> HashMap<String, String> {
        HashMap::from([("encoding".to_owned(), "quasidelta".to_owned())])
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

    fn decode_labels(
        batch: &RecordBatch,
        hot_labels: &[String],
        row: usize,
    ) -> BTreeMap<String, String> {
        let va = VariantArray::try_new(batch.column(4).as_ref()).unwrap();
        let metadata = va.metadata_column().as_binary_view();
        let residual_val = va.value_column().as_binary_view();
        let typed_struct = va.typed_value_column().map(|t| t.as_struct());

        let mut m = BTreeMap::new();
        if let Some(typed) = typed_struct
            && !typed.is_null(row)
        {
            for key in hot_labels {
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
            .unwrap()
            .with_promote_resource_attributes(["cloud.region", "host.cpus"])
            .unwrap();
        let mut norm = OtapNormalizer::new(cfg);
        let (out, stats) = norm.normalize(&otap).unwrap();

        assert_eq!(stats.written_samples, 3);
        assert_eq!(out.batch.num_rows(), 3);
        let hot_labels = validate_schema(out.batch.schema().as_ref()).unwrap();

        // Canonical sort order places `"cpu.usage"` (row 0) before `"http_requests_total"`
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

        let l0 = decode_labels(&out.batch, &hot_labels, 0);
        assert_eq!(l0.get("host.cpus").map(String::as_str), Some("16"));
        let l1 = decode_labels(&out.batch, &hot_labels, 1);
        assert!(!l1.contains_key("replica"));
        assert!(!l1.contains_key("ignored.attr"));
        assert_eq!(l1.get("job").map(String::as_str), Some("prod/checkout"));
    }

    #[test]
    fn decodes_quasidelta_and_omitted_metadata_default_encodings() {
        // Omitted `"encoding"` metadata on ID columns defaults to delta (UnivariateMetrics /
        // NumberDataPoints) and quasi-delta (NumberDpAttrs), matching Go OTAP exporters.
        let metrics = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt16, false),
                Field::new("name", DataType::Utf8, false),
            ])),
            vec![
                // Delta IDs: 0, +1 => [0, 1].
                Arc::new(UInt16Array::from(vec![0u16, 1])),
                Arc::new(StringArray::from(vec!["m_a", "m_b"])),
            ],
        )
        .unwrap();

        let dp = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, false),
                Field::new("parent_id", DataType::UInt16, false),
                Field::new("time_unix_nano", DataType::Int64, false),
                Field::new("double_value", DataType::Float64, false),
            ])),
            vec![
                // Delta dp IDs: 10, +2 => 12, +3 => 15.
                Arc::new(UInt32Array::from(vec![10u32, 2, 3])),
                // Delta parent metric IDs: 0, +0 => 0, +1 => 1.
                Arc::new(UInt16Array::from(vec![0u16, 0, 1])),
                Arc::new(Int64Array::from(vec![
                    1_000_000_000i64,
                    2_000_000_000,
                    3_000_000_000,
                ])),
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])),
            ],
        )
        .unwrap();

        // Quasi-delta NumberDpAttrs (omitted metadata AND explicit "quasidelta" behave identically):
        // Row 0: ("job", "api") -> parent_id = 10
        // Row 1: ("job", "api") -> same (type, key, str), delta +2 => parent_id = 12
        // Row 2: ("job", "web") -> value changed, resets => parent_id = 15
        // Row 3: ("code", 200)  -> type changed, resets => parent_id = 10
        // Row 4: ("code", 200)  -> same (type, key, int), delta +2 => parent_id = 12
        let build_attrs = |meta: HashMap<String, String>| {
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("parent_id", DataType::UInt32, false).with_metadata(meta),
                    Field::new("key", DataType::Utf8, false),
                    Field::new("type", DataType::UInt8, false),
                    Field::new("str", DataType::Utf8, true),
                    Field::new("int", DataType::Int64, true),
                ])),
                vec![
                    Arc::new(UInt32Array::from(vec![10u32, 2, 15, 10, 2])),
                    Arc::new(StringArray::from(vec!["job", "job", "job", "code", "code"])),
                    Arc::new(UInt8Array::from(vec![
                        ATTR_TYPE_STR,
                        ATTR_TYPE_STR,
                        ATTR_TYPE_STR,
                        ATTR_TYPE_INT,
                        ATTR_TYPE_INT,
                    ])),
                    Arc::new(StringArray::from(vec![
                        Some("api"),
                        Some("api"),
                        Some("web"),
                        None,
                        None,
                    ])),
                    Arc::new(Int64Array::from(vec![
                        None,
                        None,
                        None,
                        Some(200),
                        Some(200),
                    ])),
                ],
            )
            .unwrap()
        };

        for attrs_meta in [HashMap::new(), quasidelta_meta()] {
            let otap = OtapMetricBatch::default()
                .with_table(OtapPayloadType::UnivariateMetrics, metrics.clone())
                .with_table(OtapPayloadType::NumberDataPoints, dp.clone())
                .with_table(OtapPayloadType::NumberDpAttrs, build_attrs(attrs_meta));

            let mut norm = OtapNormalizer::default();
            let (out, stats) = norm.normalize(&otap).unwrap();
            let hot_labels = validate_schema(out.batch.schema().as_ref()).unwrap();

            // dp 10 and dp 12 belong to m_a with identical attrs ("job"="api", "code"="200"),
            // so they coalesce into a single 2-sample chunk row; dp 15 is m_b ("job"="web").
            assert_eq!(out.batch.num_rows(), 2);
            assert_eq!(stats.series, 2);
            assert_eq!(stats.written_samples, 3);
            assert_eq!(
                decode_labels(&out.batch, &hot_labels, 0),
                BTreeMap::from([
                    ("code".to_owned(), "200".to_owned()),
                    ("job".to_owned(), "api".to_owned()),
                ])
            );
            assert_eq!(
                decode_labels(&out.batch, &hot_labels, 1),
                BTreeMap::from([("job".to_owned(), "web".to_owned())])
            );
        }
    }

    #[test]
    fn coalesces_consecutive_series_and_deduplicates_timestamps_for_written_samples() {
        let metrics = build_univariate_metrics(&["up"], &[0], false);
        let dp = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("time_unix_nano", DataType::Int64, false),
                Field::new("double_value", DataType::Float64, false),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32, 1, 2])),
                Arc::new(UInt16Array::from(vec![0u16, 0, 0])),
                Arc::new(Int64Array::from(vec![
                    1_000_000_000i64,
                    1_000_000_000, // duplicate timestamp: last write wins
                    2_000_000_000,
                ])),
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])),
            ],
        )
        .unwrap();

        let otap = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, metrics)
            .with_table(OtapPayloadType::NumberDataPoints, dp);

        let mut norm = OtapNormalizer::default();
        let (out, stats) = norm.normalize(&otap).unwrap();
        assert_eq!(out.batch.num_rows(), 1);
        assert_eq!(stats.series, 1);
        assert_eq!(stats.written_samples, 2);
        assert_eq!(out.meta.sample_count, 2);
    }

    fn simple_metrics(names: &[&str]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("name", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(UInt16Array::from(
                    (0..names.len() as u16).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(names.to_vec())),
            ],
        )
        .unwrap()
    }

    fn simple_dp(ids: &[u32], pids: &[u16], ts_ns: &[i64], vals: &[f64]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("time_unix_nano", DataType::Int64, false),
                Field::new("double_value", DataType::Float64, false),
            ])),
            vec![
                Arc::new(UInt32Array::from(ids.to_vec())),
                Arc::new(UInt16Array::from(pids.to_vec())),
                Arc::new(Int64Array::from(ts_ns.to_vec())),
                Arc::new(Float64Array::from(vals.to_vec())),
            ],
        )
        .unwrap()
    }

    #[test]
    fn validates_otap_config_and_enforces_batch_and_label_limits() {
        let default_cfg = OtapConfig::default();
        assert!(default_cfg.promote_resource_attributes().is_empty());
        assert!(!default_cfg.promote_all_resource_attributes());
        assert!(!default_cfg.promote_scope_metadata());
        assert!(default_cfg.translate_service_to_job_instance());
        assert_eq!(default_cfg.max_batch_bytes(), DEFAULT_MAX_BODY_BYTES);
        assert_eq!(
            default_cfg.max_samples_per_batch(),
            DEFAULT_MAX_OTAP_SAMPLES_PER_BATCH
        );
        assert_eq!(
            default_cfg.max_labels_per_series(),
            DEFAULT_MAX_OTAP_LABELS_PER_SERIES
        );
        assert_eq!(
            default_cfg.max_total_labels_per_batch(),
            DEFAULT_MAX_OTAP_TOTAL_LABELS_PER_BATCH
        );
        assert_eq!(
            default_cfg.max_expanded_label_bytes(),
            DEFAULT_MAX_EXPANDED_LABEL_BYTES
        );

        let norm = OtapNormalizer::new(default_cfg.clone());
        assert_eq!(norm.config(), &default_cfg);

        // Invalid config values must return InvalidConfig (HTTP 500).
        let replica_ingest = IngestConfig::default()
            .with_replica_labels(["replica"])
            .unwrap();
        let bad_configs = [
            OtapConfig::default().with_promote_resource_attributes([""]),
            OtapConfig::default().with_promote_resource_attributes(["__name__"]),
            OtapConfig::default()
                .with_ingest(replica_ingest.clone())
                .unwrap()
                .with_promote_resource_attributes(["replica"]),
            OtapConfig::default()
                .with_promote_resource_attributes(["replica"])
                .unwrap()
                .with_ingest(replica_ingest),
            OtapConfig::default()
                .with_promote_all_resource_attributes(true)
                .unwrap()
                .with_promote_resource_attributes(["cloud.region"]),
            OtapConfig::default()
                .with_promote_resource_attributes(["cloud.region"])
                .unwrap()
                .with_promote_all_resource_attributes(true),
            OtapConfig::default().with_max_batch_bytes(0),
            OtapConfig::default().with_max_samples_per_batch(0),
            OtapConfig::default().with_max_labels_per_series(0),
            OtapConfig::default().with_max_total_labels_per_batch(0),
            OtapConfig::default().with_max_expanded_label_bytes(0),
        ];
        for err in bad_configs.into_iter().map(Result::unwrap_err) {
            assert_eq!(err.http_status_code(), 500, "unexpected code for {err}");
        }

        // Batch sample cap -> PayloadTooLarge (413).
        let otap = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&["m"]))
            .with_table(
                OtapPayloadType::NumberDataPoints,
                simple_dp(&[0, 1], &[0, 0], &[1_000_000, 2_000_000], &[1.0, 2.0]),
            );
        let mut norm =
            OtapNormalizer::new(OtapConfig::default().with_max_samples_per_batch(1).unwrap());
        assert_eq!(norm.normalize(&otap).unwrap_err().http_status_code(), 413);

        // Per-series and total label caps -> PayloadTooLarge (413).
        let dp_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32, 0, 1, 1])),
                Arc::new(StringArray::from(vec!["a", "b", "c", "d"])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR; 4])),
                Arc::new(StringArray::from(vec![
                    Some("1"),
                    Some("2"),
                    Some("3"),
                    Some("4"),
                ])),
            ],
        )
        .unwrap();
        let otap_with_attrs = otap
            .clone()
            .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs);
        let mut series_cap =
            OtapNormalizer::new(OtapConfig::default().with_max_labels_per_series(1).unwrap());
        assert_eq!(
            series_cap
                .normalize(&otap_with_attrs)
                .unwrap_err()
                .http_status_code(),
            413
        );
        let mut total_cap = OtapNormalizer::new(
            OtapConfig::default()
                .with_max_total_labels_per_batch(3)
                .unwrap(),
        );
        assert_eq!(
            total_cap
                .normalize(&otap_with_attrs)
                .unwrap_err()
                .http_status_code(),
            413
        );

        // Dictionary-encoded string amplification across alternating series must hit
        // `max_expanded_label_bytes` with PayloadTooLarge (413).
        let n_alt = 100usize;
        let big_a = "a".repeat(16 * 1024);
        let big_b = "b".repeat(16 * 1024);
        let val_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from((0..n_alt).map(|i| (i % 2) as u8).collect::<Vec<_>>()),
            Arc::new(StringArray::from(vec![big_a.as_str(), big_b.as_str()])),
        )
        .unwrap();
        let amp_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", val_dict.data_type().clone(), true),
            ])),
            vec![
                Arc::new(UInt32Array::from((0..n_alt as u32).collect::<Vec<_>>())),
                Arc::new(StringArray::from(vec!["blob"; n_alt])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR; n_alt])),
                Arc::new(val_dict),
            ],
        )
        .unwrap();
        let amp_batch = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&["m"]))
            .with_table(
                OtapPayloadType::NumberDataPoints,
                simple_dp(
                    &(0..n_alt as u32).collect::<Vec<_>>(),
                    &vec![0u16; n_alt],
                    &(0..n_alt as i64).map(|i| i * 1_000_000).collect::<Vec<_>>(),
                    &vec![1.0; n_alt],
                ),
            )
            .with_table(OtapPayloadType::NumberDpAttrs, amp_attrs);
        let mut byte_cap = OtapNormalizer::new(
            OtapConfig::default()
                .with_max_expanded_label_bytes(512 * 1024)
                .unwrap(),
        );
        assert_eq!(
            byte_cap
                .normalize(&amp_batch)
                .unwrap_err()
                .http_status_code(),
            413
        );
        // Same batch succeeds once the budget covers the expanded bytes (~1.6 MiB).
        let mut big_cap = OtapNormalizer::new(
            OtapConfig::default()
                .with_max_expanded_label_bytes(2 * 1024 * 1024)
                .unwrap(),
        );
        assert_eq!(
            big_cap.normalize(&amp_batch).unwrap().1.written_samples,
            n_alt as u64
        );

        // Multi-chunk fan-out of one series must also multiply label bytes by chunk count.
        let chunked_schema = prometheus_schema::SchemaConfig::default()
            .with_max_samples_per_chunk(Some(1))
            .unwrap();
        let chunked_ingest = IngestConfig::default().with_schema(chunked_schema).unwrap();
        let mut chunk_cap = OtapNormalizer::new(
            OtapConfig::default()
                .with_ingest(chunked_ingest)
                .unwrap()
                .with_max_expanded_label_bytes(1)
                .unwrap(),
        );
        assert_eq!(
            chunk_cap.normalize(&otap).unwrap_err().http_status_code(),
            413
        );
    }

    #[test]
    fn rejects_invalid_otap_batches_with_invalid_request() {
        let mut norm = OtapNormalizer::default();
        let mut assert_400 = |label: &str, batch: OtapMetricBatch| {
            let err = norm
                .normalize(&batch)
                .expect_err(&format!("expected error for {label}"));
            assert_eq!(err.http_status_code(), 400, "{label}: {err}");
        };

        // 1. NumberDataPoints without UnivariateMetrics.
        assert_400(
            "dp without metrics",
            OtapMetricBatch::default().with_table(
                OtapPayloadType::NumberDataPoints,
                simple_dp(&[0], &[0], &[1_000_000], &[1.0]),
            ),
        );

        // 2. HistogramDataPoints or SummaryDataPoints without UnivariateMetrics.
        let hist = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
            ])),
            vec![Arc::new(UInt16Array::from(vec![0u16]))],
        )
        .unwrap();
        assert_400(
            "histogram without metrics",
            OtapMetricBatch::default()
                .with_table(OtapPayloadType::HistogramDataPoints, hist.clone()),
        );
        assert_400(
            "summary without metrics",
            OtapMetricBatch::default().with_table(OtapPayloadType::SummaryDataPoints, hist),
        );

        // 3. UnivariateMetrics missing `id` or `name`, null/empty name, duplicate id.
        assert_400(
            "metrics missing id",
            OtapMetricBatch::default()
                .with_table(
                    OtapPayloadType::UnivariateMetrics,
                    RecordBatch::try_new(
                        Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, false)])),
                        vec![Arc::new(StringArray::from(vec!["up"]))],
                    )
                    .unwrap(),
                )
                .with_table(
                    OtapPayloadType::NumberDataPoints,
                    simple_dp(&[0], &[0], &[0], &[1.0]),
                ),
        );
        assert_400(
            "metrics missing name",
            OtapMetricBatch::default()
                .with_table(
                    OtapPayloadType::UnivariateMetrics,
                    RecordBatch::try_new(
                        Arc::new(Schema::new(vec![
                            Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
                        ])),
                        vec![Arc::new(UInt16Array::from(vec![0u16]))],
                    )
                    .unwrap(),
                )
                .with_table(
                    OtapPayloadType::NumberDataPoints,
                    simple_dp(&[0], &[0], &[0], &[1.0]),
                ),
        );
        assert_400(
            "metrics empty name",
            OtapMetricBatch::default()
                .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&[""]))
                .with_table(
                    OtapPayloadType::NumberDataPoints,
                    simple_dp(&[0], &[0], &[0], &[1.0]),
                ),
        );
        assert_400(
            "metrics null name",
            OtapMetricBatch::default()
                .with_table(
                    OtapPayloadType::UnivariateMetrics,
                    RecordBatch::try_new(
                        Arc::new(Schema::new(vec![
                            Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
                            Field::new("name", DataType::Utf8, true),
                        ])),
                        vec![
                            Arc::new(UInt16Array::from(vec![0u16])),
                            Arc::new(StringArray::from(vec![None::<&str>])),
                        ],
                    )
                    .unwrap(),
                )
                .with_table(
                    OtapPayloadType::NumberDataPoints,
                    simple_dp(&[0], &[0], &[0], &[1.0]),
                ),
        );
        assert_400(
            "duplicate metric id dense",
            OtapMetricBatch::default()
                .with_table(
                    OtapPayloadType::UnivariateMetrics,
                    RecordBatch::try_new(
                        Arc::new(Schema::new(vec![
                            Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
                            Field::new("name", DataType::Utf8, false),
                        ])),
                        vec![
                            Arc::new(UInt16Array::from(vec![0u16, 0])),
                            Arc::new(StringArray::from(vec!["a", "b"])),
                        ],
                    )
                    .unwrap(),
                )
                .with_table(
                    OtapPayloadType::NumberDataPoints,
                    simple_dp(&[0], &[0], &[0], &[1.0]),
                ),
        );
        assert_400(
            "duplicate metric id sparse",
            OtapMetricBatch::default()
                .with_table(
                    OtapPayloadType::UnivariateMetrics,
                    RecordBatch::try_new(
                        Arc::new(Schema::new(vec![
                            Field::new("id", DataType::UInt32, false).with_metadata(plain_meta()),
                            Field::new("name", DataType::Utf8, false),
                        ])),
                        vec![
                            Arc::new(UInt32Array::from(vec![100_000u32, 100_000])),
                            Arc::new(StringArray::from(vec!["a", "b"])),
                        ],
                    )
                    .unwrap(),
                )
                .with_table(
                    OtapPayloadType::NumberDataPoints,
                    simple_dp(&[0], &[0], &[0], &[1.0]),
                ),
        );
        // 4. Unknown metric parent_id and duplicate NumberDataPoints.id.
        assert_400(
            "unknown metric parent_id",
            OtapMetricBatch::default()
                .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&["up"]))
                .with_table(
                    OtapPayloadType::NumberDataPoints,
                    simple_dp(&[0], &[99], &[0], &[1.0]),
                ),
        );
        assert_400(
            "duplicate dp id",
            OtapMetricBatch::default()
                .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&["up"]))
                .with_table(
                    OtapPayloadType::NumberDataPoints,
                    simple_dp(&[5, 5], &[0, 0], &[1_000_000, 2_000_000], &[1.0, 2.0]),
                ),
        );

        // 5. NumberDpAttrs present when NumberDataPoints lacks `id`.
        let dp_no_id = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("double_value", DataType::Float64, false),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(Float64Array::from(vec![1.0])),
            ],
        )
        .unwrap();
        let one_attr = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32])),
                Arc::new(StringArray::from(vec!["k"])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR])),
                Arc::new(StringArray::from(vec![Some("v")])),
            ],
        )
        .unwrap();
        assert_400(
            "dp_attrs without dp.id",
            OtapMetricBatch::default()
                .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&["up"]))
                .with_table(OtapPayloadType::NumberDataPoints, dp_no_id)
                .with_table(OtapPayloadType::NumberDpAttrs, one_attr),
        );

        // 6. Missing value without NO_RECORDED_VALUE flag.
        assert_400(
            "missing value without stale flag",
            OtapMetricBatch::default()
                .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&["up"]))
                .with_table(
                    OtapPayloadType::NumberDataPoints,
                    RecordBatch::try_new(
                        Arc::new(Schema::new(vec![
                            Field::new("parent_id", DataType::UInt16, false)
                                .with_metadata(plain_meta()),
                            Field::new("double_value", DataType::Float64, true),
                        ])),
                        vec![
                            Arc::new(UInt16Array::from(vec![0u16])),
                            Arc::new(Float64Array::from(vec![None::<f64>])),
                        ],
                    )
                    .unwrap(),
                ),
        );

        // 7. Unsupported encoding metadata and wrong column types.
        let bad_enc = HashMap::from([("encoding".to_owned(), "rle".to_owned())]);
        assert_400(
            "unsupported id encoding",
            OtapMetricBatch::default()
                .with_table(
                    OtapPayloadType::UnivariateMetrics,
                    RecordBatch::try_new(
                        Arc::new(Schema::new(vec![
                            Field::new("id", DataType::UInt16, false).with_metadata(bad_enc),
                            Field::new("name", DataType::Utf8, false),
                        ])),
                        vec![
                            Arc::new(UInt16Array::from(vec![0u16])),
                            Arc::new(StringArray::from(vec!["up"])),
                        ],
                    )
                    .unwrap(),
                )
                .with_table(
                    OtapPayloadType::NumberDataPoints,
                    simple_dp(&[0], &[0], &[0], &[1.0]),
                ),
        );
        assert_400(
            "bad int attr column type",
            OtapMetricBatch::default()
                .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&["up"]))
                .with_table(
                    OtapPayloadType::NumberDataPoints,
                    simple_dp(&[0], &[0], &[0], &[1.0]),
                )
                .with_table(
                    OtapPayloadType::NumberDpAttrs,
                    RecordBatch::try_new(
                        Arc::new(Schema::new(vec![
                            Field::new("parent_id", DataType::UInt32, false)
                                .with_metadata(plain_meta()),
                            Field::new("key", DataType::Utf8, false),
                            Field::new("type", DataType::UInt8, false),
                            Field::new("int", DataType::Int32, true),
                        ])),
                        vec![
                            Arc::new(UInt32Array::from(vec![0u32])),
                            Arc::new(StringArray::from(vec!["k"])),
                            Arc::new(UInt8Array::from(vec![ATTR_TYPE_INT])),
                            Arc::new(Int32Array::from(vec![Some(1)])),
                        ],
                    )
                    .unwrap(),
                ),
        );
        assert_400(
            "null parent_id in dp",
            OtapMetricBatch::default()
                .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&["up"]))
                .with_table(
                    OtapPayloadType::NumberDataPoints,
                    RecordBatch::try_new(
                        Arc::new(Schema::new(vec![
                            Field::new("parent_id", DataType::UInt16, true)
                                .with_metadata(plain_meta()),
                            Field::new("double_value", DataType::Float64, false),
                        ])),
                        vec![
                            Arc::new(UInt16Array::from(vec![None::<u16>])),
                            Arc::new(Float64Array::from(vec![1.0])),
                        ],
                    )
                    .unwrap(),
                ),
        );
        assert_400(
            "null parent_id in dp_attrs",
            OtapMetricBatch::default()
                .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&["up"]))
                .with_table(
                    OtapPayloadType::NumberDataPoints,
                    simple_dp(&[0], &[0], &[0], &[1.0]),
                )
                .with_table(
                    OtapPayloadType::NumberDpAttrs,
                    RecordBatch::try_new(
                        Arc::new(Schema::new(vec![
                            Field::new("parent_id", DataType::UInt32, true)
                                .with_metadata(plain_meta()),
                            Field::new("key", DataType::Utf8, false),
                            Field::new("type", DataType::UInt8, false),
                            Field::new("str", DataType::Utf8, true),
                        ])),
                        vec![
                            Arc::new(UInt32Array::from(vec![None::<u32>])),
                            Arc::new(StringArray::from(vec!["k"])),
                            Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR])),
                            Arc::new(StringArray::from(vec![Some("v")])),
                        ],
                    )
                    .unwrap(),
                ),
        );
    }

    #[test]
    fn applies_go_otlp_label_precedence_and_otel_scope_metadata() {
        let res_fields = Fields::from(vec![
            Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
        ]);
        let scope_fields = Fields::from(vec![
            Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
            Field::new("name", DataType::Utf8, true),
            Field::new("version", DataType::Utf8, true),
        ]);
        let metrics = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("resource", DataType::Struct(res_fields.clone()), false),
                Field::new("scope", DataType::Struct(scope_fields.clone()), false),
                Field::new("schema_url", DataType::Utf8, true),
                Field::new("name", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(StructArray::new(
                    res_fields,
                    vec![Arc::new(UInt16Array::from(vec![0u16])) as ArrayRef],
                    None,
                )),
                Arc::new(StructArray::new(
                    scope_fields,
                    vec![
                        Arc::new(UInt16Array::from(vec![0u16])) as ArrayRef,
                        Arc::new(StringArray::from(vec![Some("io.otel.http")])) as ArrayRef,
                        Arc::new(StringArray::from(vec![Some("1.2.3")])) as ArrayRef,
                    ],
                    None,
                )),
                Arc::new(StringArray::from(vec![Some(
                    "https://opentelemetry.io/schemas/1.26.0",
                )])),
                Arc::new(StringArray::from(vec!["http_requests"])),
            ],
        )
        .unwrap();

        let res_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16; 4])),
                Arc::new(StringArray::from(vec![
                    "service.name",
                    "service.instance.id",
                    "shared",
                    "env",
                ])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR; 4])),
                Arc::new(StringArray::from(vec![
                    Some("billing"),
                    Some("inst-1"),
                    Some("from-res"),
                    Some("prod"),
                ])),
            ],
        )
        .unwrap();

        let scope_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(StringArray::from(vec!["library"])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR])),
                Arc::new(StringArray::from(vec![Some("axum")])),
            ],
        )
        .unwrap();

        let dp_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32; 4])),
                Arc::new(StringArray::from(vec![
                    "shared",
                    "job",
                    "otel_scope_library",
                    "__name__",
                ])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR; 4])),
                Arc::new(StringArray::from(vec![
                    Some("from-dp"),
                    Some("dp-job"),
                    Some("dp-scope"),
                    Some("ignored_override"),
                ])),
            ],
        )
        .unwrap();

        let otap = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, metrics)
            .with_table(
                OtapPayloadType::NumberDataPoints,
                simple_dp(&[0], &[0], &[1_000_000_000], &[1.0]),
            )
            .with_table(OtapPayloadType::ResourceAttrs, res_attrs)
            .with_table(OtapPayloadType::ScopeAttrs, scope_attrs)
            .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs);

        // Full Go OTLP precedence:
        // - promoted resource attr (`shared=from-res`) overridden by dp attr (`shared=from-dp`)
        // - derived `job=billing` & `instance=inst-1` overwrite dp `job=dp-job`
        // - `otel_scope_*` metadata and `otel_scope_library=axum` overwrite dp `otel_scope_library`
        let cfg = OtapConfig::default()
            .with_promote_all_resource_attributes(true)
            .unwrap()
            .with_promote_scope_metadata(true);
        let mut norm = OtapNormalizer::new(cfg);
        let (out, _) = norm.normalize(&otap).unwrap();
        let hot_labels = validate_schema(out.batch.schema().as_ref()).unwrap();
        let labels = decode_labels(&out.batch, &hot_labels, 0);

        assert_eq!(labels.get("shared").map(String::as_str), Some("from-dp"));
        assert_eq!(labels.get("env").map(String::as_str), Some("prod"));
        assert_eq!(labels.get("job").map(String::as_str), Some("billing"));
        assert_eq!(labels.get("instance").map(String::as_str), Some("inst-1"));
        assert_eq!(
            labels.get("otel_scope_name").map(String::as_str),
            Some("io.otel.http")
        );
        assert_eq!(
            labels.get("otel_scope_version").map(String::as_str),
            Some("1.2.3")
        );
        assert_eq!(
            labels.get("otel_scope_schema_url").map(String::as_str),
            Some("https://opentelemetry.io/schemas/1.26.0")
        );
        assert_eq!(
            labels.get("otel_scope_library").map(String::as_str),
            Some("axum")
        );
        assert!(!labels.contains_key("__name__"));

        // With `translate_service_to_job_instance(false)`, dp `job` is preserved.
        let cfg_no_svc = OtapConfig::default().with_translate_service_to_job_instance(false);
        let mut norm_no_svc = OtapNormalizer::new(cfg_no_svc);
        let (out2, _) = norm_no_svc.normalize(&otap).unwrap();
        let labels2 = decode_labels(&out2.batch, &hot_labels, 0);
        assert_eq!(labels2.get("job").map(String::as_str), Some("dp-job"));
        assert!(!labels2.contains_key("instance"));
        assert!(!labels2.contains_key("otel_scope_name"));

        // Explicit empty `service.namespace=""` prefixes `/` matching Go `setResourceContext`,
        // while empty promoted resource attributes are still omitted.
        let empty_ns_res = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16; 3])),
                Arc::new(StringArray::from(vec![
                    "service.namespace",
                    "service.name",
                    "empty.promoted",
                ])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR; 3])),
                Arc::new(StringArray::from(vec![Some(""), Some("api"), Some("")])),
            ],
        )
        .unwrap();
        let empty_ns_batch = OtapMetricBatch::default()
            .with_table(
                OtapPayloadType::UnivariateMetrics,
                build_univariate_metrics(&["up"], &[0], false),
            )
            .with_table(
                OtapPayloadType::NumberDataPoints,
                simple_dp(&[0], &[0], &[1_000_000_000], &[1.0]),
            )
            .with_table(OtapPayloadType::ResourceAttrs, empty_ns_res);
        let (out3, _) = norm.normalize(&empty_ns_batch).unwrap();
        let labels3 = decode_labels(&out3.batch, &hot_labels, 0);
        assert_eq!(labels3.get("job").map(String::as_str), Some("/api"));
        assert!(!labels3.contains_key("empty.promoted"));
    }

    #[test]
    fn covers_dict_int_parent_id_utf8view_bytes_quasidelta_and_negative_zero_coalescing() {
        // Test Utf8View metric name, Dict(U8, U32) parent_id, Dict(U8, Int64) int attr,
        // BinaryView bytes attr under quasi-delta, bool, empty, non-dict replica stripping,
        // and `-0.0` vs `0.0` double attributes NOT coalescing into the same series.
        let metrics = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("name", DataType::Utf8View, false),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(StringViewArray::from(vec!["temp"])),
            ],
        )
        .unwrap();

        let dp = simple_dp(
            &[0, 1],
            &[0, 0],
            &[1_000_000_000, 2_000_000_000],
            &[10.0, 20.0],
        );

        let pid_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8, 1, 0, 1, 0, 1, 0, 0, 0]),
            Arc::new(UInt32Array::from(vec![0u32, 1])),
        )
        .unwrap();
        let int_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![
                None,
                None,
                Some(0u8),
                Some(0u8),
                None,
                None,
                None,
                None,
                None,
            ]),
            Arc::new(Int64Array::from(vec![42i64])),
        )
        .unwrap();
        let dp_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", pid_dict.data_type().clone(), false)
                    .with_metadata(quasidelta_meta()),
                Field::new("key", DataType::Utf8View, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8View, true),
                Field::new("int", int_dict.data_type().clone(), true),
                Field::new("double", DataType::Float64, true),
                Field::new("bool", DataType::Boolean, true),
                Field::new("bytes", DataType::BinaryView, true),
            ])),
            vec![
                Arc::new(pid_dict),
                Arc::new(StringViewArray::from(vec![
                    "offset", "offset", "slot", "slot", "ok", "ok", "replica", "raw", "empty_k",
                ])),
                Arc::new(UInt8Array::from(vec![
                    ATTR_TYPE_DOUBLE,
                    ATTR_TYPE_DOUBLE,
                    ATTR_TYPE_INT,
                    ATTR_TYPE_INT,
                    ATTR_TYPE_BOOL,
                    ATTR_TYPE_BOOL,
                    ATTR_TYPE_STR,
                    ATTR_TYPE_BYTES,
                    ATTR_TYPE_EMPTY,
                ])),
                Arc::new(StringViewArray::from(vec![
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some("ha-0"),
                    None,
                    None,
                ])),
                Arc::new(int_dict),
                Arc::new(Float64Array::from(vec![
                    Some(-0.0),
                    Some(0.0),
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                ])),
                Arc::new(BooleanArray::from(vec![
                    None,
                    None,
                    None,
                    None,
                    Some(true),
                    Some(false),
                    None,
                    None,
                    None,
                ])),
                Arc::new(BinaryViewArray::from(vec![
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(b"\xde\xad".as_slice()),
                    None,
                ])),
            ],
        )
        .unwrap();

        let cfg = OtapConfig::default()
            .with_ingest(
                IngestConfig::default()
                    .with_replica_labels(["replica"])
                    .unwrap(),
            )
            .unwrap();
        let mut norm = OtapNormalizer::new(cfg);
        let (out, _) = norm
            .normalize(
                &OtapMetricBatch::default()
                    .with_table(OtapPayloadType::UnivariateMetrics, metrics)
                    .with_table(OtapPayloadType::NumberDataPoints, dp)
                    .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs),
            )
            .unwrap();

        // `-0.0` ("-0") and `0.0` ("0") plus `true`/`false` must produce 2 distinct series rows.
        assert_eq!(out.batch.num_rows(), 2);
        let hot_labels = validate_schema(out.batch.schema().as_ref()).unwrap();
        let labels: Vec<_> = (0..2)
            .map(|r| decode_labels(&out.batch, &hot_labels, r))
            .collect();
        let offsets: Vec<&str> = labels
            .iter()
            .map(|m| m.get("offset").unwrap().as_str())
            .collect();
        assert!(offsets.contains(&"-0"));
        assert!(offsets.contains(&"0"));
        for m in &labels {
            assert_eq!(m.get("slot").map(String::as_str), Some("42"));
            assert!(!m.contains_key("replica"));
            assert!(!m.contains_key("empty_k"));
            if m.get("offset").map(String::as_str) == Some("-0") {
                assert_eq!(m.get("raw").map(String::as_str), Some("3q0="));
            } else {
                assert!(!m.contains_key("raw"));
            }
        }
    }

    #[test]
    fn covers_sparse_metrics_nullable_ids_out_of_order_dp_empty_histograms_and_exemplars() {
        // Companion payload type round-trip checks (16..=24 + unknown).
        for code in [
            1, 2, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 26,
        ] {
            let kind = OtapPayloadType::from_i32(code).expect("supported code");
            assert_eq!(kind.as_i32(), code);
        }
        assert!(OtapPayloadType::from_i32(999).is_none());

        // Empty batch.
        let mut norm = OtapNormalizer::default();
        let empty = OtapMetricBatch::default();
        assert!(empty.is_empty());
        let (empty_out, empty_stats) = norm.normalize(&empty).unwrap();
        assert_eq!(empty_out.batch.num_rows(), 0);
        assert_eq!(empty_stats.written_samples, 0);

        // Sparse metric ID (> MAX_DENSE_METRIC_ID), nullable metric ID, nullable dp ID,
        // out-of-order dp IDs (exercises Indexed binary search), Absent timestamp, negative ts,
        // NO_RECORDED_VALUE overriding non-null value, and exemplar/histogram counting.
        let metrics = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, true).with_metadata(plain_meta()),
                Field::new("name", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![None, Some(70_000u32)])),
                Arc::new(StringArray::from(vec!["unused_metric", "sparse_metric"])),
            ],
        )
        .unwrap();

        let dp = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, true).with_metadata(plain_meta()),
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("time_unix_nano", DataType::Int64, true),
                Field::new("double_value", DataType::Float64, true),
                Field::new("flags", DataType::UInt32, false),
            ])),
            vec![
                // Out-of-order + null dp_id.
                Arc::new(UInt32Array::from(vec![Some(20u32), None, Some(10u32)])),
                Arc::new(UInt32Array::from(vec![70_000u32; 3])),
                Arc::new(Int64Array::from(vec![
                    Some(-500_000),
                    None,
                    Some(1_000_000),
                ])),
                Arc::new(Float64Array::from(vec![Some(99.0), Some(2.0), Some(3.0)])),
                Arc::new(UInt32Array::from(vec![
                    DATA_POINT_FLAG_NO_RECORDED_VALUE,
                    0,
                    0,
                ])),
            ],
        )
        .unwrap();

        let dp_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![10u32, 20])),
                Arc::new(StringArray::from(vec!["replica", "replica"])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR; 2])),
                Arc::new(StringArray::from(vec![Some("r1"), Some("r2")])),
            ],
        )
        .unwrap();

        let exemplars = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
            ])),
            vec![Arc::new(UInt32Array::from(vec![10u32, 20]))],
        )
        .unwrap();

        let otap = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, metrics)
            .with_table(OtapPayloadType::NumberDataPoints, dp)
            .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs)
            .with_table(OtapPayloadType::NumberDpExemplars, exemplars);
        assert!(!otap.is_empty());

        let (out, stats) = norm.normalize(&otap).unwrap();
        assert_eq!(stats.written_samples, 3);
        assert_eq!(stats.skipped_exemplars, 2);
        assert_eq!(stats.skipped_summaries, 0);
        assert_eq!(out.batch.num_rows(), 3);

        // Summary-only batch converts summaries into `_sum` and `_count` with `skipped_summaries == 0`
        // (consecutive points with identical `(metric_id, attrs, ts=0)` coalesce into 2 series).
        let summaries = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
            ])),
            vec![Arc::new(UInt16Array::from(vec![0u16, 0]))],
        )
        .unwrap();
        let summary_only = OtapMetricBatch::default()
            .with_table(
                OtapPayloadType::UnivariateMetrics,
                simple_metrics(&["rpc_summary"]),
            )
            .with_table(OtapPayloadType::SummaryDataPoints, summaries);
        let (sum_out, sum_stats) = norm.normalize(&summary_only).unwrap();
        assert_eq!(sum_out.batch.num_rows(), 2);
        assert_eq!(sum_stats.written_samples, 2);
        assert_eq!(sum_stats.skipped_summaries, 0);

        // Default config preserves `replica` labels, and `NO_RECORDED_VALUE` overrides `99.0`.
        let samples = out.batch.column(5).as_list::<i32>();
        let inner = samples.values().as_struct();
        let ts = inner.column(0).as_primitive::<TimestampMillisecondType>();
        let vals = inner.column(1).as_primitive::<Float64Type>();
        assert!((0..3).any(|i| ts.value(i) == -1 && is_stale_nan(vals.value(i))));
        assert!((0..3).any(|i| ts.value(i) == 0 && vals.value(i) == 2.0));
        let hot_labels = validate_schema(out.batch.schema().as_ref()).unwrap();
        assert!((0..3).any(|r| {
            decode_labels(&out.batch, &hot_labels, r)
                .get("replica")
                .map(String::as_str)
                == Some("r1")
        }));
    }

    #[test]
    fn clears_and_trims_scratch_buffers_after_large_or_failed_requests() {
        let mut norm = OtapNormalizer::default();

        // Spike batch exceeding MAX_RETAINED_SAMPLES (all same series -> coalesced into one run),
        // MAX_RETAINED_ATTR_INDEX, and MAX_RETAINED_ATTR_COUNTS via the counting-sort path.
        let n = MAX_RETAINED_SAMPLES + 500;
        let stride = 20u32;
        let dp_ids: Vec<u32> = (0..n as u32).rev().map(|i| i * stride).collect();
        let dp_pids = vec![0u16; n];
        let dp_ts: Vec<i64> = (0..n as i64).map(|i| i * 1_000_000).collect();
        let dp_vals = vec![1.0f64; n];

        let attrs_per_dp = (MAX_RETAINED_ATTR_INDEX / n) + 1;
        let total_attrs = n * attrs_per_dp;
        assert!(total_attrs > MAX_RETAINED_ATTR_INDEX);
        assert!(((n as u32 - 1) * stride) as usize > MAX_RETAINED_ATTR_COUNTS);
        let mut attr_pids = Vec::with_capacity(total_attrs);
        // Emit in reverse `parent_id` order so the packed index is unsorted and exercises counting sort.
        for id in (0..n as u32).rev() {
            for _ in 0..attrs_per_dp {
                attr_pids.push(id * stride);
            }
        }
        let dp_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("int", DataType::Int64, true),
            ])),
            vec![
                Arc::new(UInt32Array::from(attr_pids)),
                Arc::new(StringArray::from(vec!["k"; total_attrs])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_INT; total_attrs])),
                Arc::new(Int64Array::from(vec![Some(12345i64); total_attrs])),
            ],
        )
        .unwrap();

        let spike = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&["up"]))
            .with_table(
                OtapPayloadType::NumberDataPoints,
                simple_dp(&dp_ids, &dp_pids, &dp_ts, &dp_vals),
            )
            .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs);
        let (_, spike_stats) = norm.normalize(&spike).unwrap();
        assert_eq!(spike_stats.written_samples, n as u64);

        assert!(norm.dp_attr_index.is_empty());
        assert!(norm.dp_attr_index.capacity() <= MAX_RETAINED_ATTR_INDEX);
        assert!(norm.dp_attr_sort_scratch.is_empty());
        assert!(norm.dp_attr_sort_scratch.capacity() <= MAX_RETAINED_ATTR_INDEX);
        assert!(norm.dp_attr_counts.is_empty());
        assert!(norm.dp_attr_counts.capacity() <= MAX_RETAINED_ATTR_COUNTS);
        assert!(norm.pending_samples.is_empty());
        assert!(norm.pending_samples.capacity() <= MAX_RETAINED_SAMPLES);
        assert!(norm.fmt_buf.is_empty());
        assert!(norm.fmt_buf.capacity() <= MAX_RETAINED_FMT_BYTES);
        assert!(norm.dp_key_replica_flags.is_empty());
        assert!(norm.dp_key_replica_flags.capacity() <= MAX_RETAINED_KEY_FLAGS);

        // Sparse parent_id values beyond MAX_COUNTING_SORT_SPAN must fall back to sort_unstable.
        let sparse_dp = simple_dp(
            &[1_000_000_000, 10],
            &[0, 0],
            &[1_000_000, 2_000_000],
            &[1.0, 2.0],
        );
        let sparse_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![1_000_000_000u32, 10])),
                Arc::new(StringArray::from(vec!["env", "env"])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR; 2])),
                Arc::new(StringArray::from(vec![Some("prod"), Some("dev")])),
            ],
        )
        .unwrap();
        let sparse = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&["up"]))
            .with_table(OtapPayloadType::NumberDataPoints, sparse_dp)
            .with_table(OtapPayloadType::NumberDpAttrs, sparse_attrs);
        let (sparse_out, sparse_stats) = norm.normalize(&sparse).unwrap();
        assert_eq!(sparse_stats.written_samples, 2);
        assert_eq!(sparse_out.batch.num_rows(), 2);

        // Mid-batch failure must leave scratch clean and reusable for a subsequent valid batch.
        let bad = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&["up"]))
            .with_table(
                OtapPayloadType::NumberDataPoints,
                simple_dp(&[0, 1], &[0, 99], &[1_000_000, 2_000_000], &[1.0, 2.0]),
            );
        assert!(norm.normalize(&bad).is_err());
        assert!(norm.pending_samples.is_empty());
        assert!(norm.dp_attr_index.is_empty());

        let good = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&["up"]))
            .with_table(
                OtapPayloadType::NumberDataPoints,
                simple_dp(&[0], &[0], &[5_000_000], &[42.0]),
            );
        let (_, reused_stats) = norm.normalize(&good).unwrap();
        assert_eq!(reused_stats.written_samples, 1);
    }

    #[test]
    fn skips_delta_temporality_metrics_and_preserves_cumulative_metrics() {
        let mut norm = OtapNormalizer::default();

        // Delta-only batch returns an empty PromBatch and counts skipped_delta_samples.
        let delta_only_metrics = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("name", DataType::Utf8, false),
                Field::new("aggregation_temporality", DataType::Int32, true),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(StringArray::from(vec!["delta_sum"])),
                Arc::new(Int32Array::from(vec![Some(AGGREGATION_TEMPORALITY_DELTA)])),
            ],
        )
        .unwrap();
        let delta_only = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, delta_only_metrics)
            .with_table(
                OtapPayloadType::NumberDataPoints,
                simple_dp(&[0, 1], &[0, 0], &[1_000_000, 2_000_000], &[1.0, 2.0]),
            );
        let (out, stats) = norm.normalize(&delta_only).unwrap();
        assert_eq!(out.batch.num_rows(), 0);
        assert_eq!(stats.written_samples, 0);
        assert_eq!(stats.series, 0);
        assert_eq!(stats.skipped_delta_samples, 2);

        // Mixed batch: one delta metric interspersed with cumulative metrics must drop only the
        // delta points and preserve all cumulative samples.
        let mixed_metrics = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("name", DataType::Utf8, false),
                Field::new("aggregation_temporality", DataType::Int32, true),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16, 1, 2])),
                Arc::new(StringArray::from(vec![
                    "cum_requests_total",
                    "delta_sum",
                    "gauge_temp",
                ])),
                Arc::new(Int32Array::from(vec![
                    Some(2), // CUMULATIVE
                    Some(AGGREGATION_TEMPORALITY_DELTA),
                    None, // Gauge has no temporality
                ])),
            ],
        )
        .unwrap();
        let mixed_dp = simple_dp(
            &[0, 1, 2, 3, 4],
            &[0, 1, 0, 1, 2],
            &[1_000_000, 2_000_000, 3_000_000, 4_000_000, 5_000_000],
            &[10.0, 99.0, 20.0, 88.0, 36.5],
        );
        let mixed = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, mixed_metrics)
            .with_table(OtapPayloadType::NumberDataPoints, mixed_dp);
        let (out, stats) = norm.normalize(&mixed).unwrap();
        assert_eq!(stats.written_samples, 3);
        assert_eq!(stats.skipped_delta_samples, 2);
        assert_eq!(out.batch.num_rows(), 2);
        let names = out.batch.column(0).as_string_view();
        assert_eq!(names.value(0), "cum_requests_total");
        assert_eq!(names.value(1), "gauge_temp");
    }

    #[test]
    fn formats_otlp_double_attributes_matching_go_pdata() {
        let cases: &[(f64, &str)] = &[
            (0.0, "0"),
            (-0.0, "-0"),
            (f64::NAN, "NaN"),
            (f64::INFINITY, "Infinity"),
            (f64::NEG_INFINITY, "-Infinity"),
            (1.0, "1"),
            (-1.0, "-1"),
            (42.5, "42.5"),
            (1e-6, "0.000001"),
            (9.999_999e-7, "9.999999e-7"),
            (1e-7, "1e-7"),
            (-1e-7, "-1e-7"),
            (1e-10, "1e-10"),
            (1e20, "100000000000000000000"),
            (1e21, "1e+21"),
            (-1e21, "-1e+21"),
            (1.5e21, "1.5e+21"),
            (f64::MAX, "1.7976931348623157e+308"),
            (f64::from_bits(1), "5e-324"),
        ];
        for &(val, expected) in cases {
            let mut out = String::new();
            write_otlp_f64(&mut out, val);
            assert_eq!(out, expected, "for f64={val:?}");
        }

        // Verify both `read_label` (NumberDpAttrs) and `read_cow` (ResourceAttrs) use the helper.
        let metrics = build_univariate_metrics(&["m"], &[0], false);
        let dp = simple_dp(&[0], &[0], &[1_000_000_000], &[1.0]);
        let dp_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("double", DataType::Float64, true),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32, 0, 0])),
                Arc::new(StringArray::from(vec!["tiny", "huge", "pos_inf"])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_DOUBLE; 3])),
                Arc::new(Float64Array::from(vec![
                    Some(1e-7),
                    Some(1e21),
                    Some(f64::INFINITY),
                ])),
            ],
        )
        .unwrap();
        let res_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("double", DataType::Float64, true),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(StringArray::from(vec!["neg_inf"])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_DOUBLE])),
                Arc::new(Float64Array::from(vec![Some(f64::NEG_INFINITY)])),
            ],
        )
        .unwrap();
        let otap = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, metrics)
            .with_table(OtapPayloadType::NumberDataPoints, dp)
            .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs)
            .with_table(OtapPayloadType::ResourceAttrs, res_attrs);
        let cfg = OtapConfig::default()
            .with_promote_all_resource_attributes(true)
            .unwrap();
        let (out, _) = OtapNormalizer::new(cfg).normalize(&otap).unwrap();
        let hot_labels = validate_schema(out.batch.schema().as_ref()).unwrap();
        let labels = decode_labels(&out.batch, &hot_labels, 0);
        assert_eq!(labels.get("tiny").map(String::as_str), Some("1e-7"));
        assert_eq!(labels.get("huge").map(String::as_str), Some("1e+21"));
        assert_eq!(labels.get("pos_inf").map(String::as_str), Some("Infinity"));
        assert_eq!(labels.get("neg_inf").map(String::as_str), Some("-Infinity"));
    }

    #[test]
    fn encodes_otlp_bytes_attributes_as_standard_base64() {
        for &(raw, expected) in &[
            (b"".as_slice(), ""),
            (b"f".as_slice(), "Zg=="),
            (b"fo".as_slice(), "Zm8="),
            (b"foo".as_slice(), "Zm9v"),
            (b"\xde\xad\xbe\xef".as_slice(), "3q2+7w=="),
            (b"\xfb\xff\xfe".as_slice(), "+//+"),
        ] {
            let mut out = String::new();
            write_base64_std(&mut out, raw);
            assert_eq!(out, expected);
        }

        // Two data points differing only by a Bytes attribute must remain distinct series, and
        // promoted ResourceAttrs Bytes must also base64-encode via `read_cow`.
        let metrics = build_univariate_metrics(&["bin_metric"], &[0], false);
        let dp = simple_dp(
            &[0, 1],
            &[0, 0],
            &[1_000_000_000, 2_000_000_000],
            &[1.0, 2.0],
        );
        let dp_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("bytes", DataType::Binary, true),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32, 0, 1])),
                Arc::new(StringArray::from(vec!["payload", "empty_bin", "payload"])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_BYTES; 3])),
                Arc::new(BinaryArray::from(vec![
                    Some(b"f".as_slice()),
                    Some(b"".as_slice()),
                    Some(b"fo".as_slice()),
                ])),
            ],
        )
        .unwrap();
        let res_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("bytes", DataType::Binary, true),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(StringArray::from(vec!["res_bin"])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_BYTES])),
                Arc::new(BinaryArray::from(vec![Some(b"foo".as_slice())])),
            ],
        )
        .unwrap();

        let otap = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, metrics)
            .with_table(OtapPayloadType::NumberDataPoints, dp)
            .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs)
            .with_table(OtapPayloadType::ResourceAttrs, res_attrs);
        let cfg = OtapConfig::default()
            .with_promote_all_resource_attributes(true)
            .unwrap();
        let (out, stats) = OtapNormalizer::new(cfg).normalize(&otap).unwrap();
        assert_eq!(out.batch.num_rows(), 2);
        assert_eq!(stats.series, 2);
        let hot_labels = validate_schema(out.batch.schema().as_ref()).unwrap();
        let l0 = decode_labels(&out.batch, &hot_labels, 0);
        let l1 = decode_labels(&out.batch, &hot_labels, 1);
        let mut payloads = vec![
            l0.get("payload").unwrap().as_str(),
            l1.get("payload").unwrap().as_str(),
        ];
        payloads.sort_unstable();
        assert_eq!(payloads, vec!["Zg==", "Zm8="]);
        for m in [&l0, &l1] {
            assert_eq!(m.get("res_bin").map(String::as_str), Some("Zm9v"));
            assert!(!m.contains_key("empty_bin"));
        }
    }

    type QuantileEntry = Option<(Option<f64>, Option<f64>)>;

    fn build_quantile_list(groups: &[Option<&[QuantileEntry]>]) -> arrow_array::ListArray {
        use arrow_array::builder::{ArrayBuilder, Float64Builder, ListBuilder, StructBuilder};

        let struct_fields = Fields::from(vec![
            Field::new("quantile", DataType::Float64, true),
            Field::new("value", DataType::Float64, true),
        ]);
        let struct_builder = StructBuilder::new(
            struct_fields,
            vec![
                Box::new(Float64Builder::new()) as Box<dyn ArrayBuilder>,
                Box::new(Float64Builder::new()) as Box<dyn ArrayBuilder>,
            ],
        );
        let mut list_builder = ListBuilder::new(struct_builder);

        for group in groups {
            match group {
                None => list_builder.append_null(),
                Some(items) => {
                    let sb = list_builder.values();
                    for item in *items {
                        match item {
                            None => {
                                sb.field_builder::<Float64Builder>(0).unwrap().append_null();
                                sb.field_builder::<Float64Builder>(1).unwrap().append_null();
                                sb.append_null();
                            }
                            Some((q, v)) => {
                                sb.field_builder::<Float64Builder>(0)
                                    .unwrap()
                                    .append_option(*q);
                                sb.field_builder::<Float64Builder>(1)
                                    .unwrap()
                                    .append_option(*v);
                                sb.append(true);
                            }
                        }
                    }
                    list_builder.append(true);
                }
            }
        }
        list_builder.finish()
    }

    #[test]
    fn converts_mixed_number_and_summary_batches_with_nulls_replicas_and_delta_ignored() {
        use arrow_array::UInt64Array;

        // Metric 0: cumulative counter (NumberDataPoints).
        // Metric 1: summary with aggregation_temporality=DELTA (must NOT be skipped; summaries
        // have no temporality in OTLP / Go Prometheus).
        let res_fields = Fields::from(vec![
            Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
        ]);
        let res_struct = StructArray::new(
            res_fields.clone(),
            vec![Arc::new(UInt16Array::from(vec![0u16, 0])) as ArrayRef],
            None,
        );
        let metrics = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("resource", DataType::Struct(res_fields), false),
                Field::new("name", DataType::Utf8, false),
                Field::new("aggregation_temporality", DataType::Int32, true),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16, 1])),
                Arc::new(res_struct),
                Arc::new(StringArray::from(vec!["requests_total", "latency_seconds"])),
                Arc::new(Int32Array::from(vec![Some(2), Some(1)])),
            ],
        )
        .unwrap();

        let number_dp = simple_dp(&[0], &[0], &[1_000_000_000], &[7.0]);

        // Row 0 (ts=2000): null count/sum, null quantile list entry -> 0.0 / 0.0, 0 quantiles.
        // Row 1 (ts=3000): valid count/sum, null struct item -> (0, 0.0) and (0.5, null) -> (0.5, 0.0).
        // Row 2 (ts=3500): same attrs as row 1 (coalesces!) with (null, 1.5) -> (0, 1.5).
        // Row 3 (ts=4000): scrape.rs-style stale marker with null count/sum and NO_RECORDED_VALUE flag.
        let q_list = build_quantile_list(&[
            None,
            Some(&[None, Some((Some(0.5), None))]),
            Some(&[Some((None, Some(1.5)))]),
            Some(&[Some((Some(0.99), Some(9.0)))]),
        ]);
        let summary_dp = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new(
                    "time_unix_nano",
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                    false,
                ),
                Field::new("count", DataType::UInt64, true),
                Field::new("sum", DataType::Float64, true),
                Field::new("quantile", q_list.data_type().clone(), true),
                Field::new("flags", DataType::UInt32, false),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32, 1, 2, 3])),
                Arc::new(UInt16Array::from(vec![1u16, 1, 1, 1])),
                Arc::new(
                    TimestampNanosecondArray::from(vec![
                        2_000_000_000i64,
                        3_000_000_000,
                        3_500_000_000,
                        4_000_000_000,
                    ])
                    .with_timezone("UTC"),
                ),
                Arc::new(UInt64Array::from(vec![None, Some(5u64), Some(6u64), None])),
                Arc::new(Float64Array::from(vec![None, Some(2.5), Some(3.5), None])),
                Arc::new(q_list),
                Arc::new(UInt32Array::from(vec![
                    0u32,
                    0,
                    0,
                    DATA_POINT_FLAG_NO_RECORDED_VALUE,
                ])),
            ],
        )
        .unwrap();

        // Dict-encoded SummaryDpAttrs with a stripped replica label.
        let key_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8, 1, 0, 0, 1]),
            Arc::new(StringArray::from(vec!["replica", "route"])),
        )
        .unwrap();
        let summary_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("key", key_dict.data_type().clone(), false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32, 0, 1, 2, 3])),
                Arc::new(key_dict),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR; 5])),
                Arc::new(StringArray::from(vec![
                    Some("r1"),
                    Some("/a"),
                    Some("r2"),
                    Some("r2"),
                    Some("/b"),
                ])),
            ],
        )
        .unwrap();

        let ingest = IngestConfig::default()
            .with_replica_labels(["replica"])
            .unwrap();
        let cfg = OtapConfig::default().with_ingest(ingest).unwrap();
        let otap = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, metrics)
            .with_table(OtapPayloadType::NumberDataPoints, number_dp)
            .with_table(OtapPayloadType::SummaryDataPoints, summary_dp)
            .with_table(OtapPayloadType::SummaryDpAttrs, summary_attrs);

        let (out, stats) = OtapNormalizer::new(cfg).normalize(&otap).unwrap();
        // 1 number sample + row0 (2) + coalesced rows 1+2 (2+2 sum/count, 2 q=0, 1 q=0.5 = 7) + row3 (3) = 13 samples across 10 series.
        assert_eq!(stats.skipped_summaries, 0);
        assert_eq!(stats.skipped_delta_samples, 0);
        assert_eq!(stats.written_samples, 13);
        assert_eq!(stats.series, 10);

        let hot_labels = validate_schema(out.batch.schema().as_ref()).unwrap();
        let names = out.batch.column(0).as_string_view();
        let samples = out.batch.column(5).as_list::<i32>();
        let inner = samples.values().as_struct();
        let ts = inner.column(0).as_primitive::<TimestampMillisecondType>();
        let vals = inner.column(1).as_primitive::<Float64Type>();
        let offsets = samples.value_offsets();

        let mut rows = Vec::new();
        for r in 0..out.batch.num_rows() {
            let lbls = decode_labels(&out.batch, &hot_labels, r);
            assert!(!lbls.contains_key("replica"));
            for idx in (offsets[r] as usize)..(offsets[r + 1] as usize) {
                rows.push((
                    names.value(r).to_owned(),
                    lbls.clone(),
                    ts.value(idx),
                    vals.value(idx),
                ));
            }
        }

        // Row 0 (ts=2000): null count/sum -> 0.0 / 0.0 with route=/a.
        assert!(rows.iter().any(|(n, l, t, v)| n == "latency_seconds_sum"
            && l.get("route").map(String::as_str) == Some("/a")
            && *t == 2000
            && *v == 0.0));
        assert!(rows.iter().any(|(n, l, t, v)| n == "latency_seconds_count"
            && l.get("route").map(String::as_str) == Some("/a")
            && *t == 2000
            && *v == 0.0));
        // Rows 1+2 (ts=3000, 3500): null struct item -> (0, 0.0); (0.5, null) -> (0.5, 0.0); (null, 1.5) -> (0, 1.5).
        assert!(rows.iter().any(|(n, l, t, v)| n == "latency_seconds"
            && l.get("quantile").map(String::as_str) == Some("0")
            && *t == 3000
            && *v == 0.0));
        assert!(rows.iter().any(|(n, l, t, v)| n == "latency_seconds"
            && l.get("quantile").map(String::as_str) == Some("0.5")
            && *t == 3000
            && *v == 0.0));
        assert!(rows.iter().any(|(n, l, t, v)| n == "latency_seconds"
            && l.get("quantile").map(String::as_str) == Some("0")
            && *t == 3500
            && *v == 1.5));
        // Row 2 (ts=4000): NO_RECORDED_VALUE -> STALE_NAN on _sum, _count, and quantile="0.99".
        for target_name in [
            "latency_seconds_sum",
            "latency_seconds_count",
            "latency_seconds",
        ] {
            assert!(
                rows.iter().any(|(n, l, t, v)| n == target_name
                    && l.get("route").map(String::as_str) == Some("/b")
                    && *t == 4000
                    && is_stale_nan(*v)),
                "expected stale sample for {target_name}"
            );
        }
    }

    #[test]
    fn validates_summary_tables_and_enforces_summary_limits() {
        use arrow_array::UInt64Array;

        let metrics = simple_metrics(&["rpc_latency"]);
        let mut norm = OtapNormalizer::default();

        // 1. Missing parent_id column.
        let no_pid = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "count",
                DataType::UInt64,
                false,
            )])),
            vec![Arc::new(UInt64Array::from(vec![1u64]))],
        )
        .unwrap();
        let err = norm
            .normalize(
                &OtapMetricBatch::default()
                    .with_table(OtapPayloadType::UnivariateMetrics, metrics.clone())
                    .with_table(OtapPayloadType::SummaryDataPoints, no_pid),
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::InvalidRequest(_)));

        // 2. Unknown parent_id.
        let bad_pid = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
            ])),
            vec![Arc::new(UInt16Array::from(vec![99u16]))],
        )
        .unwrap();
        let err = norm
            .normalize(
                &OtapMetricBatch::default()
                    .with_table(OtapPayloadType::UnivariateMetrics, metrics.clone())
                    .with_table(OtapPayloadType::SummaryDataPoints, bad_pid),
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::InvalidRequest(_)));

        // 3. SummaryDpAttrs present without SummaryDataPoints.id.
        let no_id = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
            ])),
            vec![Arc::new(UInt16Array::from(vec![0u16]))],
        )
        .unwrap();
        let attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32])),
                Arc::new(StringArray::from(vec!["k"])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR])),
                Arc::new(StringArray::from(vec![Some("v")])),
            ],
        )
        .unwrap();
        let err = norm
            .normalize(
                &OtapMetricBatch::default()
                    .with_table(OtapPayloadType::UnivariateMetrics, metrics.clone())
                    .with_table(OtapPayloadType::SummaryDataPoints, no_id)
                    .with_table(OtapPayloadType::SummaryDpAttrs, attrs.clone()),
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::InvalidRequest(_)));

        // 4. Duplicate SummaryDataPoints.id.
        let dup_id = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![5u32, 5])),
                Arc::new(UInt16Array::from(vec![0u16, 0])),
            ],
        )
        .unwrap();
        let err = norm
            .normalize(
                &OtapMetricBatch::default()
                    .with_table(OtapPayloadType::UnivariateMetrics, metrics.clone())
                    .with_table(OtapPayloadType::SummaryDataPoints, dup_id),
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::InvalidRequest(_)));

        // 5. Wrong column types (`count`, `sum`, `flags`, `quantile`).
        let bad_count = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("count", DataType::Int64, false),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(Int64Array::from(vec![1i64])),
            ],
        )
        .unwrap();
        assert!(matches!(
            norm.normalize(
                &OtapMetricBatch::default()
                    .with_table(OtapPayloadType::UnivariateMetrics, metrics.clone())
                    .with_table(OtapPayloadType::SummaryDataPoints, bad_count),
            ),
            Err(IngestError::InvalidRequest(_))
        ));

        let bad_quantile = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("quantile", DataType::Float64, false),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(Float64Array::from(vec![0.5])),
            ],
        )
        .unwrap();
        assert!(matches!(
            norm.normalize(
                &OtapMetricBatch::default()
                    .with_table(OtapPayloadType::UnivariateMetrics, metrics.clone())
                    .with_table(OtapPayloadType::SummaryDataPoints, bad_quantile),
            ),
            Err(IngestError::InvalidRequest(_))
        ));

        // 6. `max_samples_per_batch` bounds quantile fan-out (`2 + 3 = 5` samples > limit 4).
        let q_list = build_quantile_list(&[Some(&[
            Some((Some(0.5), Some(1.0))),
            Some((Some(0.9), Some(2.0))),
            Some((Some(0.99), Some(3.0))),
        ])]);
        let fanout_dp = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("quantile", q_list.data_type().clone(), false),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32])),
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(q_list),
            ],
        )
        .unwrap();
        let fanout_batch = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, metrics.clone())
            .with_table(OtapPayloadType::SummaryDataPoints, fanout_dp)
            .with_table(OtapPayloadType::SummaryDpAttrs, attrs);
        let limited_samples = OtapConfig::default().with_max_samples_per_batch(4).unwrap();
        assert!(matches!(
            OtapNormalizer::new(limited_samples).normalize(&fanout_batch),
            Err(IngestError::PayloadTooLarge { limit: 4 })
        ));

        // 7. `max_labels_per_series = 1`: base has 1 label (`k=v`), adding `quantile` hits 2 > 1.
        let limited_labels = OtapConfig::default().with_max_labels_per_series(1).unwrap();
        assert!(matches!(
            OtapNormalizer::new(limited_labels).normalize(&fanout_batch),
            Err(IngestError::PayloadTooLarge { limit: 1 })
        ));

        // 8. `max_labels_per_series = 1` succeeds when `quantile` overwrites an existing `quantile` attr.
        let q_attr = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32])),
                Arc::new(StringArray::from(vec!["quantile"])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR])),
                Arc::new(StringArray::from(vec![Some("old")])),
            ],
        )
        .unwrap();
        let overwrite_batch = fanout_batch
            .clone()
            .with_table(OtapPayloadType::SummaryDpAttrs, q_attr);
        let limited_labels_ok = OtapConfig::default().with_max_labels_per_series(1).unwrap();
        let (_, stats) = OtapNormalizer::new(limited_labels_ok)
            .normalize(&overwrite_batch)
            .unwrap();
        assert_eq!(stats.written_samples, 5);
        assert_eq!(stats.skipped_summaries, 0);

        // 9. `max_expanded_label_bytes` enforced across summary series.
        let limited_bytes = OtapConfig::default()
            .with_max_expanded_label_bytes(20)
            .unwrap();
        assert!(matches!(
            OtapNormalizer::new(limited_bytes).normalize(&fanout_batch),
            Err(IngestError::PayloadTooLarge { limit: 20 })
        ));

        // 10. `max_total_labels_per_batch` enforced across summary series (`1 + 1 + 2 + 2 + 2 = 8 > 7`).
        let limited_total_labels = OtapConfig::default()
            .with_max_total_labels_per_batch(7)
            .unwrap();
        assert!(matches!(
            OtapNormalizer::new(limited_total_labels).normalize(&fanout_batch),
            Err(IngestError::PayloadTooLarge { limit: 7 })
        ));
        let exact_total_labels = OtapConfig::default()
            .with_max_total_labels_per_batch(8)
            .unwrap();
        assert!(
            OtapNormalizer::new(exact_total_labels)
                .normalize(&fanout_batch)
                .is_ok()
        );

        // 11. `max_labels_per_series` enforced on base labels even with zero quantiles (`2 > 1`).
        let two_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32, 0])),
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR; 2])),
                Arc::new(StringArray::from(vec![Some("1"), Some("2")])),
            ],
        )
        .unwrap();
        let zero_q_dp = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32])),
                Arc::new(UInt16Array::from(vec![0u16])),
            ],
        )
        .unwrap();
        let zero_q_batch = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, metrics.clone())
            .with_table(OtapPayloadType::SummaryDataPoints, zero_q_dp)
            .with_table(OtapPayloadType::SummaryDpAttrs, two_attrs);
        let base_label_cap = OtapConfig::default().with_max_labels_per_series(1).unwrap();
        assert!(matches!(
            OtapNormalizer::new(base_label_cap).normalize(&zero_q_batch),
            Err(IngestError::PayloadTooLarge { limit: 1 })
        ));

        // 12. Combined `NumberDataPoints` (3) + `SummaryDataPoints` (5) share `max_samples_per_batch`
        //     and fail upfront when combined total (8) exceeds limit (7) even though each fits alone.
        let number_dp = simple_dp(
            &[0, 1, 2],
            &[0, 0, 0],
            &[1_000_000_000, 2_000_000_000, 3_000_000_000],
            &[1.0, 2.0, 3.0],
        );
        let combined_batch = fanout_batch
            .clone()
            .with_table(OtapPayloadType::NumberDataPoints, number_dp);
        let combined_limit = OtapConfig::default().with_max_samples_per_batch(7).unwrap();
        assert!(matches!(
            OtapNormalizer::new(combined_limit).normalize(&combined_batch),
            Err(IngestError::PayloadTooLarge { limit: 7 })
        ));
        let combined_exact = OtapConfig::default().with_max_samples_per_batch(8).unwrap();
        assert!(
            OtapNormalizer::new(combined_exact)
                .normalize(&combined_batch)
                .is_ok()
        );

        // 13. `replica_labels = ["quantile"]` strips `quantile` from summary quantile series.
        let strip_ingest = IngestConfig::default()
            .with_replica_labels(["quantile"])
            .unwrap();
        let strip_cfg = OtapConfig::default().with_ingest(strip_ingest).unwrap();
        let (stripped_out, stripped_stats) = OtapNormalizer::new(strip_cfg)
            .normalize(&fanout_batch)
            .unwrap();
        assert_eq!(stripped_stats.skipped_summaries, 0);
        // `_sum`, `_count`, and all 3 quantiles collapsed into 1 bare `rpc_latency` row (same ts=0).
        assert_eq!(stripped_out.batch.num_rows(), 3);
        let hot_labels = validate_schema(stripped_out.batch.schema().as_ref()).unwrap();
        for r in 0..stripped_out.batch.num_rows() {
            assert!(!decode_labels(&stripped_out.batch, &hot_labels, r).contains_key("quantile"));
        }

        // 14. Multi-timestamp summary coalescing keeps row count equal to distinct output series
        //     and charges label limits per series rather than per timestamp.
        let multi_q = build_quantile_list(&[
            Some(&[
                Some((Some(0.5), Some(1.0))),
                Some((Some(0.9), Some(2.0))),
                Some((Some(0.99), Some(3.0))),
            ]),
            Some(&[
                Some((Some(0.5), Some(1.5))),
                Some((Some(0.9), Some(2.5))),
                Some((Some(0.99), Some(3.5))),
            ]),
            Some(&[
                Some((Some(0.5), Some(2.0))),
                Some((Some(0.9), Some(3.0))),
                Some((Some(0.99), Some(4.0))),
            ]),
        ]);
        let multi_dp = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new(
                    "time_unix_nano",
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                    false,
                ),
                Field::new("count", DataType::UInt64, false),
                Field::new("sum", DataType::Float64, false),
                Field::new("quantile", multi_q.data_type().clone(), false),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16, 0, 0])),
                Arc::new(
                    TimestampNanosecondArray::from(vec![
                        1_000_000_000i64,
                        2_000_000_000,
                        3_000_000_000,
                    ])
                    .with_timezone("UTC"),
                ),
                Arc::new(UInt64Array::from(vec![10u64, 20, 30])),
                Arc::new(Float64Array::from(vec![5.0, 10.0, 15.0])),
                Arc::new(multi_q),
            ],
        )
        .unwrap();
        let multi_batch = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, metrics)
            .with_table(OtapPayloadType::SummaryDataPoints, multi_dp);
        // 3 timestamps x 5 output series = 15 samples coalesced into 5 rows, 3 total quantile labels.
        let coalesced_cfg = OtapConfig::default()
            .with_max_total_labels_per_batch(3)
            .unwrap();
        let (multi_out, multi_stats) = OtapNormalizer::new(coalesced_cfg)
            .normalize(&multi_batch)
            .unwrap();
        assert_eq!(multi_out.batch.num_rows(), 5);
        assert_eq!(multi_stats.series, 5);
        assert_eq!(multi_stats.written_samples, 15);
        assert_eq!(multi_stats.skipped_summaries, 0);
    }

    #[test]
    fn unnamed_scope_with_attributes_keeps_reserved_scope_labels_of_data_points() {
        let scope_fields = Fields::from(vec![
            Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
        ]);
        let metrics = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("scope", DataType::Struct(scope_fields.clone()), false),
                Field::new("name", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16, 1])),
                Arc::new(StructArray::new(
                    scope_fields,
                    vec![Arc::new(UInt16Array::from(vec![0u16, 0])) as ArrayRef],
                    None,
                )),
                Arc::new(StringArray::from(vec!["queue_size", "latency"])),
            ],
        )
        .unwrap();
        let attrs = |pid_type: DataType, rows: &[(&str, &str)]| {
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("parent_id", pid_type.clone(), false).with_metadata(plain_meta()),
                    Field::new("key", DataType::Utf8, false),
                    Field::new("type", DataType::UInt8, false),
                    Field::new("str", DataType::Utf8, true),
                ])),
                vec![
                    if pid_type == DataType::UInt16 {
                        Arc::new(UInt16Array::from(vec![0u16; rows.len()])) as ArrayRef
                    } else {
                        Arc::new(UInt32Array::from(vec![0u32; rows.len()]))
                    },
                    Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
                    Arc::new(UInt8Array::from(vec![ATTR_TYPE_STR; rows.len()])),
                    Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                ],
            )
            .unwrap()
        };
        let dp_attrs = attrs(
            DataType::UInt32,
            &[
                ("otel_scope_name", "dp"),
                ("otel_scope_schema_url", "dp"),
                ("otel_scope_version", "dp"),
            ],
        );
        let q_list = build_quantile_list(&[Some(&[Some((Some(0.5), Some(1.0)))])]);
        let summary_dp = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, false).with_metadata(plain_meta()),
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("quantile", q_list.data_type().clone(), false),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32])),
                Arc::new(UInt16Array::from(vec![1u16])),
                Arc::new(q_list),
            ],
        )
        .unwrap();
        let otap = OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, metrics)
            .with_table(
                OtapPayloadType::ScopeAttrs,
                attrs(DataType::UInt16, &[("team", "core")]),
            )
            .with_table(
                OtapPayloadType::NumberDataPoints,
                simple_dp(&[0], &[0], &[1_000_000_000], &[1.0]),
            )
            .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs.clone())
            .with_table(OtapPayloadType::SummaryDataPoints, summary_dp)
            .with_table(OtapPayloadType::SummaryDpAttrs, dp_attrs);

        let cfg = OtapConfig::default().with_promote_scope_metadata(true);
        let (out, _) = OtapNormalizer::new(cfg).normalize(&otap).unwrap();
        // The gauge, `latency_sum`, `latency_count` and `latency{quantile="0.5"}`.
        assert_eq!(out.batch.num_rows(), 4);
        let hot_labels = validate_schema(out.batch.schema().as_ref()).unwrap();
        for row in 0..4 {
            let labels = decode_labels(&out.batch, &hot_labels, row);
            for (name, want) in [
                ("otel_scope_name", "dp"),
                ("otel_scope_schema_url", "dp"),
                ("otel_scope_version", "dp"),
                ("otel_scope_team", "core"),
            ] {
                assert_eq!(
                    labels.get(name).map(String::as_str),
                    Some(want),
                    "label {name} of row {row}"
                );
            }
        }
    }

    /// Batch of one summary metric `m` without attributes, one point per timestamp.
    fn summary_batch(ts_ms: &[i64], q_list: arrow_array::ListArray) -> OtapMetricBatch {
        let summary_dp = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain_meta()),
                Field::new("time_unix_nano", DataType::Int64, false),
                Field::new("quantile", q_list.data_type().clone(), true),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16; ts_ms.len()])),
                Arc::new(Int64Array::from_iter_values(
                    ts_ms.iter().map(|t| t * 1_000_000),
                )),
                Arc::new(q_list),
            ],
        )
        .unwrap();
        OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, simple_metrics(&["m"]))
            .with_table(OtapPayloadType::SummaryDataPoints, summary_dp)
    }

    /// Samples of the quantile series of [`summary_batch`], one entry per output row, sorted by
    /// quantile label because the output is sorted by series id.
    fn quantile_rows(batch: &RecordBatch) -> Vec<(String, Vec<(i64, f64)>)> {
        let hot_labels = validate_schema(batch.schema().as_ref()).unwrap();
        let names = batch.column(0).as_string_view();
        let samples = batch.column(5).as_list::<i32>();
        let mut rows: Vec<_> = (0..batch.num_rows())
            .filter(|&row| names.value(row) == "m")
            .map(|row| {
                let points = samples.value(row);
                let points = points.as_struct();
                let ts = points.column(0).as_primitive::<TimestampMillisecondType>();
                let vals = points.column(1).as_primitive::<Float64Type>();
                let quantile = decode_labels(batch, &hot_labels, row)["quantile"].clone();
                let points = (0..ts.len()).map(|i| (ts.value(i), vals.value(i)));
                (quantile, points.collect())
            })
            .collect();
        rows.sort_by(|a: &(String, Vec<_>), b| a.0.cmp(&b.0));
        rows
    }

    #[test]
    fn coalesces_more_than_16_quantiles_across_timestamps() {
        // 16 quantiles are searched linearly, more go through the `HashMap`.
        let first: Vec<QuantileEntry> = (0..20u32)
            .map(|i| Some((Some(f64::from(i) / 32.0), Some(f64::from(i)))))
            .collect();
        // Reverse order, so that a position in the list does not identify the quantile, plus one
        // quantile that the first point does not have.
        let mut second: Vec<QuantileEntry> = (0..20u32)
            .rev()
            .map(|i| Some((Some(f64::from(i) / 32.0), Some(f64::from(100 + i)))))
            .collect();
        second.push(Some((Some(1.0), Some(200.0))));

        let q_list = build_quantile_list(&[Some(&first), Some(&second)]);
        let otap = summary_batch(&[1_000, 2_000], q_list);
        let (out, stats) = OtapNormalizer::default().normalize(&otap).unwrap();

        let mut want: Vec<(String, Vec<(i64, f64)>)> = (0..20u32)
            .map(|i| {
                (
                    (f64::from(i) / 32.0).to_string(),
                    vec![(1_000, f64::from(i)), (2_000, f64::from(100 + i))],
                )
            })
            .collect();
        want.push(("1".to_owned(), vec![(2_000, 200.0)]));
        assert_eq!(quantile_rows(&out.batch), want);
        // `_sum` and `_count` add 2 series with 2 samples each.
        assert_eq!(stats.series, 23);
        assert_eq!(stats.written_samples, 45);
    }

    #[test]
    fn nan_quantiles_with_different_bits_share_one_series() {
        let nan = |bits: u64| {
            let q = f64::from_bits(bits);
            assert!(q.is_nan());
            q
        };
        let q_list = build_quantile_list(&[
            Some(&[Some((Some(nan(0x7ff8_0000_0000_0000)), Some(1.0)))]),
            Some(&[Some((Some(nan(0x7ff8_0000_0000_0001)), Some(2.0)))]),
            Some(&[Some((Some(nan(0xfff8_0000_0000_0000)), Some(3.0)))]),
        ]);
        let otap = summary_batch(&[1_000, 2_000, 3_000], q_list);
        let (out, _) = OtapNormalizer::default().normalize(&otap).unwrap();
        assert_eq!(
            quantile_rows(&out.batch),
            [(
                "NaN".to_owned(),
                vec![(1_000, 1.0), (2_000, 2.0), (3_000, 3.0)]
            )]
        );
    }

    #[test]
    fn sample_limit_counts_quantiles_next_to_a_null_quantile_list() {
        let three: &[QuantileEntry] = &[
            Some((Some(0.5), Some(1.0))),
            Some((Some(0.9), Some(2.0))),
            Some((Some(0.99), Some(3.0))),
        ];
        // `_sum` and `_count` of 3 points, and 3 quantiles for each of the 2 valid lists.
        // The null list still has 3 elements behind it, which must not be counted.
        let nulls = build_quantile_list(&[Some(three), None, Some(three)])
            .nulls()
            .cloned();
        let (field, offsets, values, _) = build_quantile_list(&[Some(three); 3]).into_parts();
        let q_list = arrow_array::ListArray::new(field, offsets, values, nulls);
        let otap = summary_batch(&[1_000, 2_000, 3_000], q_list);
        let normalize = |limit| {
            let cfg = OtapConfig::default()
                .with_max_samples_per_batch(limit)
                .unwrap();
            OtapNormalizer::new(cfg).normalize(&otap)
        };
        assert!(matches!(
            normalize(11),
            Err(IngestError::PayloadTooLarge { limit: 11 })
        ));
        let (_, stats) = normalize(12).unwrap();
        assert_eq!(stats.written_samples, 12);
    }

    #[test]
    fn formats_go_quantile_f64_with_round_to_even_ties() {
        let fmt = |v: f64| {
            let mut s = String::new();
            write_go_quantile_f64(&mut s, v);
            s
        };
        assert_eq!(fmt(0.0), "0");
        assert_eq!(fmt(-0.0), "-0");
        assert_eq!(fmt(0.5), "0.5");
        assert_eq!(fmt(1e-7), "0.0000001");
        assert_eq!(fmt(f64::NAN), "NaN");
        assert_eq!(fmt(f64::INFINITY), "+Inf");
        assert_eq!(fmt(f64::NEG_INFINITY), "-Inf");
        // Exact shortest-decimal midpoint: Go breaks ties to even.
        assert_eq!(
            fmt(f64::from_bits(0x3fe0_0010_0000_0000)),
            "0.5000076293945312"
        );
        assert_eq!(
            fmt(f64::from_bits(0xbfe0_0010_0000_0000)),
            "-0.5000076293945312"
        );
        // `2^-24`: the even neighbor (`...062`) is a different float, so Go keeps the odd digit.
        assert_eq!(
            fmt(f64::from_bits(0x3e70_0000_0000_0000)),
            "0.00000005960464477539063"
        );
    }
}
