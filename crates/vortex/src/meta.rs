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

//! Encoding, decoding, derivation, and validation of [`FileMeta`] in `.vortex` file footers.

use std::collections::{BTreeMap, HashSet};

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType};
use arrow_array::{Array, RecordBatch};
use prometheus_schema::{
    COL_LABELS, COL_MAX_TS, COL_MIN_TS, COL_NAME, COL_SAMPLES, ColumnBounds, Error as SchemaError,
    FileMeta, LAYOUT_CHUNK_HOT_VARIANT_V1, META_FILE_META, META_HOT_LABELS, META_LAYOUT,
    META_SCHEMA_VERSION, SCHEMA_VERSION, validate_schema,
};
use serde::{Deserialize, Serialize};
use vortex::array::dtype::FieldPath;
use vortex::array::scalar::{PValue, ScalarValue};
use vortex::array::stats::{Precision, Stat};
use vortex::buffer::ByteBuffer;
use vortex::file::VortexFile;

use crate::Result;

/// Version of the JSON payload stored in the [`META_FILE_META`] Vortex footer segment.
pub(crate) const FILE_META_FORMAT_VERSION: u32 = 1;

#[derive(Debug, Deserialize)]
struct FooterFileMetaVersion {
    version: u32,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FooterColumnBounds {
    min: String,
    max: String,
}

/// [`FileMeta`] fields that the rest of the Vortex footer cannot provide.
///
/// `row_count` comes from the Vortex footer, `min_ts` / `max_ts` from its exact file statistics, and
/// `schema_version` / `layout` / `hot_labels` from their own metadata segments. `hot_label_bounds`
/// stays here because Vortex records no file statistics for the Variant `labels` column.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FooterFileMeta {
    version: u32,
    sample_count: u64,
    metric_names: Vec<String>,
    hot_label_bounds: BTreeMap<String, FooterColumnBounds>,
    parents: Vec<String>,
}

/// Validates structural invariants of `meta` (independent of any Arrow batch or Vortex file).
pub(crate) fn validate_file_meta_invariants(meta: &FileMeta) -> Result<()> {
    if meta.schema_version.is_empty() {
        return Err(SchemaError::InvalidSchema(
            "FileMeta `schema_version` must not be empty".to_owned(),
        )
        .into());
    }
    if meta.layout.is_empty() {
        return Err(
            SchemaError::InvalidSchema("FileMeta `layout` must not be empty".to_owned()).into(),
        );
    }

    let mut seen_hot = HashSet::with_capacity(meta.hot_labels.len());
    for label in &meta.hot_labels {
        if label.is_empty() || label == COL_NAME {
            return Err(SchemaError::InvalidSchema(format!(
                "FileMeta contains invalid hot label `{label}`"
            ))
            .into());
        }
        // `prom.hot_labels` is comma-separated, so such a name would read back as several labels.
        if label.contains(',') {
            return Err(SchemaError::InvalidSchema(format!(
                "hot label `{label}` must not contain a comma"
            ))
            .into());
        }
        if !seen_hot.insert(label.as_str()) {
            return Err(SchemaError::InvalidSchema(format!(
                "FileMeta contains duplicate hot label `{label}`"
            ))
            .into());
        }
    }

    validate_parents(&meta.parents)?;

    if meta.row_count == 0 {
        if meta.sample_count != 0
            || meta.min_ts != 0
            || meta.max_ts != 0
            || !meta.metric_names.is_empty()
            || !meta.hot_label_bounds.is_empty()
        {
            return Err(SchemaError::InvalidSchema(
                "0-row FileMeta must have zero sample_count/min_ts/max_ts and empty metric_names/hot_label_bounds"
                    .to_owned(),
            )
            .into());
        }
        return Ok(());
    }

    if meta.min_ts > meta.max_ts {
        return Err(SchemaError::InvalidSchema(format!(
            "FileMeta `min_ts` ({}) exceeds `max_ts` ({})",
            meta.min_ts, meta.max_ts
        ))
        .into());
    }
    if meta.sample_count < meta.row_count {
        return Err(SchemaError::InvalidSchema(format!(
            "FileMeta `sample_count` ({}) is smaller than `row_count` ({})",
            meta.sample_count, meta.row_count
        ))
        .into());
    }
    if meta.metric_names.is_empty() {
        return Err(SchemaError::InvalidSchema(
            "non-empty FileMeta must list at least one metric name".to_owned(),
        )
        .into());
    }
    for (idx, name) in meta.metric_names.iter().enumerate() {
        if name.is_empty() {
            return Err(SchemaError::InvalidSchema(
                "FileMeta `metric_names` must not contain empty names".to_owned(),
            )
            .into());
        }
        if idx > 0 && meta.metric_names[idx - 1] >= *name {
            return Err(SchemaError::InvalidSchema(
                "FileMeta `metric_names` must be strictly sorted and unique".to_owned(),
            )
            .into());
        }
    }
    for (label, bounds) in &meta.hot_label_bounds {
        if !seen_hot.contains(label.as_str()) {
            return Err(SchemaError::InvalidSchema(format!(
                "FileMeta `hot_label_bounds` key `{label}` is not in `hot_labels`"
            ))
            .into());
        }
        if bounds.min.is_empty() || bounds.min > bounds.max {
            return Err(SchemaError::InvalidSchema(format!(
                "FileMeta `hot_label_bounds` for `{label}` has invalid bounds [{:?}, {:?}]",
                bounds.min, bounds.max
            ))
            .into());
        }
    }

    Ok(())
}

fn validate_parents(parents: &[String]) -> Result<()> {
    let mut seen_parents = HashSet::with_capacity(parents.len());
    for parent in parents {
        if parent.is_empty() {
            return Err(SchemaError::InvalidSchema(
                "FileMeta `parents` entries must not be empty".to_owned(),
            )
            .into());
        }
        if !seen_parents.insert(parent.as_str()) {
            return Err(SchemaError::InvalidSchema(format!(
                "FileMeta `parents` contains duplicate entry `{parent}`"
            ))
            .into());
        }
    }
    Ok(())
}

/// Validates `meta` against every batch-derived field of `batch` (including `min_ts`, `max_ts`,
/// `row_count`, `sample_count`, `metric_names`, `hot_label_bounds`, `schema_version`, `layout`,
/// and `hot_labels`), then encodes the fields stored in the [`META_FILE_META`] footer segment.
pub(crate) fn encode_file_meta(meta: &FileMeta, batch: &RecordBatch) -> Result<ByteBuffer> {
    validate_file_meta_invariants(meta)?;
    let derived = file_meta_from_batch(batch)?;
    check_matches_derived(meta, &derived)?;
    encode_validated_file_meta(meta)
}

/// Validates structural invariants of `meta` (already freshly derived from a batch) and encodes the
/// fields stored in the [`META_FILE_META`] footer segment.
pub(crate) fn encode_validated_file_meta(meta: &FileMeta) -> Result<ByteBuffer> {
    validate_file_meta_invariants(meta)?;

    let dto = FooterFileMeta {
        version: FILE_META_FORMAT_VERSION,
        sample_count: meta.sample_count,
        metric_names: meta.metric_names.clone(),
        hot_label_bounds: meta
            .hot_label_bounds
            .iter()
            .map(|(k, b)| {
                (
                    k.clone(),
                    FooterColumnBounds {
                        min: b.min.clone(),
                        max: b.max.clone(),
                    },
                )
            })
            .collect(),
        parents: meta.parents.clone(),
    };

    let json = serde_json::to_vec(&dto).map_err(|err| {
        SchemaError::InvalidData(format!("failed to encode `{META_FILE_META}` footer: {err}"))
    })?;
    Ok(ByteBuffer::copy_from(json))
}

fn check_matches_derived(meta: &FileMeta, derived: &FileMeta) -> Result<()> {
    if meta.row_count != derived.row_count {
        return Err(SchemaError::InvalidData(format!(
            "FileMeta `row_count` ({}) does not match batch row count ({})",
            meta.row_count, derived.row_count
        ))
        .into());
    }
    if meta.sample_count != derived.sample_count {
        return Err(SchemaError::InvalidData(format!(
            "FileMeta `sample_count` ({}) does not match batch sample count ({})",
            meta.sample_count, derived.sample_count
        ))
        .into());
    }
    if meta.min_ts != derived.min_ts || meta.max_ts != derived.max_ts {
        return Err(SchemaError::InvalidData(format!(
            "FileMeta time range [{}, {}] does not match batch time range [{}, {}]",
            meta.min_ts, meta.max_ts, derived.min_ts, derived.max_ts
        ))
        .into());
    }
    if meta.metric_names != derived.metric_names {
        return Err(SchemaError::InvalidData(
            "FileMeta `metric_names` does not match batch".to_owned(),
        )
        .into());
    }
    if meta.hot_label_bounds != derived.hot_label_bounds {
        return Err(SchemaError::InvalidData(
            "FileMeta `hot_label_bounds` does not match batch".to_owned(),
        )
        .into());
    }
    if meta.schema_version != derived.schema_version {
        return Err(SchemaError::InvalidSchema(format!(
            "FileMeta `schema_version` (`{}`) does not match schema (`{}`)",
            meta.schema_version, derived.schema_version
        ))
        .into());
    }
    if meta.layout != derived.layout {
        return Err(SchemaError::InvalidSchema(format!(
            "FileMeta `layout` (`{}`) does not match schema (`{}`)",
            meta.layout, derived.layout
        ))
        .into());
    }
    if meta.hot_labels != derived.hot_labels {
        return Err(SchemaError::InvalidSchema(format!(
            "FileMeta `hot_labels` ({:?}) does not match schema ({:?})",
            meta.hot_labels, derived.hot_labels
        ))
        .into());
    }
    Ok(())
}

/// Reads and validates [`FileMeta`] from the footer of `file` without scanning data blocks, setting
/// `size_bytes` from the caller-provided file length.
pub(crate) fn decode_file_meta(file: &VortexFile, size_bytes: u64) -> Result<FileMeta> {
    let dto = decode_footer_payload(file)?.ok_or_else(|| missing_segment(META_FILE_META))?;

    let row_count = file.row_count();
    // Vortex records no min/max for a file without rows; `FileMeta` uses 0 for both.
    let (min_ts, max_ts) = if row_count == 0 {
        (0, 0)
    } else {
        (
            exact_ts_stat(file, COL_MIN_TS, Stat::Min)?,
            exact_ts_stat(file, COL_MAX_TS, Stat::Max)?,
        )
    };
    let hot_labels_csv = text_segment(file, META_HOT_LABELS)?;
    let hot_labels = if hot_labels_csv.is_empty() {
        Vec::new()
    } else {
        hot_labels_csv.split(',').map(str::to_owned).collect()
    };

    let meta = FileMeta {
        min_ts,
        max_ts,
        row_count,
        sample_count: dto.sample_count,
        size_bytes,
        metric_names: dto.metric_names,
        hot_label_bounds: dto
            .hot_label_bounds
            .into_iter()
            .map(|(k, b)| {
                (
                    k,
                    ColumnBounds {
                        min: b.min,
                        max: b.max,
                    },
                )
            })
            .collect(),
        schema_version: text_segment(file, META_SCHEMA_VERSION)?.to_owned(),
        layout: text_segment(file, META_LAYOUT)?.to_owned(),
        hot_labels,
        parents: dto.parents,
    };

    validate_file_meta_invariants(&meta)?;
    Ok(meta)
}

/// Reads the `parents` recorded in the footer of a merge input.
///
/// Returns an empty list when `file` has no [`META_FILE_META`] segment: such a file recorded no
/// lineage to inherit.
pub(crate) fn decode_parents(file: &VortexFile) -> Result<Vec<String>> {
    let Some(dto) = decode_footer_payload(file)? else {
        return Ok(Vec::new());
    };
    validate_parents(&dto.parents)?;
    Ok(dto.parents)
}

fn decode_footer_payload(file: &VortexFile) -> Result<Option<FooterFileMeta>> {
    let Some(raw) = file.metadata_segment(META_FILE_META) else {
        return Ok(None);
    };

    // Check format version before strict `deny_unknown_fields` deserialization so future format
    // versions report a clear unsupported-version error even if they add or remove fields.
    let header: FooterFileMetaVersion = serde_json::from_slice(raw.as_slice()).map_err(|err| {
        SchemaError::InvalidSchema(format!("invalid `{META_FILE_META}` footer metadata: {err}"))
    })?;
    if header.version != FILE_META_FORMAT_VERSION {
        return Err(SchemaError::InvalidSchema(format!(
            "unsupported `{META_FILE_META}` format version {}, expected {FILE_META_FORMAT_VERSION}",
            header.version
        ))
        .into());
    }

    let dto = serde_json::from_slice(raw.as_slice()).map_err(|err| {
        SchemaError::InvalidSchema(format!("invalid `{META_FILE_META}` footer metadata: {err}"))
    })?;
    Ok(Some(dto))
}

fn missing_segment(key: &str) -> SchemaError {
    SchemaError::InvalidSchema(format!(
        "vortex file missing required `{key}` footer metadata"
    ))
}

fn text_segment<'a>(file: &'a VortexFile, key: &str) -> Result<&'a str> {
    let raw = file
        .metadata_segment(key)
        .ok_or_else(|| missing_segment(key))?;
    let text = std::str::from_utf8(raw.as_slice()).map_err(|err| {
        SchemaError::InvalidSchema(format!("vortex metadata `{key}` is not valid UTF-8: {err}"))
    })?;
    Ok(text)
}

/// Returns the file-level `stat` of a millisecond timestamp column, rejecting missing or inexact
/// values because catalogs prune on them.
fn exact_ts_stat(file: &VortexFile, column: &str, stat: Stat) -> Result<i64> {
    let value = file
        .file_stats()
        .and_then(|stats| stats.get_by_path(&FieldPath::from_name(column)))
        .map(|(aggregates, _)| aggregates.to_stats_set().get(stat));
    match value {
        Some(Precision::Exact(ScalarValue::Primitive(PValue::I64(ts)))) => Ok(ts),
        _ => Err(SchemaError::InvalidSchema(format!(
            "vortex footer has no exact {stat} statistic for `{column}`"
        ))
        .into()),
    }
}

/// Derives [`FileMeta`] directly from a validated `chunk_hot_variant_v1` [`RecordBatch`] (used by
/// `write_batch_bytes` and `merge_disjoint` which accept raw Arrow batches without a [`PromBatch`]).
pub(crate) fn file_meta_from_batch(batch: &RecordBatch) -> Result<FileMeta> {
    let schema = batch.schema();
    let hot_labels = validate_schema(schema.as_ref())?;
    let schema_version = schema
        .metadata()
        .get(META_SCHEMA_VERSION)
        .cloned()
        .unwrap_or_else(|| SCHEMA_VERSION.to_owned());
    let layout = schema
        .metadata()
        .get(META_LAYOUT)
        .cloned()
        .unwrap_or_else(|| LAYOUT_CHUNK_HOT_VARIANT_V1.to_owned());

    let rows = batch.num_rows();
    if rows == 0 {
        return Ok(FileMeta {
            min_ts: 0,
            max_ts: 0,
            row_count: 0,
            sample_count: 0,
            size_bytes: 0,
            metric_names: Vec::new(),
            hot_label_bounds: BTreeMap::new(),
            schema_version,
            layout,
            hot_labels,
            parents: Vec::new(),
        });
    }

    let names = batch
        .column_by_name(COL_NAME)
        .ok_or_else(|| SchemaError::InvalidSchema(format!("missing `{COL_NAME}` column")))?
        .as_string_view_opt()
        .ok_or_else(|| SchemaError::InvalidSchema(format!("`{COL_NAME}` must be Utf8View")))?;
    let min_ts_col = batch
        .column_by_name(COL_MIN_TS)
        .ok_or_else(|| SchemaError::InvalidSchema(format!("missing `{COL_MIN_TS}` column")))?
        .as_primitive_opt::<TimestampMillisecondType>()
        .ok_or_else(|| {
            SchemaError::InvalidSchema(format!("`{COL_MIN_TS}` must be Timestamp(ms)"))
        })?;
    let max_ts_col = batch
        .column_by_name(COL_MAX_TS)
        .ok_or_else(|| SchemaError::InvalidSchema(format!("missing `{COL_MAX_TS}` column")))?
        .as_primitive_opt::<TimestampMillisecondType>()
        .ok_or_else(|| {
            SchemaError::InvalidSchema(format!("`{COL_MAX_TS}` must be Timestamp(ms)"))
        })?;
    let samples = batch
        .column_by_name(COL_SAMPLES)
        .ok_or_else(|| SchemaError::InvalidSchema(format!("missing `{COL_SAMPLES}` column")))?
        .as_list_opt::<i32>()
        .ok_or_else(|| SchemaError::InvalidSchema(format!("`{COL_SAMPLES}` must be List<i32>")))?;
    if names.null_count() > 0
        || min_ts_col.null_count() > 0
        || max_ts_col.null_count() > 0
        || samples.null_count() > 0
    {
        return Err(SchemaError::InvalidData(
            "batch contains unexpected nulls in non-nullable core columns".to_owned(),
        )
        .into());
    }
    let sample_struct = samples
        .values()
        .as_struct_opt()
        .ok_or_else(|| SchemaError::InvalidSchema("`samples.item` must be Struct".to_owned()))?;
    let sample_ts = sample_struct
        .column_by_name("timestamp")
        .ok_or_else(|| SchemaError::InvalidSchema("`samples.item` missing `timestamp`".to_owned()))?
        .as_primitive_opt::<TimestampMillisecondType>()
        .ok_or_else(|| {
            SchemaError::InvalidSchema("`samples.item.timestamp` must be Timestamp(ms)".to_owned())
        })?;
    let sample_vals = sample_struct
        .column_by_name("value")
        .ok_or_else(|| SchemaError::InvalidSchema("`samples.item` missing `value`".to_owned()))?
        .as_primitive_opt::<Float64Type>()
        .ok_or_else(|| {
            SchemaError::InvalidSchema("`samples.item.value` must be Float64".to_owned())
        })?;
    if sample_struct.null_count() > 0 || sample_ts.null_count() > 0 || sample_vals.null_count() > 0
    {
        return Err(SchemaError::InvalidData(
            "batch contains null sample structs or fields".to_owned(),
        )
        .into());
    }
    let offsets = samples.value_offsets();
    let sample_ts_values = sample_ts.values().as_ref();

    let mut file_min_ts = i64::MAX;
    let mut file_max_ts = i64::MIN;
    let mut metric_names: Vec<&str> = Vec::new();
    let mut names_sorted = true;
    for r in 0..rows {
        let start = offsets[r];
        let end = offsets[r + 1];
        if start < 0 || end <= start {
            return Err(SchemaError::InvalidData(format!(
                "batch row {r} has empty `samples` list"
            ))
            .into());
        }
        let rmin = min_ts_col.value(r);
        let rmax = max_ts_col.value(r);
        if rmin > rmax {
            return Err(SchemaError::InvalidData(format!(
                "batch row {r} has min_ts ({rmin}) > max_ts ({rmax})"
            ))
            .into());
        }
        let first_ts = sample_ts_values[start as usize];
        let last_ts = sample_ts_values[(end - 1) as usize];
        if rmin != first_ts || rmax != last_ts {
            return Err(SchemaError::InvalidData(format!(
                "batch row {r} min_ts/max_ts [{rmin}, {rmax}] does not match sample endpoints [{first_ts}, {last_ts}]"
            ))
            .into());
        }
        file_min_ts = file_min_ts.min(rmin);
        file_max_ts = file_max_ts.max(rmax);

        let name = names.value(r);
        if name.is_empty() {
            return Err(
                SchemaError::InvalidData(format!("batch row {r} has empty `{COL_NAME}`")).into(),
            );
        }
        match metric_names.last().copied() {
            Some(prev) if prev == name => {}
            Some(prev) if prev > name => {
                names_sorted = false;
                metric_names.push(name);
            }
            _ => metric_names.push(name),
        }
    }
    if !names_sorted {
        metric_names.sort_unstable();
        metric_names.dedup();
    }

    let mut hot_label_bounds = BTreeMap::new();
    if !hot_labels.is_empty() {
        let labels_struct = batch
            .column_by_name(COL_LABELS)
            .ok_or_else(|| SchemaError::InvalidSchema(format!("missing `{COL_LABELS}` column")))?
            .as_struct_opt()
            .ok_or_else(|| SchemaError::InvalidSchema(format!("`{COL_LABELS}` must be Struct")))?;
        if labels_struct.null_count() > 0 {
            return Err(SchemaError::InvalidData(format!(
                "batch contains unexpected nulls in `{COL_LABELS}`"
            ))
            .into());
        }
        let typed_struct = labels_struct
            .column_by_name("typed_value")
            .ok_or_else(|| {
                SchemaError::InvalidSchema(
                    "`labels` missing shredded `typed_value` struct".to_owned(),
                )
            })?
            .as_struct_opt()
            .ok_or_else(|| {
                SchemaError::InvalidSchema("`labels.typed_value` must be Struct".to_owned())
            })?;
        // Fail closed on null `typed_value`, null hot-label structs, or binary fallback values
        // (matching `BatchView::try_new` in `merge.rs`) so pruning bounds never drop unshredded
        // hot-label values.
        if typed_struct.null_count() > 0 {
            return Err(SchemaError::InvalidData(
                "`labels.typed_value` contains null rows".to_owned(),
            )
            .into());
        }
        for label in &hot_labels {
            let hot_struct = typed_struct
                .column_by_name(label)
                .ok_or_else(|| {
                    SchemaError::InvalidSchema(format!(
                        "`labels.typed_value` missing hot label `{label}`"
                    ))
                })?
                .as_struct_opt()
                .ok_or_else(|| {
                    SchemaError::InvalidSchema(format!("hot label `{label}` must be Struct"))
                })?;
            if hot_struct.null_count() > 0 {
                return Err(SchemaError::InvalidData(format!(
                    "hot label `{label}` struct contains null rows"
                ))
                .into());
            }
            if let Some(fallback) = hot_struct.column_by_name("value")
                && fallback.null_count() != fallback.len()
            {
                return Err(SchemaError::InvalidData(format!(
                    "hot label `{label}` has non-null binary fallback value"
                ))
                .into());
            }
            let sv = hot_struct
                .column_by_name("typed_value")
                .ok_or_else(|| {
                    SchemaError::InvalidSchema(format!("hot label `{label}` missing `typed_value`"))
                })?
                .as_string_view_opt()
                .ok_or_else(|| {
                    SchemaError::InvalidSchema(format!(
                        "hot label `{label}` `typed_value` must be Utf8View"
                    ))
                })?;
            let mut bounds: Option<ColumnBounds> = None;
            for r in 0..rows {
                if !sv.is_null(r) {
                    let v = sv.value(r);
                    if !v.is_empty() {
                        match &mut bounds {
                            Some(b) => b.observe(v),
                            None => bounds = Some(ColumnBounds::single(v)),
                        }
                    }
                }
            }
            if let Some(b) = bounds {
                hot_label_bounds.insert(label.clone(), b);
            }
        }
    }

    let sample_count = (offsets[rows] - offsets[0]) as u64;
    Ok(FileMeta {
        min_ts: file_min_ts,
        max_ts: file_max_ts,
        row_count: rows as u64,
        sample_count,
        size_bytes: 0,
        metric_names: metric_names.into_iter().map(str::to_owned).collect(),
        hot_label_bounds,
        schema_version,
        layout,
        hot_labels,
        parents: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig};
    use vortex::arrow::ArrowSessionExt;
    use vortex::buffer::ByteBufferMut;
    use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt};

    use super::*;
    use crate::{
        CompressionPreset, Error, default_session, open_vortex_buffer, write_vortex_bytes,
    };

    fn sample_built() -> prometheus_schema::PromBatch {
        let mut b = ChunkBatchBuilder::new(SchemaConfig::new(["cluster", "job"]).unwrap());
        b.push_series(
            "up",
            [("cluster", "eu"), ("job", "api")],
            [Sample::new(1_000, 1.0), Sample::new(2_000, 2.0)],
        )
        .unwrap();
        b.finish().unwrap()
    }

    async fn write_raw_with_segments(
        batch: &RecordBatch,
        segments: &[(&str, &[u8])],
    ) -> VortexFile {
        let session = default_session();
        let arr = session
            .arrow()
            .from_arrow_record_batch(batch.clone(), batch.schema().as_ref())
            .unwrap();
        let mut opts = session.write_options();
        for &(k, v) in segments {
            opts = opts.with_metadata_segment(k, ByteBuffer::copy_from(v));
        }
        let mut buf = ByteBufferMut::empty();
        opts.write(&mut buf, arr.to_array_stream()).await.unwrap();
        open_vortex_buffer(&session, buf.freeze()).unwrap()
    }

    #[test]
    fn encode_rejects_inconsistent_or_invalid_file_meta() {
        let built = sample_built();

        // Baseline valid metadata encodes cleanly.
        encode_file_meta(&built.meta, &built.batch).unwrap();

        type Mutate = fn(&mut FileMeta);
        let cases: [(&str, Mutate); 17] = [
            ("row_count mismatch", |m| {
                m.row_count = 2;
                m.sample_count = 2;
            }),
            ("sample_count mismatch", |m| m.sample_count = 3),
            ("stale min_ts/max_ts", |m| {
                m.min_ts = 5;
                m.max_ts = 6;
            }),
            ("stale metric_names", |m| {
                m.metric_names = vec!["other".to_owned()];
            }),
            ("stale empty hot_label_bounds", |m| {
                m.hot_label_bounds.clear();
            }),
            ("stale wrong hot_label_bounds", |m| {
                m.hot_label_bounds
                    .insert("job".to_owned(), ColumnBounds::single("worker"));
            }),
            ("schema_version mismatch", |m| {
                m.schema_version = "2".to_owned();
            }),
            ("layout mismatch", |m| m.layout = "other_layout".to_owned()),
            ("hot_labels mismatch", |m| {
                m.hot_labels = vec!["job".to_owned(), "cluster".to_owned()];
            }),
            ("empty parent entry", |m| {
                m.parents = vec!["a.vortex".to_owned(), String::new()];
            }),
            ("duplicate parent entry", |m| {
                m.parents = vec!["a.vortex".to_owned(), "a.vortex".to_owned()];
            }),
            ("min_ts > max_ts", |m| m.min_ts = m.max_ts + 1),
            ("unsorted metric_names", |m| {
                m.metric_names = vec!["z".to_owned(), "a".to_owned()];
            }),
            ("duplicate metric_names", |m| {
                m.metric_names = vec!["up".to_owned(), "up".to_owned()];
            }),
            ("empty metric name", |m| {
                m.metric_names = vec![String::new()]
            }),
            ("bounds key not in hot_labels", |m| {
                m.hot_label_bounds
                    .insert("pod".to_owned(), ColumnBounds::single("p-0"));
            }),
            ("inverted hot_label_bounds", |m| {
                m.hot_label_bounds.insert(
                    "job".to_owned(),
                    ColumnBounds {
                        min: "z".to_owned(),
                        max: "a".to_owned(),
                    },
                );
            }),
        ];

        for (label, mutate) in cases {
            let mut bad = built.meta.clone();
            mutate(&mut bad);
            let err = encode_file_meta(&bad, &built.batch)
                .expect_err(&format!("expected error for case: {label}"));
            assert!(
                matches!(err, Error::Schema(_)),
                "case `{label}` returned {err:?}"
            );
        }
    }

    #[test]
    fn file_meta_from_batch_rejects_unshredded_fallback_and_null_hot_structs() {
        use std::sync::Arc;

        use arrow_array::{ArrayRef, BinaryViewArray, StringViewArray, StructArray};
        use arrow_buffer::NullBuffer;
        use arrow_schema::DataType;

        let built = sample_built();
        let schema = built.batch.schema();
        let labels_idx = schema.index_of(COL_LABELS).unwrap();
        let labels = built.batch.column(labels_idx).as_struct();
        let DataType::Struct(label_fields) = schema.field(labels_idx).data_type() else {
            panic!("labels must be Struct");
        };
        let typed_idx = label_fields.find("typed_value").unwrap().0;
        let typed = labels.column(typed_idx).as_struct();
        let DataType::Struct(typed_fields) = label_fields[typed_idx].data_type() else {
            panic!("typed_value must be Struct");
        };
        let job_idx = typed_fields.find("job").unwrap().0;
        let job = typed.column(job_idx).as_struct();
        let DataType::Struct(job_fields) = typed_fields[job_idx].data_type() else {
            panic!("job must be Struct");
        };

        let rebuild_with_typed = |new_typed: ArrayRef| {
            let mut label_cols: Vec<ArrayRef> = labels.columns().to_vec();
            label_cols[typed_idx] = new_typed;
            let new_labels = StructArray::try_new(label_fields.clone(), label_cols, None).unwrap();
            let mut cols: Vec<ArrayRef> = built.batch.columns().to_vec();
            cols[labels_idx] = Arc::new(new_labels);
            RecordBatch::try_new(Arc::clone(&schema), cols).unwrap()
        };

        // 1. Non-null binary Variant fallback `job.value` with null `job.typed_value`.
        let mut job_cols: Vec<ArrayRef> = job.columns().to_vec();
        let val_idx = job_fields.find("value").unwrap().0;
        let tv_idx = job_fields.find("typed_value").unwrap().0;
        job_cols[val_idx] = Arc::new(BinaryViewArray::from(vec![Some(b"api".as_slice())]));
        job_cols[tv_idx] = Arc::new(StringViewArray::from(vec![None::<&str>]));
        let mut typed_cols: Vec<ArrayRef> = typed.columns().to_vec();
        typed_cols[job_idx] =
            Arc::new(StructArray::try_new(job_fields.clone(), job_cols, None).unwrap());
        let fallback_batch = rebuild_with_typed(Arc::new(
            StructArray::try_new(typed_fields.clone(), typed_cols, None).unwrap(),
        ));
        let err = file_meta_from_batch(&fallback_batch).unwrap_err();
        assert!(
            matches!(err, Error::Schema(SchemaError::InvalidData(ref m)) if m.contains("fallback")),
            "expected fallback error, got {err:?}"
        );

        // 2. Null `labels.typed_value` row.
        let null_typed = StructArray::try_new(
            typed_fields.clone(),
            typed.columns().to_vec(),
            Some(NullBuffer::new_null(1)),
        )
        .unwrap();
        let null_typed_batch = rebuild_with_typed(Arc::new(null_typed));
        let err = file_meta_from_batch(&null_typed_batch).unwrap_err();
        assert!(
            matches!(err, Error::Schema(SchemaError::InvalidData(ref m)) if m.contains("typed_value")),
            "expected null typed_value error, got {err:?}"
        );

        // 3. Null per-hot-label struct row (schema marks `job` nullable so Arrow allows it).
        let nullable_typed_fields: arrow_schema::Fields = typed_fields
            .iter()
            .map(|f| {
                if f.name() == "job" {
                    Arc::new(f.as_ref().clone().with_nullable(true))
                } else {
                    Arc::clone(f)
                }
            })
            .collect();
        let mut typed_cols2: Vec<ArrayRef> = typed.columns().to_vec();
        typed_cols2[job_idx] = Arc::new(
            StructArray::try_new(
                job_fields.clone(),
                job.columns().to_vec(),
                Some(NullBuffer::new_null(1)),
            )
            .unwrap(),
        );
        let null_job_typed =
            StructArray::try_new(nullable_typed_fields.clone(), typed_cols2, None).unwrap();
        let nullable_label_fields: arrow_schema::Fields = label_fields
            .iter()
            .map(|f| {
                if f.name() == "typed_value" {
                    Arc::new(
                        f.as_ref()
                            .clone()
                            .with_data_type(DataType::Struct(nullable_typed_fields.clone())),
                    )
                } else {
                    Arc::clone(f)
                }
            })
            .collect();
        let mut label_cols2: Vec<ArrayRef> = labels.columns().to_vec();
        label_cols2[typed_idx] = Arc::new(null_job_typed);
        let new_labels2 =
            StructArray::try_new(nullable_label_fields.clone(), label_cols2, None).unwrap();
        let nullable_schema_fields: arrow_schema::Fields = schema
            .fields()
            .iter()
            .map(|f| {
                if f.name() == COL_LABELS {
                    Arc::new(
                        f.as_ref()
                            .clone()
                            .with_data_type(DataType::Struct(nullable_label_fields.clone())),
                    )
                } else {
                    Arc::clone(f)
                }
            })
            .collect();
        let nullable_schema = Arc::new(arrow_schema::Schema::new_with_metadata(
            nullable_schema_fields,
            schema.metadata().clone(),
        ));
        let mut cols2: Vec<ArrayRef> = built.batch.columns().to_vec();
        cols2[labels_idx] = Arc::new(new_labels2);
        let null_job_batch = RecordBatch::try_new(nullable_schema, cols2).unwrap();
        let err = file_meta_from_batch(&null_job_batch).unwrap_err();
        assert!(
            matches!(err, Error::Schema(SchemaError::InvalidData(ref m)) if m.contains("null")),
            "expected null hot struct error, got {err:?}"
        );
    }

    /// Asserts that decoding fails with an `InvalidSchema` error mentioning `expected`, so a case
    /// cannot pass because of an unrelated footer problem.
    #[track_caller]
    fn assert_decode_error(file: &VortexFile, expected: &str) {
        let err = decode_file_meta(file, 100).unwrap_err();
        assert!(
            matches!(err, Error::Schema(SchemaError::InvalidSchema(ref m)) if m.contains(expected)),
            "expected error containing `{expected}`, got {err:?}"
        );
    }

    fn valid_segments(file_meta: &[u8]) -> [(&str, &[u8]); 4] {
        [
            (META_FILE_META, file_meta),
            (META_SCHEMA_VERSION, SCHEMA_VERSION.as_bytes()),
            (META_LAYOUT, LAYOUT_CHUNK_HOT_VARIANT_V1.as_bytes()),
            (META_HOT_LABELS, b"cluster,job"),
        ]
    }

    #[test]
    fn footer_payload_stores_only_fields_vortex_lacks() {
        let built = sample_built();
        let json = encode_file_meta(&built.meta, &built.batch).unwrap();
        assert_eq!(
            std::str::from_utf8(json.as_slice()).unwrap(),
            concat!(
                r#"{"version":1,"sample_count":2,"metric_names":["up"],"#,
                r#""hot_label_bounds":{"cluster":{"min":"eu","max":"eu"},"#,
                r#""job":{"min":"api","max":"api"}},"parents":[]}"#
            )
        );
    }

    #[test]
    fn encode_rejects_hot_label_with_comma() {
        let mut b = ChunkBatchBuilder::new(SchemaConfig::new(["a,b"]).unwrap());
        b.push_series("up", [("a,b", "x")], [Sample::new(1_000, 1.0)])
            .unwrap();
        let built = b.finish().unwrap();
        let err = encode_file_meta(&built.meta, &built.batch).unwrap_err();
        assert!(
            matches!(err, Error::Schema(SchemaError::InvalidSchema(ref m)) if m.contains("comma")),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn decode_rejects_missing_corrupt_or_inconsistent_footer_metadata() {
        let built = sample_built();
        let valid_json = encode_file_meta(&built.meta, &built.batch).unwrap();
        let valid_str = std::str::from_utf8(valid_json.as_slice()).unwrap();

        // Baseline: the hand-assembled segments decode to the batch's metadata.
        let file =
            write_raw_with_segments(&built.batch, &valid_segments(valid_json.as_slice())).await;
        let mut expected = built.meta.clone();
        expected.size_bytes = 100;
        assert_eq!(decode_file_meta(&file, 100).unwrap(), expected);

        // 1. Each segment is required.
        for missing in [
            META_FILE_META,
            META_SCHEMA_VERSION,
            META_LAYOUT,
            META_HOT_LABELS,
        ] {
            let segments: Vec<_> = valid_segments(valid_json.as_slice())
                .into_iter()
                .filter(|(key, _)| *key != missing)
                .collect();
            let file = write_raw_with_segments(&built.batch, &segments).await;
            assert_decode_error(&file, &format!("missing required `{missing}`"));
        }

        // 2. Invalid payloads. A future version reports the version, not its unknown fields.
        for (payload, expected) in [
            ("{not json".to_owned(), "invalid `prom.file_meta`"),
            (
                r#"{"version":2,"future_field":true}"#.to_owned(),
                "unsupported `prom.file_meta` format version 2",
            ),
            (
                valid_str.replacen("\"version\":1", "\"version\":1,\"extra\":true", 1),
                "unknown field `extra`",
            ),
            (
                valid_str.replacen(",\"parents\":[]", "", 1),
                "missing field `parents`",
            ),
            (
                valid_str.replacen("\"parents\":[]", "\"parents\":[\"a\",\"a\"]", 1),
                "duplicate entry `a`",
            ),
            (
                valid_str.replacen("\"sample_count\":2", "\"sample_count\":0", 1),
                "smaller than `row_count`",
            ),
        ] {
            let file =
                write_raw_with_segments(&built.batch, &valid_segments(payload.as_bytes())).await;
            assert_decode_error(&file, expected);
        }

        // 3. Invalid sibling segments.
        for (key, bad, expected) in [
            (META_LAYOUT, b"\xff".as_slice(), "not valid UTF-8"),
            (META_HOT_LABELS, b"cluster", "not in `hot_labels`"),
            (META_HOT_LABELS, b"cluster,job,", "invalid hot label"),
        ] {
            let mut segments = valid_segments(valid_json.as_slice());
            for segment in &mut segments {
                if segment.0 == key {
                    segment.1 = bad;
                }
            }
            let file = write_raw_with_segments(&built.batch, &segments).await;
            assert_decode_error(&file, expected);
        }

        // 4. 0-row file with a non-empty payload.
        let empty = ChunkBatchBuilder::new(SchemaConfig::new(["cluster", "job"]).unwrap())
            .finish()
            .unwrap();
        let file =
            write_raw_with_segments(&empty.batch, &valid_segments(valid_json.as_slice())).await;
        assert_decode_error(&file, "0-row FileMeta");

        // 5. Rows without file statistics must not decode to a made-up time range.
        let session = default_session();
        let arr = session
            .arrow()
            .from_arrow_record_batch(built.batch.clone(), built.batch.schema().as_ref())
            .unwrap();
        let mut opts = session.write_options().with_file_statistics(Vec::new());
        for (key, value) in valid_segments(valid_json.as_slice()) {
            opts = opts.with_metadata_segment(key, ByteBuffer::copy_from(value));
        }
        let mut buf = ByteBufferMut::empty();
        opts.write(&mut buf, arr.to_array_stream()).await.unwrap();
        let file = open_vortex_buffer(&session, buf.freeze()).unwrap();
        assert_decode_error(&file, "no exact min statistic for `min_ts`");

        // 6. File opened without `include_metadata()`.
        let (bytes, _) = write_vortex_bytes(&session, &built, CompressionPreset::Compact)
            .await
            .unwrap();
        let file = session.open_options().open_buffer(bytes).unwrap();
        assert_decode_error(&file, "missing required `prom.file_meta`");
    }
}
