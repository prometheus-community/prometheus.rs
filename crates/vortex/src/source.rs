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

//! `promql-rs` [`SeriesSource`] implementation backed by local `.vortex` files.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use arrow_array::builder::{StringViewBuilder, UInt64Builder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt64Type};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, Float64Array, ListArray, RecordBatch, StringViewArray,
    StructArray, TimestampMillisecondArray,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::physical_plan::ExecutionPlan;
use parquet_variant::Variant;
use parquet_variant_compute::VariantArray;
use prometheus_schema::{
    COL_LABELS, COL_MAX_TS, COL_MIN_TS, COL_NAME, COL_SAMPLES, COL_SERIES_ID, FileMeta,
    LAYOUT_CHUNK_HOT_VARIANT_V1, SCHEMA_VERSION, sample_struct_fields, samples_list_field,
    timestamp_ms_type, validate_schema,
};
use promql_engine::{CompiledMatcher, SelectHints, SeriesSource, Shard, series};
use promql_parser::ast::{LabelMatcher, MatchOp};
use vortex::array::arrays::Chunked;
use vortex::array::arrays::chunked::ChunkedArrayExt;
use vortex::array::stream::ArrayStreamExt;
use vortex::array::{ArrayRef as VxArrayRef, VortexSessionExecute};
use vortex::arrow::ExecuteArrowExt;
use vortex::buffer::ByteBuffer;
use vortex::dtype::{DType, Nullability};
use vortex::expr::{Expression, and, eq, get_item, gt_eq, lit, lt_eq, root, select, variant_get};
use vortex::extension::datetime::{TimeUnit, Timestamp, TimestampOptions};
use vortex::file::{Footer, OpenOptionsSessionExt, VortexFile};
use vortex::functions::variant_get::VariantPath as VxVariantPath;
use vortex::scalar::Scalar;
use vortex::session::VortexSession;

use crate::default_session;

/// Storage backing for one `.vortex` file registered in [`LocalVortexSource`].
#[derive(Debug, Clone)]
enum FileBacking {
    Path(PathBuf),
    Buffer(ByteBuffer),
}

/// One `.vortex` file paired with its [`FileMeta`] and validated Arrow [`SchemaRef`].
#[derive(Clone)]
pub struct VortexFileEntry {
    backing: FileBacking,
    meta: FileMeta,
    schema: SchemaRef,
    hot_labels: Vec<String>,
    /// Lazily cached Vortex footer (runtime-agnostic so clones and `Engine::blocking()` reuse
    /// parsed footers across runtimes without extra tail I/O).
    cached_footer: Arc<OnceLock<Footer>>,
}

impl fmt::Debug for VortexFileEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexFileEntry")
            .field("backing", &self.backing)
            .field("meta", &self.meta)
            .field("hot_labels", &self.hot_labels)
            .field("footer_cached", &self.cached_footer.get().is_some())
            .finish()
    }
}

impl VortexFileEntry {
    /// Registers an on-disk `.vortex` file with its [`FileMeta`] and Arrow schema.
    pub fn from_path(
        path: impl Into<PathBuf>,
        meta: FileMeta,
        schema: SchemaRef,
    ) -> crate::Result<Self> {
        let hot_labels = validate_entry(&meta, schema.as_ref())?;
        Ok(Self {
            backing: FileBacking::Path(path.into()),
            meta,
            schema,
            hot_labels,
            cached_footer: Arc::new(OnceLock::new()),
        })
    }

    /// Registers an in-memory `.vortex` [`ByteBuffer`] with its [`FileMeta`] and Arrow schema.
    pub fn from_buffer(
        bytes: ByteBuffer,
        meta: FileMeta,
        schema: SchemaRef,
    ) -> crate::Result<Self> {
        let hot_labels = validate_entry(&meta, schema.as_ref())?;
        Ok(Self {
            backing: FileBacking::Buffer(bytes),
            meta,
            schema,
            hot_labels,
            cached_footer: Arc::new(OnceLock::new()),
        })
    }

    /// Returns the file's [`FileMeta`].
    #[inline]
    pub fn meta(&self) -> &FileMeta {
        &self.meta
    }
}

fn validate_entry(meta: &FileMeta, schema: &Schema) -> crate::Result<Vec<String>> {
    let hot_labels = validate_schema(schema)?;
    if meta.schema_version != SCHEMA_VERSION {
        return Err(prometheus_schema::Error::InvalidSchema(format!(
            "FileMeta schema_version `{}` does not match expected `{SCHEMA_VERSION}`",
            meta.schema_version
        ))
        .into());
    }
    if meta.layout != LAYOUT_CHUNK_HOT_VARIANT_V1 {
        return Err(prometheus_schema::Error::InvalidSchema(format!(
            "FileMeta layout `{}` does not match expected `{LAYOUT_CHUNK_HOT_VARIANT_V1}`",
            meta.layout
        ))
        .into());
    }
    if meta.hot_labels != hot_labels {
        return Err(prometheus_schema::Error::InvalidSchema(format!(
            "FileMeta hot_labels {:?} do not match schema hot_labels {hot_labels:?}",
            meta.hot_labels
        ))
        .into());
    }
    Ok(hot_labels)
}

/// [`SeriesSource`] reading one or more local `.vortex` files (`chunk_hot_variant_v1`).
///
/// Honors `SelectHints` (`start_ms`, `end_ms`, `window_ms`, `shard`), prunes files via
/// [`FileMeta`], pushes down `__name__` and shredded hot-label equality predicates into Vortex
/// scans, evaluates remaining Prometheus matchers in a single pass over residual Variant blobs,
/// and emits contiguous chronological chunks per `series_id` in `promql-rs`'s canonical 5-column
/// Arrow shape.
pub struct LocalVortexSource {
    /// Explicit caller-provided session, or `None` to resolve [`default_session`] lazily inside
    /// `select` once a Tokio runtime is active (required for `Engine::blocking()`).
    session: Option<VortexSession>,
    entries: Vec<VortexFileEntry>,
    /// Cached `VortexFile::with_caching()` handles aligned with `entries`. Only populated when
    /// `session` is `Some` so `Default` / `Engine::blocking()` callers never retain a handle tied
    /// to an expired Tokio runtime.
    cached_files: Vec<OnceLock<VortexFile>>,
}

impl fmt::Debug for LocalVortexSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalVortexSource")
            .field("has_session", &self.session.is_some())
            .field("entries", &self.entries)
            .finish()
    }
}

impl Default for LocalVortexSource {
    fn default() -> Self {
        Self {
            session: None,
            entries: Vec::new(),
            cached_files: Vec::new(),
        }
    }
}

impl LocalVortexSource {
    /// Creates an empty [`LocalVortexSource`] using `session`.
    ///
    /// Caller-supplied sessions must carry a live Vortex runtime handle (for example, created via
    /// [`default_session`] inside an active Tokio runtime).
    pub fn new(session: VortexSession) -> Self {
        Self {
            session: Some(session),
            entries: Vec::new(),
            cached_files: Vec::new(),
        }
    }

    /// Creates a [`LocalVortexSource`] populated with `entries`.
    ///
    /// Caller-supplied sessions must carry a live Vortex runtime handle.
    pub fn from_entries(session: VortexSession, entries: Vec<VortexFileEntry>) -> Self {
        let cached_files = (0..entries.len()).map(|_| OnceLock::new()).collect();
        Self {
            session: Some(session),
            entries,
            cached_files,
        }
    }

    /// Appends a [`VortexFileEntry`] to this source.
    pub fn push(&mut self, entry: VortexFileEntry) {
        self.entries.push(entry);
        self.cached_files.push(OnceLock::new());
    }

    /// Returns all registered entries.
    #[inline]
    pub fn entries(&self) -> &[VortexFileEntry] {
        &self.entries
    }
}

struct MatchedChunk {
    series_id: u64,
    min_ts: i64,
    labels: BTreeMap<String, String>,
    timestamps: Vec<i64>,
    values: Vec<f64>,
}

#[async_trait]
impl SeriesSource for LocalVortexSource {
    async fn select(
        &self,
        _state: &dyn Session,
        matchers: &[LabelMatcher],
        hints: SelectHints,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if let Some(sh) = hints.shard
            && sh.count == 0
        {
            return Err(DataFusionError::Plan(
                "shard count must be greater than zero".to_owned(),
            ));
        }

        // Preserve `EngineError::Regex` via `DataFusionError::External` so `promql-engine`
        // classifies invalid user regexes as user errors (HTTP 4xx) even when a shard is empty.
        let compiled: Vec<(String, MatchOp, String, CompiledMatcher)> = matchers
            .iter()
            .map(|m| {
                CompiledMatcher::compile(m)
                    .map(|cm| (m.name.clone(), m.op, m.value.clone(), cm))
                    .map_err(|e| DataFusionError::External(Box::new(e)))
            })
            .collect::<DFResult<Vec<_>>>()?;

        if hints.start_ms > hints.end_ms || hints.shard.is_some_and(|sh| sh.index >= sh.count) {
            let empty_schema = canonical_raw_schema(&[]);
            return Ok(
                MemorySourceConfig::try_new_exec(&[vec![]], empty_schema, None)?
                    as Arc<dyn ExecutionPlan>,
            );
        }

        // Resolve lazily when constructed via `Default` so pre-runtime and `Engine::blocking()`
        // callers inherit the active Tokio runtime handle.
        let has_explicit_session = self.session.is_some();
        let session = self.session.clone().unwrap_or_else(default_session);

        let mut matched_chunks: Vec<MatchedChunk> = Vec::new();
        let mut union_labels: BTreeSet<String> = BTreeSet::new();

        for (idx, entry) in self.entries.iter().enumerate() {
            if !file_may_match(&entry.meta, &compiled, hints.start_ms, hints.end_ms) {
                continue;
            }
            let cached_file = has_explicit_session.then(|| &self.cached_files[idx]);
            scan_entry(
                &session,
                entry,
                cached_file,
                &compiled,
                hints.start_ms,
                hints.end_ms,
                hints.shard,
                &mut matched_chunks,
                &mut union_labels,
            )
            .await
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;
        }

        // Order by `(series_id, min_ts)` so every series's chunks across all files are contiguous
        // and chronological within the single logical block, then merge any overlapping spans.
        matched_chunks.sort_by(|a, b| {
            a.series_id
                .cmp(&b.series_id)
                .then_with(|| a.min_ts.cmp(&b.min_ts))
        });
        merge_overlapping_chunks(&mut matched_chunks);

        let label_names: Vec<String> = union_labels.into_iter().collect();
        let out_schema = canonical_raw_schema(&label_names);

        if matched_chunks.is_empty() {
            return Ok(
                MemorySourceConfig::try_new_exec(&[vec![]], out_schema, None)?
                    as Arc<dyn ExecutionPlan>,
            );
        }

        // Per `promql-rs` `docs/series-source.md`, a single block covers `[start_ms + window_ms,
        // end_ms + 1)` and carries all samples in `[start_ms, end_ms]`.
        let block_start = hints.start_ms.saturating_add(hints.window_ms);
        let block_end = hints
            .end_ms
            .saturating_add(1)
            .max(block_start.saturating_add(1));

        let batch = build_promql_batch(
            &out_schema,
            &label_names,
            &matched_chunks,
            block_start,
            block_end,
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

        Ok(
            MemorySourceConfig::try_new_exec(&[vec![batch]], out_schema, None)?
                as Arc<dyn ExecutionPlan>,
        )
    }
}

/// Merges adjacent overlapping chunks belonging to the same `series_id` in ascending timestamp
/// order (first chunk wins on duplicate timestamps, preserving exact `STALE_NAN` bits).
///
/// Bare PromQL matrix selectors reject duplicate timestamps across rows of the same label set, and
/// interleaved cross-file chunks would otherwise drop samples under first-chunk-wins evaluation.
/// Disjoint chunks return immediately without extra allocations.
fn merge_overlapping_chunks(chunks: &mut Vec<MatchedChunk>) {
    // Because chunks are sorted by `(series_id, min_ts)`, any overlap within a series implies an
    // adjacent overlap (`max(k) >= min(m) >= min(k + 1)`).
    let has_overlap = chunks.windows(2).any(|w| {
        w[0].series_id == w[1].series_id
            && w[0].timestamps.last().copied().unwrap_or(i64::MIN)
                >= w[1].timestamps.first().copied().unwrap_or(i64::MAX)
    });
    if !has_overlap {
        return;
    }

    let mut merged: Vec<MatchedChunk> = Vec::with_capacity(chunks.len());
    for chunk in chunks.drain(..) {
        if let Some(prev) = merged.last_mut()
            && prev.series_id == chunk.series_id
            && prev.timestamps.last().copied().unwrap_or(i64::MIN)
                >= chunk.timestamps.first().copied().unwrap_or(i64::MAX)
        {
            merge_sample_runs(prev, &chunk.timestamps, &chunk.values);
            continue;
        }
        merged.push(chunk);
    }
    *chunks = merged;
}

/// Two-pointer sorted merge of `(next_ts, next_val)` into `prev`, keeping `prev`'s value on equal
/// timestamps (first-chunk-wins).
fn merge_sample_runs(prev: &mut MatchedChunk, next_ts: &[i64], next_val: &[f64]) {
    let mut out_ts = Vec::with_capacity(prev.timestamps.len() + next_ts.len());
    let mut out_val = Vec::with_capacity(prev.values.len() + next_val.len());
    let (mut i, mut j) = (0usize, 0usize);
    while i < prev.timestamps.len() && j < next_ts.len() {
        match prev.timestamps[i].cmp(&next_ts[j]) {
            std::cmp::Ordering::Less => {
                out_ts.push(prev.timestamps[i]);
                out_val.push(prev.values[i]);
                i += 1;
            }
            std::cmp::Ordering::Equal => {
                out_ts.push(prev.timestamps[i]);
                out_val.push(prev.values[i]);
                i += 1;
                j += 1;
            }
            std::cmp::Ordering::Greater => {
                out_ts.push(next_ts[j]);
                out_val.push(next_val[j]);
                j += 1;
            }
        }
    }
    out_ts.extend_from_slice(&prev.timestamps[i..]);
    out_val.extend_from_slice(&prev.values[i..]);
    out_ts.extend_from_slice(&next_ts[j..]);
    out_val.extend_from_slice(&next_val[j..]);
    prev.min_ts = out_ts[0];
    prev.timestamps = out_ts;
    prev.values = out_val;
}

/// Checks file-level `FileMeta` bounds before opening or scanning a `.vortex` file.
fn file_may_match(
    meta: &FileMeta,
    matchers: &[(String, MatchOp, String, CompiledMatcher)],
    start_ms: i64,
    end_ms: i64,
) -> bool {
    if start_ms > end_ms || !meta.overlaps_time(start_ms, end_ms) {
        return false;
    }
    for (name, op, value, _) in matchers {
        if *op != MatchOp::Equal {
            continue;
        }
        if name == COL_NAME {
            if !meta.may_match_name(value) {
                return false;
            }
        } else if !meta.may_match_hot_label_eq(name, value) {
            return false;
        }
    }
    true
}

fn timestamp_ms_scalar(ms: i64) -> Scalar {
    Scalar::extension::<Timestamp>(
        TimestampOptions {
            unit: TimeUnit::Milliseconds,
            tz: None,
        },
        Scalar::from(ms),
    )
}

/// Builds a Vortex predicate pushing down chunk time-range bounds (when the file extends outside
/// `[start_ms, end_ms]`), `__name__ == v`, and shredded hot-label `k == v` equality matchers.
fn build_vortex_pushdown(
    meta: &FileMeta,
    hot_labels: &[String],
    matchers: &[(String, MatchOp, String, CompiledMatcher)],
    start_ms: i64,
    end_ms: i64,
) -> Option<Expression> {
    let utf8_nullable = Some(DType::Utf8(Nullability::Nullable));
    let mut expr: Option<Expression> = None;
    let mut push_clause = |c: Expression| {
        expr = Some(match expr.take() {
            Some(prev) => and(prev, c),
            None => c,
        });
    };

    // Only push chunk time bounds when the file spans past the query boundary.
    if meta.min_ts < start_ms {
        push_clause(gt_eq(
            get_item(COL_MAX_TS, root()),
            lit(timestamp_ms_scalar(start_ms)),
        ));
    }
    if meta.max_ts > end_ms {
        push_clause(lt_eq(
            get_item(COL_MIN_TS, root()),
            lit(timestamp_ms_scalar(end_ms)),
        ));
    }

    for (name, op, value, _) in matchers {
        if *op != MatchOp::Equal || value.is_empty() {
            continue;
        }
        let clause = if name == COL_NAME {
            Some(eq(get_item(COL_NAME, root()), lit(value.as_str())))
        } else if hot_labels.iter().any(|h| h == name) {
            Some(eq(
                variant_get(
                    get_item(COL_LABELS, root()),
                    VxVariantPath::field(name.clone()),
                    utf8_nullable.clone(),
                ),
                lit(value.as_str()),
            ))
        } else {
            None
        };
        if let Some(c) = clause {
            push_clause(c);
        }
    }
    expr
}

fn projected_subschema(schema: &Schema, cols: &[&str]) -> SchemaRef {
    let fields: Vec<Field> = cols
        .iter()
        .map(|name| schema.field_with_name(name).expect("validated col").clone())
        .collect();
    Arc::new(Schema::new(fields))
}

async fn open_entry(
    session: &VortexSession,
    entry: &VortexFileEntry,
    cached_file: Option<&OnceLock<VortexFile>>,
) -> crate::Result<VortexFile> {
    if let Some(cell) = cached_file
        && let Some(file) = cell.get()
    {
        return Ok(file.clone());
    }

    let mut opts = session.open_options();
    if let Some(footer) = entry.cached_footer.get() {
        opts = opts.with_footer(footer.clone());
    }
    let file = match &entry.backing {
        FileBacking::Path(p) => opts.open_path(p).await?,
        FileBacking::Buffer(b) => opts.open_buffer(b.clone())?,
    };
    let _ = entry.cached_footer.set(file.footer().clone());

    if let Some(cell) = cached_file {
        let cached = file.with_caching();
        let _ = cell.set(cached.clone());
        return Ok(cached);
    }
    Ok(file)
}

#[allow(clippy::too_many_arguments)]
async fn scan_entry(
    session: &VortexSession,
    entry: &VortexFileEntry,
    cached_file: Option<&OnceLock<VortexFile>>,
    matchers: &[(String, MatchOp, String, CompiledMatcher)],
    start_ms: i64,
    end_ms: i64,
    shard: Option<Shard>,
    out_chunks: &mut Vec<MatchedChunk>,
    union_labels: &mut BTreeSet<String>,
) -> crate::Result<()> {
    let file = open_entry(session, entry, cached_file).await?;

    // Project only the 6 active columns (omitting the nullable `histogram` column).
    const PROJ: [&str; 6] = [
        COL_NAME,
        COL_SERIES_ID,
        COL_MIN_TS,
        COL_MAX_TS,
        COL_LABELS,
        COL_SAMPLES,
    ];
    let sub_schema = projected_subschema(entry.schema.as_ref(), &PROJ);

    let proj_expr = select(PROJ, root()).bind(file.dtype())?;
    let mut scan = file.scan()?.with_projection(proj_expr);
    if let Some(filter) =
        build_vortex_pushdown(&entry.meta, &entry.hot_labels, matchers, start_ms, end_ms)
    {
        let bound = filter.bind(file.dtype())?.optimize_recursive()?;
        scan = scan.with_filter(bound);
    }

    let all = scan.into_array_stream()?.read_all().await?;
    let chunks: Vec<VxArrayRef> = if let Some(chunked) = all.as_opt::<Chunked>() {
        chunked.iter_chunks().cloned().collect()
    } else {
        vec![all]
    };
    let target_field = Field::new_struct("", sub_schema.fields().clone(), false);
    let mut ctx = session.create_execution_ctx();

    for arr in chunks {
        if arr.is_empty() {
            continue;
        }
        let arrow = arr.execute_arrow(Some(&target_field), &mut ctx)?;
        let batch = RecordBatch::from(arrow.as_struct().clone());
        filter_batch_rows(
            &batch,
            &entry.hot_labels,
            matchers,
            start_ms,
            end_ms,
            shard,
            out_chunks,
            union_labels,
        )?;
    }
    Ok(())
}

struct HotCol<'a> {
    name: &'a str,
    hot_struct: &'a StructArray,
    typed_value: &'a StringViewArray,
    /// Optional binary Variant fallback column when a hot label is stored unshredded.
    fallback_value: Option<&'a BinaryViewArray>,
}

/// Borrows a UTF-8 string directly from a `Variant` value buffer without allocating.
fn variant_to_str<'v>(v: Variant<'_, 'v>) -> Option<&'v str> {
    match v {
        Variant::String(s) => Some(s),
        Variant::ShortString(s) => Some(s.as_str()),
        _ => None,
    }
}

/// Reads the string value of a shredded hot label at row `r`, falling back to its binary Variant
/// `value` column when `typed_value` is null.
fn hot_col_value<'a>(
    col: &HotCol<'a>,
    metadata: &'a BinaryViewArray,
    r: usize,
) -> crate::Result<Option<&'a str>> {
    if col.hot_struct.is_null(r) {
        return Ok(None);
    }
    if !col.typed_value.is_null(r) {
        let s = col.typed_value.value(r);
        return Ok((!s.is_empty()).then_some(s));
    }
    if let Some(fb) = col.fallback_value
        && !fb.is_null(r)
    {
        let v = Variant::try_new(metadata.value(r), fb.value(r))?;
        return Ok(variant_to_str(v).filter(|s| !s.is_empty()));
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
fn filter_batch_rows(
    batch: &RecordBatch,
    hot_labels: &[String],
    matchers: &[(String, MatchOp, String, CompiledMatcher)],
    start_ms: i64,
    end_ms: i64,
    shard: Option<Shard>,
    out_chunks: &mut Vec<MatchedChunk>,
    union_labels: &mut BTreeSet<String>,
) -> crate::Result<()> {
    let rows = batch.num_rows();
    if rows == 0 {
        return Ok(());
    }

    let names = batch.column(0).as_string_view();
    let sids = batch.column(1).as_primitive::<UInt64Type>();
    let min_ts_col = batch.column(2).as_primitive::<TimestampMillisecondType>();
    let max_ts_col = batch.column(3).as_primitive::<TimestampMillisecondType>();
    let va = VariantArray::try_new(batch.column(4).as_ref())?;
    let samples_list = batch.column(5).as_list::<i32>();

    let metadata = va.metadata_column().as_binary_view();
    let residual_val = va.value_column().as_binary_view();
    let typed_struct = va.typed_value_column().map(|t| t.as_struct());

    let hot_cols: Vec<HotCol<'_>> = if let Some(typed) = typed_struct {
        hot_labels
            .iter()
            .map(|key| {
                let hot_struct = typed
                    .column_by_name(key)
                    .expect("validated hot field")
                    .as_struct();
                let typed_value = hot_struct
                    .column_by_name("typed_value")
                    .expect("validated hot typed_value")
                    .as_string_view();
                let fallback_value = hot_struct
                    .column_by_name("value")
                    .and_then(|c| c.as_binary_view_opt());
                HotCol {
                    name: key.as_str(),
                    hot_struct,
                    typed_value,
                    fallback_value,
                }
            })
            .collect()
    } else {
        Vec::new()
    };

    let sample_inner = samples_list.values().as_struct();
    let ts_values = sample_inner
        .column(0)
        .as_primitive::<TimestampMillisecondType>()
        .values();
    let val_values = sample_inner
        .column(1)
        .as_primitive::<Float64Type>()
        .values();
    let offsets = samples_list.value_offsets();

    for r in 0..rows {
        let row_min_ts = min_ts_col.value(r);
        let row_max_ts = max_ts_col.value(r);
        if row_max_ts < start_ms || row_min_ts > end_ms {
            continue;
        }

        let sid = sids.value(r);
        if let Some(sh) = shard
            && sid % sh.count != sh.index
        {
            continue;
        }

        let metric_name = names.value(r);
        let typed_null = typed_struct.is_some_and(|t| t.is_null(r));

        // Fast-check `__name__` (always) and shredded hot-label matchers (only when `typed_value`
        // is non-null; when `typed_null` is true, hot labels may reside in `residual_val`).
        let mut early_reject = false;
        for (m_name, _, _, cm) in matchers {
            if m_name == COL_NAME {
                if !cm.matches(metric_name) {
                    early_reject = true;
                    break;
                }
            } else if !typed_null && let Some(idx) = hot_labels.iter().position(|h| h == m_name) {
                let v = hot_col_value(&hot_cols[idx], metadata, r)?.unwrap_or("");
                if !cm.matches(v) {
                    early_reject = true;
                    break;
                }
            }
        }
        if early_reject {
            continue;
        }

        // Single-pass decode of hot + residual labels for full matcher verification and output.
        let mut row_labels: BTreeMap<String, String> = BTreeMap::new();
        row_labels.insert(COL_NAME.to_owned(), metric_name.to_owned());
        if !typed_null {
            for col in &hot_cols {
                if let Some(v) = hot_col_value(col, metadata, r)? {
                    row_labels.insert(col.name.to_owned(), v.to_owned());
                }
            }
        }
        if !residual_val.is_null(r) {
            let v = Variant::try_new(metadata.value(r), residual_val.value(r))?;
            if let Some(obj) = v.as_object() {
                for (k, val) in obj.iter() {
                    if !k.is_empty()
                        && k != COL_NAME
                        && let Some(s) = val.as_string()
                        && !s.is_empty()
                    {
                        row_labels.insert(k.to_owned(), s.to_owned());
                    }
                }
            }
        }

        // Evaluate all remaining matchers with exact Prometheus semantics (absent == "").
        // When `typed_null` is true, hot-label matchers were not evaluated above and must run here.
        let mut matched = true;
        for (m_name, _, _, cm) in matchers {
            if m_name == COL_NAME || (!typed_null && hot_labels.iter().any(|h| h == m_name)) {
                continue;
            }
            let val = row_labels.get(m_name).map(String::as_str).unwrap_or("");
            if !cm.matches(val) {
                matched = false;
                break;
            }
        }
        if !matched {
            continue;
        }

        let start = offsets[r] as usize;
        let end = offsets[r + 1] as usize;
        let mut timestamps = Vec::with_capacity(end - start);
        let mut values = Vec::with_capacity(end - start);
        for i in start..end {
            let ts = ts_values[i];
            if ts >= start_ms && ts <= end_ms {
                timestamps.push(ts);
                values.push(val_values[i]);
            }
        }
        if timestamps.is_empty() {
            continue;
        }

        for k in row_labels.keys() {
            union_labels.insert(k.clone());
        }
        let first_ts = timestamps[0];
        out_chunks.push(MatchedChunk {
            series_id: sid,
            min_ts: first_ts,
            labels: row_labels,
            timestamps,
            values,
        });
    }

    Ok(())
}

fn canonical_raw_schema(label_names: &[String]) -> SchemaRef {
    let label_fields: Fields = label_names
        .iter()
        .map(|n| Field::new(n, DataType::Utf8View, false))
        .collect();
    Arc::new(Schema::new(vec![
        Field::new(series::LABELS, DataType::Struct(label_fields), false),
        samples_list_field(),
        Field::new(series::BLOCK_START, timestamp_ms_type(), false),
        Field::new(series::BLOCK_END, timestamp_ms_type(), false),
        Field::new(series::SERIES_ID, DataType::UInt64, false),
    ]))
}

fn build_promql_batch(
    schema: &SchemaRef,
    label_names: &[String],
    chunks: &[MatchedChunk],
    block_start: i64,
    block_end: i64,
) -> std::result::Result<RecordBatch, arrow_schema::ArrowError> {
    let rows = chunks.len();
    let mut label_builders: Vec<StringViewBuilder> = (0..label_names.len())
        .map(|_| StringViewBuilder::with_capacity(rows))
        .collect();
    let total_samples: usize = chunks.iter().map(|c| c.timestamps.len()).sum();
    let mut flat_ts = Vec::with_capacity(total_samples);
    let mut flat_val = Vec::with_capacity(total_samples);
    let mut offsets = Vec::with_capacity(rows + 1);
    offsets.push(0i32);
    let mut sid_b = UInt64Builder::with_capacity(rows);

    for chunk in chunks {
        for (idx, name) in label_names.iter().enumerate() {
            let val = chunk.labels.get(name).map(String::as_str).unwrap_or("");
            label_builders[idx].append_value(val);
        }
        flat_ts.extend_from_slice(&chunk.timestamps);
        flat_val.extend_from_slice(&chunk.values);
        let next_offset = i32::try_from(flat_ts.len()).map_err(|_| {
            arrow_schema::ArrowError::InvalidArgumentError(
                "total matched samples exceed i32::MAX".to_owned(),
            )
        })?;
        offsets.push(next_offset);
        sid_b.append_value(chunk.series_id);
    }

    let label_fields: Fields = label_names
        .iter()
        .map(|n| Field::new(n, DataType::Utf8View, false))
        .collect();
    let label_arrays: Vec<ArrayRef> = label_builders
        .into_iter()
        .map(|mut b| Arc::new(b.finish()) as ArrayRef)
        .collect();
    let labels_struct = StructArray::try_new_with_length(label_fields, label_arrays, None, rows)?;

    let sample_struct = StructArray::try_new(
        sample_struct_fields(),
        vec![
            Arc::new(TimestampMillisecondArray::from(flat_ts)) as ArrayRef,
            Arc::new(Float64Array::from(flat_val)) as ArrayRef,
        ],
        None,
    )?;
    let samples_list = ListArray::try_new(
        Arc::new(Field::new(
            "item",
            DataType::Struct(sample_struct_fields()),
            false,
        )),
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        Arc::new(sample_struct),
        None,
    )?;

    let bs_col = Arc::new(TimestampMillisecondArray::from(vec![block_start; rows])) as ArrayRef;
    let be_col = Arc::new(TimestampMillisecondArray::from(vec![block_end; rows])) as ArrayRef;

    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(labels_struct),
            Arc::new(samples_list),
            bs_col,
            be_col,
            Arc::new(sid_b.finish()),
        ],
    )
}
