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

use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap};
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock, RwLock};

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
use vortex::buffer::ByteBuffer;
use vortex::dtype::{DType, Nullability};
use vortex::expr::{Expression, and, eq, get_item, gt_eq, lit, lt_eq, root, select, variant_get};
use vortex::extension::datetime::{TimeUnit, Timestamp, TimestampOptions};
use vortex::file::{Footer, OpenOptionsSessionExt, VortexFile};
use vortex::functions::variant_get::VariantPath as VxVariantPath;
use vortex::io::VortexReadAt;
use vortex::layout::segments::SegmentCache;
use vortex::scalar::Scalar;
use vortex::session::VortexSession;

use crate::default_session;
use crate::reader::{ChunkArrowExporter, validate_file_layout};

/// Storage backing for one `.vortex` file registered in [`LocalVortexSource`].
#[derive(Clone)]
enum FileBacking {
    Path(PathBuf),
    Buffer(ByteBuffer),
    ReadAt(Arc<dyn VortexReadAt>),
}

impl fmt::Debug for FileBacking {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Path(p) => f.debug_tuple("Path").field(p).finish(),
            Self::Buffer(b) => f.debug_tuple("Buffer").field(b).finish(),
            Self::ReadAt(r) => f.debug_tuple("ReadAt").field(&r.uri()).finish(),
        }
    }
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
    /// Optional Vortex segment cache consulted before reading segments from `backing`.
    segment_cache: Option<Arc<dyn SegmentCache>>,
}

impl fmt::Debug for VortexFileEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexFileEntry")
            .field("backing", &self.backing)
            .field("meta", &self.meta)
            .field("hot_labels", &self.hot_labels)
            .field("footer_cached", &self.cached_footer.get().is_some())
            .field("segment_cache", &self.segment_cache.is_some())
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
            segment_cache: None,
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
            segment_cache: None,
        })
    }

    /// Registers a `.vortex` file read through any Vortex [`VortexReadAt`], such as
    /// `T4ReadAt` over a `t4` block cache (feature `t4`).
    ///
    /// Opened handles are cached per Tokio runtime, as for [`Self::from_path`], because a reader
    /// may bind I/O to the runtime that first polled it.
    pub fn from_read_at(
        reader: Arc<dyn VortexReadAt>,
        meta: FileMeta,
        schema: SchemaRef,
    ) -> crate::Result<Self> {
        let hot_labels = validate_entry(&meta, schema.as_ref())?;
        Ok(Self {
            backing: FileBacking::ReadAt(reader),
            meta,
            schema,
            hot_labels,
            cached_footer: Arc::new(OnceLock::new()),
            segment_cache: None,
        })
    }

    /// Serves segment reads through `cache` before the backing reader.
    ///
    /// Ignored for [`Self::from_buffer`] entries, which slice their in-memory buffer directly.
    pub fn with_segment_cache(mut self, cache: Arc<dyn SegmentCache>) -> Self {
        self.segment_cache = Some(cache);
        self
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

/// Cached `VortexFile::with_caching()` handle aligned with one [`VortexFileEntry`].
enum CachedFile {
    /// `BufferSegmentSource` is synchronous and runtime-agnostic.
    Buffer(OnceLock<VortexFile>),
    /// `FileSegmentSource` spawns an I/O driver on the active Tokio runtime at open time.
    /// Retain at most one handle keyed by that runtime's `Id` and replace it when queried from a
    /// different runtime so a dropped runtime never wedges the source and short-lived runtimes do
    /// not accumulate stale handles.
    Path(RwLock<Option<(tokio::runtime::Id, VortexFile)>>),
}

impl CachedFile {
    fn for_backing(backing: &FileBacking) -> Self {
        match backing {
            FileBacking::Buffer(_) => Self::Buffer(OnceLock::new()),
            FileBacking::Path(_) | FileBacking::ReadAt(_) => Self::Path(RwLock::new(None)),
        }
    }
}

/// [`SeriesSource`] reading one or more local `.vortex` files (`chunk_hot_variant_v1`).
///
/// Honors `SelectHints` (`start_ms`, `end_ms`, `window_ms`, `shard`), prunes files via
/// [`FileMeta`], pushes down `__name__` and shredded hot-label equality predicates into Vortex
/// scans, evaluates remaining Prometheus matchers in a single pass over residual Variant blobs,
/// and emits contiguous chronological chunks per `series_id` in `promql-rs`'s canonical 5-column
/// Arrow shape.
#[derive(Default)]
pub struct LocalVortexSource {
    /// Explicit caller-provided session, or `None` to resolve [`default_session`] lazily inside
    /// `select` once a Tokio runtime is active (required for `Engine::blocking()`).
    session: Option<VortexSession>,
    entries: Vec<VortexFileEntry>,
    cached_files: Vec<CachedFile>,
}

impl fmt::Debug for LocalVortexSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalVortexSource")
            .field("has_session", &self.session.is_some())
            .field("entries", &self.entries)
            .finish()
    }
}

impl LocalVortexSource {
    /// Creates an empty [`LocalVortexSource`] using `session`.
    ///
    /// [`default_session`] binds lazily to the active Tokio runtime on each query, and cached
    /// path-backed handles are keyed by runtime `Id` so they recover across runtime restarts.
    /// Sessions pinned to an explicit runtime handle must keep that handle alive.
    pub fn new(session: VortexSession) -> Self {
        Self {
            session: Some(session),
            entries: Vec::new(),
            cached_files: Vec::new(),
        }
    }

    /// Creates a [`LocalVortexSource`] populated with `entries`.
    ///
    /// See [`Self::new`] for session runtime-lifetime requirements.
    pub fn from_entries(session: VortexSession, entries: Vec<VortexFileEntry>) -> Self {
        let cached_files = entries
            .iter()
            .map(|e| CachedFile::for_backing(&e.backing))
            .collect();
        Self {
            session: Some(session),
            entries,
            cached_files,
        }
    }

    /// Appends a [`VortexFileEntry`] to this source.
    pub fn push(&mut self, entry: VortexFileEntry) {
        self.cached_files
            .push(CachedFile::for_backing(&entry.backing));
        self.entries.push(entry);
    }

    /// Returns all registered entries.
    #[inline]
    pub fn entries(&self) -> &[VortexFileEntry] {
        &self.entries
    }
}

/// Samples backing one matched chunk row before output batch assembly.
enum ChunkSamples {
    /// Borrowed `[start..end]` slice into `batches[batch_idx]`'s flattened sample arrays.
    Slice {
        batch_idx: usize,
        start: usize,
        end: usize,
    },
    /// Materialized merged samples produced only when overlapping chunks for one `series_id` are
    /// coalesced.
    Merged {
        timestamps: Vec<i64>,
        values: Vec<f64>,
    },
}

impl ChunkSamples {
    fn slices<'a>(&'a self, batches: &'a [RecordBatch]) -> (&'a [i64], &'a [f64]) {
        match self {
            Self::Slice {
                batch_idx,
                start,
                end,
            } => {
                let (ts, vals) = batch_sample_slices(&batches[*batch_idx]);
                (&ts[*start..*end], &vals[*start..*end])
            }
            Self::Merged { timestamps, values } => (timestamps.as_slice(), values.as_slice()),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Slice { start, end, .. } => end - start,
            Self::Merged { timestamps, .. } => timestamps.len(),
        }
    }
}

fn batch_sample_slices(batch: &RecordBatch) -> (&[i64], &[f64]) {
    let sample_inner = batch.column(5).as_list::<i32>().values().as_struct();
    let ts = sample_inner
        .column(0)
        .as_primitive::<TimestampMillisecondType>()
        .values();
    let vals = sample_inner
        .column(1)
        .as_primitive::<Float64Type>()
        .values();
    (ts, vals)
}

struct MatchedChunk {
    series_id: u64,
    min_ts: i64,
    max_ts: i64,
    /// Duplicate-timestamp precedence key `(untrimmed row_min_ts, scan_seq)` so the winner does
    /// not depend on how a query's start time trims leading samples. `select` scans entries in
    /// registration order (and rows sequentially within each entry), so `scan_seq` breaks equal
    /// `row_min_ts` ties by entry registration order, then row order.
    precedence: (i64, usize),
    /// Strictly sorted, deduplicated `(key, value)` pairs for this chunk.
    labels: Vec<(String, String)>,
    samples: ChunkSamples,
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
        let session = self.session.clone().unwrap_or_else(default_session);

        let mut retained_batches: Vec<RecordBatch> = Vec::new();
        let mut matched_chunks: Vec<MatchedChunk> = Vec::new();
        let mut union_labels: BTreeSet<String> = BTreeSet::new();

        for (idx, entry) in self.entries.iter().enumerate() {
            if !file_may_match(&entry.meta, &compiled, hints.start_ms, hints.end_ms) {
                continue;
            }
            scan_entry(
                &session,
                entry,
                &self.cached_files[idx],
                &compiled,
                hints.start_ms,
                hints.end_ms,
                hints.shard,
                &mut retained_batches,
                &mut matched_chunks,
                &mut union_labels,
            )
            .await
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;
        }

        // Order by `(series_id, min_ts, precedence)` so every series's chunks across all files are
        // contiguous and overlapping spans are adjacent, then merge each overlapping run.
        matched_chunks.sort_by(|a, b| {
            a.series_id
                .cmp(&b.series_id)
                .then_with(|| a.min_ts.cmp(&b.min_ts))
                .then_with(|| a.precedence.cmp(&b.precedence))
        });
        merge_overlapping_chunks(&mut matched_chunks, &retained_batches);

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
            &retained_batches,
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
/// order (lowest `(untrimmed row_min_ts, scan_seq)` precedence wins on duplicate timestamps,
/// preserving exact `STALE_NAN` bits).
///
/// Bare PromQL matrix selectors reject duplicate timestamps across rows of the same label set, and
/// interleaved cross-file chunks would otherwise drop samples under first-chunk-wins evaluation.
/// Disjoint chunks return immediately without extra allocations.
fn merge_overlapping_chunks(chunks: &mut Vec<MatchedChunk>, batches: &[RecordBatch]) {
    // Because chunks are sorted by `(series_id, min_ts)`, any overlap within a series implies an
    // adjacent overlap (`max(k) >= min(m) >= min(k + 1)`).
    let has_overlap = chunks
        .windows(2)
        .any(|w| w[0].series_id == w[1].series_id && w[0].max_ts >= w[1].min_ts);
    if !has_overlap {
        return;
    }

    let mut merged: Vec<MatchedChunk> = Vec::with_capacity(chunks.len());
    let mut iter = chunks.drain(..).peekable();
    let mut run: Vec<MatchedChunk> = Vec::new();
    while let Some(first) = iter.next() {
        let sid = first.series_id;
        let mut run_max = first.max_ts;
        run.clear();
        run.push(first);
        while let Some(next) = iter.peek()
            && next.series_id == sid
            && run_max >= next.min_ts
        {
            run_max = run_max.max(next.max_ts);
            run.push(iter.next().expect("peeked"));
        }
        if run.len() == 1 {
            merged.push(run.pop().expect("single chunk run"));
        } else {
            merged.push(kway_merge_run(&mut run, batches));
        }
    }
    drop(iter);
    *chunks = merged;
}

/// Merges one maximal overlapping run of chunks for a single `series_id` in a single `O(N log K)`
/// pass, allocating once and choosing the chunk with lowest `precedence` on duplicate timestamps.
fn kway_merge_run(run: &mut Vec<MatchedChunk>, batches: &[RecordBatch]) -> MatchedChunk {
    let total_samples: usize = run.iter().map(|c| c.samples.len()).sum();
    let mut out_ts = Vec::with_capacity(total_samples);
    let mut out_val = Vec::with_capacity(total_samples);

    {
        let slices: Vec<(&[i64], &[f64])> = run.iter().map(|c| c.samples.slices(batches)).collect();
        let mut heap = BinaryHeap::with_capacity(slices.len());
        for (run_pos, (ts, _)) in slices.iter().enumerate() {
            if !ts.is_empty() {
                heap.push(Reverse((ts[0], run[run_pos].precedence, run_pos, 0)));
            }
        }
        let mut last_ts: Option<i64> = None;
        while let Some(Reverse((ts, prec, run_pos, sample_idx))) = heap.pop() {
            let (ts_slice, val_slice) = slices[run_pos];
            if last_ts != Some(ts) {
                out_ts.push(ts);
                out_val.push(val_slice[sample_idx]);
                last_ts = Some(ts);
            }
            let next_idx = sample_idx + 1;
            if next_idx < ts_slice.len() {
                heap.push(Reverse((ts_slice[next_idx], prec, run_pos, next_idx)));
            }
        }
    }

    let winner_idx = run
        .iter()
        .enumerate()
        .min_by_key(|(_, c)| c.precedence)
        .map(|(i, _)| i)
        .expect("non-empty run");
    let mut winner = run.swap_remove(winner_idx);
    run.clear();
    winner.min_ts = out_ts[0];
    winner.max_ts = *out_ts.last().expect("merged non-empty");
    winner.samples = ChunkSamples::Merged {
        timestamps: out_ts,
        values: out_val,
    };
    winner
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
    cached_file: &CachedFile,
) -> crate::Result<VortexFile> {
    let runtime_id = match cached_file {
        CachedFile::Buffer(cell) => {
            if let Some(file) = cell.get() {
                return Ok(file.clone());
            }
            None
        }
        CachedFile::Path(slot) => {
            let id = tokio::runtime::Handle::try_current().ok().map(|h| h.id());
            if let Some(cur_id) = id {
                let guard = slot.read().unwrap_or_else(|e| e.into_inner());
                if let Some((cached_id, file)) = guard.as_ref()
                    && *cached_id == cur_id
                {
                    return Ok(file.clone());
                }
            }
            id
        }
    };

    let cached_footer = entry.cached_footer.get().cloned();
    let mut opts = session.open_options();
    if let Some(footer) = cached_footer.clone() {
        opts = opts.with_footer(footer);
    } else {
        // Load user metadata segments on first open so `validate_file_layout` verifies `prom.*`
        // segments before the footer is cached for this immutable entry.
        opts = opts.include_metadata();
    }
    if let Some(cache) = &entry.segment_cache
        && !matches!(entry.backing, FileBacking::Buffer(_))
    {
        opts = opts.with_segment_cache(Arc::clone(cache));
    }
    let file = match &entry.backing {
        FileBacking::Path(p) => opts.open_path(p).await?,
        FileBacking::Buffer(b) => opts.open_buffer(b.clone())?,
        FileBacking::ReadAt(r) => opts.open(Arc::clone(r)).await?,
    };
    if cached_footer.is_none() {
        validate_file_layout(&file, entry.schema.as_ref(), &entry.hot_labels)?;
        let _ = entry.cached_footer.set(file.footer().clone());
    }

    match cached_file {
        CachedFile::Buffer(cell) => {
            let cached = file.with_caching();
            let _ = cell.set(cached.clone());
            Ok(cached)
        }
        CachedFile::Path(slot) => {
            if let Some(cur_id) = runtime_id {
                let cached = file.with_caching();
                *slot.write().unwrap_or_else(|e| e.into_inner()) = Some((cur_id, cached.clone()));
                Ok(cached)
            } else {
                Ok(file)
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn scan_entry(
    session: &VortexSession,
    entry: &VortexFileEntry,
    cached_file: &CachedFile,
    matchers: &[(String, MatchOp, String, CompiledMatcher)],
    start_ms: i64,
    end_ms: i64,
    shard: Option<Shard>,
    retained_batches: &mut Vec<RecordBatch>,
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
    let exporter = ChunkArrowExporter::new(sub_schema, &entry.hot_labels)?;
    let mut ctx = session.create_execution_ctx();

    for arr in chunks {
        if arr.is_empty() {
            continue;
        }
        let batch = exporter.export(arr, &entry.hot_labels, &mut ctx)?;
        let batch_idx = retained_batches.len();
        let prev_chunks = out_chunks.len();
        filter_batch_rows(
            &batch,
            batch_idx,
            &entry.hot_labels,
            matchers,
            start_ms,
            end_ms,
            shard,
            out_chunks,
            union_labels,
        )?;
        // Retain only batches referenced by at least one `ChunkSamples::Slice`.
        if out_chunks.len() > prev_chunks {
            retained_batches.push(batch);
        }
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
    batch_idx: usize,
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

    // Pre-partition matchers once per batch to avoid per-row hot-label scans.
    let mut name_matchers: Vec<&CompiledMatcher> = Vec::new();
    let mut hot_matchers: Vec<(usize, &str, &CompiledMatcher)> = Vec::new();
    let mut residual_matchers: Vec<(&str, &CompiledMatcher)> = Vec::new();
    for (m_name, _, _, cm) in matchers {
        if m_name == COL_NAME {
            name_matchers.push(cm);
        } else if let Some(idx) = hot_cols.iter().position(|c| c.name == m_name) {
            hot_matchers.push((idx, m_name.as_str(), cm));
        } else {
            residual_matchers.push((m_name.as_str(), cm));
        }
    }

    let sample_inner = samples_list.values().as_struct();
    let ts_values = sample_inner
        .column(0)
        .as_primitive::<TimestampMillisecondType>()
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
        if name_matchers.iter().any(|cm| !cm.matches(metric_name)) {
            continue;
        }

        let typed_null = typed_struct.is_some_and(|t| t.is_null(r));

        // Fast-check shredded hot-label matchers before touching the residual Variant blob.
        if !typed_null {
            let mut rejected = false;
            for &(idx, _, cm) in &hot_matchers {
                let v = hot_col_value(&hot_cols[idx], metadata, r)?.unwrap_or("");
                if !cm.matches(v) {
                    rejected = true;
                    break;
                }
            }
            if rejected {
                continue;
            }
        }

        // Parse the residual Variant object once (zero allocations) and evaluate remaining
        // matchers via O(log k) borrowed field lookups before allocating any owned label strings.
        let residual_variant = (!residual_val.is_null(r))
            .then(|| Variant::try_new(metadata.value(r), residual_val.value(r)))
            .transpose()?;
        let residual_obj = residual_variant.as_ref().and_then(Variant::as_object);

        if typed_null {
            let mut rejected = false;
            for &(_, m_name, cm) in &hot_matchers {
                let v = residual_obj
                    .as_ref()
                    .and_then(|o| o.get(m_name))
                    .and_then(variant_to_str)
                    .unwrap_or("");
                if !cm.matches(v) {
                    rejected = true;
                    break;
                }
            }
            if rejected {
                continue;
            }
        }

        let mut residual_rejected = false;
        for &(m_name, cm) in &residual_matchers {
            let v = residual_obj
                .as_ref()
                .and_then(|o| o.get(m_name))
                .and_then(variant_to_str)
                .unwrap_or("");
            if !cm.matches(v) {
                residual_rejected = true;
                break;
            }
        }
        if residual_rejected {
            continue;
        }

        // Slice ascending chunk timestamps to `[start_ms, end_ms]` via binary search before
        // allocating any owned labels.
        let start = offsets[r] as usize;
        let end = offsets[r + 1] as usize;
        let row_ts = &ts_values[start..end];
        let lo = row_ts.partition_point(|&ts| ts < start_ms);
        let hi = row_ts.partition_point(|&ts| ts <= end_ms);
        if lo >= hi {
            continue;
        }

        let mut row_labels: Vec<(String, String)> =
            Vec::with_capacity(1 + hot_cols.len() + residual_obj.as_ref().map_or(0, |o| o.len()));
        row_labels.push((COL_NAME.to_owned(), metric_name.to_owned()));
        if !typed_null {
            for col in &hot_cols {
                if let Some(v) = hot_col_value(col, metadata, r)? {
                    row_labels.push((col.name.to_owned(), v.to_owned()));
                }
            }
        }
        if let Some(obj) = residual_obj {
            for (k, val) in obj.iter() {
                if !k.is_empty()
                    && k != COL_NAME
                    && let Some(s) = variant_to_str(val)
                    && !s.is_empty()
                {
                    row_labels.push((k.to_owned(), s.to_owned()));
                }
            }
        }

        // Stable sort + deduplicate identical keys (last write wins) so `build_promql_batch` can
        // merge labels with `label_names` in a single linear pass.
        row_labels.sort_by(|a, b| a.0.cmp(&b.0));
        let mut w = 0usize;
        for i in 0..row_labels.len() {
            if w > 0 && row_labels[w - 1].0 == row_labels[i].0 {
                row_labels.swap(w - 1, i);
            } else {
                if w != i {
                    row_labels.swap(w, i);
                }
                w += 1;
            }
        }
        row_labels.truncate(w);

        for (k, _) in &row_labels {
            if !union_labels.contains(k.as_str()) {
                union_labels.insert(k.clone());
            }
        }

        let scan_seq = out_chunks.len();
        out_chunks.push(MatchedChunk {
            series_id: sid,
            min_ts: row_ts[lo],
            max_ts: row_ts[hi - 1],
            precedence: (row_min_ts, scan_seq),
            labels: row_labels,
            samples: ChunkSamples::Slice {
                batch_idx,
                start: start + lo,
                end: start + hi,
            },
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
    batches: &[RecordBatch],
    block_start: i64,
    block_end: i64,
) -> std::result::Result<RecordBatch, arrow_schema::ArrowError> {
    let rows = chunks.len();
    let mut label_builders: Vec<StringViewBuilder> = (0..label_names.len())
        .map(|_| StringViewBuilder::with_capacity(rows).with_deduplicate_strings())
        .collect();
    let total_samples: usize = chunks.iter().map(|c| c.samples.len()).sum();
    let mut flat_ts = Vec::with_capacity(total_samples);
    let mut flat_val = Vec::with_capacity(total_samples);
    let mut offsets = Vec::with_capacity(rows + 1);
    offsets.push(0i32);
    let mut sid_b = UInt64Builder::with_capacity(rows);

    for chunk in chunks {
        // Both `label_names` and `chunk.labels` are strictly sorted by key.
        let mut ci = 0usize;
        for (idx, name) in label_names.iter().enumerate() {
            if let Some((k, v)) = chunk.labels.get(ci)
                && k == name
            {
                label_builders[idx].append_value(v);
                ci += 1;
            } else {
                label_builders[idx].append_value("");
            }
        }
        let (ts, vals) = chunk.samples.slices(batches);
        flat_ts.extend_from_slice(ts);
        flat_val.extend_from_slice(vals);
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use arrow_array::builder::{BinaryViewBuilder, Float64Builder, TimestampMillisecondBuilder};
    use arrow_buffer::NullBuffer;
    use parquet_variant::VariantBuilderExt;
    use parquet_variant_compute::VariantArrayBuilder;
    use prometheus_schema::{ColumnBounds, SchemaConfig, hot_variant_schema};

    use super::*;

    fn compile(
        matchers: &[(&str, MatchOp, &str)],
    ) -> Vec<(String, MatchOp, String, CompiledMatcher)> {
        matchers
            .iter()
            .map(|(n, op, v)| {
                let m = LabelMatcher {
                    op: *op,
                    name: (*n).to_owned(),
                    value: (*v).to_owned(),
                    pos_range: Default::default(),
                };
                (
                    m.name.clone(),
                    m.op,
                    m.value.clone(),
                    CompiledMatcher::compile(&m).unwrap(),
                )
            })
            .collect()
    }

    fn single_row_batch(
        schema: &SchemaRef,
        labels_col: ArrayRef,
        ts: i64,
        val: f64,
    ) -> RecordBatch {
        let mut name_b = StringViewBuilder::new();
        name_b.append_value("up");
        let mut sid_b = UInt64Builder::new();
        sid_b.append_value(42);
        let mut min_b = TimestampMillisecondBuilder::new();
        min_b.append_value(ts);
        let mut max_b = TimestampMillisecondBuilder::new();
        max_b.append_value(ts);

        let mut sts_b = TimestampMillisecondBuilder::new();
        sts_b.append_value(ts);
        let mut sval_b = Float64Builder::new();
        sval_b.append_value(val);
        let sample_struct = StructArray::try_new(
            sample_struct_fields(),
            vec![
                Arc::new(sts_b.finish()) as ArrayRef,
                Arc::new(sval_b.finish()) as ArrayRef,
            ],
            None,
        )
        .unwrap();
        let samples = ListArray::try_new(
            Arc::new(Field::new(
                "item",
                DataType::Struct(sample_struct_fields()),
                false,
            )),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1])),
            Arc::new(sample_struct),
            None,
        )
        .unwrap();

        let sub = projected_subschema(
            schema,
            &[
                COL_NAME,
                COL_SERIES_ID,
                COL_MIN_TS,
                COL_MAX_TS,
                COL_LABELS,
                COL_SAMPLES,
            ],
        );
        RecordBatch::try_new(
            sub,
            vec![
                Arc::new(name_b.finish()),
                Arc::new(sid_b.finish()),
                Arc::new(min_b.finish()),
                Arc::new(max_b.finish()),
                labels_col,
                Arc::new(samples),
            ],
        )
        .unwrap()
    }

    #[test]
    fn filter_batch_rows_handles_typed_null_and_hot_fallback_and_corrupt_variant() {
        let cfg = SchemaConfig::new(["namespace"]).unwrap();
        let schema = hot_variant_schema(&cfg);

        // 1. `typed_value` struct is NULL for row 0, while its child StringView holds a stale
        // placeholder `"shadowed"` and the true unshredded labels live in `residual_val`.
        let mut vb = VariantArrayBuilder::new(1);
        let mut obj = vb.new_object();
        obj.insert("namespace", "prod");
        obj.insert("handler", "/api");
        obj.insert("", "ignored_empty_key");
        obj.finish();
        let unshredded = vb.build();

        let mut ph_val = BinaryViewBuilder::new();
        ph_val.append_null();
        let mut ph_tv = StringViewBuilder::new();
        ph_tv.append_value("shadowed");
        let hot_field_struct = StructArray::try_new(
            Fields::from(vec![
                Field::new("value", DataType::BinaryView, true),
                Field::new("typed_value", DataType::Utf8View, true),
            ]),
            vec![Arc::new(ph_val.finish()), Arc::new(ph_tv.finish())],
            None,
        )
        .unwrap();
        let typed_null_struct = StructArray::try_new(
            Fields::from(vec![Field::new(
                "namespace",
                hot_field_struct.data_type().clone(),
                false,
            )]),
            vec![Arc::new(hot_field_struct)],
            Some(NullBuffer::from(vec![false])),
        )
        .unwrap();
        let labels_typed_null = StructArray::try_new(
            match schema.field_with_name(COL_LABELS).unwrap().data_type() {
                DataType::Struct(fs) => fs.clone(),
                _ => unreachable!(),
            },
            vec![
                Arc::new(unshredded.metadata_column().clone()),
                Arc::new(unshredded.value_column().clone()),
                Arc::new(typed_null_struct),
            ],
            None,
        )
        .unwrap();
        let batch_null = single_row_batch(&schema, Arc::new(labels_typed_null), 1_000, 1.0);

        // Positive hot matcher must match `"prod"` from residual_val (not early-reject as `""`).
        let mut out = Vec::new();
        let mut union = BTreeSet::new();
        filter_batch_rows(
            &batch_null,
            0,
            cfg.hot_labels(),
            &compile(&[("namespace", MatchOp::Equal, "prod")]),
            0,
            2_000,
            None,
            &mut out,
            &mut union,
        )
        .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].labels,
            vec![
                ("__name__".to_owned(), "up".to_owned()),
                ("handler".to_owned(), "/api".to_owned()),
                ("namespace".to_owned(), "prod".to_owned()),
            ]
        );

        // Negative hot matcher must reject `"prod"` (no false positive from skipping hot check).
        out.clear();
        filter_batch_rows(
            &batch_null,
            0,
            cfg.hot_labels(),
            &compile(&[("namespace", MatchOp::NotEqual, "prod")]),
            0,
            2_000,
            None,
            &mut out,
            &mut union,
        )
        .unwrap();
        assert!(out.is_empty());

        // Parent struct null must mask child `"shadowed"`.
        out.clear();
        filter_batch_rows(
            &batch_null,
            0,
            cfg.hot_labels(),
            &compile(&[("namespace", MatchOp::Equal, "shadowed")]),
            0,
            2_000,
            None,
            &mut out,
            &mut union,
        )
        .unwrap();
        assert!(out.is_empty());

        // 2. Non-null `typed_value` struct where `namespace.typed_value` is null and the string
        // lives in `namespace.value` (binary Variant fallback).
        let mut fb_vb = VariantArrayBuilder::new(1);
        fb_vb.append_variant(Variant::from("staging"));
        let fb_arr = fb_vb.build();
        let mut empty_res = BinaryViewBuilder::new();
        empty_res.append_null();
        let mut null_tv = StringViewBuilder::new();
        null_tv.append_null();
        let hot_fallback_struct = StructArray::try_new(
            Fields::from(vec![
                Field::new("value", DataType::BinaryView, true),
                Field::new("typed_value", DataType::Utf8View, true),
            ]),
            vec![
                Arc::new(fb_arr.value_column().clone()),
                Arc::new(null_tv.finish()),
            ],
            None,
        )
        .unwrap();
        let typed_fallback = StructArray::try_new(
            Fields::from(vec![Field::new(
                "namespace",
                hot_fallback_struct.data_type().clone(),
                false,
            )]),
            vec![Arc::new(hot_fallback_struct)],
            None,
        )
        .unwrap();
        let labels_fallback = StructArray::try_new(
            match schema.field_with_name(COL_LABELS).unwrap().data_type() {
                DataType::Struct(fs) => fs.clone(),
                _ => unreachable!(),
            },
            vec![
                Arc::new(fb_arr.metadata_column().clone()),
                Arc::new(empty_res.finish()),
                Arc::new(typed_fallback),
            ],
            None,
        )
        .unwrap();
        let batch_fb = single_row_batch(&schema, Arc::new(labels_fallback), 1_000, 1.0);
        out.clear();
        filter_batch_rows(
            &batch_fb,
            0,
            cfg.hot_labels(),
            &compile(&[("namespace", MatchOp::Equal, "staging")]),
            0,
            2_000,
            None,
            &mut out,
            &mut union,
        )
        .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].labels,
            vec![
                ("__name__".to_owned(), "up".to_owned()),
                ("namespace".to_owned(), "staging".to_owned()),
            ]
        );

        // 3. Corrupt residual Variant bytes propagate an error.
        let unshredded_cfg = SchemaConfig::new(Vec::<String>::new()).unwrap();
        let unshredded_schema = hot_variant_schema(&unshredded_cfg);
        let mut bad_meta = BinaryViewBuilder::new();
        bad_meta.append_value([0xffu8, 0xff]);
        let mut bad_val = BinaryViewBuilder::new();
        bad_val.append_value([0xffu8]);
        let bad_labels = StructArray::try_new(
            match unshredded_schema
                .field_with_name(COL_LABELS)
                .unwrap()
                .data_type()
            {
                DataType::Struct(fs) => fs.clone(),
                _ => unreachable!(),
            },
            vec![Arc::new(bad_meta.finish()), Arc::new(bad_val.finish())],
            None,
        )
        .unwrap();
        let bad_batch = single_row_batch(&unshredded_schema, Arc::new(bad_labels), 1_000, 1.0);
        assert!(
            filter_batch_rows(
                &bad_batch,
                0,
                unshredded_cfg.hot_labels(),
                &compile(&[]),
                0,
                2_000,
                None,
                &mut out,
                &mut union,
            )
            .is_err()
        );
    }

    #[test]
    fn file_may_match_never_prunes_non_eq_empty_or_non_hot_matchers() {
        let mut bounds = BTreeMap::new();
        bounds.insert("namespace".to_owned(), ColumnBounds::single("ns-a"));
        let meta = FileMeta {
            min_ts: 1_000,
            max_ts: 2_000,
            row_count: 1,
            sample_count: 1,
            size_bytes: 64,
            metric_names: vec!["up".to_owned()],
            hot_label_bounds: bounds,
            schema_version: SCHEMA_VERSION.to_owned(),
            layout: LAYOUT_CHUNK_HOT_VARIANT_V1.to_owned(),
            hot_labels: vec!["namespace".to_owned(), "pod".to_owned()],
        };

        // Inverted range is always pruned.
        assert!(!file_may_match(&meta, &compile(&[]), 1_500, 1_400));

        // Non-eq, empty hot value, and non-hot equality must never prune.
        for m in [
            vec![("namespace", MatchOp::NotEqual, "ns-a")],
            vec![("namespace", MatchOp::RegexEqual, "ns-.*")],
            vec![("namespace", MatchOp::RegexNotEqual, "ns-z")],
            vec![("pod", MatchOp::Equal, "")],
            vec![("handler", MatchOp::Equal, "/other")],
        ] {
            assert!(file_may_match(&meta, &compile(&m), 1_000, 2_000));
        }

        // Absent hot label with non-empty equality and out-of-bounds hot label must prune.
        assert!(!file_may_match(
            &meta,
            &compile(&[("pod", MatchOp::Equal, "p-1")]),
            1_000,
            2_000
        ));
        assert!(!file_may_match(
            &meta,
            &compile(&[("namespace", MatchOp::Equal, "ns-z")]),
            1_000,
            2_000
        ));
    }

    #[test]
    fn merge_overlapping_chunks_handles_staggered_chain_and_disjoint_runs() {
        use prometheus_schema::{STALE_NAN, STALE_NAN_BITS};

        let make_chunk =
            |series_id: u64, precedence: (i64, usize), samples: &[(i64, f64)]| MatchedChunk {
                series_id,
                min_ts: samples[0].0,
                max_ts: samples.last().unwrap().0,
                precedence,
                labels: vec![("__name__".to_owned(), "up".to_owned())],
                samples: ChunkSamples::Merged {
                    timestamps: samples.iter().map(|(t, _)| *t).collect(),
                    values: samples.iter().map(|(_, v)| *v).collect(),
                },
            };

        let mut chunks = Vec::new();
        // Disjoint prefix chunk on series 1.
        chunks.push(make_chunk(1, (0, 0), &[(0, 0.0)]));
        // Chain of 64 staggered chunks overlapping at every boundary: [10, 20], [20, 30], ...
        for k in 0..64i64 {
            let t0 = 10 + k * 10;
            let v0 = if k == 5 { STALE_NAN } else { (k * 100) as f64 };
            chunks.push(make_chunk(
                1,
                (t0, k as usize + 1),
                &[(t0, v0), (t0 + 10, (k * 100 + 1) as f64)],
            ));
        }
        // Disjoint suffix chunk on series 1 and separate series 2.
        chunks.push(make_chunk(1, (10_000, 100), &[(10_000, 9.0)]));
        chunks.push(make_chunk(2, (10, 101), &[(10, 42.0), (20, 43.0)]));

        merge_overlapping_chunks(&mut chunks, &[]);
        assert_eq!(chunks.len(), 4);
        assert_eq!((chunks[0].min_ts, chunks[0].max_ts), (0, 0));
        assert_eq!((chunks[1].min_ts, chunks[1].max_ts), (10, 650));
        let (ts, vals) = chunks[1].samples.slices(&[]);
        let expected_ts: Vec<i64> = (0..=64).map(|k| 10 + k * 10).collect();
        assert_eq!(ts, expected_ts.as_slice());
        assert_eq!(vals[0], 0.0);
        // Boundary `t = 60` appeared in chunk k=4 (as 401.0) and chunk k=5 (as STALE_NAN); k=4 wins.
        assert_eq!(vals[5], 401.0);
        assert_eq!(vals[64], 6301.0);
        assert_eq!((chunks[2].min_ts, chunks[2].max_ts), (10_000, 10_000));
        assert_eq!(chunks[3].series_id, 2);

        // Verify exact STALE_NAN bits survive when the winning chunk carries STALE_NAN.
        let mut stale = vec![
            make_chunk(1, (10, 0), &[(10, STALE_NAN), (20, 2.0)]),
            make_chunk(1, (10, 1), &[(10, 99.0), (30, 3.0)]),
        ];
        merge_overlapping_chunks(&mut stale, &[]);
        assert_eq!(stale.len(), 1);
        let (_, svals) = stale[0].samples.slices(&[]);
        assert_eq!(svals[0].to_bits(), STALE_NAN_BITS);
        assert_eq!((svals[1], svals[2]), (2.0, 3.0));

        // Even when trimming pushes an earlier-origin chunk after later-origin chunks in `min_ts`
        // order, `(origin_min_ts, scan_seq)` still determines the duplicate-timestamp winner.
        let mut staggered = vec![
            make_chunk(1, (20, 1), &[(20, 20.0), (30, 30.0)]),
            make_chunk(1, (25, 0), &[(25, 25.0), (40, 200.0)]),
            make_chunk(1, (10, 2), &[(40, 100.0)]),
        ];
        merge_overlapping_chunks(&mut staggered, &[]);
        assert_eq!(staggered.len(), 1);
        assert_eq!(staggered[0].precedence, (10, 2));
        let (sts, sv) = staggered[0].samples.slices(&[]);
        assert_eq!(sts, &[20, 25, 30, 40]);
        assert_eq!(sv, &[20.0, 25.0, 30.0, 100.0]);
    }
}
