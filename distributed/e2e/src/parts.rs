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

//! Parts an ingester cut, read back with PromQL.

use std::collections::{BTreeMap, BTreeSet};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt64Type};
use arrow_schema::SchemaRef;
use prometheus_schema::{
    COL_MAX_TS, COL_MIN_TS, COL_NAME, COL_SAMPLES, COL_SERIES_ID, ColumnBounds, FileMeta,
    LAYOUT_CHUNK_HOT_VARIANT_V1, SCHEMA_VERSION, SchemaConfig, hot_variant_schema,
};
use prometheus_vortex::{
    ByteBuffer, LocalVortexSource, VortexFileEntry, default_session, open_vortex_buffer,
    read_all_batches,
};
use promql_engine::{Engine, InstantResult, RangeQuery, series};

use crate::Result;
use crate::write::{Labels, SampleBits, Series};

/// One `.vortex` part, copied out of an ingester container.
#[derive(Clone)]
struct Part {
    tenant: String,
    path: String,
    bytes: ByteBuffer,
    meta: FileMeta,
    sample_bits: SampleBits,
}

/// Parts that ingesters cut, held in memory and queried with PromQL.
///
/// Ingesters do not serve queries, so this is how the harness reads back what was written: it
/// reads the same files a querier will. A snapshot holds the parts that were durable when it
/// was taken; take another to see later ones.
#[derive(Clone, Default)]
pub struct Parts {
    parts: Vec<Part>,
    schema: Option<SchemaRef>,
}

impl std::fmt::Debug for Parts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.parts.iter().map(|p| (&p.path, p.meta.sample_count)))
            .finish()
    }
}

impl Parts {
    /// Reads `files`, `(tenant, path, bytes)` triples, with the default schema.
    pub(crate) async fn read(files: Vec<(String, String, Vec<u8>)>) -> Result<Self> {
        let session = default_session();
        let schema = hot_variant_schema(&SchemaConfig::default());
        let mut parts = Vec::with_capacity(files.len());
        for (tenant, path, bytes) in files {
            let bytes = ByteBuffer::copy_from(bytes);
            let file = open_vortex_buffer(&session, bytes.clone())?;
            let batches = read_all_batches(&file, &schema)
                .await
                .map_err(|err| format!("reading {path}: {err}"))?;
            let meta = file_meta(&schema, &batches);
            let sample_bits = sample_bits(&batches);
            parts.push(Part {
                tenant,
                path,
                bytes,
                meta,
                sample_bits,
            });
        }
        parts.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(Self {
            parts,
            schema: Some(schema),
        })
    }

    /// Combines snapshots, such as those of every ingester of a cluster.
    pub fn merge(snapshots: impl IntoIterator<Item = Parts>) -> Self {
        snapshots
            .into_iter()
            .fold(Self::default(), |mut merged, snapshot| {
                merged.schema = merged.schema.or(snapshot.schema);
                merged.parts.extend(snapshot.parts);
                merged
            })
    }

    /// The parts of `tenant` only.
    #[must_use]
    pub fn tenant(&self, tenant: &str) -> Self {
        Self {
            parts: self
                .parts
                .iter()
                .filter(|p| p.tenant == tenant)
                .cloned()
                .collect(),
            schema: self.schema.clone(),
        }
    }

    /// Tenants that have parts.
    pub fn tenants(&self) -> BTreeSet<String> {
        self.parts.iter().map(|p| p.tenant.clone()).collect()
    }

    /// Number of parts.
    pub fn len(&self) -> usize {
        self.parts.len()
    }

    /// Whether there are no parts.
    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }

    /// Container paths of the parts, sorted.
    pub fn paths(&self) -> Vec<&str> {
        self.parts.iter().map(|p| p.path.as_str()).collect()
    }

    /// Number of samples in all parts.
    pub fn sample_count(&self) -> u64 {
        self.parts.iter().map(|p| p.meta.sample_count).sum()
    }

    /// Number of chunk rows in all parts. A series has a row in every part it has samples in.
    pub fn row_count(&self) -> u64 {
        self.parts.iter().map(|p| p.meta.row_count).sum()
    }

    /// Every sample in the parts, read straight from their rows rather than through PromQL.
    ///
    /// Unlike [`Self::raw_series`], this keeps every stored sample: duplicates that PromQL would
    /// merge, and stale markers that range selectors drop. Compare it with
    /// [`write::sample_bits`](crate::write::sample_bits) of what was written to show that every
    /// sample was stored exactly once, with the same value bits.
    pub fn sample_bits(&self) -> SampleBits {
        let mut out = SampleBits::new();
        for part in &self.parts {
            for (series_id, samples) in &part.sample_bits {
                out.entry(*series_id).or_default().extend(samples);
            }
        }
        for samples in out.values_mut() {
            samples.sort_unstable();
        }
        out
    }

    /// Every series in the parts with all of its samples, sorted by labels, as PromQL reads
    /// them: stale markers are left out, as range selectors do. See [`Self::sample_bits`].
    pub async fn raw_series(&self) -> Result<Vec<Series>> {
        self.select(r#"{__name__=~".+"}"#).await
    }

    /// The series that `selector`, a PromQL instant vector selector such as
    /// `up{job="api"}`, matches, with all of their samples, sorted by labels.
    ///
    /// Series that have samples in several parts come back as one series.
    pub async fn select(&self, selector: &str) -> Result<Vec<Series>> {
        let Some((min_ts, max_ts)) = self.time_range() else {
            return Ok(Vec::new());
        };
        // A range selector is open on the left, so it reaches one millisecond further back.
        let query = format!("{selector}[{}ms]", max_ts - min_ts + 1);
        match self
            .engine_source(|engine, source| async move {
                engine.instant_query_async(&source, &query, max_ts).await
            })
            .await?
        {
            InstantResult::Matrix(batches) => to_series(&batches),
            other => Err(format!("{selector} is not a vector selector: {other:?}").into()),
        }
    }

    /// Evaluates `query` at `at_ms`, returning each series of an instant vector result with its
    /// one sample.
    pub async fn instant_query(&self, query: &str, at_ms: i64) -> Result<Vec<Series>> {
        match self
            .engine_source(|engine, source| async move {
                engine.instant_query_async(&source, query, at_ms).await
            })
            .await?
        {
            InstantResult::Vector(batches) => to_series(&batches),
            InstantResult::Scalar(value) => Ok(vec![Series::from_parts(
                Labels::new(),
                vec![(at_ms, value)],
            )]),
            other => Err(format!("{query} is not an instant vector or scalar: {other:?}").into()),
        }
    }

    /// Evaluates `query` from `start_ms` to `end_ms` every `step_ms`.
    pub async fn range_query(
        &self,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
    ) -> Result<Vec<Series>> {
        let range = RangeQuery::new(start_ms, end_ms, step_ms);
        let batches = self
            .engine_source(|engine, source| async move {
                engine.range_query_async(&source, query, &range).await
            })
            .await?;
        to_series(&batches)
    }

    fn time_range(&self) -> Option<(i64, i64)> {
        let parts = self.parts.iter().filter(|p| p.meta.row_count > 0);
        let min = parts.clone().map(|p| p.meta.min_ts).min()?;
        let max = parts.map(|p| p.meta.max_ts).max()?;
        Some((min, max))
    }

    async fn engine_source<F, Fut, T>(&self, query: F) -> Result<T>
    where
        F: FnOnce(Engine, LocalVortexSource) -> Fut,
        Fut: Future<Output = Result<T, promql_engine::EngineError>>,
    {
        let schema = self
            .schema
            .clone()
            .unwrap_or_else(|| hot_variant_schema(&SchemaConfig::default()));
        let entries = self
            .parts
            .iter()
            .map(|p| VortexFileEntry::from_buffer(p.bytes.clone(), p.meta.clone(), schema.clone()))
            .collect::<Result<Vec<_>, _>>()?;
        let source = LocalVortexSource::from_entries(default_session(), entries);
        Ok(query(Engine::new(), source).await?)
    }
}

/// Builds the [`FileMeta`] a writer would have recorded, from the rows of a part.
///
/// The hot label bounds cover every value, so that queries never prune a part: the harness reads
/// parts to check what is in them, not to test pruning.
fn file_meta(schema: &SchemaRef, batches: &[RecordBatch]) -> FileMeta {
    let mut meta = FileMeta {
        min_ts: i64::MAX,
        max_ts: i64::MIN,
        row_count: 0,
        sample_count: 0,
        size_bytes: 0,
        metric_names: Vec::new(),
        hot_label_bounds: BTreeMap::new(),
        schema_version: SCHEMA_VERSION.to_owned(),
        layout: LAYOUT_CHUNK_HOT_VARIANT_V1.to_owned(),
        hot_labels: prometheus_schema::validate_schema(schema).unwrap_or_default(),
    };
    let mut names = BTreeSet::new();
    for batch in batches {
        let min = batch[COL_MIN_TS].as_primitive::<TimestampMillisecondType>();
        let max = batch[COL_MAX_TS].as_primitive::<TimestampMillisecondType>();
        meta.min_ts = min.values().iter().copied().fold(meta.min_ts, i64::min);
        meta.max_ts = max.values().iter().copied().fold(meta.max_ts, i64::max);
        meta.row_count += batch.num_rows() as u64;
        meta.sample_count += batch[COL_SAMPLES].as_list::<i32>().values().len() as u64;
        let batch_names = batch[COL_NAME].as_string_view();
        names.extend(batch_names.iter().flatten().map(str::to_owned));
    }
    meta.metric_names = names.into_iter().collect();
    let every_value = ColumnBounds {
        min: String::new(),
        max: char::MAX.to_string(),
    };
    meta.hot_label_bounds = meta
        .hot_labels
        .iter()
        .map(|label| (label.clone(), every_value.clone()))
        .collect();
    if meta.row_count == 0 {
        (meta.min_ts, meta.max_ts) = (0, 0);
    }
    meta
}

/// The samples of the rows of `batches` by `series_id`, in row order.
fn sample_bits(batches: &[RecordBatch]) -> SampleBits {
    let mut out = SampleBits::new();
    for batch in batches {
        let ids = batch[COL_SERIES_ID].as_primitive::<UInt64Type>();
        let samples = batch[COL_SAMPLES].as_list::<i32>();
        for row in 0..batch.num_rows() {
            let row_samples = samples.value(row);
            let row_samples = row_samples.as_struct();
            let ts = row_samples
                .column(0)
                .as_primitive::<TimestampMillisecondType>();
            let values = row_samples.column(1).as_primitive::<Float64Type>();
            out.entry(ids.value(row)).or_default().extend(
                ts.values()
                    .iter()
                    .zip(values.values().iter())
                    .map(|(&t, v)| (t, v.to_bits())),
            );
        }
    }
    out
}

fn to_series(batches: &[RecordBatch]) -> Result<Vec<Series>> {
    let mut out: Vec<Series> = series::coalesce(series::decode(batches)?)?
        .iter()
        .map(|s| {
            let labels = s
                .labels()
                .filter(|(_, v)| !v.is_empty())
                .map(|(k, v)| (k.to_owned(), v.to_owned()))
                .collect();
            let samples = s
                .timestamps()
                .iter()
                .copied()
                .zip(s.values().iter().copied())
                .collect();
            Series::from_parts(labels, samples)
        })
        .collect();
    out.sort_by(|a, b| a.labels().cmp(b.labels()));
    Ok(out)
}
