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

//! Benchmarks converting OTAP `SummaryDataPoints` and `SummaryDpAttrs` to `_sum`, `_count` and
//! quantile series with [`OtapNormalizer`]. `otap_ingest` covers number data points and the wire
//! formats, so this one starts from decoded Arrow tables.
//!
//! `MB/s` is relative to the Arrow memory size of the input tables.
//!
//! Recommended CLI invocation:
//! ```sh
//! mise run bench -p prometheus-ingest --bench otap_summary -- -- \
//!   -bench '^OtapSummary' -benchtime 500ms -count 6 -benchmem > otap_summary.txt
//! benchstat otap_summary.txt
//! ```

use std::hint::black_box;
use std::sync::Arc;

use arrow_array::builder::{Float64Builder, ListBuilder, StructBuilder};
use arrow_array::types::UInt8Type;
use arrow_array::{
    ArrayRef, DictionaryArray, Float64Array, RecordBatch, StringArray, TimestampNanosecondArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field};
use benchfmt::{CountingAlloc, Suite};
use prometheus_ingest::{OtapConfig, OtapMetricBatch, OtapNormalizer, OtapPayloadType};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

const METRICS: [&str; 4] = [
    "go_gc_duration_seconds",
    "http_request_duration_seconds",
    "prometheus_target_interval_length_seconds",
    "rpc_duration_seconds",
];
const METHODS: [&str; 3] = ["GET", "POST", "PUT"];
const STATUSES: [&str; 3] = ["200", "201", "500"];

const BASE_TS_NS: i64 = 1_700_000_000_000_000_000;
const STEP_NS: i64 = 15_000_000_000;

fn dict(keys: Vec<u8>, values: &[&str]) -> ArrayRef {
    let values = Arc::new(StringArray::from(values.to_vec()));
    Arc::new(DictionaryArray::<UInt8Type>::try_new(UInt8Array::from(keys), values).unwrap())
}

/// Builds tables without `encoding` metadata, which means delta-encoded ids and quasi-delta
/// attribute parent ids, as otel-arrow sends them.
fn build_batch(num_series: usize, quantiles: &[f64], samples_per_series: usize) -> OtapMetricBatch {
    let metrics = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(UInt16Array::from(vec![0u16, 1, 1, 1])) as ArrayRef,
        ),
        ("name", dict(vec![0, 1, 2, 3], &METRICS)),
    ])
    .unwrap();

    let points = num_series * samples_per_series;
    let mut parent_ids = Vec::with_capacity(points);
    let mut timestamps = Vec::with_capacity(points);
    let mut values = Vec::with_capacity(points * quantiles.len());
    // (key, value, data point id)
    let mut attrs: Vec<(u8, String, u32)> = Vec::with_capacity(points * 4);
    for series in 0..num_series {
        // Series of one metric are consecutive, so parent ids increase.
        let metric = series * METRICS.len() / num_series;
        for sample in 0..samples_per_series {
            let id = parent_ids.len() as u32;
            parent_ids.push(metric as u16);
            timestamps.push(BASE_TS_NS + sample as i64 * STEP_NS);
            values.extend(
                quantiles
                    .iter()
                    .map(|q| q * (series + 1) as f64 + sample as f64),
            );
            attrs.push((0, "api".to_owned(), id));
            attrs.push((1, METHODS[series % METHODS.len()].to_owned(), id));
            attrs.push((2, format!("pod-{series:05}"), id));
            attrs.push((3, STATUSES[series % STATUSES.len()].to_owned(), id));
        }
    }

    let element_fields = vec![
        Field::new("quantile", DataType::Float64, false),
        Field::new("value", DataType::Float64, false),
    ];
    let mut lists = ListBuilder::new(StructBuilder::from_fields(element_fields, values.len()));
    for point in 0..points {
        let elements = lists.values();
        for (i, &quantile) in quantiles.iter().enumerate() {
            let value = values[point * quantiles.len() + i];
            for (column, v) in [quantile, value].into_iter().enumerate() {
                elements
                    .field_builder::<Float64Builder>(column)
                    .unwrap()
                    .append_value(v);
            }
            elements.append(true);
        }
        lists.append(true);
    }
    let mut previous = 0;
    let parent_deltas = parent_ids.iter().map(|&id: &u16| {
        let delta = id - previous;
        previous = id;
        delta
    });
    let data_points = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(UInt32Array::from_iter_values(
                (0..points).map(|i| u32::from(i > 0)),
            )) as ArrayRef,
        ),
        (
            "parent_id",
            Arc::new(UInt16Array::from_iter_values(parent_deltas)),
        ),
        (
            "time_unix_nano",
            Arc::new(TimestampNanosecondArray::from(timestamps)),
        ),
        (
            "count",
            Arc::new(UInt64Array::from_iter_values(0..points as u64)),
        ),
        (
            "sum",
            Arc::new(Float64Array::from_iter_values(
                (0..points).map(|i| i as f64 * 1.25),
            )),
        ),
        ("quantile", Arc::new(lists.finish())),
    ])
    .unwrap();

    attrs.sort_unstable();
    let parent_ids = (0..attrs.len()).map(|i| {
        let (key, value, id) = &attrs[i];
        match i.checked_sub(1).map(|p| &attrs[p]) {
            Some((k, v, previous)) if k == key && v == value => id - previous,
            _ => *id,
        }
    });
    let data_point_attrs = RecordBatch::try_from_iter([
        (
            "parent_id",
            Arc::new(UInt32Array::from_iter_values(parent_ids)) as ArrayRef,
        ),
        (
            "key",
            dict(
                attrs.iter().map(|a| a.0).collect(),
                &["job", "method", "pod", "status"],
            ),
        ),
        ("type", Arc::new(UInt8Array::from(vec![1u8; attrs.len()]))),
        (
            "str",
            Arc::new(StringArray::from_iter_values(attrs.iter().map(|a| &a.1))),
        ),
    ])
    .unwrap();

    OtapMetricBatch::default()
        .with_table(OtapPayloadType::UnivariateMetrics, metrics)
        .with_table(OtapPayloadType::SummaryDataPoints, data_points)
        .with_table(OtapPayloadType::SummaryDpAttrs, data_point_attrs)
}

fn main() {
    let mut suite = Suite::from_env("prometheus-ingest").with_alloc(&ALLOC);

    // More than 16 quantiles are looked up through a `HashMap` instead of linearly.
    let few = vec![0.5, 0.9, 0.99];
    let many: Vec<f64> = (1..=20).map(|i| f64::from(i) / 20.0).collect();
    for (num_series, quantiles, samples_per_series) in [
        (1_000, Vec::new(), 1),
        (1_000, few.clone(), 1),
        (1_000, few, 16),
        (1_000, many.clone(), 1),
        (1_000, many, 16),
    ] {
        let batch = build_batch(num_series, &quantiles, samples_per_series);
        let bytes: usize = batch
            .iter_tables()
            .map(|(_, table)| table.get_array_memory_size())
            .sum();
        let output_series = (num_series * (2 + quantiles.len())) as u64;
        let name = format!(
            "OtapSummary/series={num_series}/quantiles={}/samples={samples_per_series}",
            quantiles.len()
        );
        suite = suite.bench(name, move |b| {
            let mut normalizer = OtapNormalizer::new(OtapConfig::default());
            let (_, stats) = normalizer.normalize(&batch).unwrap();
            assert_eq!(stats.series, output_series);
            assert_eq!(
                stats.written_samples,
                output_series * samples_per_series as u64
            );

            b.set_bytes(bytes as u64);
            b.report_allocs();
            b.reset_timer();
            while b.keep_running() {
                black_box(normalizer.normalize(black_box(&batch)).unwrap());
            }
        });
    }

    suite.run();
}
