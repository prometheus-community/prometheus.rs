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

//! Cross-protocol parity tests verifying OTAP and Remote Write 2.0 normalize identical
//! metric streams into identical canonical Arrow rows, `series_id`s, and `STALE_NAN` bits.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float64Type, TimestampMillisecondType, UInt8Type, UInt16Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, DictionaryArray, Float64Array, RecordBatch, StringArray, StructArray,
    TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array,
};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use parquet_variant::Variant;
use parquet_variant_compute::VariantArray;
use prometheus_ingest::{
    DATA_POINT_FLAG_NO_RECORDED_VALUE, IngestBatch, IngestConfig, OtapConfig, OtapMetricBatch,
    OtapNormalizer, OtapPayloadType, RW2_CONTENT_TYPE, Rw2Config, Rw2Decoder,
};
use prometheus_schema::{is_stale_nan, validate_schema};

#[derive(Debug, PartialEq, Eq)]
struct CanonicalRow {
    name: String,
    series_id: u64,
    timestamp_ms: i64,
    value_bits: u64,
    stale_nan: bool,
    labels: BTreeMap<String, String>,
}

fn extract_rows(out: &IngestBatch) -> Vec<CanonicalRow> {
    let batch = &out.batch;
    let hot_labels = validate_schema(batch.schema().as_ref()).unwrap();
    let names = batch.column(0).as_string_view();
    let series_ids = batch.column(1).as_primitive::<UInt64Type>();
    let va = VariantArray::try_new(batch.column(4).as_ref()).unwrap();
    let metadata = va.metadata_column().as_binary_view();
    let residual_val = va.value_column().as_binary_view();
    let typed_struct = va.typed_value_column().map(|t| t.as_struct());
    let samples = batch.column(5).as_list::<i32>();
    let inner = samples.values().as_struct();
    let timestamps = inner.column(0).as_primitive::<TimestampMillisecondType>();
    let values = inner.column(1).as_primitive::<Float64Type>();
    let offsets = samples.value_offsets();

    let mut rows = Vec::new();
    for row in 0..batch.num_rows() {
        let mut labels = BTreeMap::new();
        if let Some(typed) = typed_struct
            && !typed.is_null(row)
        {
            for key in &hot_labels {
                let hs = typed.column_by_name(key).unwrap().as_struct();
                let sv = hs.column_by_name("typed_value").unwrap().as_string_view();
                if !hs.is_null(row) && !sv.is_null(row) && !sv.value(row).is_empty() {
                    labels.insert(key.clone(), sv.value(row).to_owned());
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
                        labels.insert(k.to_owned(), s.to_owned());
                    }
                }
            }
        }
        for i in (offsets[row] as usize)..(offsets[row + 1] as usize) {
            let val = values.value(i);
            rows.push(CanonicalRow {
                name: names.value(row).to_owned(),
                series_id: series_ids.value(row),
                timestamp_ms: timestamps.value(i),
                value_bits: val.to_bits(),
                stale_nan: is_stale_nan(val),
                labels: labels.clone(),
            });
        }
    }
    rows.sort_by(|a, b| {
        a.name
            .cmp(&b.name)
            .then_with(|| a.series_id.cmp(&b.series_id))
            .then_with(|| a.timestamp_ms.cmp(&b.timestamp_ms))
            .then_with(|| a.value_bits.cmp(&b.value_bits))
    });
    rows
}

/// Builds an OTAP batch matching the exact Go RW 2.0 fixture in `testdata/ingest/rw2/basic.snappy.bin`,
/// using the same schema shapes emitted by `prometheus/scrape.rs`.
fn build_otap_matching_go_rw2_fixture() -> OtapMetricBatch {
    let plain = HashMap::from([("encoding".to_owned(), "plain".to_owned())]);

    let res_fields = Fields::from(vec![
        Field::new("id", DataType::UInt16, false).with_metadata(plain.clone()),
    ]);
    let res_struct = StructArray::new(
        res_fields.clone(),
        vec![Arc::new(UInt16Array::from(vec![0u16, 0, 0])) as ArrayRef],
        None,
    );
    let metrics = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt16, false).with_metadata(plain.clone()),
            Field::new("resource", DataType::Struct(res_fields), false),
            Field::new("metric_type", DataType::UInt8, false),
            Field::new("name", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(UInt16Array::from(vec![0u16, 1, 2])),
            Arc::new(res_struct),
            Arc::new(UInt8Array::from(vec![2u8, 1, 4])),
            Arc::new(StringArray::from(vec![
                "http_requests_total",
                "http.server.duration.seconds",
                "rpc_duration_seconds",
            ])),
        ],
    )
    .unwrap();

    // 6 scalar data points matching rows 0..6 of the Go RW 2.0 fixture.
    let dp = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt32, false).with_metadata(plain.clone()),
            Field::new("parent_id", DataType::UInt16, false).with_metadata(plain.clone()),
            Field::new(
                "time_unix_nano",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new("double_value", DataType::Float64, true),
            Field::new("flags", DataType::UInt32, false),
        ])),
        vec![
            Arc::new(UInt32Array::from(vec![0u32, 1, 2, 3, 4, 5])),
            Arc::new(UInt16Array::from(vec![0u16, 0, 0, 0, 1, 1])),
            Arc::new(
                TimestampNanosecondArray::from(vec![
                    1_700_000_000_000_000_000i64,
                    1_700_000_015_000_000_000,
                    1_700_000_030_000_000_000,
                    1_700_000_000_000_000_000,
                    1_700_000_005_000_000_000,
                    1_700_000_020_000_000_000,
                ])
                .with_timezone("UTC"),
            ),
            Arc::new(Float64Array::from(vec![
                Some(42.5),
                Some(50.0),
                None,
                Some(42.5),
                Some(-0.125),
                Some(std::f64::consts::PI),
            ])),
            Arc::new(UInt32Array::from(vec![
                0u32,
                0,
                DATA_POINT_FLAG_NO_RECORDED_VALUE,
                0,
                0,
                0,
            ])),
        ],
    )
    .unwrap();

    // Attributes using Dict(UInt8, Utf8) keys and Dict(UInt16, Utf8) values (scrape.rs schema).
    let key_names = vec!["job", "method", "replica", "status", "env", "service.name"];
    let val_names = vec!["api", "GET", "ha-a", "ha-b", "200", "prod", "checkout-π"];
    let mut pids = Vec::new();
    let mut k_idx = Vec::new();
    let mut v_idx = Vec::new();

    for (dp_id, rep) in [(0u32, 2u16), (1, 2), (2, 3), (3, 3)] {
        for (k, v) in [(0u8, 0u16), (1, 1), (2, rep), (3, 4)] {
            pids.push(dp_id);
            k_idx.push(k);
            v_idx.push(v);
        }
    }
    for dp_id in [4u32, 5] {
        for (k, v) in [(4u8, 5u16), (5, 6)] {
            pids.push(dp_id);
            k_idx.push(k);
            v_idx.push(v);
        }
    }

    let key_dict = DictionaryArray::<UInt8Type>::try_new(
        UInt8Array::from(k_idx),
        Arc::new(StringArray::from(key_names)),
    )
    .unwrap();
    let val_dict = DictionaryArray::<UInt16Type>::try_new(
        UInt16Array::from(v_idx),
        Arc::new(StringArray::from(val_names)),
    )
    .unwrap();
    let dp_attrs = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("parent_id", DataType::UInt32, false).with_metadata(plain.clone()),
            Field::new("key", key_dict.data_type().clone(), false),
            Field::new("type", DataType::UInt8, false),
            Field::new("str", val_dict.data_type().clone(), true),
        ])),
        vec![
            Arc::new(UInt32Array::from(pids.clone())),
            Arc::new(key_dict),
            Arc::new(UInt8Array::from(vec![1u8; pids.len()])),
            Arc::new(val_dict),
        ],
    )
    .unwrap();

    // One skipped exponential histogram data point (matching the 1 histogram in Go RW 2.0 fixture).
    let exp_hist = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("parent_id", DataType::UInt16, false).with_metadata(plain),
        ])),
        vec![Arc::new(UInt16Array::from(vec![2u16]))],
    )
    .unwrap();

    OtapMetricBatch::default()
        .with_table(OtapPayloadType::UnivariateMetrics, metrics)
        .with_table(OtapPayloadType::NumberDataPoints, dp)
        .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs)
        .with_table(OtapPayloadType::ExpHistogramDataPoints, exp_hist)
}

#[test]
fn otap_matches_go_rw2_fixture_row_for_row() {
    let fixture_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../testdata/ingest/rw2/basic.snappy.bin");
    let snappy_bytes = std::fs::read(fixture_path).unwrap();

    let ingest_cfg = IngestConfig::default()
        .with_replica_labels(["replica"])
        .unwrap();

    let mut rw2 = Rw2Decoder::new(Rw2Config::default().with_ingest(ingest_cfg.clone()));
    let rw2_out = rw2
        .decode_http(RW2_CONTENT_TYPE, ["snappy"], &snappy_bytes)
        .unwrap();

    let mut otap = OtapNormalizer::new(OtapConfig::default().with_ingest(ingest_cfg).unwrap());
    let otap_out = otap
        .normalize(&build_otap_matching_go_rw2_fixture())
        .unwrap();

    assert_eq!(
        otap_out.stats.written_samples,
        rw2_out.stats.written_samples
    );
    assert_eq!(
        otap_out.stats.skipped_histograms,
        rw2_out.stats.skipped_histograms
    );
    // Coalesced OTAP series chunks must match RW 2.0 chunk-for-chunk, including FileMeta bounds.
    assert_eq!(otap_out.batch.num_rows(), rw2_out.batch.num_rows());
    assert_eq!(otap_out.meta, rw2_out.meta);
    assert_eq!(otap_out.batch, rw2_out.batch);

    let rw2_rows = extract_rows(&rw2_out);
    let otap_rows = extract_rows(&otap_out);
    assert_eq!(otap_rows, rw2_rows);
    assert!(
        otap_rows
            .iter()
            .any(|r| r.name == "http_requests_total" && r.stale_nan)
    );
    let http_ids: Vec<u64> = otap_rows
        .iter()
        .filter(|r| r.name == "http_requests_total")
        .map(|r| r.series_id)
        .collect();
    assert_eq!(http_ids.len(), 4);
    assert!(http_ids.iter().all(|&id| id == http_ids[0]));
}
