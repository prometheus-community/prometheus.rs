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
//! metric streams into identical canonical Arrow batches, `FileMeta`, `series_id`s,
//! hot-vs-residual shredding, and `STALE_NAN` bits across plain, delta, quasi-delta,
//! resource-promoted, and Arrow Flight inputs.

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

fn extract_rows_and_verify_shredding(out: &IngestBatch) -> Vec<CanonicalRow> {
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
        let mut hot_seen = BTreeMap::new();
        if let Some(typed) = typed_struct
            && !typed.is_null(row)
        {
            for key in &hot_labels {
                let hs = typed.column_by_name(key).unwrap().as_struct();
                let sv = hs.column_by_name("typed_value").unwrap().as_string_view();
                if !hs.is_null(row) && !sv.is_null(row) && !sv.value(row).is_empty() {
                    hot_seen.insert(key.clone(), sv.value(row).to_owned());
                }
            }
        }
        let mut residual_seen = BTreeMap::new();
        if !residual_val.is_null(row) {
            let v = Variant::try_new(metadata.value(row), residual_val.value(row)).unwrap();
            if let Some(obj) = v.as_object() {
                for (k, val) in obj.iter() {
                    if let Some(s) = val.as_string()
                        && !s.is_empty()
                    {
                        residual_seen.insert(k.to_owned(), s.to_owned());
                    }
                }
            }
        }

        // Verify hot-vs-residual shredding placement matches rw2_fixtures.rs.
        assert!(!hot_seen.contains_key("replica"));
        assert!(!residual_seen.contains_key("replica"));
        if row == 0 {
            assert!(hot_seen.is_empty());
            assert_eq!(
                residual_seen,
                BTreeMap::from([
                    ("env".to_owned(), "prod".to_owned()),
                    ("service.name".to_owned(), "checkout-π".to_owned()),
                ])
            );
        } else {
            assert_eq!(
                hot_seen,
                BTreeMap::from([("job".to_owned(), "api".to_owned())])
            );
            assert_eq!(
                residual_seen,
                BTreeMap::from([
                    ("method".to_owned(), "GET".to_owned()),
                    ("status".to_owned(), "200".to_owned()),
                ])
            );
        }

        let mut labels = hot_seen;
        labels.extend(residual_seen);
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
    rows
}

#[derive(Clone, Copy)]
enum FixtureEncoding {
    Plain,
    Delta,
    QuasiDeltaDefaultMeta,
    ResourcePromoted,
}

fn delta_u16(vals: &[u16]) -> Vec<u16> {
    let mut out = Vec::with_capacity(vals.len());
    let mut prev = 0u16;
    for &v in vals {
        out.push(v.wrapping_sub(prev));
        prev = v;
    }
    out
}

fn delta_u32(vals: &[u32]) -> Vec<u32> {
    let mut out = Vec::with_capacity(vals.len());
    let mut prev = 0u32;
    for &v in vals {
        out.push(v.wrapping_sub(prev));
        prev = v;
    }
    out
}

/// Builds an OTAP batch matching the exact Go RW 2.0 fixture in `testdata/ingest/rw2/basic.snappy.bin`,
/// using the schema shapes emitted by `prometheus/scrape.rs` and `open-telemetry/otel-arrow`.
fn build_otap_matching_go_rw2_fixture(enc: FixtureEncoding) -> OtapMetricBatch {
    let plain = HashMap::from([("encoding".to_owned(), "plain".to_owned())]);
    let delta = HashMap::from([("encoding".to_owned(), "delta".to_owned())]);

    let (id_meta, use_delta_ids) = match enc {
        FixtureEncoding::Plain | FixtureEncoding::ResourcePromoted => (plain.clone(), false),
        FixtureEncoding::Delta => (delta.clone(), true),
        // Omitted metadata defaults to delta for IDs and quasi-delta for attribute parent_ids.
        FixtureEncoding::QuasiDeltaDefaultMeta => (HashMap::new(), true),
    };

    let raw_res_ids = match enc {
        FixtureEncoding::ResourcePromoted => vec![0u16, 1, 1],
        _ => vec![0u16, 0, 0],
    };
    let res_ids = if use_delta_ids {
        delta_u16(&raw_res_ids)
    } else {
        raw_res_ids
    };
    let raw_metric_ids = vec![0u16, 1, 2];
    let metric_ids = if use_delta_ids {
        delta_u16(&raw_metric_ids)
    } else {
        raw_metric_ids
    };

    let res_fields = Fields::from(vec![
        Field::new("id", DataType::UInt16, false).with_metadata(id_meta.clone()),
    ]);
    let res_struct = StructArray::new(
        res_fields.clone(),
        vec![Arc::new(UInt16Array::from(res_ids)) as ArrayRef],
        None,
    );
    let metrics = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt16, false).with_metadata(id_meta.clone()),
            Field::new("resource", DataType::Struct(res_fields), false),
            Field::new("metric_type", DataType::UInt8, false),
            Field::new("name", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(UInt16Array::from(metric_ids)),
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

    // 6 scalar data points matching the Go RW 2.0 fixture.
    let raw_dp_ids = vec![0u32, 1, 2, 3, 4, 5];
    let raw_dp_pids = vec![0u16, 0, 0, 0, 1, 1];
    let dp_ids = if use_delta_ids {
        delta_u32(&raw_dp_ids)
    } else {
        raw_dp_ids
    };
    let dp_pids = if use_delta_ids {
        delta_u16(&raw_dp_pids)
    } else {
        raw_dp_pids
    };

    let dp = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt32, false).with_metadata(id_meta.clone()),
            Field::new("parent_id", DataType::UInt16, false).with_metadata(id_meta.clone()),
            Field::new(
                "time_unix_nano",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new("double_value", DataType::Float64, true),
            Field::new("flags", DataType::UInt32, false),
        ])),
        vec![
            Arc::new(UInt32Array::from(dp_ids)),
            Arc::new(UInt16Array::from(dp_pids)),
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
    let mut rows: Vec<(u32, u8, u16)> = Vec::new();

    for (dp_id, rep) in [(0u32, 2u16), (1, 2), (2, 3), (3, 3)] {
        if !matches!(enc, FixtureEncoding::ResourcePromoted) {
            rows.push((dp_id, 0u8, 0u16)); // job=api
        }
        rows.push((dp_id, 1u8, 1u16)); // method=GET
        rows.push((dp_id, 2u8, rep)); // replica=ha-a|ha-b
        rows.push((dp_id, 3u8, 4u16)); // status=200
    }
    for dp_id in [4u32, 5] {
        rows.push((dp_id, 4u8, 5u16)); // env=prod
        rows.push((dp_id, 5u8, 6u16)); // service.name=checkout-π
    }

    let (attr_pids, k_idx, v_idx, attr_pid_meta) = match enc {
        FixtureEncoding::Plain | FixtureEncoding::ResourcePromoted => {
            let pids: Vec<u32> = rows.iter().map(|r| r.0).collect();
            let ks: Vec<u8> = rows.iter().map(|r| r.1).collect();
            let vs: Vec<u16> = rows.iter().map(|r| r.2).collect();
            (pids, ks, vs, plain.clone())
        }
        FixtureEncoding::Delta => {
            let pids = delta_u32(&rows.iter().map(|r| r.0).collect::<Vec<_>>());
            let ks: Vec<u8> = rows.iter().map(|r| r.1).collect();
            let vs: Vec<u16> = rows.iter().map(|r| r.2).collect();
            (pids, ks, vs, delta.clone())
        }
        FixtureEncoding::QuasiDeltaDefaultMeta => {
            // Sort by (key, value, parent_id) and quasi-delta encode parent_id across runs.
            rows.sort_by_key(|&(pid, k, v)| (k, v, pid));
            let mut pids = Vec::with_capacity(rows.len());
            let mut ks = Vec::with_capacity(rows.len());
            let mut vs = Vec::with_capacity(rows.len());
            for (idx, &(pid, k, v)) in rows.iter().enumerate() {
                let encoded_pid = if idx > 0 && rows[idx - 1].1 == k && rows[idx - 1].2 == v {
                    pid.wrapping_sub(rows[idx - 1].0)
                } else {
                    pid
                };
                pids.push(encoded_pid);
                ks.push(k);
                vs.push(v);
            }
            (pids, ks, vs, HashMap::new())
        }
    };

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
            Field::new("parent_id", DataType::UInt32, false).with_metadata(attr_pid_meta),
            Field::new("key", key_dict.data_type().clone(), false),
            Field::new("type", DataType::UInt8, false),
            Field::new("str", val_dict.data_type().clone(), true),
        ])),
        vec![
            Arc::new(UInt32Array::from(attr_pids.clone())),
            Arc::new(key_dict),
            Arc::new(UInt8Array::from(vec![1u8; attr_pids.len()])),
            Arc::new(val_dict),
        ],
    )
    .unwrap();

    // One skipped exponential histogram data point and one skipped exemplar (matching Go RW 2.0).
    let exp_hist = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("parent_id", DataType::UInt16, false).with_metadata(plain.clone()),
        ])),
        vec![Arc::new(UInt16Array::from(vec![2u16]))],
    )
    .unwrap();
    let exemplars = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("parent_id", DataType::UInt32, false).with_metadata(plain.clone()),
        ])),
        vec![Arc::new(UInt32Array::from(vec![1u32]))],
    )
    .unwrap();

    let mut batch = OtapMetricBatch::default()
        .with_table(OtapPayloadType::UnivariateMetrics, metrics)
        .with_table(OtapPayloadType::NumberDataPoints, dp)
        .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs)
        .with_table(OtapPayloadType::ExpHistogramDataPoints, exp_hist)
        .with_table(OtapPayloadType::NumberDpExemplars, exemplars);

    if matches!(enc, FixtureEncoding::ResourcePromoted) {
        let res_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(StringArray::from(vec!["service.name"])),
                Arc::new(UInt8Array::from(vec![1u8])),
                Arc::new(StringArray::from(vec![Some("api")])),
            ],
        )
        .unwrap();
        batch.set_table(OtapPayloadType::ResourceAttrs, res_attrs);
    }

    batch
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
    let rw2_rows = extract_rows_and_verify_shredding(&rw2_out);

    // Reuse a single OtapNormalizer across plain, delta, quasi-delta (omitted metadata), and
    // ResourceAttrs-promoted encodings to verify clean buffer reuse and exact batch parity.
    let mut otap = OtapNormalizer::new(OtapConfig::default().with_ingest(ingest_cfg).unwrap());
    for enc in [
        FixtureEncoding::Plain,
        FixtureEncoding::Delta,
        FixtureEncoding::QuasiDeltaDefaultMeta,
        FixtureEncoding::ResourcePromoted,
    ] {
        let otap_out = otap
            .normalize(&build_otap_matching_go_rw2_fixture(enc))
            .unwrap();

        assert_eq!(
            otap_out.stats.written_samples,
            rw2_out.stats.written_samples
        );
        assert_eq!(
            otap_out.stats.skipped_histograms,
            rw2_out.stats.skipped_histograms
        );
        assert_eq!(
            otap_out.stats.skipped_exemplars,
            rw2_out.stats.skipped_exemplars
        );
        assert_eq!(otap_out.stats.series, 3);
        assert_eq!(otap_out.batch.num_rows(), rw2_out.batch.num_rows());
        assert_eq!(otap_out.meta, rw2_out.meta);
        assert_eq!(otap_out.batch, rw2_out.batch);

        let otap_rows = extract_rows_and_verify_shredding(&otap_out);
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
}

#[test]
fn otap_matches_rw2_with_default_config_preserving_replicas() {
    let fixture_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../testdata/ingest/rw2/basic.snappy.bin");
    let snappy_bytes = std::fs::read(fixture_path).unwrap();

    // Default IngestConfig strips no replica labels, so ha-a and ha-b keep distinct series_ids.
    let mut rw2 = Rw2Decoder::default();
    let rw2_out = rw2
        .decode_http(RW2_CONTENT_TYPE, ["snappy"], &snappy_bytes)
        .unwrap();

    let mut otap = OtapNormalizer::default();
    let otap_out = otap
        .normalize(&build_otap_matching_go_rw2_fixture(FixtureEncoding::Plain))
        .unwrap();

    assert_eq!(otap_out.meta, rw2_out.meta);
    assert_eq!(otap_out.batch, rw2_out.batch);
    let ids = otap_out.batch.column(1).as_primitive::<UInt64Type>();
    assert_ne!(ids.value(1), ids.value(2));
}

#[cfg(feature = "flight")]
#[test]
fn otap_flight_ipc_roundtrip_matches_go_rw2_fixture() {
    use prometheus_ingest::{
        DEFAULT_MAX_BODY_BYTES, decode_otap_flight_data, encode_otap_flight_data,
    };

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

    let otap_batch = build_otap_matching_go_rw2_fixture(FixtureEncoding::QuasiDeltaDefaultMeta);
    let frames = encode_otap_flight_data(&otap_batch).unwrap();
    let decoded = decode_otap_flight_data(&frames, DEFAULT_MAX_BODY_BYTES).unwrap();

    let mut otap = OtapNormalizer::new(OtapConfig::default().with_ingest(ingest_cfg).unwrap());
    let otap_out = otap.normalize(&decoded).unwrap();

    assert_eq!(otap_out.meta, rw2_out.meta);
    assert_eq!(otap_out.batch, rw2_out.batch);
    assert_eq!(
        otap_out.stats.written_samples,
        rw2_out.stats.written_samples
    );
    assert_eq!(
        otap_out.stats.skipped_histograms,
        rw2_out.stats.skipped_histograms
    );
    assert_eq!(
        otap_out.stats.skipped_exemplars,
        rw2_out.stats.skipped_exemplars
    );
}
