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

//! Integration tests verifying OTAP summary conversion against Go-generated reference fixtures
//! produced by Go Prometheus `storage/remote/otlptranslator/prometheusremotewrite`
//! (`addSummaryDataPoints`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::builder::{ArrayBuilder, Float64Builder, ListBuilder, StructBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt64Type};
use arrow_array::{
    Array, ArrayRef, Float64Array, RecordBatch, StringArray, StructArray, TimestampNanosecondArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use parquet_variant::Variant;
use parquet_variant_compute::VariantArray;
use prometheus_ingest::{OtapConfig, OtapMetricBatch, OtapNormalizer, OtapPayloadType, PromBatch};
use prometheus_schema::{is_stale_nan, validate_schema};
use serde::Deserialize;

#[derive(Deserialize)]
struct QuantileInput {
    quantile_bits: u64,
    value_bits: u64,
}

#[derive(Deserialize)]
struct SummaryPointInput {
    timestamp_ns: i64,
    count: u64,
    sum_bits: u64,
    flags: u32,
    #[serde(default)]
    attrs: BTreeMap<String, String>,
    quantiles: Vec<QuantileInput>,
}

#[derive(Deserialize)]
struct SummaryMetricInput {
    name: String,
    #[serde(default)]
    resource_attrs: BTreeMap<String, String>,
    #[serde(default)]
    scope_name: String,
    #[serde(default)]
    scope_version: String,
    #[serde(default)]
    scope_schema_url: String,
    #[serde(default)]
    scope_attrs: BTreeMap<String, String>,
    data_points: Vec<SummaryPointInput>,
}

#[derive(Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct ExpectedRow {
    name: String,
    timestamp_ms: i64,
    value_bits: u64,
    stale_nan: bool,
    labels: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct SummaryFixture {
    promote_resource_attributes: Vec<String>,
    promote_scope_metadata: bool,
    metrics: Vec<SummaryMetricInput>,
    expected_rows: Vec<ExpectedRow>,
}

fn load_fixture() -> SummaryFixture {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/ingest/otap/summaries.json");
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

#[derive(Clone, Copy)]
enum Encoding {
    Plain,
    Delta,
    QuasiDeltaDefaultMeta,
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

fn build_attr_batch_u16(
    rows: &[(u16, String, String)],
    plain: &HashMap<String, String>,
) -> RecordBatch {
    let pids: Vec<u16> = rows.iter().map(|r| r.0).collect();
    let keys: Vec<&str> = rows.iter().map(|r| r.1.as_str()).collect();
    let vals: Vec<Option<&str>> = rows.iter().map(|r| Some(r.2.as_str())).collect();
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("parent_id", DataType::UInt16, false).with_metadata(plain.clone()),
            Field::new("key", DataType::Utf8, false),
            Field::new("type", DataType::UInt8, false),
            Field::new("str", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(UInt16Array::from(pids)),
            Arc::new(StringArray::from(keys)),
            Arc::new(UInt8Array::from(vec![1u8; rows.len()])),
            Arc::new(StringArray::from(vals)),
        ],
    )
    .unwrap()
}

fn build_otap_batch(fixture: &SummaryFixture, enc: Encoding) -> OtapMetricBatch {
    let plain = HashMap::from([("encoding".to_owned(), "plain".to_owned())]);
    let delta = HashMap::from([("encoding".to_owned(), "delta".to_owned())]);
    let (id_meta, use_delta_ids) = match enc {
        Encoding::Plain => (plain.clone(), false),
        Encoding::Delta => (delta.clone(), true),
        Encoding::QuasiDeltaDefaultMeta => (HashMap::new(), true),
    };

    let mut metric_ids: Vec<u16> = Vec::new();
    let mut metric_names: Vec<&str> = Vec::new();
    let mut res_ids: Vec<u16> = Vec::new();
    let mut scope_ids: Vec<u16> = Vec::new();
    let mut scope_names: Vec<Option<&str>> = Vec::new();
    let mut scope_versions: Vec<Option<&str>> = Vec::new();
    let mut scope_schema_urls: Vec<Option<&str>> = Vec::new();

    let mut res_attr_rows: Vec<(u16, String, String)> = Vec::new();
    let mut scope_attr_rows: Vec<(u16, String, String)> = Vec::new();

    let mut s_ids: Vec<u32> = Vec::new();
    let mut s_pids: Vec<u16> = Vec::new();
    let mut s_ts: Vec<i64> = Vec::new();
    let mut s_counts: Vec<u64> = Vec::new();
    let mut s_sums: Vec<f64> = Vec::new();
    let mut s_flags: Vec<u32> = Vec::new();
    let q_struct_fields = Fields::from(vec![
        Field::new("quantile", DataType::Float64, false),
        Field::new("value", DataType::Float64, false),
    ]);
    let mut q_list_builder = ListBuilder::new(StructBuilder::new(
        q_struct_fields,
        vec![
            Box::new(Float64Builder::new()) as Box<dyn ArrayBuilder>,
            Box::new(Float64Builder::new()) as Box<dyn ArrayBuilder>,
        ],
    ));
    let mut dp_attr_rows: Vec<(u32, String, String)> = Vec::new();

    let mut next_dp_id = 0u32;
    for (idx, m) in fixture.metrics.iter().enumerate() {
        let mid = idx as u16;
        metric_ids.push(mid);
        metric_names.push(&m.name);
        res_ids.push(mid);
        scope_ids.push(mid);
        scope_names.push((!m.scope_name.is_empty()).then_some(m.scope_name.as_str()));
        scope_versions.push((!m.scope_version.is_empty()).then_some(m.scope_version.as_str()));
        scope_schema_urls
            .push((!m.scope_schema_url.is_empty()).then_some(m.scope_schema_url.as_str()));

        for (k, v) in &m.resource_attrs {
            res_attr_rows.push((mid, k.clone(), v.clone()));
        }
        for (k, v) in &m.scope_attrs {
            scope_attr_rows.push((mid, k.clone(), v.clone()));
        }

        for pt in &m.data_points {
            let dp_id = next_dp_id;
            next_dp_id += 1;
            s_ids.push(dp_id);
            s_pids.push(mid);
            s_ts.push(pt.timestamp_ns);
            s_counts.push(pt.count);
            s_sums.push(f64::from_bits(pt.sum_bits));
            s_flags.push(pt.flags);
            let sb = q_list_builder.values();
            for q in &pt.quantiles {
                sb.field_builder::<Float64Builder>(0)
                    .unwrap()
                    .append_value(f64::from_bits(q.quantile_bits));
                sb.field_builder::<Float64Builder>(1)
                    .unwrap()
                    .append_value(f64::from_bits(q.value_bits));
                sb.append(true);
            }
            q_list_builder.append(true);
            for (k, v) in &pt.attrs {
                dp_attr_rows.push((dp_id, k.clone(), v.clone()));
            }
        }
    }
    let q_list = q_list_builder.finish();

    let enc_metric_ids = if use_delta_ids {
        delta_u16(&metric_ids)
    } else {
        metric_ids
    };
    let enc_res_ids = if use_delta_ids {
        delta_u16(&res_ids)
    } else {
        res_ids
    };
    let enc_scope_ids = if use_delta_ids {
        delta_u16(&scope_ids)
    } else {
        scope_ids
    };
    let enc_s_ids = if use_delta_ids {
        delta_u32(&s_ids)
    } else {
        s_ids
    };
    let enc_s_pids = if use_delta_ids {
        delta_u16(&s_pids)
    } else {
        s_pids
    };

    let res_fields = Fields::from(vec![
        Field::new("id", DataType::UInt16, false).with_metadata(id_meta.clone()),
    ]);
    let res_struct = StructArray::new(
        res_fields.clone(),
        vec![Arc::new(UInt16Array::from(enc_res_ids)) as ArrayRef],
        None,
    );
    let scope_fields = Fields::from(vec![
        Field::new("id", DataType::UInt16, false).with_metadata(id_meta.clone()),
        Field::new("name", DataType::Utf8, true),
        Field::new("version", DataType::Utf8, true),
    ]);
    let scope_struct = StructArray::new(
        scope_fields.clone(),
        vec![
            Arc::new(UInt16Array::from(enc_scope_ids)) as ArrayRef,
            Arc::new(StringArray::from(scope_names)) as ArrayRef,
            Arc::new(StringArray::from(scope_versions)) as ArrayRef,
        ],
        None,
    );
    let metrics = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt16, false).with_metadata(id_meta.clone()),
            Field::new("resource", DataType::Struct(res_fields), false),
            Field::new("scope", DataType::Struct(scope_fields), false),
            Field::new("schema_url", DataType::Utf8, true),
            Field::new("metric_type", DataType::UInt8, false),
            Field::new("name", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(UInt16Array::from(enc_metric_ids)),
            Arc::new(res_struct),
            Arc::new(scope_struct),
            Arc::new(StringArray::from(scope_schema_urls)),
            Arc::new(UInt8Array::from(vec![5u8; metric_names.len()])),
            Arc::new(StringArray::from(metric_names)),
        ],
    )
    .unwrap();

    let summary_dp = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt32, false).with_metadata(id_meta.clone()),
            Field::new("parent_id", DataType::UInt16, false).with_metadata(id_meta),
            Field::new(
                "time_unix_nano",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new("count", DataType::UInt64, false),
            Field::new("sum", DataType::Float64, false),
            Field::new("quantile", q_list.data_type().clone(), false),
            Field::new("flags", DataType::UInt32, false),
        ])),
        vec![
            Arc::new(UInt32Array::from(enc_s_ids)),
            Arc::new(UInt16Array::from(enc_s_pids)),
            Arc::new(TimestampNanosecondArray::from(s_ts).with_timezone("UTC")),
            Arc::new(UInt64Array::from(s_counts)),
            Arc::new(Float64Array::from(s_sums)),
            Arc::new(q_list),
            Arc::new(UInt32Array::from(s_flags)),
        ],
    )
    .unwrap();

    let (dp_attr_pids, dp_attr_keys, dp_attr_vals, dp_attr_meta) = match enc {
        Encoding::Plain => {
            let pids = dp_attr_rows.iter().map(|r| r.0).collect();
            let ks: Vec<String> = dp_attr_rows.iter().map(|r| r.1.clone()).collect();
            let vs: Vec<String> = dp_attr_rows.iter().map(|r| r.2.clone()).collect();
            (pids, ks, vs, plain.clone())
        }
        Encoding::Delta => {
            let raw_pids: Vec<u32> = dp_attr_rows.iter().map(|r| r.0).collect();
            let ks: Vec<String> = dp_attr_rows.iter().map(|r| r.1.clone()).collect();
            let vs: Vec<String> = dp_attr_rows.iter().map(|r| r.2.clone()).collect();
            (delta_u32(&raw_pids), ks, vs, delta)
        }
        Encoding::QuasiDeltaDefaultMeta => {
            dp_attr_rows.sort_by(|a, b| a.1.cmp(&b.1).then(a.2.cmp(&b.2)).then(a.0.cmp(&b.0)));
            let mut pids = Vec::with_capacity(dp_attr_rows.len());
            let mut ks = Vec::with_capacity(dp_attr_rows.len());
            let mut vs = Vec::with_capacity(dp_attr_rows.len());
            for (i, r) in dp_attr_rows.iter().enumerate() {
                let enc_pid =
                    if i > 0 && dp_attr_rows[i - 1].1 == r.1 && dp_attr_rows[i - 1].2 == r.2 {
                        r.0.wrapping_sub(dp_attr_rows[i - 1].0)
                    } else {
                        r.0
                    };
                pids.push(enc_pid);
                ks.push(r.1.clone());
                vs.push(r.2.clone());
            }
            (pids, ks, vs, HashMap::new())
        }
    };

    let summary_dp_attrs = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("parent_id", DataType::UInt32, false).with_metadata(dp_attr_meta),
            Field::new("key", DataType::Utf8, false),
            Field::new("type", DataType::UInt8, false),
            Field::new("str", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(UInt32Array::from(dp_attr_pids)),
            Arc::new(StringArray::from(dp_attr_keys)),
            Arc::new(UInt8Array::from(vec![1u8; dp_attr_rows.len()])),
            Arc::new(StringArray::from(
                dp_attr_vals
                    .iter()
                    .map(|s| Some(s.as_str()))
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();

    let mut batch = OtapMetricBatch::default()
        .with_table(OtapPayloadType::UnivariateMetrics, metrics)
        .with_table(OtapPayloadType::SummaryDataPoints, summary_dp)
        .with_table(OtapPayloadType::SummaryDpAttrs, summary_dp_attrs);
    if !res_attr_rows.is_empty() {
        batch.set_table(
            OtapPayloadType::ResourceAttrs,
            build_attr_batch_u16(&res_attr_rows, &plain),
        );
    }
    if !scope_attr_rows.is_empty() {
        batch.set_table(
            OtapPayloadType::ScopeAttrs,
            build_attr_batch_u16(&scope_attr_rows, &plain),
        );
    }
    batch
}

fn extract_rows(out: &PromBatch) -> (Vec<ExpectedRow>, HashSet<u64>) {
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
    let mut distinct_ids = HashSet::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        distinct_ids.insert(series_ids.value(row));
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
            rows.push(ExpectedRow {
                name: names.value(row).to_owned(),
                timestamp_ms: timestamps.value(i),
                value_bits: val.to_bits(),
                stale_nan: is_stale_nan(val),
                labels: labels.clone(),
            });
        }
    }
    (rows, distinct_ids)
}

fn otap_config_for(fixture: &SummaryFixture) -> OtapConfig {
    OtapConfig::default()
        .with_promote_resource_attributes(fixture.promote_resource_attributes.iter().cloned())
        .unwrap()
        .with_promote_scope_metadata(fixture.promote_scope_metadata)
}

#[test]
fn otap_summaries_match_go_fixture_across_encodings() {
    let fixture = load_fixture();
    let mut expected: Vec<ExpectedRow> = fixture
        .expected_rows
        .iter()
        .map(|r| ExpectedRow {
            name: r.name.clone(),
            timestamp_ms: r.timestamp_ms,
            value_bits: r.value_bits,
            stale_nan: r.stale_nan,
            labels: r.labels.clone(),
        })
        .collect();
    expected.sort();

    let mut norm = OtapNormalizer::new(otap_config_for(&fixture));
    for enc in [
        Encoding::Plain,
        Encoding::Delta,
        Encoding::QuasiDeltaDefaultMeta,
    ] {
        let otap = build_otap_batch(&fixture, enc);
        let (out, stats) = norm.normalize(&otap).unwrap();
        assert_eq!(stats.skipped_summaries, 0);
        assert_eq!(stats.written_samples, expected.len() as u64);

        let (mut actual, distinct_ids) = extract_rows(&out);
        // Consecutive timestamps for `http_request_duration_seconds` coalesce into 1 row per series
        // (47 distinct series across 50 samples).
        assert_eq!(out.batch.num_rows(), distinct_ids.len());
        assert_eq!(stats.series, distinct_ids.len() as u64);
        assert!(distinct_ids.len() < expected.len());
        actual.sort();
        assert_eq!(actual, expected);
    }
}

#[cfg(feature = "flight")]
#[test]
fn otap_summaries_flight_ipc_roundtrip_matches_go_fixture() {
    use prometheus_ingest::{decode_otap_flight_data, encode_otap_flight_data};

    let fixture = load_fixture();
    let mut expected: Vec<ExpectedRow> = fixture
        .expected_rows
        .iter()
        .map(|r| ExpectedRow {
            name: r.name.clone(),
            timestamp_ms: r.timestamp_ms,
            value_bits: r.value_bits,
            stale_nan: r.stale_nan,
            labels: r.labels.clone(),
        })
        .collect();
    expected.sort();

    let otap = build_otap_batch(&fixture, Encoding::QuasiDeltaDefaultMeta);
    let frames = encode_otap_flight_data(&otap).unwrap();
    let decoded = decode_otap_flight_data(&frames, 4 * 1024 * 1024).unwrap();

    let mut norm = OtapNormalizer::new(otap_config_for(&fixture));
    let (out, stats) = norm.normalize(&decoded).unwrap();
    assert_eq!(stats.skipped_summaries, 0);
    assert_eq!(stats.written_samples, expected.len() as u64);

    let (mut actual, distinct_ids) = extract_rows(&out);
    assert_eq!(out.batch.num_rows(), distinct_ids.len());
    assert_eq!(stats.series, distinct_ids.len() as u64);
    actual.sort();
    assert_eq!(actual, expected);
}
