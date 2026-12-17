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

//! End-to-end tests for `prometheus-vortex` write, read, `STALE_NAN`, merge, and `promql-rs`.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use prometheus_schema::{
    ChunkBatchBuilder, STALE_NAN, STALE_NAN_BITS, Sample, SchemaConfig, is_stale_nan,
};
use prometheus_vortex::{
    CompressionPreset, default_session, merge_disjoint_l0, open_vortex_buffer, open_vortex_file,
    read_chunks, write_vortex_bytes, write_vortex_file,
};

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

fn unique_test_file(name: &str) -> PathBuf {
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir()
        .join(format!(
            "prometheus_vortex_test_{}_{seq}",
            std::process::id()
        ))
        .join(name)
}

#[tokio::test]
async fn stale_nan_bit_pattern_preserved_across_both_presets() {
    let session = default_session();
    for preset in [CompressionPreset::Compact, CompressionPreset::Default] {
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        let mut samples = Vec::with_capacity(256);
        for i in 0..256 {
            let ts = 1_700_000_000_000 + (i as i64) * 15_000;
            let val = match i {
                10 | 128 | 255 => STALE_NAN,
                64 => f64::NAN,
                _ => (i as f64) * 1.25,
            };
            samples.push(Sample::new(ts, val));
        }
        builder
            .push_series(
                "up",
                [("job", "api"), ("instance", "10.0.0.1:8080")],
                samples,
            )
            .unwrap();
        let built = builder.finish().unwrap();

        let (bytes, meta) = write_vortex_bytes(&session, &built, preset).await.unwrap();
        assert!(meta.size_bytes > 0);

        let file = open_vortex_buffer(&session, bytes).unwrap();
        let chunks = read_chunks(&session, &file, built.batch.schema().as_ref())
            .await
            .unwrap();
        assert_eq!(chunks.len(), 1);
        let decoded = &chunks[0].samples;
        assert_eq!(decoded.len(), 256);

        for idx in [10usize, 128, 255] {
            assert_eq!(
                decoded[idx].value.to_bits(),
                STALE_NAN_BITS,
                "preset={} lost STALE_NAN bits at index {idx}",
                preset.as_str()
            );
            assert!(is_stale_nan(decoded[idx].value));
        }
        // Regular NaN must stay NaN without turning into STALE_NAN.
        assert!(decoded[64].value.is_nan());
        assert!(!is_stale_nan(decoded[64].value));
    }
}

#[tokio::test]
async fn round_trip_local_file_and_disjoint_l0_merge() {
    let session = default_session();
    let cfg = SchemaConfig::default();

    // Shard 1: http metric with rare labels `handler` and `code` + HA replica label.
    let mut b1 = ChunkBatchBuilder::new(cfg.clone());
    b1.push_series(
        "http_requests_total",
        [
            ("namespace", "prod"),
            ("job", "gateway"),
            ("handler", "/api/v1/query"),
            ("code", "200"),
            ("replica", "prom-0"),
            ("empty_ignored", ""),
        ],
        [Sample::new(10_000, 100.0), Sample::new(25_000, 115.0)],
    )
    .unwrap();
    let built1 = b1.finish().unwrap();

    let path = unique_test_file("shard1.vortex");
    let meta1 = write_vortex_file(&session, &path, &built1, CompressionPreset::Compact)
        .await
        .unwrap();
    assert_eq!(meta1.row_count, 1);
    assert_eq!(meta1.sample_count, 2);
    assert!(meta1.size_bytes > 0);

    let file1 = open_vortex_file(&session, &path).await.unwrap();
    let decoded1 = read_chunks(&session, &file1, built1.batch.schema().as_ref())
        .await
        .unwrap();
    assert_eq!(decoded1.len(), 1);
    assert_eq!(decoded1[0].name, "http_requests_total");
    assert_eq!(
        decoded1[0].labels,
        vec![
            ("code".to_owned(), "200".to_owned()),
            ("handler".to_owned(), "/api/v1/query".to_owned()),
            ("job".to_owned(), "gateway".to_owned()),
            ("namespace".to_owned(), "prod".to_owned()),
        ]
    );
    let _ = tokio::fs::remove_dir_all(path.parent().unwrap()).await;

    // Shard 2: completely disjoint metric and rare labels (`device`, `fstype`).
    let mut b2 = ChunkBatchBuilder::new(cfg);
    b2.push_series(
        "node_disk_io_seconds_total",
        [
            ("cluster", "eu-west"),
            ("device", "nvme0n1"),
            ("fstype", "ext4"),
        ],
        [Sample::new(10_000, 4.5), Sample::new(25_000, 6.0)],
    )
    .unwrap();
    let built2 = b2.finish().unwrap();

    let (bytes1, _) = write_vortex_bytes(&session, &built1, CompressionPreset::Compact)
        .await
        .unwrap();
    let (bytes2, _) = write_vortex_bytes(&session, &built2, CompressionPreset::Compact)
        .await
        .unwrap();

    let (merged_bytes, merged_rows) = merge_disjoint_l0(
        &session,
        &[
            (bytes1.clone(), built1.batch.schema()),
            (bytes2, built2.batch.schema()),
        ],
        CompressionPreset::Compact,
    )
    .await
    .unwrap();
    assert_eq!(merged_rows, 2);

    let merged_file = open_vortex_buffer(&session, merged_bytes).unwrap();
    let merged_chunks = read_chunks(&session, &merged_file, built1.batch.schema().as_ref())
        .await
        .unwrap();
    assert_eq!(merged_chunks.len(), 2);
    assert_eq!(merged_chunks[0].name, "http_requests_total");
    assert_eq!(merged_chunks[0].labels, decoded1[0].labels);
    assert_eq!(
        merged_chunks[0].samples,
        vec![Sample::new(10_000, 100.0), Sample::new(25_000, 115.0)]
    );
    assert_eq!(merged_chunks[1].name, "node_disk_io_seconds_total");
    assert_eq!(
        merged_chunks[1].labels,
        vec![
            ("cluster".to_owned(), "eu-west".to_owned()),
            ("device".to_owned(), "nvme0n1".to_owned()),
            ("fstype".to_owned(), "ext4".to_owned()),
        ]
    );
    assert_eq!(
        merged_chunks[1].samples,
        vec![Sample::new(10_000, 4.5), Sample::new(25_000, 6.0)]
    );

    // Error paths: empty shard list and mismatched hot_labels schema.
    assert!(
        merge_disjoint_l0(&session, &[], CompressionPreset::Compact)
            .await
            .is_err()
    );
    let mut b_mismatch = ChunkBatchBuilder::new(SchemaConfig::new(["job"]).unwrap());
    b_mismatch
        .push_series("up", [("job", "api")], [Sample::new(10_000, 1.0)])
        .unwrap();
    let built_mismatch = b_mismatch.finish().unwrap();
    let (bytes_mismatch, _) =
        write_vortex_bytes(&session, &built_mismatch, CompressionPreset::Compact)
            .await
            .unwrap();
    assert!(
        merge_disjoint_l0(
            &session,
            &[
                (bytes1.clone(), built1.batch.schema()),
                (bytes_mismatch, built_mismatch.batch.schema()),
            ],
            CompressionPreset::Compact,
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn empty_batch_and_empty_hot_labels_round_trip() {
    let session = default_session();

    // 1. Empty 0-row batch.
    let empty_built = ChunkBatchBuilder::new(SchemaConfig::default())
        .finish()
        .unwrap();
    let (empty_bytes, empty_meta) =
        write_vortex_bytes(&session, &empty_built, CompressionPreset::Compact)
            .await
            .unwrap();
    assert_eq!(empty_meta.row_count, 0);
    let empty_file = open_vortex_buffer(&session, empty_bytes).unwrap();
    assert!(
        read_chunks(&session, &empty_file, empty_built.batch.schema().as_ref())
            .await
            .unwrap()
            .is_empty()
    );

    // 2. Empty `hot_labels` (unshredded Variant).
    let cfg = SchemaConfig::new(Vec::<String>::new()).unwrap();
    let mut b = ChunkBatchBuilder::new(cfg);
    b.push_series(
        "up",
        [("job", "api"), ("region", "us-east")],
        [Sample::new(1_000, 1.0)],
    )
    .unwrap();
    let built = b.finish().unwrap();
    let (bytes, _) = write_vortex_bytes(&session, &built, CompressionPreset::Compact)
        .await
        .unwrap();
    let file = open_vortex_buffer(&session, bytes).unwrap();
    let decoded = read_chunks(&session, &file, built.batch.schema().as_ref())
        .await
        .unwrap();
    assert_eq!(decoded.len(), 1);
    assert_eq!(
        decoded[0].labels,
        vec![
            ("job".to_owned(), "api".to_owned()),
            ("region".to_owned(), "us-east".to_owned()),
        ]
    );
}

#[cfg(feature = "promql")]
mod promql_tests {
    use super::*;
    use prometheus_vortex::{LocalVortexSource, VortexFileEntry};
    use promql_engine::{Engine, InstantResult, RangeQuery, series};

    #[tokio::test]
    async fn promql_instant_range_rate_sum_regex_and_staleness() {
        let session = default_session();
        let cfg = SchemaConfig::default();

        // File 1: t = 0..120s (step 30s) for two series across namespaces.
        let mut b1 = ChunkBatchBuilder::new(cfg.clone());
        b1.push_series(
            "http_requests_total",
            [
                ("namespace", "ns-a"),
                ("job", "api"),
                ("handler", "/query"),
                ("note", "line1\nline2"),
            ],
            [
                Sample::new(0, 0.0),
                Sample::new(30_000, 30.0),
                Sample::new(60_000, 60.0),
                Sample::new(90_000, 90.0),
                Sample::new(120_000, 120.0),
            ],
        )
        .unwrap();
        b1.push_series(
            "http_requests_total",
            [("namespace", "ns-b"), ("job", "api"), ("handler", "/write")],
            [
                Sample::new(0, 10.0),
                Sample::new(30_000, 70.0),
                Sample::new(60_000, 130.0),
                Sample::new(90_000, STALE_NAN),
            ],
        )
        .unwrap();
        let built1 = b1.finish().unwrap();
        let (buf1, meta1) = write_vortex_bytes(&session, &built1, CompressionPreset::Compact)
            .await
            .unwrap();

        // File 2: continuation of ns-a from t = 150s..240s to verify cross-file contiguous merge.
        let mut b2 = ChunkBatchBuilder::new(cfg);
        b2.push_series(
            "http_requests_total",
            [
                ("namespace", "ns-a"),
                ("job", "api"),
                ("handler", "/query"),
                ("note", "line1\nline2"),
            ],
            [
                Sample::new(150_000, 150.0),
                Sample::new(180_000, 180.0),
                Sample::new(210_000, 210.0),
                Sample::new(240_000, 240.0),
            ],
        )
        .unwrap();
        let built2 = b2.finish().unwrap();
        let (buf2, meta2) = write_vortex_bytes(&session, &built2, CompressionPreset::Compact)
            .await
            .unwrap();

        let source = LocalVortexSource::from_entries(
            session,
            vec![
                VortexFileEntry::from_buffer(buf1, meta1, built1.batch.schema()).unwrap(),
                VortexFileEntry::from_buffer(buf2, meta2, built2.batch.schema()).unwrap(),
            ],
        );

        let engine = Engine::new();

        // 1. Cross-file rate query over [2m] at t=240s: 1 req/s for ns-a; ns-b went stale at 90s.
        let InstantResult::Vector(batches) = engine
            .instant_query_async(&source, r#"rate(http_requests_total[2m])"#, 240_000)
            .await
            .unwrap()
        else {
            panic!("expected vector result");
        };
        let rows = series::decode(&batches).unwrap();
        assert_eq!(rows.len(), 1);
        assert!((rows[0].values()[0] - 1.0).abs() < 1e-9);

        // 2. Staleness check at t=90s: ns-b emitted STALE_NAN at 90s so only ns-a survives.
        let InstantResult::Vector(stale_batches) = engine
            .instant_query_async(&source, r#"http_requests_total"#, 90_000)
            .await
            .unwrap()
        else {
            panic!("expected vector result");
        };
        let stale_rows = series::decode(&stale_batches).unwrap();
        assert_eq!(stale_rows.len(), 1);
        assert_eq!(stale_rows[0].values()[0], 90.0);

        // 3. `sum by (namespace)` range query at t=0..60s (step 30s).
        let range_batches = engine
            .range_query_async(
                &source,
                r#"sum by (namespace) (http_requests_total)"#,
                &RangeQuery::new(0, 60_000, 30_000),
            )
            .await
            .unwrap();
        let mut range_rows = series::decode(&range_batches).unwrap();
        range_rows.sort_by(|a, b| a.labels().cmp(b.labels()));
        assert_eq!(range_rows.len(), 2);
        assert_eq!(range_rows[0].timestamps(), &[0, 30_000, 60_000]);
        assert_eq!(range_rows[0].values(), &[0.0, 30.0, 60.0]);
        assert_eq!(range_rows[1].timestamps(), &[0, 30_000, 60_000]);
        assert_eq!(range_rows[1].values(), &[10.0, 70.0, 130.0]);

        // 4. Regex DotNL (`note=~"line1.line2"`) and absent-label (`missing!~"foo"`) semantics.
        let InstantResult::Vector(re_batches) = engine
            .instant_query_async(
                &source,
                r#"http_requests_total{note=~"line1.line2",missing!~"foo"}"#,
                60_000,
            )
            .await
            .unwrap()
        else {
            panic!("expected vector result");
        };
        let re_rows = series::decode(&re_batches).unwrap();
        assert_eq!(re_rows.len(), 1);
        assert_eq!(re_rows[0].values()[0], 60.0);

        // 5. Hot-label equality pushdown (single and multi-clause) + `!=`, `=~`, `!~`, `=""`.
        for (query, expected_val) in [
            (r#"http_requests_total{namespace="ns-a",job="api"}"#, 60.0),
            (r#"http_requests_total{namespace!="ns-a"}"#, 130.0),
            (r#"http_requests_total{namespace=~"ns-a",pod=""}"#, 60.0),
            (r#"http_requests_total{handler!="/write"}"#, 60.0),
            (r#"{__name__=~"http_.*_total",namespace="ns-b"}"#, 130.0),
        ] {
            let InstantResult::Vector(v) = engine
                .instant_query_async(&source, query, 60_000)
                .await
                .unwrap()
            else {
                panic!("expected vector for `{query}`");
            };
            let decoded = series::decode(&v).unwrap();
            assert_eq!(decoded.len(), 1, "query `{query}`");
            assert_eq!(decoded[0].values()[0], expected_val, "query `{query}`");
        }

        // 6. Empty selector returns empty vector without error.
        let InstantResult::Vector(empty_batches) = engine
            .instant_query_async(&source, r#"does_not_exist"#, 60_000)
            .await
            .unwrap()
        else {
            panic!("expected vector result");
        };
        assert!(series::decode(&empty_batches).unwrap().is_empty());
    }

    #[tokio::test]
    async fn promql_disk_backed_out_of_order_overlapping_and_sharded_select() {
        use datafusion::physical_plan::collect;
        use datafusion::prelude::SessionContext;
        use promql_engine::{SelectHints, SeriesSource, Shard};
        use promql_parser::ast::{LabelMatcher, MatchOp};

        let session = default_session();
        let cfg = SchemaConfig::default();

        // Write two on-disk `.vortex` files with overlapping timestamps and register out-of-order.
        let mut b_early = ChunkBatchBuilder::new(cfg.clone());
        b_early
            .push_series(
                "up",
                [("namespace", "ns-1"), ("pod", "p-1")],
                [Sample::new(10_000, 1.0), Sample::new(20_000, 1.0)],
            )
            .unwrap();
        b_early
            .push_series(
                "up",
                [("namespace", "ns-2"), ("pod", "p-2")],
                [Sample::new(10_000, 1.0), Sample::new(20_000, 1.0)],
            )
            .unwrap();
        let built_early = b_early.finish().unwrap();

        let mut b_late = ChunkBatchBuilder::new(cfg);
        b_late
            .push_series(
                "up",
                [("namespace", "ns-1"), ("pod", "p-1")],
                [Sample::new(20_000, 1.0), Sample::new(30_000, 2.0)],
            )
            .unwrap();
        let built_late = b_late.finish().unwrap();

        let p_early = unique_test_file("early.vortex");
        let p_late = unique_test_file("late.vortex");
        let meta_early =
            write_vortex_file(&session, &p_early, &built_early, CompressionPreset::Compact)
                .await
                .unwrap();
        let meta_late =
            write_vortex_file(&session, &p_late, &built_late, CompressionPreset::Compact)
                .await
                .unwrap();

        // Register late file first to verify cross-file chronological sorting.
        let source = LocalVortexSource::from_entries(
            session,
            vec![
                VortexFileEntry::from_path(&p_late, meta_late, built_late.batch.schema()).unwrap(),
                VortexFileEntry::from_path(&p_early, meta_early, built_early.batch.schema())
                    .unwrap(),
            ],
        );

        let engine = Engine::new();
        let InstantResult::Vector(v) = engine
            .instant_query_async(&source, r#"up{namespace="ns-1"}"#, 30_000)
            .await
            .unwrap()
        else {
            panic!("expected vector");
        };
        let rows = series::decode(&v).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].values()[0], 2.0);

        // Verify `SelectHints::shard` partitions series disjointly, rejects count=0, and
        // short-circuits index >= count.
        let ctx = SessionContext::new();
        let state = ctx.state();
        let matchers = [LabelMatcher {
            op: MatchOp::Equal,
            name: "__name__".to_owned(),
            value: "up".to_owned(),
            pos_range: Default::default(),
        }];
        let bad_hints = SelectHints::range(0, 40_000).with_shard(Shard::new(0, 0));
        assert!(source.select(&state, &matchers, bad_hints).await.is_err());

        let oob_hints = SelectHints::range(0, 40_000).with_shard(Shard::new(2, 2));
        let oob_plan = source.select(&state, &matchers, oob_hints).await.unwrap();
        assert!(collect(oob_plan, ctx.task_ctx()).await.unwrap().is_empty());

        let mut sharded_series = 0usize;
        for idx in 0..2 {
            let hints = SelectHints::range(0, 40_000).with_shard(Shard::new(idx, 2));
            let plan = source.select(&state, &matchers, hints).await.unwrap();
            let batches = collect(plan, ctx.task_ctx()).await.unwrap();
            sharded_series += batches.iter().map(|b| b.num_rows()).sum::<usize>();
        }
        // Total chunks across both files = 3 (2 for ns-1, 1 for ns-2).
        assert_eq!(sharded_series, 3);

        let _ = tokio::fs::remove_dir_all(p_early.parent().unwrap()).await;
        let _ = tokio::fs::remove_dir_all(p_late.parent().unwrap()).await;
    }
}
