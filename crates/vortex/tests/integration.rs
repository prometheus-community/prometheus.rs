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

//! End-to-end tests for `prometheus-vortex` write, read, `STALE_NAN`, disjoint merge, and `promql-rs`.

use std::error::Error as StdError;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt64Type};
use arrow_array::{Array, RecordBatch, StringViewArray, StructArray};
use arrow_schema::{DataType, Field, Fields, Schema};
use parquet_variant::Variant;
use parquet_variant_compute::VariantArray;
use prometheus_schema::{
    COL_HISTOGRAM, COL_LABELS, COL_MAX_TS, COL_MIN_TS, COL_NAME, COL_SAMPLES, COL_SERIES_ID,
    ChunkBatchBuilder, STALE_NAN, STALE_NAN_BITS, Sample, SchemaConfig, compute_series_id,
    hot_variant_schema, is_stale_nan, validate_schema,
};
use prometheus_vortex::{
    BufferInput, ByteBuffer, CompressionPreset, Error, VortexFile, default_session, merge_disjoint,
    open_vortex_buffer, open_vortex_file, read_all_batches, read_file_meta,
    read_file_meta_from_buffer, read_file_meta_from_path, write_batch_bytes, write_vortex_bytes,
    write_vortex_file,
};

#[derive(Debug, PartialEq)]
struct DecodedChunk {
    name: String,
    series_id: u64,
    min_ts: i64,
    max_ts: i64,
    labels: Vec<(String, String)>,
    samples: Vec<Sample>,
}

async fn read_chunks(file: &VortexFile, schema: &Schema) -> Vec<DecodedChunk> {
    let hot_labels = validate_schema(schema).unwrap();
    let batches = read_all_batches(file, schema).await.unwrap();
    let mut chunks = Vec::new();
    for batch in &batches {
        assert_eq!(batch.schema().as_ref(), schema);
        assert!(validate_schema(batch.schema().as_ref()).is_ok());
        let hist = batch.column_by_name(COL_HISTOGRAM).unwrap();
        assert_eq!(hist.data_type(), &DataType::Null);
        assert_eq!(hist.logical_null_count(), batch.num_rows());
        decode_batch_chunks(batch, &hot_labels, &mut chunks);
    }
    chunks
}

fn decode_batch_chunks(batch: &RecordBatch, hot_labels: &[String], out: &mut Vec<DecodedChunk>) {
    let rows = batch.num_rows();
    if rows == 0 {
        return;
    }

    let names = batch.column_by_name(COL_NAME).unwrap().as_string_view();
    let sids = batch
        .column_by_name(COL_SERIES_ID)
        .unwrap()
        .as_primitive::<UInt64Type>();
    let min_ts_col = batch
        .column_by_name(COL_MIN_TS)
        .unwrap()
        .as_primitive::<TimestampMillisecondType>();
    let max_ts_col = batch
        .column_by_name(COL_MAX_TS)
        .unwrap()
        .as_primitive::<TimestampMillisecondType>();
    let labels_col = batch.column_by_name(COL_LABELS).unwrap();
    let samples_list = batch.column_by_name(COL_SAMPLES).unwrap().as_list::<i32>();

    let va = VariantArray::try_new(labels_col.as_ref()).unwrap();
    let metadata = va.metadata_column().as_binary_view();
    let residual_val = va.value_column().as_binary_view();
    let typed_struct = va.typed_value_column().map(|t| t.as_struct());

    let hot_cols: Vec<(&str, &StructArray, &StringViewArray)> = if let Some(typed) = typed_struct {
        hot_labels
            .iter()
            .map(|key| {
                let hot_struct = typed.column_by_name(key).unwrap().as_struct();
                let sv = hot_struct
                    .column_by_name("typed_value")
                    .unwrap()
                    .as_string_view();
                (key.as_str(), hot_struct, sv)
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
        let mut labels = Vec::new();
        let typed_null = typed_struct.is_some_and(|t| t.is_null(r));
        if !typed_null {
            for &(k, hot_struct, sv) in &hot_cols {
                if !hot_struct.is_null(r) && !sv.is_null(r) {
                    let v = sv.value(r);
                    if !v.is_empty() {
                        labels.push((k.to_owned(), v.to_owned()));
                    }
                }
            }
        }
        if !residual_val.is_null(r) {
            let v = Variant::try_new(metadata.value(r), residual_val.value(r)).unwrap();
            if let Some(obj) = v.as_object() {
                for (k, val) in obj.iter() {
                    if k != COL_NAME
                        && let Some(s) = val.as_string()
                        && !s.is_empty()
                    {
                        labels.push((k.to_owned(), s.to_owned()));
                    }
                }
            }
        }
        labels.sort_by(|a, b| a.0.cmp(&b.0));

        let start = offsets[r] as usize;
        let end = offsets[r + 1] as usize;
        let samples = (start..end)
            .map(|i| Sample::new(ts_values[i], val_values[i]))
            .collect();

        out.push(DecodedChunk {
            name: names.value(r).to_owned(),
            series_id: sids.value(r),
            min_ts: min_ts_col.value(r),
            max_ts: max_ts_col.value(r),
            labels,
            samples,
        });
    }
}

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

/// Temporary test directory removed automatically on drop (including on panic).
struct TempTestDir(PathBuf);

impl TempTestDir {
    fn new() -> Self {
        let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "prometheus_vortex_test_{}_{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }

    fn child(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempTestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn assert_no_temp_files(dir: &Path) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let name = entry.unwrap().file_name();
        let name = name.to_string_lossy();
        assert!(
            !name.starts_with(".prom-vortex.tmp."),
            "leftover temp file in {}: {name}",
            dir.display()
        );
    }
}

#[test]
fn default_session_works_when_constructed_outside_tokio() {
    let session = default_session();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        builder
            .push_series("up", [("job", "api")], [Sample::new(1_000, 1.0)])
            .unwrap();
        let built = builder.finish().unwrap();

        let (bytes, meta) = write_vortex_bytes(&session, &built, CompressionPreset::Compact)
            .await
            .unwrap();
        assert_eq!(meta.size_bytes, bytes.len() as u64);

        let file = open_vortex_buffer(&session, bytes).unwrap();
        let batches = read_all_batches(&file, built.batch.schema().as_ref())
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
    });
}

#[tokio::test]
async fn stale_nan_bit_pattern_preserved_across_both_presets() {
    assert_eq!(CompressionPreset::default(), CompressionPreset::Compact);
    assert_eq!(CompressionPreset::Compact.as_str(), "compact");
    assert_eq!(CompressionPreset::Default.as_str(), "default");

    let session = default_session();
    // Write multiple distinct series (>= 2 rows and 2048 samples total) so Vortex bypasses
    // `ConstantStrategy` and exercises both `Compact` (Pco) and `Default` (ALP/BtrBlocks) codecs.
    const SERIES_COUNT: usize = 4;
    const SAMPLES_PER_SERIES: usize = 512;

    for preset in [CompressionPreset::Compact, CompressionPreset::Default] {
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        let mut expected_series = Vec::with_capacity(SERIES_COUNT);

        for s in 0..SERIES_COUNT {
            let instance = format!("10.0.0.{}:8080", s + 1);
            let zone = format!("az-{s}");
            let mut samples = Vec::with_capacity(SAMPLES_PER_SERIES);
            for i in 0..SAMPLES_PER_SERIES {
                let ts = 1_700_000_000_000 + (i as i64) * 15_000;
                let val = match i {
                    10 | 128 | 511 => STALE_NAN,
                    64 => f64::NAN,
                    _ => ((s * 1000 + i) as f64) * 1.25,
                };
                samples.push(Sample::new(ts, val));
            }
            let labels = [
                ("job", "api"),
                ("instance", instance.as_str()),
                ("zone", zone.as_str()),
            ];
            let expected_sid = compute_series_id("up", labels);
            builder.push_series("up", labels, samples.clone()).unwrap();
            expected_series.push((
                expected_sid,
                vec![
                    ("instance".to_owned(), instance),
                    ("job".to_owned(), "api".to_owned()),
                    ("zone".to_owned(), zone),
                ],
                samples,
            ));
        }
        let built = builder.finish().unwrap();

        let (bytes, meta) = write_vortex_bytes(&session, &built, preset).await.unwrap();
        assert_eq!(meta.size_bytes, bytes.len() as u64);
        assert!(meta.size_bytes > 0);

        let file = open_vortex_buffer(&session, bytes).unwrap();
        let chunks = read_chunks(&file, built.batch.schema().as_ref()).await;
        assert_eq!(chunks.len(), SERIES_COUNT);

        for (s, (expected_sid, expected_labels, expected_samples)) in
            expected_series.iter().enumerate()
        {
            assert_eq!(chunks[s].name, "up");
            assert_eq!(chunks[s].series_id, *expected_sid);
            assert_eq!(
                chunks[s].min_ts,
                expected_samples.first().unwrap().timestamp_ms
            );
            assert_eq!(
                chunks[s].max_ts,
                expected_samples.last().unwrap().timestamp_ms
            );
            assert_eq!(&chunks[s].labels, expected_labels);
            let decoded = &chunks[s].samples;
            assert_eq!(decoded.len(), SAMPLES_PER_SERIES);

            for (idx, (got, want)) in decoded.iter().zip(expected_samples.iter()).enumerate() {
                assert_eq!(got.timestamp_ms, want.timestamp_ms);
                match idx {
                    10 | 128 | 511 => {
                        assert_eq!(
                            got.value.to_bits(),
                            STALE_NAN_BITS,
                            "preset={} series={s} lost STALE_NAN bits at index {idx}",
                            preset.as_str()
                        );
                        assert!(is_stale_nan(got.value));
                    }
                    64 => {
                        // Regular NaN must stay NaN without turning into STALE_NAN.
                        assert!(got.value.is_nan());
                        assert!(!is_stale_nan(got.value));
                    }
                    _ => assert_eq!(got.value.to_bits(), want.value.to_bits()),
                }
            }
        }
    }
}

#[tokio::test]
async fn round_trip_local_file_and_disjoint_merge() {
    let session = default_session();
    let cfg = SchemaConfig::default();
    let dir = TempTestDir::new();

    // Shard 1: http metric with rare labels `handler`, `code`, and `replica`.
    let mut b1 = ChunkBatchBuilder::new(cfg.clone());
    let labels1 = [
        ("namespace", "prod"),
        ("job", "gateway"),
        ("handler", "/api/v1/query"),
        ("code", "200"),
        ("replica", "prom-0"),
        ("empty_ignored", ""),
    ];
    let samples1 = [Sample::new(10_000, 100.0), Sample::new(25_000, 115.0)];
    b1.push_series("http_requests_total", labels1, samples1)
        .unwrap();
    let built1 = b1.finish().unwrap();

    let path = dir.child("shard1.vortex");
    let meta1 = write_vortex_file(&session, &path, &built1, CompressionPreset::Compact)
        .await
        .unwrap();
    assert_eq!(meta1.row_count, 1);
    assert_eq!(meta1.sample_count, 2);
    assert_eq!(
        meta1.size_bytes,
        tokio::fs::metadata(&path).await.unwrap().len()
    );
    assert_no_temp_files(dir.path());

    let file1 = open_vortex_file(&session, &path).await.unwrap();
    let decoded1 = read_chunks(&file1, built1.batch.schema().as_ref()).await;
    assert_eq!(decoded1.len(), 1);
    assert_eq!(decoded1[0].name, "http_requests_total");
    assert_eq!(
        decoded1[0].series_id,
        compute_series_id("http_requests_total", labels1)
    );
    assert_eq!(decoded1[0].min_ts, 10_000);
    assert_eq!(decoded1[0].max_ts, 25_000);
    assert_eq!(decoded1[0].samples, samples1);
    assert_eq!(
        decoded1[0].labels,
        vec![
            ("code".to_owned(), "200".to_owned()),
            ("handler".to_owned(), "/api/v1/query".to_owned()),
            ("job".to_owned(), "gateway".to_owned()),
            ("namespace".to_owned(), "prod".to_owned()),
            ("replica".to_owned(), "prom-0".to_owned()),
        ]
    );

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

    let bytes1 = write_batch_bytes(&session, &built1.batch, CompressionPreset::Compact)
        .await
        .unwrap();
    let (bytes2, meta2) = write_vortex_bytes(&session, &built2, CompressionPreset::Compact)
        .await
        .unwrap();
    assert_eq!(meta2.size_bytes, bytes2.len() as u64);

    let (merged_bytes, merged_rows) = merge_disjoint(
        &session,
        &[
            BufferInput::new("shard1.vortex", bytes1.clone(), built1.batch.schema()),
            BufferInput::new("shard2.vortex", bytes2, built2.batch.schema()),
        ],
        CompressionPreset::Compact,
    )
    .await
    .unwrap();
    assert_eq!(merged_rows, 2);

    let merged_file = open_vortex_buffer(&session, merged_bytes).unwrap();
    let merged_chunks = read_chunks(&merged_file, built1.batch.schema().as_ref()).await;
    assert_eq!(merged_chunks.len(), 2);
    assert_eq!(merged_chunks[0], decoded1[0]);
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
    let err = merge_disjoint(&session, &[], CompressionPreset::Compact)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidMerge(_)));

    let mut b_mismatch = ChunkBatchBuilder::new(SchemaConfig::new(["job"]).unwrap());
    b_mismatch
        .push_series("up", [("job", "api")], [Sample::new(10_000, 1.0)])
        .unwrap();
    let built_mismatch = b_mismatch.finish().unwrap();
    let (bytes_mismatch, _) =
        write_vortex_bytes(&session, &built_mismatch, CompressionPreset::Compact)
            .await
            .unwrap();
    let err = merge_disjoint(
        &session,
        &[
            BufferInput::new("shard1.vortex", bytes1, built1.batch.schema()),
            BufferInput::new(
                "mismatch.vortex",
                bytes_mismatch,
                built_mismatch.batch.schema(),
            ),
        ],
        CompressionPreset::Compact,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidMerge(_)));
}

#[tokio::test]
async fn empty_batch_and_empty_hot_labels_round_trip() {
    let session = default_session();

    for preset in [CompressionPreset::Compact, CompressionPreset::Default] {
        // 1. Empty 0-row batch: verify `read_all_batches` returns empty directly.
        let empty_built = ChunkBatchBuilder::new(SchemaConfig::default())
            .finish()
            .unwrap();
        let (empty_bytes, empty_meta) = write_vortex_bytes(&session, &empty_built, preset)
            .await
            .unwrap();
        assert_eq!(empty_meta.row_count, 0);
        assert_eq!(empty_meta.size_bytes, empty_bytes.len() as u64);
        let empty_file = open_vortex_buffer(&session, empty_bytes).unwrap();
        assert!(
            read_all_batches(&empty_file, empty_built.batch.schema().as_ref())
                .await
                .unwrap()
                .is_empty()
        );

        // 2. Empty `hot_labels` (unshredded Variant).
        let cfg = SchemaConfig::new(Vec::<String>::new()).unwrap();
        let mut b = ChunkBatchBuilder::new(cfg);
        let labels = [("job", "api"), ("region", "us-east")];
        b.push_series("up", labels, [Sample::new(1_000, 1.0)])
            .unwrap();
        let built = b.finish().unwrap();
        let (bytes, _) = write_vortex_bytes(&session, &built, preset).await.unwrap();
        let file = open_vortex_buffer(&session, bytes).unwrap();
        let decoded = read_chunks(&file, built.batch.schema().as_ref()).await;
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].name, "up");
        assert_eq!(decoded[0].series_id, compute_series_id("up", labels));
        assert_eq!(decoded[0].min_ts, 1_000);
        assert_eq!(decoded[0].max_ts, 1_000);
        assert_eq!(decoded[0].samples, vec![Sample::new(1_000, 1.0)]);
        assert_eq!(
            decoded[0].labels,
            vec![
                ("job".to_owned(), "api".to_owned()),
                ("region".to_owned(), "us-east".to_owned()),
            ]
        );
    }
}

#[tokio::test]
async fn write_vortex_file_overwrite_and_error_cleanup() {
    let session = default_session();
    let dir = TempTestDir::new();

    let mut b1 = ChunkBatchBuilder::new(SchemaConfig::default());
    b1.push_series("up", [("job", "first")], [Sample::new(1_000, 1.0)])
        .unwrap();
    let built1 = b1.finish().unwrap();

    let mut b2 = ChunkBatchBuilder::new(SchemaConfig::default());
    b2.push_series("up", [("job", "second")], [Sample::new(2_000, 2.0)])
        .unwrap();
    let built2 = b2.finish().unwrap();

    // Atomic overwrite of an existing `.vortex` file.
    let target = dir.child("part.vortex");
    write_vortex_file(&session, &target, &built1, CompressionPreset::Default)
        .await
        .unwrap();
    let meta2 = write_vortex_file(&session, &target, &built2, CompressionPreset::Compact)
        .await
        .unwrap();
    assert_eq!(
        meta2.size_bytes,
        tokio::fs::metadata(&target).await.unwrap().len()
    );
    assert_no_temp_files(dir.path());

    let file = open_vortex_file(&session, &target).await.unwrap();
    let chunks = read_chunks(&file, built2.batch.schema().as_ref()).await;
    assert_eq!(chunks.len(), 1);
    assert_eq!(
        chunks[0].labels,
        vec![("job".to_owned(), "second".to_owned())]
    );
    assert_eq!(chunks[0].samples, vec![Sample::new(2_000, 2.0)]);

    // Rename failure (target path is an existing directory) removes the temp file.
    let dir_target = dir.child("existing_dir");
    tokio::fs::create_dir_all(&dir_target).await.unwrap();
    let err = write_vortex_file(&session, &dir_target, &built1, CompressionPreset::Compact)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Io(_)));
    assert_no_temp_files(dir.path());

    // Invalid path without a filename fails with InvalidInput without creating parent directories.
    let missing_parent = dir.child("should_not_exist");
    let invalid_path = missing_parent.join("..");
    let err = write_vortex_file(&session, &invalid_path, &built1, CompressionPreset::Compact)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Io(ref io) if io.kind() == std::io::ErrorKind::InvalidInput));
    assert!(!missing_parent.exists());

    // Missing parent directory fails with NotFound without creating it.
    let err = write_vortex_file(
        &session,
        missing_parent.join("part.vortex"),
        &built1,
        CompressionPreset::Compact,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Io(ref io) if io.kind() == std::io::ErrorKind::NotFound));
    assert!(!missing_parent.exists());
}

#[cfg(unix)]
#[tokio::test]
async fn write_vortex_file_unreadable_dir_preserves_existing_file() {
    use std::os::unix::fs::PermissionsExt;

    struct RestoreMode(PathBuf);
    impl Drop for RestoreMode {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700));
        }
    }

    let session = default_session();
    let dir = TempTestDir::new();
    let target = dir.child("part.vortex");

    let mut b1 = ChunkBatchBuilder::new(SchemaConfig::default());
    b1.push_series("up", [("job", "original")], [Sample::new(1_000, 1.0)])
        .unwrap();
    let built1 = b1.finish().unwrap();

    let mut b2 = ChunkBatchBuilder::new(SchemaConfig::default());
    b2.push_series("up", [("job", "replacement")], [Sample::new(2_000, 2.0)])
        .unwrap();
    let built2 = b2.finish().unwrap();

    write_vortex_file(&session, &target, &built1, CompressionPreset::Compact)
        .await
        .unwrap();

    let restore = RestoreMode(dir.path().to_path_buf());
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o300)).unwrap();

    // Skip only when running with privileges (e.g. root) where mode `0300` still permits opening.
    if std::fs::File::open(dir.path()).is_ok() {
        return;
    }

    let err = write_vortex_file(&session, &target, &built2, CompressionPreset::Compact)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Io(ref io) if io.kind() == std::io::ErrorKind::PermissionDenied));

    drop(restore);
    assert_no_temp_files(dir.path());

    let file = open_vortex_file(&session, &target).await.unwrap();
    let chunks = read_chunks(&file, built1.batch.schema().as_ref()).await;
    assert_eq!(chunks.len(), 1);
    assert_eq!(
        chunks[0].labels,
        vec![("job".to_owned(), "original".to_owned())]
    );
    assert_eq!(chunks[0].samples, vec![Sample::new(1_000, 1.0)]);
}

#[test]
fn write_vortex_file_cancellation_does_not_leak_temp_files() {
    let session = default_session();
    let dir = TempTestDir::new();

    let mut b = ChunkBatchBuilder::new(SchemaConfig::default());
    b.push_series("up", [("job", "api")], [Sample::new(1_000, 1.0)])
        .unwrap();
    let built = b.finish().unwrap();

    // Cancel after 1..=8 polls across several iterations so cancellation hits every await point,
    // including while `create_temp_sibling`'s blocking open is still in flight.
    for max_polls in 1..=8 {
        for iter in 0..4 {
            let target = dir.child(&format!("cancel_{max_polls}_{iter}.vortex"));
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let mut fut = Box::pin(write_vortex_file(
                    &session,
                    &target,
                    &built,
                    CompressionPreset::Compact,
                ));
                let mut polls = 0usize;
                std::future::poll_fn(|cx| {
                    polls += 1;
                    match fut.as_mut().poll(cx) {
                        std::task::Poll::Ready(_) => std::task::Poll::Ready(()),
                        std::task::Poll::Pending if polls >= max_polls => {
                            std::task::Poll::Ready(())
                        }
                        std::task::Poll::Pending => std::task::Poll::Pending,
                    }
                })
                .await;
                drop(fut);
            });
            // Dropping the runtime waits for in-flight `spawn_blocking` tasks to finish and drop
            // their `(File, TempFileGuard)` results.
            drop(rt);
            assert_no_temp_files(dir.path());
        }
    }
}

#[tokio::test]
async fn schema_validation_and_reader_error_paths() {
    let session = default_session();

    // Invalid RecordBatch rejected by `write_batch_bytes`.
    let bad_schema = Arc::new(Schema::new(vec![Field::new(
        "only",
        DataType::UInt64,
        false,
    )]));
    let bad_batch = RecordBatch::new_empty(Arc::clone(&bad_schema));
    let err = write_batch_bytes(&session, &bad_batch, CompressionPreset::Compact)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Schema(_)));

    // Empty / corrupt buffers and missing local files return `Error::Vortex` with source preserved.
    let err = open_vortex_buffer(&session, ByteBuffer::empty())
        .err()
        .expect("empty buffer must fail");
    assert!(matches!(err, Error::Vortex(_)));
    let err = open_vortex_buffer(&session, ByteBuffer::copy_from(b"not a vortex file"))
        .err()
        .expect("corrupt buffer must fail");
    assert!(matches!(err, Error::Vortex(_)));

    let dir = TempTestDir::new();
    let err = open_vortex_file(&session, dir.child("missing.vortex"))
        .await
        .err()
        .expect("missing file must fail");
    assert!(matches!(err, Error::Vortex(_)));
    assert!(err.source().is_some());

    // Write a valid file with hot_labels = ["cluster", "job"].
    let cfg_ab = SchemaConfig::new(["cluster", "job"]).unwrap();
    let mut builder = ChunkBatchBuilder::new(cfg_ab);
    builder
        .push_series(
            "up",
            [("cluster", "prod-eu"), ("job", "prometheus")],
            [Sample::new(1_000, 1.0)],
        )
        .unwrap();
    let built = builder.finish().unwrap();
    let (bytes, _) = write_vortex_bytes(&session, &built, CompressionPreset::Compact)
        .await
        .unwrap();
    let file = open_vortex_buffer(&session, bytes).unwrap();

    // 1. Reordered top-level columns (swap min_ts and max_ts) must be rejected instead of swapped.
    let mut swapped_fields: Vec<Arc<Field>> =
        built.batch.schema().fields().iter().cloned().collect();
    let min_idx = swapped_fields
        .iter()
        .position(|f| f.name() == COL_MIN_TS)
        .unwrap();
    let max_idx = swapped_fields
        .iter()
        .position(|f| f.name() == COL_MAX_TS)
        .unwrap();
    swapped_fields.swap(min_idx, max_idx);
    let swapped_schema = Schema::new_with_metadata(
        Fields::from(swapped_fields),
        built.batch.schema().metadata().clone(),
    );
    let err = read_all_batches(&file, &swapped_schema).await.unwrap_err();
    assert!(matches!(err, Error::Schema(_)));

    // 2. Reordered same-arity hot_labels (["job", "cluster"]) must be rejected.
    let reordered_hot = hot_variant_schema(&SchemaConfig::new(["job", "cluster"]).unwrap());
    let err = read_all_batches(&file, reordered_hot.as_ref())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Schema(_)));

    // 3. Renamed same-arity hot_labels (["pod", "instance"]) must be rejected.
    let renamed_hot = hot_variant_schema(&SchemaConfig::new(["pod", "instance"]).unwrap());
    let err = read_all_batches(&file, renamed_hot.as_ref())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Schema(_)));
}

#[tokio::test]
async fn merge_disjoint_edge_cases_and_schema_mismatches() {
    let session = default_session();
    let cfg = SchemaConfig::new(["job"]).unwrap();

    // All-empty shards merge to 0 rows.
    let empty1 = ChunkBatchBuilder::new(cfg.clone()).finish().unwrap();
    let empty2 = ChunkBatchBuilder::new(cfg.clone()).finish().unwrap();
    let (empty_bytes1, _) = write_vortex_bytes(&session, &empty1, CompressionPreset::Default)
        .await
        .unwrap();
    let (empty_bytes2, _) = write_vortex_bytes(&session, &empty2, CompressionPreset::Default)
        .await
        .unwrap();

    let (merged_empty, rows) = merge_disjoint(
        &session,
        &[
            BufferInput::new("empty1.vortex", empty_bytes1.clone(), empty1.batch.schema()),
            BufferInput::new("empty2.vortex", empty_bytes2, empty2.batch.schema()),
        ],
        CompressionPreset::Default,
    )
    .await
    .unwrap();
    assert_eq!(rows, 0);
    let merged_empty_file = open_vortex_buffer(&session, merged_empty).unwrap();
    assert!(
        read_all_batches(&merged_empty_file, empty1.batch.schema().as_ref())
            .await
            .unwrap()
            .is_empty()
    );

    // Mixed empty + multi-row shard under `CompressionPreset::Default`.
    let mut b_multi = ChunkBatchBuilder::new(cfg.clone());
    b_multi
        .push_series("a_metric", [("job", "api")], [Sample::new(1_000, 1.0)])
        .unwrap();
    b_multi
        .push_series("b_metric", [("job", "web")], [Sample::new(2_000, 2.0)])
        .unwrap();
    let built_multi = b_multi.finish().unwrap();
    let (multi_bytes, _) = write_vortex_bytes(&session, &built_multi, CompressionPreset::Default)
        .await
        .unwrap();

    let (merged_mixed, rows) = merge_disjoint(
        &session,
        &[
            BufferInput::new("empty1.vortex", empty_bytes1, empty1.batch.schema()),
            BufferInput::new(
                "multi.vortex",
                multi_bytes.clone(),
                built_multi.batch.schema(),
            ),
        ],
        CompressionPreset::Default,
    )
    .await
    .unwrap();
    assert_eq!(rows, 2);
    let mixed_file = open_vortex_buffer(&session, merged_mixed).unwrap();
    let chunks = read_chunks(&mixed_file, built_multi.batch.schema().as_ref()).await;
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0].name, "a_metric");
    assert_eq!(chunks[1].name, "b_metric");

    // Empty and duplicate parent IDs are rejected before decoding.
    let err = merge_disjoint(
        &session,
        &[BufferInput::new(
            "",
            multi_bytes.clone(),
            built_multi.batch.schema(),
        )],
        CompressionPreset::Compact,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidMerge(ref msg) if msg.contains("empty")));
    let err = merge_disjoint(
        &session,
        &[
            BufferInput::new(
                "dup.vortex",
                multi_bytes.clone(),
                built_multi.batch.schema(),
            ),
            BufferInput::new(
                "dup.vortex",
                multi_bytes.clone(),
                built_multi.batch.schema(),
            ),
        ],
        CompressionPreset::Compact,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidMerge(ref msg) if msg.contains("duplicate")));

    // Matching hot_labels but an extra extension column on shard 1 triggers a clear field mismatch.
    let mut ext_fields: Vec<Arc<Field>> = built_multi
        .batch
        .schema()
        .fields()
        .iter()
        .cloned()
        .collect();
    ext_fields.push(Arc::new(Field::new("tenant_id", DataType::Utf8View, true)));
    let ext_schema = Arc::new(Schema::new_with_metadata(
        Fields::from(ext_fields),
        built_multi.batch.schema().metadata().clone(),
    ));
    let err = merge_disjoint(
        &session,
        &[
            BufferInput::new("m0.vortex", multi_bytes.clone(), built_multi.batch.schema()),
            BufferInput::new("m1.vortex", multi_bytes.clone(), ext_schema),
        ],
        CompressionPreset::Compact,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidMerge(ref msg) if msg.contains("fields")));

    // Matching hot_labels and fields but differing metadata triggers a metadata mismatch.
    let mut diff_meta = built_multi.batch.schema().metadata().clone();
    diff_meta.insert("custom.key".to_owned(), "v2".to_owned());
    let diff_meta_schema = Arc::new(Schema::new_with_metadata(
        built_multi.batch.schema().fields().clone(),
        diff_meta,
    ));
    let err = merge_disjoint(
        &session,
        &[
            BufferInput::new("m0.vortex", multi_bytes.clone(), built_multi.batch.schema()),
            BufferInput::new("m1.vortex", multi_bytes.clone(), diff_meta_schema),
        ],
        CompressionPreset::Compact,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidMerge(ref msg) if msg.contains("metadata")));

    // Invalid schema passed to `merge_disjoint` returns `Error::Schema`.
    let bad_schema = Arc::new(Schema::new(vec![Field::new(
        "only",
        DataType::UInt64,
        false,
    )]));
    let err = merge_disjoint(
        &session,
        &[BufferInput::new("m0.vortex", multi_bytes, bad_schema)],
        CompressionPreset::Compact,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Schema(_)));
}

#[tokio::test]
async fn file_meta_footer_round_trip_write_merge_and_zero_row() {
    let session = default_session();
    let dir = TempTestDir::new();

    for preset in [CompressionPreset::Compact, CompressionPreset::Default] {
        // 1. Non-empty PromBatch with caller-supplied `parents`, written to bytes and disk.
        let mut b = ChunkBatchBuilder::new(SchemaConfig::default());
        b.push_series(
            "http_requests_total",
            [("job", "api"), ("instance", "a:8080"), ("code", "200")],
            [Sample::new(10_000, 1.0), Sample::new(20_000, 2.0)],
        )
        .unwrap();
        b.push_series(
            "up",
            [("job", "worker"), ("instance", "b:8080")],
            [Sample::new(15_000, 1.0)],
        )
        .unwrap();
        let mut built = b.finish().unwrap();
        built.meta.parents = vec!["01J00000000000000000000001.vortex".to_owned()];

        let (bytes, written_meta) = write_vortex_bytes(&session, &built, preset).await.unwrap();
        assert_eq!(written_meta.size_bytes, bytes.len() as u64);
        assert_eq!(
            read_file_meta_from_buffer(&session, bytes.clone()).unwrap(),
            written_meta
        );
        let opened_buf = open_vortex_buffer(&session, bytes.clone()).unwrap();
        assert_eq!(
            read_file_meta(&opened_buf, bytes.len() as u64).unwrap(),
            written_meta
        );

        let path = dir.child(&format!("non_empty_{}.vortex", preset.as_str()));
        let file_meta = write_vortex_file(&session, &path, &built, preset)
            .await
            .unwrap();
        assert_eq!(
            read_file_meta_from_path(&session, &path).await.unwrap(),
            file_meta
        );
        let opened_file = open_vortex_file(&session, &path).await.unwrap();
        assert_eq!(
            read_file_meta(&opened_file, file_meta.size_bytes).unwrap(),
            file_meta
        );

        // 2. `write_batch_bytes` derives and stores `FileMeta` matching `PromBatch.meta`.
        let raw_bytes = write_batch_bytes(&session, &built.batch, preset)
            .await
            .unwrap();
        let raw_meta = read_file_meta_from_buffer(&session, raw_bytes.clone()).unwrap();
        let mut expected_raw = built.meta.clone();
        expected_raw.size_bytes = raw_bytes.len() as u64;
        expected_raw.parents.clear();
        assert_eq!(raw_meta, expected_raw);

        // 3. `merge_disjoint` stores combined `FileMeta` in the merged footer.
        let mut b2 = ChunkBatchBuilder::new(SchemaConfig::default());
        b2.push_series("z_metric", [("job", "zeta")], [Sample::new(30_000, 3.0)])
            .unwrap();
        let built2 = b2.finish().unwrap();
        let (bytes2, _) = write_vortex_bytes(&session, &built2, preset).await.unwrap();
        let (disjoint_bytes, disjoint_rows) = merge_disjoint(
            &session,
            &[
                BufferInput::new("shard_a.vortex", bytes.clone(), built.batch.schema()),
                BufferInput::new("shard_b.vortex", bytes2, built2.batch.schema()),
            ],
            preset,
        )
        .await
        .unwrap();
        assert_eq!(disjoint_rows, 3);
        let disjoint_meta = read_file_meta_from_buffer(&session, disjoint_bytes.clone()).unwrap();
        assert_eq!(disjoint_meta.row_count, 3);
        assert_eq!(disjoint_meta.sample_count, 4);
        assert_eq!(disjoint_meta.min_ts, 10_000);
        assert_eq!(disjoint_meta.max_ts, 30_000);
        assert_eq!(disjoint_meta.size_bytes, disjoint_bytes.len() as u64);
        assert_eq!(
            disjoint_meta.metric_names,
            vec!["http_requests_total", "up", "z_metric"]
        );
        assert_eq!(disjoint_meta.hot_label_bounds["job"].min, "api");
        assert_eq!(disjoint_meta.hot_label_bounds["job"].max, "zeta");
        assert_eq!(
            disjoint_meta.parents,
            vec![
                "shard_a.vortex",
                "shard_b.vortex",
                "01J00000000000000000000001.vortex"
            ]
        );

        // 4. 0-row files with default hot_labels and empty hot_labels round-trip cleanly.
        for (tag, cfg) in [
            ("default_hot", SchemaConfig::default()),
            (
                "empty_hot",
                SchemaConfig::new(Vec::<String>::new()).unwrap(),
            ),
        ] {
            let empty = ChunkBatchBuilder::new(cfg).finish().unwrap();
            let (empty_buf, empty_buf_meta) =
                write_vortex_bytes(&session, &empty, preset).await.unwrap();
            assert_eq!(
                read_file_meta_from_buffer(&session, empty_buf).unwrap(),
                empty_buf_meta
            );

            let empty_path = dir.child(&format!("empty_{tag}_{}.vortex", preset.as_str()));
            let empty_file_meta = write_vortex_file(&session, &empty_path, &empty, preset)
                .await
                .unwrap();
            let got = read_file_meta_from_path(&session, &empty_path)
                .await
                .unwrap();
            assert_eq!(got, empty_file_meta);
            assert_eq!(got.row_count, 0);
            assert_eq!(got.sample_count, 0);
            assert_eq!(got.min_ts, 0);
            assert_eq!(got.max_ts, 0);
            assert!(got.metric_names.is_empty());
            assert!(got.hot_label_bounds.is_empty());
            assert!(got.size_bytes > 0);
        }
    }

    // Error paths: missing file and corrupt buffer return `Error::Vortex`.
    assert!(matches!(
        read_file_meta_from_path(&session, dir.child("does_not_exist.vortex")).await,
        Err(Error::Vortex(_))
    ));
    assert!(matches!(
        read_file_meta_from_buffer(&session, ByteBuffer::copy_from(b"not a vortex file")),
        Err(Error::Vortex(_))
    ));
}

#[tokio::test]
async fn read_file_meta_reads_only_footer_without_scanning_data() {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;

    use vortex::array::buffer::BufferHandle;
    use vortex::buffer::Alignment;
    use vortex::error::VortexResult;
    use vortex::file::OpenOptionsSessionExt;
    use vortex::io::VortexReadAt;

    type BoxFut<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

    struct RecordingReadAt {
        data: ByteBuffer,
        reads: Arc<Mutex<Vec<(u64, usize)>>>,
    }

    impl VortexReadAt for RecordingReadAt {
        fn concurrency(&self) -> usize {
            1
        }

        fn size(&self) -> BoxFut<VortexResult<u64>> {
            let len = self.data.len() as u64;
            Box::pin(async move { Ok(len) })
        }

        fn read_at(
            &self,
            offset: u64,
            length: usize,
            alignment: Alignment,
        ) -> BoxFut<VortexResult<BufferHandle>> {
            self.reads.lock().unwrap().push((offset, length));
            let start = usize::try_from(offset).expect("offset fits in usize");
            let slice = self.data.slice(start..start + length);
            let aligned = if slice.is_aligned(alignment) {
                slice
            } else {
                ByteBuffer::copy_from_aligned(slice.as_slice(), alignment)
            };
            Box::pin(async move { Ok(BufferHandle::new_host(aligned)) })
        }
    }

    let session = default_session();
    let dir = TempTestDir::new();

    // Build a multi-hundred-KiB `.vortex` file whose data segments far exceed Vortex's 64 KiB
    // initial footer tail read.
    let mut b = ChunkBatchBuilder::new(SchemaConfig::default());
    for s in 0..64u64 {
        let instance = format!("node-{s:03}:9100");
        let samples: Vec<Sample> = (0..1_024i64)
            .map(|i| {
                // High-entropy values defeat trivial constant/RLE compression so data blocks are large.
                let ts = 1_700_000_000_000 + i * 15_000;
                let bits = (s.wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    ^ (i as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9))
                    & 0x000F_FFFF_FFFF_FFFF;
                Sample::new(ts, f64::from_bits(0x3FF0_0000_0000_0000 | bits))
            })
            .collect();
        b.push_series(
            "node_entropy_metric",
            [("job", "node"), ("instance", instance.as_str())],
            samples,
        )
        .unwrap();
    }
    let mut built = b.finish().unwrap();
    built.meta.parents = vec!["parent_0.vortex".to_owned(), "parent_1.vortex".to_owned()];

    let path = dir.child("large.vortex");
    let written_meta = write_vortex_file(&session, &path, &built, CompressionPreset::Compact)
        .await
        .unwrap();
    let raw = std::fs::read(&path).unwrap();
    let file_size = raw.len() as u64;
    assert!(
        file_size > 256 * 1024,
        "test file should be >256 KiB to exceed initial tail read, got {file_size} bytes"
    );

    // 1. Spy on exact byte ranges read when opening with `include_metadata()` + `read_file_meta`.
    let reads = Arc::new(Mutex::new(Vec::new()));
    let spy = Arc::new(RecordingReadAt {
        data: ByteBuffer::copy_from(raw.as_slice()),
        reads: Arc::clone(&reads),
    });
    let file = session
        .open_options()
        .include_metadata()
        .with_file_size(file_size)
        .open(spy)
        .await
        .unwrap();
    let reads_after_open = reads.lock().unwrap().len();
    let decoded_meta = read_file_meta(&file, file_size).unwrap();
    assert_eq!(decoded_meta, written_meta);

    let meta_reads = reads.lock().unwrap().clone();
    assert_eq!(
        meta_reads.len(),
        reads_after_open,
        "read_file_meta must not issue any extra I/O after footer open"
    );
    assert!(!meta_reads.is_empty());
    let total_meta_bytes: u64 = meta_reads.iter().map(|&(_, len)| len as u64).sum();
    let min_meta_offset = meta_reads.iter().map(|&(off, _)| off).min().unwrap();
    assert!(
        total_meta_bytes <= 64 * 1024,
        "footer read fetched {total_meta_bytes} bytes out of {file_size}"
    );
    assert!(
        min_meta_offset > file_size / 2,
        "footer read touched early data offset {min_meta_offset} (file_size={file_size})"
    );

    // Prove the spy observes data reads once we actually scan batches.
    let batches = read_all_batches(&file, built.batch.schema().as_ref())
        .await
        .unwrap();
    assert!(!batches.is_empty());
    let all_reads = reads.lock().unwrap().clone();
    assert!(all_reads.len() > meta_reads.len());
    let min_scan_offset = all_reads.iter().map(|&(off, _)| off).min().unwrap();
    assert!(
        min_scan_offset < min_meta_offset,
        "expected data scan to read earlier offsets than footer ({min_scan_offset} vs {min_meta_offset})"
    );

    // 2. End-to-end proof via `read_file_meta_from_path`: corrupting the leading data bytes on
    //    disk still allows `read_file_meta_from_path` to succeed, while `read_all_batches` fails.
    let corrupt_path = dir.child("corrupt_data_good_footer.vortex");
    let mut mutated = raw;
    let corrupt_end = usize::try_from(min_meta_offset).unwrap();
    mutated[..corrupt_end].fill(0xFF);
    std::fs::write(&corrupt_path, &mutated).unwrap();

    let from_corrupt = read_file_meta_from_path(&session, &corrupt_path)
        .await
        .unwrap();
    assert_eq!(from_corrupt, written_meta);

    let corrupt_file = open_vortex_file(&session, &corrupt_path).await.unwrap();
    assert!(
        read_all_batches(&corrupt_file, built.batch.schema().as_ref())
            .await
            .is_err(),
        "scanning corrupted data blocks must fail"
    );

    // 3. Large `prom.file_meta` (>64 KiB JSON) still loads cleanly via `read_file_meta_from_path`.
    let mut wide = ChunkBatchBuilder::new(SchemaConfig::new(["job"]).unwrap());
    for i in 0..2_500usize {
        let name = format!("very_long_prometheus_metric_name_for_footer_test_{i:04}");
        wide.push_series(&name, [("job", "wide")], [Sample::new(1_000, i as f64)])
            .unwrap();
    }
    let wide_built = wide.finish().unwrap();
    let wide_path = dir.child("large_meta.vortex");
    let wide_meta = write_vortex_file(
        &session,
        &wide_path,
        &wide_built,
        CompressionPreset::Compact,
    )
    .await
    .unwrap();
    assert_eq!(
        read_file_meta_from_path(&session, &wide_path)
            .await
            .unwrap(),
        wide_meta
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
        assert_eq!(rows[0].timestamps(), &[240_000]);
        assert!((rows[0].values()[0] - 1.0).abs() < 1e-9);
        assert_eq!(
            rows[0].labels().collect::<Vec<_>>(),
            vec![
                ("handler", "/query"),
                ("job", "api"),
                ("namespace", "ns-a"),
                ("note", "line1\nline2"),
            ]
        );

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
        assert_eq!(stale_rows[0].timestamps(), &[90_000]);
        assert_eq!(stale_rows[0].values()[0], 90.0);
        assert_eq!(
            stale_rows[0].labels().collect::<Vec<_>>(),
            vec![
                ("__name__", "http_requests_total"),
                ("handler", "/query"),
                ("job", "api"),
                ("namespace", "ns-a"),
                ("note", "line1\nline2"),
            ]
        );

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
        assert_eq!(
            range_rows[0].labels().collect::<Vec<_>>(),
            vec![("namespace", "ns-a")]
        );
        assert_eq!(range_rows[0].timestamps(), &[0, 30_000, 60_000]);
        assert_eq!(range_rows[0].values(), &[0.0, 30.0, 60.0]);
        assert_eq!(
            range_rows[1].labels().collect::<Vec<_>>(),
            vec![("namespace", "ns-b")]
        );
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
    async fn promql_pruning_sentinel_pushdown_variants_and_api_validation() {
        use arrow_schema::{DataType, Field};
        use datafusion::prelude::SessionContext;
        use prometheus_vortex::ByteBuffer;
        use promql_engine::{EngineError, SelectHints, SeriesSource, Shard};
        use promql_parser::ast::{LabelMatcher, MatchOp};

        let session = default_session();
        let cfg = SchemaConfig::default();

        // Multi-metric file covering non-lexicographic `instance` pushdown, partial-null `pod`,
        // and residual equality / absent semantics.
        let mut b = ChunkBatchBuilder::new(cfg.clone());
        b.push_series(
            "http_requests_total",
            [
                ("namespace", "ns-a"),
                ("instance", "10.0.0.1:8080"),
                ("pod", "p-1"),
                ("handler", "/query"),
                ("note", "present"),
            ],
            [Sample::new(60_000, 11.0)],
        )
        .unwrap();
        b.push_series(
            "http_requests_total",
            [
                ("namespace", "ns-a"),
                ("instance", "10.0.0.2:8080"),
                ("handler", "/write"),
            ],
            [Sample::new(60_000, 22.0)],
        )
        .unwrap();
        b.push_series(
            "other_metric",
            [("namespace", "ns-a"), ("instance", "10.0.0.1:8080")],
            [Sample::new(60_000, 99.0)],
        )
        .unwrap();
        let built = b.finish().unwrap();
        let (buf, meta) = write_vortex_bytes(&session, &built, CompressionPreset::Compact)
            .await
            .unwrap();

        // Sentinel entries backed by nonexistent paths or corrupt bytes must be pruned before I/O.
        let tmp_dir = TempTestDir::new();
        let missing_path = tmp_dir.child("must_not_be_opened.vortex");
        let mut time_meta = meta.clone();
        time_meta.min_ts = 500_000;
        time_meta.max_ts = 600_000;

        let mut name_meta = meta.clone();
        name_meta.metric_names = vec!["unrelated_metric".to_owned()];

        let mut hot_meta = meta.clone();
        hot_meta.hot_label_bounds.insert(
            "namespace".to_owned(),
            prometheus_schema::ColumnBounds::single("ns-z"),
        );

        let mut empty_meta = meta.clone();
        empty_meta.row_count = 0;

        let valid_entry =
            VortexFileEntry::from_buffer(buf, meta.clone(), built.batch.schema()).unwrap();
        assert_eq!(valid_entry.meta(), &meta);

        let mut source = LocalVortexSource::new(session.clone());
        source.push(valid_entry);
        source.push(
            VortexFileEntry::from_path(&missing_path, time_meta, built.batch.schema()).unwrap(),
        );
        source.push(
            VortexFileEntry::from_buffer(
                ByteBuffer::from(b"not-a-vortex-file".to_vec()),
                empty_meta,
                built.batch.schema(),
            )
            .unwrap(),
        );
        assert_eq!(source.entries().len(), 3);

        let engine = Engine::new();
        for (query, expected_val) in [
            // Non-lexicographic `instance` pushdown + `__name__` filter across multi-metric file.
            (r#"http_requests_total{instance="10.0.0.1:8080"}"#, 11.0),
            // Partial-null `pod`: present, absent (`=""`), and `!=`.
            (r#"http_requests_total{pod="p-1"}"#, 11.0),
            (r#"http_requests_total{pod=""}"#, 22.0),
            (r#"http_requests_total{pod!="p-1"}"#, 22.0),
            // No-pushdown scan + residual equality and regex absent semantics.
            (r#"{handler="/query"}"#, 11.0),
            (r#"http_requests_total{note=""}"#, 22.0),
            (r#"http_requests_total{note=~".+"}"#, 11.0),
            (r#"http_requests_total{note=~".*",handler="/write"}"#, 22.0),
            // Regex `__name__` rejecting non-matching rows in the same file.
            (r#"{__name__=~"other.*"}"#, 99.0),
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

        // `__name__` and hot-label out-of-bounds sentinels are skipped without opening the missing
        // file when pruned, and fail with an I/O error when an unpruned query matches their meta.
        let name_pruned_source = LocalVortexSource::from_entries(
            session.clone(),
            vec![
                VortexFileEntry::from_path(&missing_path, name_meta, built.batch.schema()).unwrap(),
            ],
        );
        let InstantResult::Vector(name_pruned_v) = engine
            .instant_query_async(&name_pruned_source, r#"http_requests_total"#, 60_000)
            .await
            .unwrap()
        else {
            panic!("expected vector");
        };
        assert!(series::decode(&name_pruned_v).unwrap().is_empty());
        assert!(
            engine
                .instant_query_async(&name_pruned_source, r#"unrelated_metric"#, 60_000)
                .await
                .is_err()
        );

        let mut hot_pruned_source = LocalVortexSource::from_entries(
            session.clone(),
            vec![
                VortexFileEntry::from_path(&missing_path, hot_meta, built.batch.schema()).unwrap(),
            ],
        );
        let InstantResult::Vector(pruned_v) = engine
            .instant_query_async(
                &hot_pruned_source,
                r#"http_requests_total{namespace="ns-a"}"#,
                60_000,
            )
            .await
            .unwrap()
        else {
            panic!("expected vector");
        };
        assert!(series::decode(&pruned_v).unwrap().is_empty());
        assert!(
            engine
                .instant_query_async(
                    &hot_pruned_source,
                    r#"http_requests_total{namespace="ns-z"}"#,
                    60_000
                )
                .await
                .is_err()
        );

        // Corrupt buffer surfaces execution error when not pruned.
        hot_pruned_source = LocalVortexSource::from_entries(
            session.clone(),
            vec![
                VortexFileEntry::from_buffer(
                    ByteBuffer::from(b"corrupt".to_vec()),
                    meta.clone(),
                    built.batch.schema(),
                )
                .unwrap(),
            ],
        );
        assert!(
            engine
                .instant_query_async(&hot_pruned_source, r#"http_requests_total"#, 60_000)
                .await
                .is_err()
        );

        // Unshredded (`hot_labels = []`) file through `LocalVortexSource`.
        let mut b_unshredded =
            ChunkBatchBuilder::new(SchemaConfig::new(Vec::<String>::new()).unwrap());
        b_unshredded
            .push_series("up", [("region", "eu-west")], [Sample::new(60_000, 7.0)])
            .unwrap();
        let built_u = b_unshredded.finish().unwrap();
        let (buf_u, meta_u) = write_vortex_bytes(&session, &built_u, CompressionPreset::Compact)
            .await
            .unwrap();
        let u_source = LocalVortexSource::from_entries(
            session.clone(),
            vec![VortexFileEntry::from_buffer(buf_u, meta_u, built_u.batch.schema()).unwrap()],
        );
        let InstantResult::Vector(u_v) = engine
            .instant_query_async(&u_source, r#"up{region="eu-west"}"#, 60_000)
            .await
            .unwrap()
        else {
            panic!("expected vector");
        };
        let u_rows = series::decode(&u_v).unwrap();
        assert_eq!(u_rows.len(), 1);
        assert_eq!(u_rows[0].values()[0], 7.0);
        assert_eq!(
            u_rows[0].labels().collect::<Vec<_>>(),
            vec![("__name__", "up"), ("region", "eu-west")]
        );

        // Empty `LocalVortexSource` returns empty vector cleanly.
        let empty_source = LocalVortexSource::new(session.clone());
        let InstantResult::Vector(ev) = engine
            .instant_query_async(&empty_source, "up", 60_000)
            .await
            .unwrap()
        else {
            panic!("expected vector");
        };
        assert!(series::decode(&ev).unwrap().is_empty());

        // `VortexFileEntry` rejects invalid Arrow schema and mismatched `FileMeta`.
        let bad_schema = std::sync::Arc::new(Schema::new(vec![Field::new(
            "only",
            DataType::Int64,
            false,
        )]));
        assert!(
            VortexFileEntry::from_path(&missing_path, meta.clone(), bad_schema.clone()).is_err()
        );
        assert!(
            VortexFileEntry::from_buffer(ByteBuffer::empty(), meta.clone(), bad_schema).is_err()
        );
        let mut wrong_hot = meta.clone();
        wrong_hot.hot_labels = vec!["job".to_owned()];
        assert!(
            VortexFileEntry::from_buffer(ByteBuffer::empty(), wrong_hot, built.batch.schema())
                .is_err()
        );
        let mut wrong_ver = meta.clone();
        wrong_ver.schema_version = "99".to_owned();
        assert!(
            VortexFileEntry::from_buffer(ByteBuffer::empty(), wrong_ver, built.batch.schema())
                .is_err()
        );
        let mut wrong_layout = meta.clone();
        wrong_layout.layout = "unknown".to_owned();
        assert!(
            VortexFileEntry::from_buffer(ByteBuffer::empty(), wrong_layout, built.batch.schema())
                .is_err()
        );

        // Invalid regex must surface `EngineError::Regex` (`is_user_error() == true`), including
        // when `shard.index >= shard.count`.
        let err = engine
            .instant_query_async(&source, r#"http_requests_total{job=~"["}"#, 60_000)
            .await
            .unwrap_err();
        assert!(matches!(err, EngineError::Regex { .. }), "got {err:?}");
        assert!(err.is_user_error());

        let ctx = SessionContext::new();
        let bad_re = [LabelMatcher {
            op: MatchOp::RegexEqual,
            name: "job".to_owned(),
            value: "[".to_owned(),
            pos_range: Default::default(),
        }];
        let oob_err = source
            .select(
                &ctx.state(),
                &bad_re,
                SelectHints::range(0, 60_000).with_shard(Shard::new(2, 2)),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            EngineError::from(oob_err),
            EngineError::Regex { .. }
        ));
    }

    #[tokio::test]
    async fn promql_disk_backed_out_of_order_overlapping_and_sharded_select() {
        use std::collections::BTreeSet;

        use arrow_array::types::UInt64Type;
        use datafusion::physical_plan::collect;
        use datafusion::prelude::SessionContext;
        use promql_engine::{SelectHints, SeriesSource, Shard};
        use promql_parser::ast::{LabelMatcher, MatchOp};

        let session = default_session();
        let cfg = SchemaConfig::default();

        // Write two on-disk `.vortex` files with interleaved series (`ns-1` and `ns-2` in both)
        // and distinct values at overlapping timestamp `20_000`, plus interleaved timestamps for
        // `ns-2` (`[10k, 30k]` vs `[20k, 40k]`).
        let mut b_early = ChunkBatchBuilder::new(cfg.clone());
        b_early
            .push_series(
                "up",
                [("namespace", "ns-1"), ("pod", "p-1")],
                [Sample::new(10_000, 1.0), Sample::new(20_000, 10.0)],
            )
            .unwrap();
        b_early
            .push_series(
                "up",
                [("namespace", "ns-2"), ("pod", "p-2")],
                [Sample::new(10_000, 3.0), Sample::new(30_000, 5.0)],
            )
            .unwrap();
        for i in 3..=10 {
            let ns = format!("ns-{i}");
            let pod = format!("p-{i}");
            b_early
                .push_series(
                    "up",
                    [("namespace", ns.as_str()), ("pod", pod.as_str())],
                    [Sample::new(10_000, i as f64), Sample::new(20_000, i as f64)],
                )
                .unwrap();
        }
        let built_early = b_early.finish().unwrap();

        let mut b_late = ChunkBatchBuilder::new(cfg);
        b_late
            .push_series(
                "up",
                [("namespace", "ns-1"), ("pod", "p-1")],
                [Sample::new(20_000, 99.0), Sample::new(30_000, 2.0)],
            )
            .unwrap();
        b_late
            .push_series(
                "up",
                [("namespace", "ns-2"), ("pod", "p-2")],
                [Sample::new(20_000, 4.0), Sample::new(40_000, 6.0)],
            )
            .unwrap();
        let built_late = b_late.finish().unwrap();

        let tmp_dir = TempTestDir::new();
        let p_early = tmp_dir.child("early.vortex");
        let p_late = tmp_dir.child("late.vortex");
        let meta_early =
            write_vortex_file(&session, &p_early, &built_early, CompressionPreset::Compact)
                .await
                .unwrap();
        let meta_late =
            write_vortex_file(&session, &p_late, &built_late, CompressionPreset::Compact)
                .await
                .unwrap();

        // Register late file first to verify cross-file chronological sorting and overlap merge.
        let source = LocalVortexSource::from_entries(
            session,
            vec![
                VortexFileEntry::from_path(&p_late, meta_late, built_late.batch.schema()).unwrap(),
                VortexFileEntry::from_path(&p_early, meta_early, built_early.batch.schema())
                    .unwrap(),
            ],
        );

        let engine = Engine::new();

        // 1. Range query verifies `early` sorted ahead of `late` (winning overlap at `20_000` with
        // 10.0, not 99.0) and interleaved `ns-2` timestamps `[10k, 20k, 30k]` all survive.
        let range_batches = engine
            .range_query_async(
                &source,
                r#"up{namespace=~"ns-[12]"}"#,
                &RangeQuery::new(10_000, 30_000, 10_000),
            )
            .await
            .unwrap();
        let mut range_rows = series::decode(&range_batches).unwrap();
        range_rows.sort_by(|a, b| a.labels().cmp(b.labels()));
        assert_eq!(range_rows.len(), 2);
        assert_eq!(
            range_rows[0].labels().collect::<Vec<_>>(),
            vec![("__name__", "up"), ("namespace", "ns-1"), ("pod", "p-1")]
        );
        assert_eq!(range_rows[0].timestamps(), &[10_000, 20_000, 30_000]);
        assert_eq!(range_rows[0].values(), &[1.0, 10.0, 2.0]);
        assert_eq!(
            range_rows[1].labels().collect::<Vec<_>>(),
            vec![("__name__", "up"), ("namespace", "ns-2"), ("pod", "p-2")]
        );
        assert_eq!(range_rows[1].timestamps(), &[10_000, 20_000, 30_000]);
        assert_eq!(range_rows[1].values(), &[3.0, 4.0, 5.0]);

        // 2. Bare Matrix query over overlapping files must succeed without `SAME_LABELSET` error.
        let InstantResult::Matrix(matrix_batches) = engine
            .instant_query_async(&source, r#"up{namespace="ns-1"}[1m]"#, 30_000)
            .await
            .unwrap()
        else {
            panic!("expected matrix result");
        };
        let matrix_rows = series::decode(&matrix_batches).unwrap();
        assert_eq!(matrix_rows.len(), 1);
        assert_eq!(matrix_rows[0].timestamps(), &[10_000, 20_000, 30_000]);
        assert_eq!(matrix_rows[0].values(), &[1.0, 10.0, 2.0]);

        // Duplicate-timestamp winner at 20s must not flip when a shorter range trims `early`
        // down to `[20s]` (matching `late`'s first timestamp) even though `late` is registered first.
        for (query, expected_ts, expected_vals) in [
            (
                r#"up{namespace="ns-1"}[30s]"#,
                &[10_000i64, 20_000][..],
                &[1.0f64, 10.0][..],
            ),
            (
                r#"up{namespace="ns-1"}[14s]"#,
                &[20_000i64][..],
                &[10.0f64][..],
            ),
        ] {
            let InstantResult::Matrix(m) = engine
                .instant_query_async(&source, query, 25_000)
                .await
                .unwrap()
            else {
                panic!("expected matrix result for `{query}`");
            };
            let decoded = series::decode(&m).unwrap();
            assert_eq!(decoded.len(), 1, "query `{query}`");
            assert_eq!(decoded[0].timestamps(), expected_ts, "query `{query}`");
            assert_eq!(decoded[0].values(), expected_vals, "query `{query}`");
        }

        // 3. Verify `SelectHints::shard` partitions all 10 series disjointly across 3 shards,
        // validates canonical schemas, rejects count=0, and short-circuits index >= count.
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

        let oob_hints = SelectHints::range(0, 40_000).with_shard(Shard::new(3, 3));
        let oob_plan = source.select(&state, &matchers, oob_hints).await.unwrap();
        series::validate(oob_plan.schema().as_ref()).unwrap();
        assert!(collect(oob_plan, ctx.task_ctx()).await.unwrap().is_empty());

        let full_plan = source
            .select(&state, &matchers, SelectHints::range(0, 40_000))
            .await
            .unwrap();
        series::validate(full_plan.schema().as_ref()).unwrap();
        let full_batches = collect(full_plan, ctx.task_ctx()).await.unwrap();
        let mut expected_sids = BTreeSet::new();
        for batch in &full_batches {
            let sids = batch
                .column_by_name(series::SERIES_ID)
                .unwrap()
                .as_primitive::<UInt64Type>();
            for r in 0..batch.num_rows() {
                expected_sids.insert(sids.value(r));
            }
        }
        assert_eq!(expected_sids.len(), 10);

        let mut seen_sids = BTreeSet::new();
        for idx in 0..3u64 {
            let hints = SelectHints::range(0, 40_000).with_shard(Shard::new(idx, 3));
            let plan = source.select(&state, &matchers, hints).await.unwrap();
            series::validate(plan.schema().as_ref()).unwrap();
            let batches = collect(plan, ctx.task_ctx()).await.unwrap();
            let mut shard_sids = BTreeSet::new();
            for batch in &batches {
                let sids = batch
                    .column_by_name(series::SERIES_ID)
                    .unwrap()
                    .as_primitive::<UInt64Type>();
                for r in 0..batch.num_rows() {
                    let sid = sids.value(r);
                    assert_eq!(sid % 3, idx);
                    shard_sids.insert(sid);
                }
            }
            assert!(seen_sids.is_disjoint(&shard_sids));
            seen_sids.extend(shard_sids);
        }
        assert_eq!(seen_sids, expected_sids);
    }

    #[tokio::test]
    async fn promql_chunk_trimming_gap_chunks_block_edges_and_blocking_default() {
        use datafusion::physical_plan::collect;
        use datafusion::prelude::SessionContext;
        use promql_engine::{SelectHints, SeriesSource};
        use promql_parser::ast::{LabelMatcher, MatchOp};

        let session = default_session();
        let cfg = SchemaConfig::default()
            .with_max_samples_per_chunk(Some(2))
            .unwrap();
        let mut b = ChunkBatchBuilder::new(cfg);
        // Series split into 3 chunks: [0, 10k], [20k, 30k], [40k, 50k].
        b.push_series(
            "trimmed_metric",
            [("namespace", "ns-1")],
            [
                Sample::new(0, 0.0),
                Sample::new(10_000, 1.0),
                Sample::new(20_000, 2.0),
                Sample::new(30_000, 3.0),
                Sample::new(40_000, 4.0),
                Sample::new(50_000, 5.0),
            ],
        )
        .unwrap();
        // Gap chunk spanning [10k, 50k] with zero samples inside [20k, 40k].
        b.push_series(
            "trimmed_metric",
            [("namespace", "ns-gap"), ("gap_only", "drop_me")],
            [Sample::new(10_000, 10.0), Sample::new(50_000, 50.0)],
        )
        .unwrap();
        let built = b.finish().unwrap();
        let (buf, meta) = write_vortex_bytes(&session, &built, CompressionPreset::Compact)
            .await
            .unwrap();
        let entry = VortexFileEntry::from_buffer(buf, meta, built.batch.schema()).unwrap();
        let source = LocalVortexSource::from_entries(session, vec![entry.clone()]);

        let ctx = SessionContext::new();
        let state = ctx.state();
        let matchers = [LabelMatcher {
            op: MatchOp::Equal,
            name: "__name__".to_owned(),
            value: "trimmed_metric".to_owned(),
            pos_range: Default::default(),
        }];

        // 1. Straddling query `[20_000, 40_000]` with `window_ms = 5_000`:
        // - chunk 0 (`[0, 10k]`) pruned, chunk 1 (`[20k, 30k]`) kept, chunk 2 (`[40k, 50k]`)
        //   trimmed to `[40k]`, gap chunk omitted along with its `gap_only` label.
        let plan = source
            .select(
                &state,
                &matchers,
                SelectHints::range(20_000, 40_000).with_window_ms(5_000),
            )
            .await
            .unwrap();
        series::validate(plan.schema().as_ref()).unwrap();
        let labels_field = plan
            .schema()
            .field_with_name(series::LABELS)
            .unwrap()
            .clone();
        if let arrow_schema::DataType::Struct(fields) = labels_field.data_type() {
            assert!(
                fields.find("gap_only").is_none(),
                "gap chunk label leaked into schema"
            );
        } else {
            panic!("expected struct labels");
        }
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 2);
        let bs = batch
            .column_by_name(series::BLOCK_START)
            .unwrap()
            .as_primitive::<TimestampMillisecondType>();
        let be = batch
            .column_by_name(series::BLOCK_END)
            .unwrap()
            .as_primitive::<TimestampMillisecondType>();
        assert_eq!(bs.value(0), 25_000);
        assert_eq!(be.value(0), 40_001);

        let samples_list = batch
            .column_by_name(series::SAMPLES)
            .unwrap()
            .as_list::<i32>();
        let offsets = samples_list.value_offsets();
        let ts_vals = samples_list
            .values()
            .as_struct()
            .column(0)
            .as_primitive::<TimestampMillisecondType>()
            .values();
        assert_eq!(
            &ts_vals[offsets[0] as usize..offsets[1] as usize],
            &[20_000, 30_000]
        );
        assert_eq!(
            &ts_vals[offsets[1] as usize..offsets[2] as usize],
            &[40_000]
        );

        // 2. When `window_ms > end_ms - start_ms`, `block_end` clamps to `block_start + 1`.
        let clamped_plan = source
            .select(
                &state,
                &matchers,
                SelectHints::range(20_000, 25_000).with_window_ms(10_000),
            )
            .await
            .unwrap();
        series::validate(clamped_plan.schema().as_ref()).unwrap();
        let clamped_batches = collect(clamped_plan, ctx.task_ctx()).await.unwrap();
        let cb = &clamped_batches[0];
        assert_eq!(
            cb.column_by_name(series::BLOCK_START)
                .unwrap()
                .as_primitive::<TimestampMillisecondType>()
                .value(0),
            30_000
        );
        assert_eq!(
            cb.column_by_name(series::BLOCK_END)
                .unwrap()
                .as_primitive::<TimestampMillisecondType>()
                .value(0),
            30_001
        );

        // 3. Inverted range (`start_ms > end_ms`) returns empty plan cleanly.
        let inv_plan = source
            .select(&state, &matchers, SelectHints::range(30_000, 20_000))
            .await
            .unwrap();
        series::validate(inv_plan.schema().as_ref()).unwrap();
        assert!(collect(inv_plan, ctx.task_ctx()).await.unwrap().is_empty());

        // 4. `LocalVortexSource::default()` constructed outside Tokio works across multiple
        // `Engine::blocking()` calls (each owning an independent Tokio runtime).
        std::thread::spawn(move || {
            let mut blocking_source = LocalVortexSource::default();
            blocking_source.push(entry);
            for _ in 0..2 {
                let blocking_engine = Engine::blocking().unwrap();
                let InstantResult::Vector(v) = blocking_engine
                    .instant_query(
                        &blocking_source,
                        r#"trimmed_metric{namespace="ns-1"}"#,
                        30_000,
                    )
                    .unwrap()
                else {
                    panic!("expected vector");
                };
                let rows = series::decode(&v).unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].values()[0], 3.0);
            }
        })
        .join()
        .unwrap();
    }

    #[tokio::test]
    async fn promql_validates_file_layout_and_preserves_unsorted_hot_labels() {
        use vortex::arrow::ArrowSessionExt;
        use vortex::buffer::ByteBufferMut;
        use vortex::file::WriteOptionsSessionExt;

        let session = default_session();
        let cfg_nj = SchemaConfig::new(["namespace", "job"]).unwrap();
        let mut b = ChunkBatchBuilder::new(cfg_nj);
        b.push_series(
            "up",
            [("namespace", "ns-a"), ("job", "api")],
            [Sample::new(60_000, 1.0)],
        )
        .unwrap();
        let built = b.finish().unwrap();
        let (bytes, meta) = write_vortex_bytes(&session, &built, CompressionPreset::Compact)
            .await
            .unwrap();

        // Registering `[namespace, job]` bytes with schema + FileMeta claiming `[job, namespace]`
        // must fail instead of silently swapping label values via positional Arrow export.
        let cfg_jn = SchemaConfig::new(["job", "namespace"]).unwrap();
        let swapped_schema = hot_variant_schema(&cfg_jn);
        let mut swapped_meta = meta.clone();
        swapped_meta.hot_labels = vec!["job".to_owned(), "namespace".to_owned()];

        let engine = Engine::new();
        let bad_entry = VortexFileEntry::from_buffer(
            bytes.clone(),
            swapped_meta.clone(),
            Arc::clone(&swapped_schema),
        )
        .unwrap();
        let bad_source = LocalVortexSource::from_entries(session.clone(), vec![bad_entry]);
        let err = engine
            .instant_query_async(&bad_source, "up", 60_000)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("prom.hot_labels"),
            "expected prom.hot_labels mismatch error, got {err}"
        );
        // Failed validation must not cache the footer; a second query still fails identically.
        assert!(
            engine
                .instant_query_async(&bad_source, "up", 60_000)
                .await
                .is_err()
        );

        // A raw Vortex file without `prom.hot_labels` metadata segments is still rejected on the
        // chunk validation check when hot-label order disagrees with the registered schema.
        let vx = session
            .arrow()
            .from_arrow_record_batch(built.batch.clone(), built.batch.schema().as_ref())
            .unwrap();
        let mut raw_buf = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut raw_buf, vx.to_array_stream())
            .await
            .unwrap();
        let raw_bytes = raw_buf.freeze();
        swapped_meta.size_bytes = raw_bytes.len() as u64;
        let raw_entry =
            VortexFileEntry::from_buffer(raw_bytes, swapped_meta, swapped_schema).unwrap();
        let raw_source = LocalVortexSource::from_entries(session.clone(), vec![raw_entry]);
        let raw_err = engine
            .instant_query_async(&raw_source, "up", 60_000)
            .await
            .unwrap_err();
        assert!(
            raw_err.to_string().contains("hot_labels"),
            "expected chunk hot_labels mismatch error, got {raw_err}"
        );

        // Matching unsorted hot labels `[namespace, job]` succeed with unswapped values.
        let ok_entry = VortexFileEntry::from_buffer(bytes, meta, built.batch.schema()).unwrap();
        let ok_source = LocalVortexSource::from_entries(session, vec![ok_entry]);
        let InstantResult::Vector(v) = engine
            .instant_query_async(&ok_source, "up", 60_000)
            .await
            .unwrap()
        else {
            panic!("expected vector");
        };
        let rows = series::decode(&v).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].labels().collect::<Vec<_>>(),
            vec![("__name__", "up"), ("job", "api"), ("namespace", "ns-a")]
        );
    }

    #[test]
    fn promql_path_backed_source_survives_runtime_drop() {
        // Generate an incompressible file well past Vortex's 64 KiB initial tail read so reads must
        // go through `FileSegmentSource`'s runtime-hosted I/O driver rather than the initial cache.
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next_val = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state as f64) * (1.0 / (1u64 << 53) as f64)
        };
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        let mut expected_last = 0.0;
        let mut eval_ts = 0i64;
        for s in 0..24usize {
            let pod = format!("pod-{s}");
            let mut samples = Vec::with_capacity(1_500);
            for i in 0..1_500usize {
                let ts = 1_000_000 + (i as i64) * 100;
                let v = next_val();
                if s == 0 && i == 1_499 {
                    expected_last = v;
                    eval_ts = ts;
                }
                samples.push(Sample::new(ts, v));
            }
            builder
                .push_series("big_metric", [("pod", pod.as_str())], samples)
                .unwrap();
        }
        let built = builder.finish().unwrap();

        let tmp_dir = TempTestDir::new();
        let path = tmp_dir.child("large.vortex");

        let new_rt = || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap()
        };

        let rt1 = new_rt();
        let meta = rt1.block_on(async {
            write_vortex_file(
                &default_session(),
                &path,
                &built,
                CompressionPreset::Compact,
            )
            .await
            .unwrap()
        });
        assert!(
            meta.size_bytes > 128 * 1024,
            "expected file > 128 KiB to exceed initial tail read, got {} bytes",
            meta.size_bytes
        );

        let entry = VortexFileEntry::from_path(&path, meta, built.batch.schema()).unwrap();
        let source = LocalVortexSource::from_entries(default_session(), vec![entry]);

        let assert_query = |rt: &tokio::runtime::Runtime| {
            rt.block_on(async {
                let engine = Engine::new();
                let InstantResult::Vector(v) = engine
                    .instant_query_async(&source, r#"big_metric{pod="pod-0"}"#, eval_ts)
                    .await
                    .unwrap()
                else {
                    panic!("expected vector");
                };
                let rows = series::decode(&v).unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].values()[0].to_bits(), expected_last.to_bits());
            });
        };

        // Open and cache on rt1, then drop rt1 completely.
        assert_query(&rt1);
        drop(rt1);

        // A fresh runtime must reopen via the cached footer and succeed on both miss and hit.
        let rt2 = new_rt();
        assert_query(&rt2);
        assert_query(&rt2);
        drop(rt2);
    }
}
