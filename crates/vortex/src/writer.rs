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

//! Local `.vortex` writer and zero-unification disjoint merge helpers.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_schema::SchemaRef;
use prometheus_schema::{
    COL_SAMPLES, FileMeta, LAYOUT_CHUNK_HOT_VARIANT_V1, META_HOT_LABELS, META_LAYOUT,
    META_SCHEMA_VERSION, PromBatch, SCHEMA_VERSION, validate_schema,
};
use vortex::array::ArrayRef as VxArrayRef;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::{ByteBuffer, ByteBufferMut};
use vortex::compressor::{BtrBlocksCompressorBuilder, CompressionSessionExt};
use vortex::dtype::FieldPath;
use vortex::file::{VortexWriteOptions, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex::layout::LayoutStrategy;
use vortex::layout::layouts::buffered::BufferedStrategy;
use vortex::layout::layouts::chunked::writer::ChunkedLayoutStrategy;
use vortex::layout::layouts::compressed::{CompressingStrategy, CompressorPlugin};
use vortex::layout::layouts::constant::ConstantStrategy;
use vortex::layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex::layout::layouts::repartition::{RepartitionStrategy, RepartitionWriterOptions};
use vortex::layout::layouts::zoned::writer::{ZonedLayoutOptions, ZonedStrategy};
use vortex::session::VortexSession;
use vortex_compressor::scheme::SchemeExt;

use crate::{
    CompressionPreset, Error, Result, open_vortex_buffer, read_all_batches,
    validate_matching_schema,
};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// String-fragmentation schemes excluded from [`CompressionPreset::Compact`].
///
/// Zstd handles string and binary columns in Compact mode, whereas `fsst-rs` and `onpair` allocate
/// multi-MiB training scratch tables unconditionally (even on tiny dictionaries) and are sampled
/// before `StringDictScheme`.
const COMPACT_EXCLUDED_SCHEMES: &[&str] = &["vortex.string.fsst", "vortex.string.onpair"];

/// Most samples in one row block of the `samples` column, 16 bytes each before compression.
///
/// Vortex compresses a row block as one unit, so its samples and the compressor's scratch space for
/// them are in memory at once. The target is 30 samples for each row of a [`MAX_ROW_BLOCK_ROWS`]
/// block, so files with shorter chunks still get full-size blocks.
const TARGET_SAMPLES_PER_ROW_BLOCK: usize = 30 * MAX_ROW_BLOCK_ROWS;

/// Smallest `samples` row block. Every block repeats work that does not depend on its size, such as
/// choosing encodings.
///
/// Above 120 samples per row this wins over [`TARGET_SAMPLES_PER_ROW_BLOCK`], so blocks still grow
/// with the samples per row: 480 samples per row give 983,040 samples (16 MB) per block.
const MIN_ROW_BLOCK_ROWS: usize = 2_048;

/// Largest `samples` row block. This is Vortex's default, which all other columns use.
const MAX_ROW_BLOCK_ROWS: usize = 8_192;

/// Number of `samples` row blocks compressed at once when they are smaller than
/// [`MAX_ROW_BLOCK_ROWS`]. Vortex's default is one per CPU, which would make the peak memory of
/// writing long chunks depend on the machine. Lower values use less memory, but make merges into
/// large files slower than with that default and full-size blocks.
const SAMPLES_COMPRESSION_CONCURRENCY: usize = 4;

/// Halves the `samples` row block from [`MAX_ROW_BLOCK_ROWS`] until no block holds more than
/// [`TARGET_SAMPLES_PER_ROW_BLOCK`] samples, or it reaches [`MIN_ROW_BLOCK_ROWS`]. Blocks under
/// 1 MiB are merged with the next one later, which can exceed the target by up to about 27%.
///
/// `offsets` are the list offsets of the `samples` column.
fn samples_row_block_rows(offsets: &[i32]) -> usize {
    let last = offsets.len() - 1;
    let exceeds_target = |rows: usize| {
        (0..last).step_by(rows).any(|start| {
            let end = (start + rows).min(last);
            (offsets[end] - offsets[start]) as usize > TARGET_SAMPLES_PER_ROW_BLOCK
        })
    };
    let mut rows = MAX_ROW_BLOCK_ROWS;
    while rows > MIN_ROW_BLOCK_ROWS && exceeds_target(rows) {
        rows /= 2;
    }
    rows
}

/// Builds the writer of the `samples` column, or returns `None` if its row blocks are full size.
/// Vortex's default writer is used then, without a limit on the blocks compressed at once.
///
/// These are the steps of [`WriteStrategyBuilder::build`] that apply to a list column, in the same
/// order and with the same sizes, so only the row block and the concurrency differ. The builder has
/// no per-column block size and no option for the concurrency.
///
/// `offsets` are the list offsets of the column.
fn samples_writer(
    compressor: Arc<dyn CompressorPlugin>,
    offsets: &[i32],
) -> Option<Arc<dyn LayoutStrategy>> {
    const ONE_MIB: u64 = 1 << 20;
    let row_block_rows = samples_row_block_rows(offsets);
    if row_block_rows == MAX_ROW_BLOCK_ROWS {
        return None;
    }
    let zone_rows = u32::try_from(row_block_rows)
        .ok()
        .and_then(NonZeroU32::new)
        .expect("row blocks have at least one row");

    let flat = FlatLayoutStrategy::default();
    let buffered = BufferedStrategy::new(ChunkedLayoutStrategy::new(flat.clone()), 2 * ONE_MIB);
    let compressed = CompressingStrategy::new(buffered, Arc::clone(&compressor))
        .with_concurrency(SAMPLES_COMPRESSION_CONCURRENCY);
    // Merge blocks of short chunks up to 1 MiB.
    let coalesced = RepartitionStrategy::new(
        compressed,
        RepartitionWriterOptions {
            block_size_minimum: ONE_MIB,
            block_len_multiple: row_block_rows,
            block_size_target: Some(ONE_MIB),
            canonicalize: true,
        },
    );
    let zoned = ZonedStrategy::new(
        coalesced,
        CompressingStrategy::new(flat.clone(), compressor),
        ZonedLayoutOptions::with_one_default_zone(zone_rows),
    );
    let blocks = RepartitionStrategy::new(
        zoned,
        RepartitionWriterOptions {
            block_size_minimum: 0,
            block_len_multiple: row_block_rows,
            block_size_target: None,
            canonicalize: false,
        },
    );
    Some(Arc::new(ConstantStrategy::new(blocks, flat)))
}

/// Returns the compressor settings of `preset`, used for every column.
fn compressor_builder(
    session: &VortexSession,
    preset: CompressionPreset,
) -> BtrBlocksCompressorBuilder {
    let mut compressor = BtrBlocksCompressorBuilder::from_session(session);
    if preset == CompressionPreset::Compact {
        // NOTE: Go through `from_session` + `exclude_schemes` rather than `empty()` so enabled
        // editions, registered arrays, and `Scheme::refine` upgrades stay faithful to `session`.
        // TODO(bwplotka): remove `vortex-compressor` once
        // https://github.com/vortex-data/vortex/pull/13635 lands and re-exports `SchemeExt`, and
        // revisit excluding these once upstream guards tiny inputs.
        let excluded = session
            .compression()
            .schemes()
            .into_iter()
            .filter(|scheme| COMPACT_EXCLUDED_SCHEMES.contains(&scheme.scheme_name()))
            .map(SchemeExt::id);
        compressor = compressor.with_compact().exclude_schemes(excluded);
    }
    compressor
}

fn build_write_options(
    session: &VortexSession,
    batch: &RecordBatch,
    preset: CompressionPreset,
) -> Result<VortexWriteOptions> {
    let schema = batch.schema_ref();
    let hot_labels = validate_schema(schema)?;

    let compressor = compressor_builder(session, preset);

    // `validate_schema` checked that `samples` is a `List`.
    let sample_offsets = batch[COL_SAMPLES].as_list::<i32>().value_offsets();
    let samples = samples_writer(Arc::new(compressor.clone().build()), sample_offsets);
    let mut strategy =
        WriteStrategyBuilder::from_session(session).with_btrblocks_builder(compressor);
    if let Some(samples) = samples {
        strategy = strategy.with_field_writer(FieldPath::from_name(COL_SAMPLES), samples);
    }

    // Persist schema metadata in the Vortex footer so readers can validate layout and hot-label
    // shredding order even before scanning data blocks (and on 0-row files).
    let schema_version = schema
        .metadata()
        .get(META_SCHEMA_VERSION)
        .map(String::as_str)
        .unwrap_or(SCHEMA_VERSION);
    let layout = schema
        .metadata()
        .get(META_LAYOUT)
        .map(String::as_str)
        .unwrap_or(LAYOUT_CHUNK_HOT_VARIANT_V1);
    let hot_labels_csv = hot_labels.join(",");

    Ok(session
        .write_options()
        .with_strategy(strategy.build())
        .with_metadata_segment(
            META_SCHEMA_VERSION,
            ByteBuffer::copy_from(schema_version.as_bytes()),
        )
        .with_metadata_segment(META_LAYOUT, ByteBuffer::copy_from(layout.as_bytes()))
        .with_metadata_segment(
            META_HOT_LABELS,
            ByteBuffer::copy_from(hot_labels_csv.as_bytes()),
        ))
}

/// Encodes a validated `chunk_hot_variant_v1` [`RecordBatch`] into `.vortex` bytes.
pub async fn write_batch_bytes(
    session: &VortexSession,
    batch: &RecordBatch,
    preset: CompressionPreset,
) -> Result<ByteBuffer> {
    let opts = build_write_options(session, batch, preset)?;
    let arr: VxArrayRef = session
        .arrow()
        .from_arrow_record_batch(batch.clone(), batch.schema().as_ref())?;

    let mut buf = ByteBufferMut::empty();
    opts.write(&mut buf, arr.to_array_stream()).await?;
    Ok(buf.freeze())
}

/// Encodes a [`PromBatch`] into `.vortex` bytes and populates [`FileMeta::size_bytes`].
pub async fn write_vortex_bytes(
    session: &VortexSession,
    built: &PromBatch,
    preset: CompressionPreset,
) -> Result<(ByteBuffer, FileMeta)> {
    let bytes = write_batch_bytes(session, &built.batch, preset).await?;
    let mut meta = built.meta.clone();
    meta.size_bytes = bytes.len() as u64;
    Ok((bytes, meta))
}

/// Removes a temporary file on error or async future cancellation unless disarmed after rename.
struct TempFileGuard(Option<PathBuf>);

impl TempFileGuard {
    fn path(&self) -> &Path {
        self.0
            .as_deref()
            .expect("temp file path accessed after guard was disarmed")
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Atomically writes a [`PromBatch`] to a local `.vortex` file via an exclusively created sibling
/// temporary file, `fsync`, and rename, returning the finalized [`FileMeta`] with `size_bytes` set.
///
/// The parent directory of `path` must already exist (and on Unix must be readable so it can be
/// opened for `fsync` before renaming); callers own directory creation and syncing newly created
/// ancestor directories. If the post-rename directory `fsync` fails, this returns [`Error::Io`]
/// even though the new file has already replaced `path`.
pub async fn write_vortex_file(
    session: &VortexSession,
    path: impl AsRef<Path>,
    built: &PromBatch,
    preset: CompressionPreset,
) -> Result<FileMeta> {
    let path = path.as_ref();
    if path.file_name().is_none() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "target path must include a file name",
        )
        .into());
    }

    let opts = build_write_options(session, &built.batch, preset)?;
    let arr: VxArrayRef = session
        .arrow()
        .from_arrow_record_batch(built.batch.clone(), built.batch.schema().as_ref())?;

    // Open the parent directory before creating the temp file or renaming so open errors
    // (such as `PermissionDenied` on a `0300` directory) abort without modifying `path`.
    #[cfg(unix)]
    let dir_handle = {
        let dir = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        tokio::fs::File::open(dir).await?
    };

    let (std_file, mut guard) = create_temp_sibling(path).await?;
    // Declare `file` after `guard` so local-variable drop order closes the handle before `guard`
    // unlinks the temp path on error or cancellation.
    let mut file = tokio::fs::File::from_std(std_file);

    let summary = opts.write(&mut file, arr.to_array_stream()).await?;
    file.sync_all().await?;
    drop(file);

    tokio::fs::rename(guard.path(), path).await?;
    guard.disarm();

    #[cfg(unix)]
    dir_handle.sync_all().await?;

    let mut meta = built.meta.clone();
    meta.size_bytes = summary.size();
    Ok(meta)
}

async fn create_temp_sibling(path: &Path) -> std::io::Result<(std::fs::File, TempFileGuard)> {
    let target = path.to_path_buf();
    // Create the temp file and its cleanup guard inside one blocking task so cancelling the caller
    // while open is pending still drops the returned `(File, TempFileGuard)` tuple, closing the
    // handle first and then unlinking the path.
    tokio::task::spawn_blocking(move || {
        const MAX_ATTEMPTS: usize = 64;
        let pid = std::process::id();
        for _ in 0..MAX_ATTEMPTS {
            let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
            // Mix in per-attempt OS randomness so restarts with the same PID (such as PID 1 in
            // containers) do not collide with leftover temp files from earlier runs.
            let nonce = RandomState::new().hash_one((pid, seq));
            let tmp_path =
                target.with_file_name(format!(".prom-vortex.tmp.{pid}.{nonce:016x}.{seq}"));
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp_path)
            {
                Ok(file) => return Ok((file, TempFileGuard(Some(tmp_path)))),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            }
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "failed to create unique temporary sibling file",
        ))
    })
    .await
    .map_err(std::io::Error::other)?
}

/// Concatenates multiple `.vortex` buffers sharing the exact same fixed `hot_variant` Arrow schema
/// into one combined `.vortex` buffer without schema unification or Variant re-shredding.
///
/// This function does not sort-merge or deduplicate rows; callers must pass `shards` in
/// non-overlapping canonical sort-key order `(__name__ ASC, [hot_labels ASC], series_id ASC,
/// min_ts ASC)` if the merged output must remain globally sorted. Returns the merged `.vortex`
/// bytes and the total number of merged chunk rows.
pub async fn merge_disjoint(
    session: &VortexSession,
    shards: &[(ByteBuffer, SchemaRef)],
    preset: CompressionPreset,
) -> Result<(ByteBuffer, usize)> {
    if shards.is_empty() {
        return Err(Error::InvalidMerge(
            "at least one shard is required".to_owned(),
        ));
    }

    let target_schema = &shards[0].1;
    let target_hot = validate_schema(target_schema.as_ref())?;

    let mut all_batches = Vec::with_capacity(shards.len());
    for (idx, (bytes, schema)) in shards.iter().enumerate() {
        if idx > 0 {
            validate_matching_schema(
                target_schema.as_ref(),
                &target_hot,
                schema.as_ref(),
                "shard",
                idx,
            )?;
        }
        let file = open_vortex_buffer(session, bytes.clone())?;
        all_batches.extend(read_all_batches(&file, schema).await?);
    }

    let merged = arrow_select::concat::concat_batches(target_schema, &all_batches)?;
    let num_rows = merged.num_rows();
    let out = write_batch_bytes(session, &merged, preset).await?;
    Ok((out, num_rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn create_temp_sibling_uses_random_nonce_and_avoids_pid_seq_collisions() {
        let dir = std::env::temp_dir().join(format!(
            "prometheus_vortex_nonce_test_{}_{}",
            std::process::id(),
            RandomState::new().hash_one(0u64)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(dir.clone());

        // Pre-create 64 deterministic `.prom-vortex.tmp.{pid}.{seq}` leftovers around the current
        // counter value; without a random nonce this exhausted MAX_ATTEMPTS with AlreadyExists.
        let pid = std::process::id();
        let base_seq = TMP_SEQ.load(Ordering::Relaxed);
        for offset in 0..64u64 {
            let stale = dir.join(format!(".prom-vortex.tmp.{pid}.{}", base_seq + offset));
            std::fs::File::create(&stale).unwrap();
        }

        let target = dir.join("part.vortex");
        let (_f1, g1) = create_temp_sibling(&target).await.unwrap();
        let (_f2, g2) = create_temp_sibling(&target).await.unwrap();

        let parse_nonce = |p: &Path| -> String {
            let name = p.file_name().unwrap().to_str().unwrap();
            let suffix = name
                .strip_prefix(&format!(".prom-vortex.tmp.{pid}."))
                .expect("expected pid prefix");
            let (nonce, seq) = suffix.split_once('.').expect("expected nonce.seq suffix");
            assert_eq!(nonce.len(), 16, "expected 16-hex-digit nonce, got {nonce}");
            assert!(u64::from_str_radix(nonce, 16).is_ok());
            assert!(seq.parse::<u64>().is_ok());
            nonce.to_owned()
        };

        let n1 = parse_nonce(g1.path());
        let n2 = parse_nonce(g2.path());
        assert_ne!(n1, n2);
    }

    #[test]
    fn samples_row_block_rows_bounds_samples_per_block() {
        /// List offsets of consecutive `(rows, samples_per_row)` runs, starting at `first`.
        fn offsets(first: i32, runs: &[(usize, i32)]) -> Vec<i32> {
            let mut out = vec![first];
            for &(rows, samples) in runs {
                for _ in 0..rows {
                    out.push(out[out.len() - 1] + samples);
                }
            }
            out
        }

        for (runs, expected) in [
            // No rows, and rows without samples.
            (&[][..], 8_192),
            (&[(10_000, 0)], 8_192),
            // 5-minute file.
            (&[(20_000, 20)], 8_192),
            // The target is 30 samples per row at 8,192 rows, 60 at 4,096 and 120 at 2,048.
            (&[(10_000, 30)], 8_192),
            (&[(10_000, 31)], 4_096),
            (&[(10_000, 60)], 4_096),
            (&[(10_000, 61)], 2_048),
            // 2h file, above the target even with the smallest block.
            (&[(10_000, 480)], 2_048),
            (&[(1, i32::MAX)], 2_048),
            // Few long rows fit in one full block.
            (&[(500, 480)], 8_192),
            // The average is 24 samples per row, but the last blocks are full of long rows.
            (&[(90_000, 20), (10_000, 60)], 4_096),
        ] {
            assert_eq!(
                samples_row_block_rows(&offsets(0, runs)),
                expected,
                "{runs:?}"
            );
        }
        // The offsets of a sliced batch do not start at 0.
        assert_eq!(
            samples_row_block_rows(&offsets(1_000_000, &[(10, 20)])),
            8_192
        );
    }

    /// Builds `num_rows` rows of `samples_per_row` samples by repeating three series, which is
    /// much faster than pushing every row through the builder.
    fn repeated_rows(num_rows: usize, samples_per_row: usize) -> RecordBatch {
        use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig};

        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        for series in 0..3usize {
            let pod = format!("pod-{series}");
            let samples = (0..samples_per_row)
                .map(|i| Sample::new(i as i64 * 15_000, (series * 1_000 + i) as f64));
            builder
                .push_series("up", [("job", "api"), ("pod", pod.as_str())], samples)
                .unwrap();
        }
        let seed = builder.finish().unwrap().batch;
        let indices =
            arrow_array::UInt32Array::from_iter_values((0..num_rows).map(|row| (row % 3) as u32));
        arrow_select::take::take_record_batch(&seed, &indices).unwrap()
    }

    /// Returns the row count of every data chunk of the `samples` column.
    fn samples_chunk_rows(session: &VortexSession, bytes: ByteBuffer) -> Vec<u64> {
        let file = open_vortex_buffer(session, bytes).unwrap();
        let names = file.dtype().as_struct_fields_opt().unwrap().names();
        let idx = names
            .iter()
            .position(|n| n.as_ref() == COL_SAMPLES)
            .unwrap();
        let columns = file.footer().layout().to_layout().children().unwrap();
        // The column is a zoned layout: the first child holds the data, the second the zone map.
        let zoned = columns[idx].children().unwrap();
        let chunks = zoned[0].children().unwrap();
        chunks.iter().map(|chunk| chunk.row_count()).collect()
    }

    #[tokio::test]
    async fn smaller_row_blocks_round_trip_and_apply_to_merges() {
        let session = crate::default_session();
        for (num_rows, samples_per_row, expected) in [
            (10_000, 60, vec![4_096, 4_096, 1_808]),
            (5_000, 120, vec![2_048, 2_048, 904]),
        ] {
            let batch = repeated_rows(num_rows, samples_per_row);
            let schema = batch.schema();
            for preset in [CompressionPreset::Compact, CompressionPreset::Default] {
                let bytes = write_batch_bytes(&session, &batch, preset).await.unwrap();
                let file = open_vortex_buffer(&session, bytes).unwrap();
                let read = read_all_batches(&file, schema.as_ref()).await.unwrap();
                let read = arrow_select::concat::concat_batches(&schema, &read).unwrap();
                assert_eq!(read, batch, "{samples_per_row} samples per row, {preset:?}");
            }

            // A merge sizes its blocks from the merged batch, not from the blocks of its inputs.
            let mut shards = Vec::new();
            for start in (0..num_rows).step_by(1_000) {
                let shard = batch.slice(start, 1_000);
                let bytes = write_batch_bytes(&session, &shard, CompressionPreset::Compact)
                    .await
                    .unwrap();
                shards.push((bytes, shard.schema()));
            }
            let (merged, rows) = merge_disjoint(&session, &shards, CompressionPreset::Compact)
                .await
                .unwrap();
            assert_eq!(rows, num_rows);
            assert_eq!(samples_chunk_rows(&session, merged), expected);
        }
    }

    /// Files must equal those of Vortex's own writer with the same compressor and row blocks. This
    /// catches a wrong preset for `samples`, and changes in a Vortex upgrade to the default steps,
    /// zone maps or 1 MiB minimum. It does not cover the 2 MiB buffer, `canonicalize` or
    /// `block_size_target`.
    #[tokio::test]
    async fn files_match_vortex_default_writer() {
        let session = crate::default_session();
        for (runs, row_block_rows) in [
            (&[(20_000, 20)][..], 8_192),
            // One row is a constant column.
            (&[(1, 250_000)], 2_048),
            (&[(5_000, 120)], 2_048),
            // Blocks with 4 samples per row are merged up to 1 MiB.
            (&[(20_000, 4), (10_000, 60)], 4_096),
        ] {
            let parts: Vec<_> = runs
                .iter()
                .map(|&(rows, samples)| repeated_rows(rows, samples))
                .collect();
            let batch = arrow_select::concat::concat_batches(&parts[0].schema(), &parts).unwrap();
            for preset in [CompressionPreset::Compact, CompressionPreset::Default] {
                let builder = || {
                    WriteStrategyBuilder::from_session(&session)
                        .with_btrblocks_builder(compressor_builder(&session, preset))
                };
                let samples = builder().with_row_block_size(row_block_rows).build();
                let expected_strategy = builder()
                    .with_field_writer(FieldPath::from_name(COL_SAMPLES), samples)
                    .build();
                let array: VxArrayRef = session
                    .arrow()
                    .from_arrow_record_batch(batch.clone(), batch.schema().as_ref())
                    .unwrap();
                let mut expected = ByteBufferMut::empty();
                build_write_options(&session, &batch, preset)
                    .unwrap()
                    .with_strategy(expected_strategy)
                    .write(&mut expected, array.to_array_stream())
                    .await
                    .unwrap();

                let bytes = write_batch_bytes(&session, &batch, preset).await.unwrap();
                assert!(
                    bytes == expected.freeze(),
                    "files differ for (rows, samples per row) {runs:?}, {preset:?}"
                );
            }
        }
    }

    /// Without the cap this fails on machines with more than
    /// [`SAMPLES_COMPRESSION_CONCURRENCY`] CPUs, because Vortex then compresses one block per CPU.
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn only_small_samples_blocks_have_a_compression_cap() {
        use std::sync::atomic::AtomicUsize;

        use vortex::array::ExecutionCtx;
        use vortex::error::VortexResult;

        #[derive(Default)]
        struct CountingCompressor {
            running: AtomicUsize,
            max_running: AtomicUsize,
            calls: AtomicUsize,
        }
        let counts = Arc::new(CountingCompressor::default());
        let compressor: Arc<dyn CompressorPlugin> = {
            let counts = Arc::clone(&counts);
            Arc::new(
                move |chunk: &VxArrayRef, _: &mut ExecutionCtx| -> VortexResult<VxArrayRef> {
                    let running = counts.running.fetch_add(1, Ordering::SeqCst) + 1;
                    counts.max_running.fetch_max(running, Ordering::SeqCst);
                    counts.calls.fetch_add(1, Ordering::SeqCst);
                    // Give other blocks time to start.
                    std::thread::sleep(std::time::Duration::from_millis(20));
                    counts.running.fetch_sub(1, Ordering::SeqCst);
                    Ok(chunk.clone())
                },
            )
        };
        let writer = |batch: &RecordBatch| {
            let offsets = batch[COL_SAMPLES].as_list::<i32>().value_offsets();
            samples_writer(Arc::clone(&compressor), offsets)
        };

        // Full-size blocks use Vortex's writer, which has no cap.
        assert!(writer(&repeated_rows(20_000, 20)).is_none());

        const NUM_BLOCKS: usize = 12;
        let session = crate::default_session();
        let batch = repeated_rows(NUM_BLOCKS * 4_096, 31);
        let array: VxArrayRef = session
            .arrow()
            .from_arrow_record_batch(batch.clone(), batch.schema().as_ref())
            .unwrap();
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_field_writer(FieldPath::from_name(COL_SAMPLES), writer(&batch).unwrap())
            .build();
        let mut buf = ByteBufferMut::empty();
        session
            .write_options()
            .with_strategy(strategy)
            .write(&mut buf, array.to_array_stream())
            .await
            .unwrap();

        assert!(counts.calls.load(Ordering::SeqCst) >= NUM_BLOCKS);
        let max_running = counts.max_running.load(Ordering::SeqCst);
        assert!(
            max_running <= SAMPLES_COMPRESSION_CONCURRENCY,
            "{max_running} blocks were compressed at once"
        );
    }

    #[tokio::test]
    async fn compact_preset_excludes_fsst_and_onpair_and_preserves_editions() {
        use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig};
        use vortex::array::session::ArraySessionExt;
        use vortex::array::stream::ArrayStreamExt;
        use vortex::editions::{EditionSessionExt, UNSTABLE};

        use crate::default_session;

        async fn decode_tree(session: &VortexSession, bytes: ByteBuffer) -> String {
            let file = open_vortex_buffer(session, bytes).unwrap();
            let all = file
                .scan()
                .unwrap()
                .into_array_stream()
                .unwrap()
                .read_all()
                .await
                .unwrap();
            all.display_tree().to_string()
        }

        let session = default_session();
        let registered: Vec<&str> = session
            .compression()
            .schemes()
            .into_iter()
            .map(|scheme| scheme.scheme_name())
            .collect();
        for &name in COMPACT_EXCLUDED_SCHEMES {
            assert!(
                registered.contains(&name),
                "expected `{name}` to remain registered in default Vortex session; got {registered:?}"
            );
        }

        // Use unique, lexically repetitive `pod` values so dictionary encoding does not shadow the
        // string-fragmentation schemes in the positive controls below.
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        for i in 0..256usize {
            let pod = format!(
                "app-backend-worker-pool-prod-eu-west-1-observability-gateway-shard-{i:04}"
            );
            let instance = format!("10.24.0.{}:8080", i % 16);
            builder
                .push_series(
                    &format!("http_server_requests_total_{:02}", i % 8),
                    [
                        ("cluster", "prod-eu-west-1"),
                        ("job", "api-gateway"),
                        ("namespace", "observability"),
                        ("instance", instance.as_str()),
                        ("pod", pod.as_str()),
                    ],
                    [Sample::new(1_760_000_000_000, i as f64)],
                )
                .unwrap();
        }
        let built = builder.finish().unwrap();

        let bytes = write_batch_bytes(&session, &built.batch, CompressionPreset::Compact)
            .await
            .unwrap();
        let tree = decode_tree(&session, bytes).await;
        for forbidden in ["vortex.fsst", "vortex.onpair"] {
            assert!(
                !tree.contains(forbidden),
                "Compact output unexpectedly used `{forbidden}`:\n{tree}"
            );
        }
        assert!(
            tree.contains("vortex.zstd"),
            "Compact output should compress strings/variant with Zstd:\n{tree}"
        );

        // Positive controls: hide Zstd and the sibling scheme from the session's registered array
        // allowlist so unfiltered `with_compact()` must pick each excluded scheme in turn, while
        // `CompressionPreset::Compact` still omits it.
        for (target, sibling) in [
            ("vortex.fsst", "vortex.onpair"),
            ("vortex.onpair", "vortex.fsst"),
        ] {
            let isolated = default_session();
            isolated
                .arrays()
                .registry()
                .retain(|id, _| id.as_str() != "vortex.zstd" && id.as_str() != sibling);

            let control_strat = WriteStrategyBuilder::from_session(&isolated)
                .with_btrblocks_builder(
                    BtrBlocksCompressorBuilder::from_session(&isolated).with_compact(),
                )
                .build();
            let arr: VxArrayRef = isolated
                .arrow()
                .from_arrow_record_batch(built.batch.clone(), built.batch.schema().as_ref())
                .unwrap();
            let mut control_buf = ByteBufferMut::empty();
            isolated
                .write_options()
                .with_strategy(control_strat)
                .write(&mut control_buf, arr.to_array_stream())
                .await
                .unwrap();
            let control_tree = decode_tree(&isolated, control_buf.freeze()).await;
            assert!(
                control_tree.contains(target),
                "positive control without exclude_schemes should select `{target}`:\n{control_tree}"
            );

            let compact_bytes =
                write_batch_bytes(&isolated, &built.batch, CompressionPreset::Compact)
                    .await
                    .unwrap();
            let compact_tree = decode_tree(&isolated, compact_bytes).await;
            assert!(
                !compact_tree.contains(target),
                "Compact output unexpectedly used `{target}` when Zstd was absent:\n{compact_tree}"
            );
        }

        // Edition and `Scheme::refine` preservation: default `CORE_2026_08_3` forbids `UNSTABLE`
        // `vortex.patches` arrays, while enabling `UNSTABLE` on the caller's session lets
        // `from_session` + `refine` emit them under `CompressionPreset::Compact`.
        let mut edition_builder = ChunkBatchBuilder::new(SchemaConfig::default());
        for i in 0..256usize {
            let instance = format!("10.24.0.{i}:8080");
            let samples = (0..4usize).map(|j| {
                let idx = i * 4 + j;
                let val = if idx % 128 == 0 {
                    std::f64::consts::PI
                } else {
                    (idx % 16) as f64 / 10.0
                };
                Sample::new(1_760_000_000_000 + (idx as i64) * 1_000, val)
            });
            edition_builder
                .push_series(
                    "http_request_duration_seconds",
                    [("instance", instance.as_str())],
                    samples,
                )
                .unwrap();
        }
        let edition_built = edition_builder.finish().unwrap();

        let core_bytes =
            write_batch_bytes(&session, &edition_built.batch, CompressionPreset::Compact)
                .await
                .unwrap();
        let core_tree = decode_tree(&session, core_bytes).await;
        assert!(
            !core_tree.contains("vortex.patches"),
            "default CORE session unexpectedly emitted UNSTABLE `vortex.patches`:\n{core_tree}"
        );

        let unstable = default_session();
        unstable.enable_edition(UNSTABLE).unwrap();
        let unstable_bytes =
            write_batch_bytes(&unstable, &edition_built.batch, CompressionPreset::Compact)
                .await
                .unwrap();
        let unstable_tree = decode_tree(&unstable, unstable_bytes).await;
        assert!(
            unstable_tree.contains("vortex.patches"),
            "Compact preset should preserve caller-enabled UNSTABLE edition (`Scheme::refine` -> `vortex.patches`):\n{unstable_tree}"
        );
    }
}
