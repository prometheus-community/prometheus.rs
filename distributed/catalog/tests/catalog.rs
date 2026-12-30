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

//! Deterministic tests for [`ObjectStoreCatalogReader`] and [`ObjectStoreCatalogWriter`] on both
//! `InMemory` and `LocalFileSystem` stores.

use std::fmt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::stream::{self, BoxStream};
use futures_util::{StreamExt, future};
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload,
    PutResult,
};
use prometheus_catalog::{
    CatalogError, CatalogReader, CatalogRefreshConfig, CatalogView, CatalogWriter, CommitRequest,
    CompactionCommit, DEFAULT_MAX_PREWARM_FILES, FileDescriptor, ObjectStoreCatalogConfig,
    ObjectStoreCatalogReader, ObjectStoreCatalogWriter, PruneQuery, Resolution,
    run_catalog_refresh,
};
use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig};
use tokio::sync::{Barrier, Notify};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("prom_catalog_{tag}_{}_{id}", std::process::id()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn descriptor(
    id: &str,
    tenant: &str,
    level: u8,
    min_ts: i64,
    max_ts: i64,
    metrics: &[&str],
) -> FileDescriptor {
    let mut metric_names: Vec<String> = metrics.iter().map(|s| (*s).to_owned()).collect();
    metric_names.sort();
    FileDescriptor {
        file_id: id.to_owned(),
        path: format!(
            "v1/data/tenant={tenant}/res=raw/date=2026-12-21/hour=14/{id}_L{level}.vortex"
        ),
        tenant_id: tenant.to_owned(),
        level,
        resolution: Resolution::Raw,
        min_ts,
        max_ts,
        size_bytes: 1024,
        row_count: 10,
        sample_count: 100,
        metric_names,
        schema_version: "1".to_owned(),
        layout: "chunk_hot_variant_v1".to_owned(),
        hot_labels: vec!["job".to_owned()],
    }
}

fn fast_config(checkpoint_interval: u64) -> ObjectStoreCatalogConfig {
    ObjectStoreCatalogConfig {
        checkpoint_interval,
        max_commit_retries: 64,
        base_retry_backoff: std::time::Duration::from_millis(1),
        max_retry_backoff: std::time::Duration::from_millis(10),
        ..ObjectStoreCatalogConfig::default()
    }
}

async fn run_concurrent_register_l0_suite(store: Arc<dyn ObjectStore>) {
    let writers = 12usize;
    let faulty = Arc::new(FaultStore::new(
        Arc::clone(&store),
        Faults {
            put_barrier: Some((
                "v1/catalog/commits/00000000000000000001.commit.json".to_owned(),
                Arc::new(Barrier::new(writers)),
                writers,
            )),
            ..Faults::default()
        },
    ));
    let mut handles = Vec::with_capacity(writers);
    for i in 0..writers {
        let writer_store = Arc::clone(&faulty) as Arc<dyn ObjectStore>;
        handles.push(tokio::spawn(async move {
            let cat = ObjectStoreCatalogWriter::new(writer_store, fast_config(5)).unwrap();
            let desc = descriptor(
                &format!("l0-{i:02}"),
                "team-a",
                0,
                (i as i64) * 1_000,
                (i as i64) * 1_000 + 999,
                &["up", &format!("metric_{i:02}")],
            );
            cat.commit(CommitRequest::RegisterL0(vec![desc]))
                .await
                .unwrap()
        }));
    }

    let mut versions = Vec::with_capacity(writers);
    for h in handles {
        versions.push(h.await.unwrap());
    }
    versions.sort_unstable();
    assert_eq!(versions, (1..=writers as u64).collect::<Vec<_>>());
    let collisions = faulty.put_already_exists.load(Ordering::SeqCst);
    assert!(
        collisions >= writers - 1,
        "expected deterministic AlreadyExists contention across {writers} writers, got {collisions}"
    );

    // Fresh reader replays all committed L0 registrations.
    let reader = ObjectStoreCatalogReader::new(store, fast_config(5)).unwrap();
    assert_eq!(reader.latest_version().await.unwrap(), writers as u64);
    let all = reader
        .prune_files(&PruneQuery::new("team-a", 0, 100_000))
        .await
        .unwrap();
    assert_eq!(all.len(), writers);
}

#[tokio::test]
async fn concurrent_register_l0_in_memory() {
    run_concurrent_register_l0_suite(Arc::new(InMemory::new())).await;
}

#[tokio::test]
async fn concurrent_register_l0_local_fs() {
    let dir = TempDir::new("concurrent_l0");
    let store = Arc::new(LocalFileSystem::new_with_prefix(&dir.0).unwrap());
    run_concurrent_register_l0_suite(store).await;
}

async fn run_checkpoint_and_incremental_tail_suite(store: Arc<dyn ObjectStore>) {
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&store), fast_config(4)).unwrap();

    for i in 1..=6u64 {
        writer
            .commit(CommitRequest::RegisterL0(vec![descriptor(
                &format!("f-{i}"),
                "prod",
                0,
                (i as i64) * 100,
                (i as i64) * 100 + 50,
                &["http_requests_total"],
            )]))
            .await
            .unwrap();
        if i == 4 {
            assert_eq!(writer.write_checkpoint().await.unwrap(), 4);
        }
    }

    // Delete commits 1..=4 so a cold reader MUST load checkpoint 4 and only tail commits 5..=6.
    for v in 1..=4u64 {
        let p = ObjectPath::from(format!("v1/catalog/commits/{v:020}.commit.json"));
        store.delete(&p).await.unwrap();
    }

    let reader = ObjectStoreCatalogReader::new(Arc::clone(&store), fast_config(4)).unwrap();
    assert_eq!(reader.latest_version().await.unwrap(), 6);
    let files = reader
        .prune_files(&PruneQuery::new("prod", 0, 10_000))
        .await
        .unwrap();
    assert_eq!(files.len(), 6);

    // Append commit 7 and verify incremental `list_with_offset` picks up only commit 7.
    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f-7",
            "prod",
            0,
            700,
            750,
            &["http_requests_total"],
        )]))
        .await
        .unwrap();
    let files = reader
        .prune_files(&PruneQuery::new("prod", 0, 10_000))
        .await
        .unwrap();
    assert_eq!(files.len(), 7);
}

#[tokio::test]
async fn checkpoint_reload_and_incremental_tail_in_memory() {
    run_checkpoint_and_incremental_tail_suite(Arc::new(InMemory::new())).await;
}

#[tokio::test]
async fn checkpoint_reload_and_incremental_tail_local_fs() {
    let dir = TempDir::new("checkpoint_tail");
    let store = Arc::new(LocalFileSystem::new_with_prefix(&dir.0).unwrap());
    run_checkpoint_and_incremental_tail_suite(store).await;
}

#[tokio::test]
async fn pruning_filters_by_tenant_time_metric_resolution_and_schema_version() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&store), fast_config(10)).unwrap();
    let reader = ObjectStoreCatalogReader::new(store, fast_config(10)).unwrap();

    // Also exercise FileDescriptor::from_file_meta against prometheus_schema::ChunkBatchBuilder.
    let mut b = ChunkBatchBuilder::new(SchemaConfig::default());
    b.push_series(
        "up",
        [("job", "api")],
        [Sample::new(1_000, 1.0), Sample::new(2_000, 1.0)],
    )
    .unwrap();
    let built = b.finish().unwrap();
    let mut from_meta = FileDescriptor::from_file_meta(
        "meta-1",
        "v1/data/tenant=t1/res=raw/meta-1.vortex",
        "t1",
        0,
        Resolution::Raw,
        &built.meta,
    );
    from_meta.size_bytes = 512;

    let mut rollup = descriptor("rollup-1", "t1", 0, 1_000, 5_000, &["up"]);
    rollup.resolution = Resolution::FiveMin;

    let mut v2_file = descriptor("v2-1", "t1", 0, 1_000, 2_000, &["up"]);
    v2_file.schema_version = "2".to_owned();

    writer
        .commit(CommitRequest::RegisterL0(vec![
            from_meta,
            descriptor("other-tenant", "t2", 0, 1_000, 2_000, &["up"]),
            descriptor("later-time", "t1", 0, 5_000, 6_000, &["up"]),
            descriptor("other-metric", "t1", 0, 1_000, 2_000, &["cpu_total"]),
            rollup,
            v2_file,
        ]))
        .await
        .unwrap();

    let hits = reader
        .prune_files(
            &PruneQuery::new("t1", 1_500, 2_500)
                .with_metric_names(["up"])
                .with_schema_version("1"),
        )
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].file_id, "meta-1");

    let rollup_hits = reader
        .prune_files(&PruneQuery::new("t1", 1_000, 5_000).with_resolution(Resolution::FiveMin))
        .await
        .unwrap();
    assert_eq!(rollup_hits.len(), 1);
    assert_eq!(rollup_hits[0].file_id, "rollup-1");

    // Inverted range yields empty result.
    assert!(
        reader
            .prune_files(&PruneQuery::new("t1", 3_000, 1_000))
            .await
            .unwrap()
            .is_empty()
    );
}

async fn run_compaction_cas_race_suite(store: Arc<dyn ObjectStore>) {
    let seed = ObjectStoreCatalogWriter::new(Arc::clone(&store), fast_config(10)).unwrap();
    seed.commit(CommitRequest::RegisterL0(vec![
        descriptor("a", "t1", 0, 1_000, 2_000, &["up"]),
        descriptor("b", "t1", 0, 1_500, 2_500, &["up"]),
        descriptor("c", "t1", 0, 3_000, 4_000, &["cpu"]),
        descriptor("d", "t1", 0, 3_500, 4_500, &["cpu"]),
    ]))
    .await
    .unwrap();

    // Two compactors race on overlapping inputs ["a", "b"]; one must succeed and one must fail
    // with Conflict. A third compactor compacts disjoint ["c", "d"] concurrently and must succeed.
    // Hold all three before commit 2's PUT so contention is deterministic even on single-threaded
    // `InMemory` runs.
    let faulty = Arc::new(FaultStore::new(
        Arc::clone(&store),
        Faults {
            put_barrier: Some((
                "v1/catalog/commits/00000000000000000002.commit.json".to_owned(),
                Arc::new(Barrier::new(3)),
                3,
            )),
            ..Faults::default()
        },
    ));
    let c1_store = Arc::clone(&faulty) as Arc<dyn ObjectStore>;
    let c2_store = Arc::clone(&faulty) as Arc<dyn ObjectStore>;
    let c3_store = Arc::clone(&faulty) as Arc<dyn ObjectStore>;

    let h1 = tokio::spawn(async move {
        let cat = ObjectStoreCatalogWriter::new(c1_store, fast_config(10)).unwrap();
        cat.commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["a".to_owned(), "b".to_owned()],
            new_outputs: vec![descriptor("l1-ab-1", "t1", 1, 1_000, 2_500, &["up"])],
            retired_at_ms: 10_000,
        }))
        .await
    });
    let h2 = tokio::spawn(async move {
        let cat = ObjectStoreCatalogWriter::new(c2_store, fast_config(10)).unwrap();
        cat.commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["a".to_owned(), "b".to_owned()],
            new_outputs: vec![descriptor("l1-ab-2", "t1", 1, 1_000, 2_500, &["up"])],
            retired_at_ms: 10_000,
        }))
        .await
    });
    let h3 = tokio::spawn(async move {
        let cat = ObjectStoreCatalogWriter::new(c3_store, fast_config(10)).unwrap();
        cat.commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["c".to_owned(), "d".to_owned()],
            new_outputs: vec![descriptor("l1-cd", "t1", 1, 3_000, 4_500, &["cpu"])],
            retired_at_ms: 10_000,
        }))
        .await
    });

    let r1 = h1.await.unwrap();
    let r2 = h2.await.unwrap();
    let r3 = h3.await.unwrap();
    let collisions = faulty.put_already_exists.load(Ordering::SeqCst);
    assert!(
        collisions >= 2,
        "expected deterministic AlreadyExists contention across 3 compactors, got {collisions}"
    );

    assert!(r3.is_ok(), "disjoint compaction must succeed, got {r3:?}");
    match (&r1, &r2) {
        (Ok(_), Err(CatalogError::Conflict { missing_or_retired }))
        | (Err(CatalogError::Conflict { missing_or_retired }), Ok(_)) => {
            assert_eq!(missing_or_retired.len(), 2);
        }
        other => panic!("expected exactly one winner and one Conflict, got {other:?}"),
    }

    let reader = ObjectStoreCatalogReader::new(store, fast_config(10)).unwrap();
    let active = reader
        .prune_files(&PruneQuery::new("t1", 0, 10_000))
        .await
        .unwrap();
    assert_eq!(active.len(), 2);
    assert!(active.iter().all(|f| f.level == 1));

    let retired = reader.retired_files().await.unwrap();
    assert_eq!(retired.len(), 4);
    assert!(retired.iter().all(|r| r.retired_at_ms == 10_000));
}

#[tokio::test]
async fn compaction_cas_conflict_in_memory() {
    run_compaction_cas_race_suite(Arc::new(InMemory::new())).await;
}

#[tokio::test]
async fn compaction_cas_conflict_local_fs() {
    let dir = TempDir::new("compaction_cas");
    let store = Arc::new(LocalFileSystem::new_with_prefix(&dir.0).unwrap());
    run_compaction_cas_race_suite(store).await;
}

#[tokio::test]
async fn rejects_unsorted_or_duplicate_metric_names() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(store, fast_config(10)).unwrap();

    for names in [vec!["up", "cpu", "a"], vec!["cpu", "cpu"]] {
        let mut desc = descriptor("bad", "t1", 0, 1_000, 2_000, &[]);
        desc.metric_names = names.into_iter().map(str::to_owned).collect();
        let err = writer
            .commit(CommitRequest::RegisterL0(vec![desc]))
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::InvalidInput(_)),
            "expected InvalidInput, got {err:?}"
        );
    }

    for bad_path in ["/", "v1//bad.vortex", "v1/../bad.vortex"] {
        let mut desc = descriptor("bad-path", "t1", 0, 1_000, 2_000, &["up"]);
        desc.path = bad_path.to_owned();
        let err = writer
            .commit(CommitRequest::RegisterL0(vec![desc]))
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::InvalidInput(_)),
            "expected InvalidInput for path `{bad_path}`, got {err:?}"
        );
    }

    // Zero-row descriptors would be skipped by `overlaps_time` and could never be pruned or GC'd.
    let mut empty = descriptor("empty-l0", "t1", 0, 1_000, 2_000, &["up"]);
    empty.row_count = 0;
    let err = writer
        .commit(CommitRequest::RegisterL0(vec![empty.clone()]))
        .await
        .unwrap_err();
    assert!(
        matches!(err, CatalogError::InvalidInput(_)),
        "expected InvalidInput for zero-row RegisterL0, got {err:?}"
    );
    empty.level = 1;
    let err = writer
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["a".to_owned()],
            new_outputs: vec![empty],
            retired_at_ms: 5_000,
        }))
        .await
        .unwrap_err();
    assert!(
        matches!(err, CatalogError::InvalidInput(_)),
        "expected InvalidInput for zero-row Compact output, got {err:?}"
    );
}

#[tokio::test]
async fn checkpoint_reload_with_encoded_prefix() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut cfg = fast_config(4);
    cfg.prefix = "team~a/catalog".to_owned();
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&store), cfg.clone()).unwrap();

    for i in 1..=5u64 {
        writer
            .commit(CommitRequest::RegisterL0(vec![descriptor(
                &format!("f-{i}"),
                "team~a",
                0,
                (i as i64) * 100,
                (i as i64) * 100 + 50,
                &["up"],
            )]))
            .await
            .unwrap();
        if i == 4 {
            assert_eq!(writer.write_checkpoint().await.unwrap(), 4);
        }
    }
    for v in 1..=4u64 {
        let p = ObjectPath::from(format!("team~a/catalog/commits/{v:020}.commit.json"));
        store.delete(&p).await.unwrap();
    }

    let reader = ObjectStoreCatalogReader::new(store, cfg).unwrap();
    assert_eq!(reader.latest_version().await.unwrap(), 5);
    let files = reader
        .prune_files(&PruneQuery::new("team~a", 0, 10_000))
        .await
        .unwrap();
    assert_eq!(files.len(), 5);
}

#[tokio::test]
async fn retired_files_cannot_be_resurrected_or_reused_as_outputs() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&store), fast_config(10)).unwrap();
    let reader = ObjectStoreCatalogReader::new(store, fast_config(10)).unwrap();

    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "a",
            "t1",
            0,
            1_000,
            2_000,
            &["up"],
        )]))
        .await
        .unwrap();
    writer
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["a".to_owned()],
            new_outputs: vec![descriptor("l1", "t1", 1, 1_000, 2_000, &["up"])],
            retired_at_ms: 5_000,
        }))
        .await
        .unwrap();

    // A late blind-append retry of `a` must not bring `a` back or remove its tombstone.
    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "a",
            "t1",
            0,
            1_000,
            2_000,
            &["up"],
        )]))
        .await
        .unwrap();
    let active = reader
        .prune_files(&PruneQuery::new("t1", 0, 10_000))
        .await
        .unwrap();
    let active_ids: Vec<&str> = active.iter().map(|f| f.file_id.as_str()).collect();
    assert_eq!(active_ids, vec!["l1"]);
    let retired = reader.retired_files().await.unwrap();
    assert_eq!(retired.len(), 1);
    assert_eq!(retired[0].file_id, "a");

    // Reusing a retired file ID as a compaction output is also rejected.
    let err = writer
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["l1".to_owned()],
            new_outputs: vec![descriptor("a", "t1", 2, 1_000, 2_000, &["up"])],
            retired_at_ms: 6_000,
        }))
        .await
        .unwrap_err();
    assert!(
        matches!(err, CatalogError::InvalidInput(_)),
        "expected InvalidInput, got {err:?}"
    );
}

#[tokio::test]
async fn register_l0_rejects_nonzero_level_and_preserves_existing_active_descriptor() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&store), fast_config(10)).unwrap();
    let reader = ObjectStoreCatalogReader::new(store, fast_config(10)).unwrap();

    // Non-zero compaction levels are rejected by `RegisterL0`.
    let err = writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "bad-level",
            "t1",
            7,
            1_000,
            2_000,
            &["up"],
        )]))
        .await
        .unwrap_err();
    assert!(
        matches!(err, CatalogError::InvalidInput(_)),
        "expected InvalidInput for non-zero level, got {err:?}"
    );

    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "a",
            "t1",
            0,
            1_000,
            2_000,
            &["up"],
        )]))
        .await
        .unwrap();
    let original_l1 = descriptor("l1", "t1", 1, 1_000, 2_000, &["up"]);
    writer
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["a".to_owned()],
            new_outputs: vec![original_l1.clone()],
            retired_at_ms: 5_000,
        }))
        .await
        .unwrap();

    // A duplicate `RegisterL0` reusing an active `file_id` must not overwrite its descriptor.
    let mut overwrite = descriptor("l1", "t1", 0, 9_000, 9_500, &["other"]);
    overwrite.path = "v1/data/tenant=t1/other.vortex".to_owned();
    writer
        .commit(CommitRequest::RegisterL0(vec![overwrite]))
        .await
        .unwrap();

    let active = reader
        .prune_files(&PruneQuery::new("t1", 0, 10_000))
        .await
        .unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].as_ref(), &original_l1);
}

#[tokio::test]
async fn compaction_rejects_mixed_tenant_or_resolution() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&store), fast_config(10)).unwrap();
    let reader = ObjectStoreCatalogReader::new(store, fast_config(10)).unwrap();

    let mut t1_5m = descriptor("t1-5m", "t1", 0, 1_000, 2_000, &["up"]);
    t1_5m.resolution = Resolution::FiveMin;
    writer
        .commit(CommitRequest::RegisterL0(vec![
            descriptor("t1-a", "t1", 0, 1_000, 2_000, &["up"]),
            descriptor("t2-a", "t2", 0, 1_000, 2_000, &["up"]),
            t1_5m,
        ]))
        .await
        .unwrap();

    let mut out_5m = descriptor("out-5m", "t1", 1, 1_000, 2_000, &["up"]);
    out_5m.resolution = Resolution::FiveMin;

    let cases = [
        (
            vec!["t1-a", "t2-a"],
            descriptor("out-1", "t1", 1, 1_000, 2_000, &["up"]),
        ),
        (
            vec!["t1-a"],
            descriptor("out-2", "t2", 1, 1_000, 2_000, &["up"]),
        ),
        (
            vec!["t1-a", "t1-5m"],
            descriptor("out-3", "t1", 1, 1_000, 2_000, &["up"]),
        ),
        (vec!["t1-a"], out_5m),
    ];

    for (inputs, output) in cases {
        let err = writer
            .commit(CommitRequest::Compact(CompactionCommit {
                expected_active_inputs: inputs.into_iter().map(str::to_owned).collect(),
                new_outputs: vec![output],
                retired_at_ms: 5_000,
            }))
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::InvalidInput(_)),
            "expected InvalidInput, got {err:?}"
        );
    }

    // All original inputs remain active.
    assert_eq!(reader.retired_files().await.unwrap().len(), 0);
}

#[derive(Debug)]
struct Gate {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl Gate {
    fn new() -> (Self, Arc<Notify>, Arc<Notify>) {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        (
            Self {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
            entered,
            release,
        )
    }

    async fn wait(self) {
        self.entered.notify_one();
        self.release.notified().await;
    }
}

#[derive(Default, Debug)]
struct Faults {
    /// When true, `PutMode::Create` writes to `.commit.json` persist to `inner` and then return
    /// `AlreadyExists`, simulating an `object_store` retry after a 5xx on a persisted write.
    persist_then_already_exists_commits: bool,
    /// When true, the next `PutMode::Create` write to `.probe` persists to `inner` and then
    /// returns `AlreadyExists`, simulating an `object_store` retry after a 5xx on a persisted write.
    persist_then_already_exists_probe_once: bool,
    /// When true, the next `PutMode::Create` write to `.commit.json` persists to `inner` and then
    /// returns a generic `object_store::Error`, simulating a client timeout after persist.
    persist_then_error_commit_once: bool,
    /// Optional object path omitted from `list` / `list_with_offset` results.
    hidden_list_path: Option<String>,
    /// Optional countdown of listing calls during which `hidden_list_path` stays hidden.
    hidden_list_calls: Option<usize>,
    /// Optional path prefix for which `put_opts` fails with a generic store error.
    fail_put_prefix: Option<String>,
    /// When true, every `list` / `list_with_offset` yields a generic store error.
    fail_list: bool,
    /// One-shot gate pausing the next `list` / `list_with_offset` before listing `inner`.
    gate_list_once: Option<Gate>,
    /// One-shot gate pausing the next `list` / `list_with_offset` after capturing `inner` items.
    capture_then_gate_list_once: Option<Gate>,
    /// One-shot gate pausing the next `put_opts` for an exact object path before writing.
    gate_put_path_once: Option<(String, Gate)>,
    /// One-shot barrier holding `remaining` concurrent `put_opts` calls on an exact object path
    /// before writing to `inner`, forcing deterministic `AlreadyExists` contention.
    put_barrier: Option<(String, Arc<Barrier>, usize)>,
    /// When true, `PutMode::Create` is rewritten to `PutMode::Overwrite` to simulate a store that
    /// ignores `If-None-Match: *`.
    downgrade_create_to_overwrite: bool,
    /// Optional path prefix for which `get_opts` fails with a generic store error.
    fail_get_prefix: Option<String>,
    /// Optional path prefix for which `get_opts` succeeds but reading the body fails.
    fail_get_body_prefix: Option<String>,
    /// One-shot gate pausing the next `get_opts` matching a prefix before reading.
    gate_get_prefix_once: Option<(String, Gate)>,
}

#[derive(Debug)]
struct FaultStore {
    inner: Arc<dyn ObjectStore>,
    faults: Mutex<Faults>,
    commit_get_calls: AtomicU64,
    list_calls: AtomicUsize,
    put_already_exists: AtomicUsize,
    range_gets: Mutex<Vec<(String, Option<GetRange>)>>,
}

impl FaultStore {
    fn new(inner: Arc<dyn ObjectStore>, faults: Faults) -> Self {
        Self {
            inner,
            faults: Mutex::new(faults),
            commit_get_calls: AtomicU64::new(0),
            list_calls: AtomicUsize::new(0),
            put_already_exists: AtomicUsize::new(0),
            range_gets: Mutex::new(Vec::new()),
        }
    }

    fn take_hidden_path(&self) -> Option<String> {
        let mut f = self.faults.lock().unwrap();
        let path = f.hidden_list_path.clone()?;
        if let Some(rem) = &mut f.hidden_list_calls {
            if *rem == 0 {
                f.hidden_list_path = None;
                return None;
            }
            *rem -= 1;
        }
        Some(path)
    }

    fn take_put_gate(&self, path: &ObjectPath) -> Option<Gate> {
        let mut f = self.faults.lock().unwrap();
        let matches = f
            .gate_put_path_once
            .as_ref()
            .is_some_and(|(p, _)| p.as_str() == path.as_ref());
        matches
            .then(|| f.gate_put_path_once.take().map(|(_, g)| g))
            .flatten()
    }

    fn take_put_barrier(&self, path: &ObjectPath) -> Option<Arc<Barrier>> {
        let mut f = self.faults.lock().unwrap();
        let (target, barrier, remaining) = f.put_barrier.as_mut()?;
        if target.as_str() != path.as_ref() {
            return None;
        }
        let b = Arc::clone(barrier);
        *remaining -= 1;
        if *remaining == 0 {
            f.put_barrier = None;
        }
        Some(b)
    }

    fn take_get_gate(&self, path: &ObjectPath) -> Option<Gate> {
        let mut f = self.faults.lock().unwrap();
        let matches = f
            .gate_get_prefix_once
            .as_ref()
            .is_some_and(|(p, _)| path.as_ref().starts_with(p.as_str()));
        matches
            .then(|| f.gate_get_prefix_once.take().map(|(_, g)| g))
            .flatten()
    }

    fn wrap_list(
        &self,
        make_stream: impl FnOnce(
            &dyn ObjectStore,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>>
        + Send
        + 'static,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        let hidden = self.take_hidden_path();
        let (fail_list, gate_before, gate_after) = {
            let mut f = self.faults.lock().unwrap();
            (
                f.fail_list,
                f.gate_list_once.take(),
                f.capture_then_gate_list_once.take(),
            )
        };
        let inner = Arc::clone(&self.inner);
        stream::once(async move {
            if let Some(gate) = gate_before {
                gate.wait().await;
            }
            if fail_list {
                return vec![Err(object_store::Error::Generic {
                    store: "FaultStore",
                    source: Box::new(std::io::Error::other("injected list failure")),
                })];
            }
            let items: Vec<_> = make_stream(inner.as_ref())
                .filter(move |item| {
                    let keep = match (item, &hidden) {
                        (Ok(meta), Some(h)) => meta.location.as_ref() != h.as_str(),
                        _ => true,
                    };
                    future::ready(keep)
                })
                .collect()
                .await;
            if let Some(gate) = gate_after {
                gate.wait().await;
            }
            items
        })
        .flat_map(stream::iter)
        .boxed()
    }
}

impl fmt::Display for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FaultStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if let Some(gate) = self.take_put_gate(location) {
            gate.wait().await;
        }
        if let Some(barrier) = self.take_put_barrier(location) {
            barrier.wait().await;
        }
        let (fail_put, fake_exists, fake_timeout, downgrade_create) = {
            let mut f = self.faults.lock().unwrap();
            let fail = f
                .fail_put_prefix
                .as_deref()
                .is_some_and(|p| location.as_ref().starts_with(p));
            let is_commit_create =
                matches!(opts.mode, PutMode::Create) && location.as_ref().ends_with(".commit.json");
            let is_probe_create =
                matches!(opts.mode, PutMode::Create) && location.as_ref().ends_with(".probe");
            let probe_exists = if is_probe_create && f.persist_then_already_exists_probe_once {
                f.persist_then_already_exists_probe_once = false;
                true
            } else {
                false
            };
            let exists =
                (is_commit_create && f.persist_then_already_exists_commits) || probe_exists;
            let timeout = if is_commit_create && f.persist_then_error_commit_once {
                f.persist_then_error_commit_once = false;
                true
            } else {
                false
            };
            (fail, exists, timeout, f.downgrade_create_to_overwrite)
        };
        let mut opts = opts;
        if downgrade_create && matches!(opts.mode, PutMode::Create) {
            opts.mode = PutMode::Overwrite;
        }
        if fail_put {
            return Err(object_store::Error::Generic {
                store: "FaultStore",
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "injected put failure",
                )),
            });
        }
        let res = match self.inner.put_opts(location, payload, opts).await {
            Ok(res) => res,
            Err(err) => {
                if matches!(err, object_store::Error::AlreadyExists { .. }) {
                    self.put_already_exists.fetch_add(1, Ordering::SeqCst);
                }
                return Err(err);
            }
        };
        if fake_exists {
            return Err(object_store::Error::AlreadyExists {
                path: location.to_string(),
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    "injected already exists after persist",
                )),
            });
        }
        if fake_timeout {
            return Err(object_store::Error::Generic {
                store: "FaultStore",
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "timeout after persist",
                )),
            });
        }
        Ok(res)
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if let Some(gate) = self.take_get_gate(location) {
            gate.wait().await;
        }
        let fail_get = self
            .faults
            .lock()
            .unwrap()
            .fail_get_prefix
            .as_deref()
            .is_some_and(|p| location.as_ref().starts_with(p));
        if fail_get {
            return Err(object_store::Error::Generic {
                store: "FaultStore",
                source: Box::new(std::io::Error::other("injected get failure")),
            });
        }
        if location.as_ref().ends_with(".commit.json") {
            self.commit_get_calls.fetch_add(1, Ordering::Relaxed);
        }
        if options.range.is_some() {
            self.range_gets
                .lock()
                .unwrap()
                .push((location.as_ref().to_owned(), options.range.clone()));
        }
        let mut res = self.inner.get_opts(location, options).await?;
        let fail_body = self
            .faults
            .lock()
            .unwrap()
            .fail_get_body_prefix
            .as_deref()
            .is_some_and(|p| location.as_ref().starts_with(p));
        if fail_body {
            res.payload = GetResultPayload::Stream(
                stream::once(future::ready(Err(object_store::Error::Generic {
                    store: "FaultStore",
                    source: Box::new(std::io::Error::other("body was read")),
                })))
                .boxed(),
            );
        }
        Ok(res)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let prefix = prefix.cloned();
        self.wrap_list(move |store| store.list(prefix.as_ref()))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&ObjectPath>,
        offset: &ObjectPath,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let prefix = prefix.cloned();
        let offset = offset.clone();
        self.wrap_list(move |store| store.list_with_offset(prefix.as_ref(), &offset))
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn check_conditional_put_accepts_exclusive_stores_and_rejects_overwrites() {
    let probes_prefix = ObjectPath::from("v1/catalog/_probes");

    // In-memory and local filesystem stores enforce `PutMode::Create` and clean up probes.
    let mem: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mem_writer = ObjectStoreCatalogWriter::new(Arc::clone(&mem), fast_config(10)).unwrap();
    mem_writer.check_conditional_put().await.unwrap();
    assert!(
        mem.list(Some(&probes_prefix))
            .collect::<Vec<_>>()
            .await
            .is_empty()
    );

    let dir = TempDir::new("cond_put");
    let fs: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&dir.0).unwrap());
    let fs_writer = ObjectStoreCatalogWriter::new(Arc::clone(&fs), fast_config(10)).unwrap();
    fs_writer.check_conditional_put().await.unwrap();
    assert!(
        fs.list(Some(&probes_prefix))
            .collect::<Vec<_>>()
            .await
            .is_empty()
    );

    // A store that silently downgrades `Create` to `Overwrite` fails with
    // `UnsupportedConditionalPut` and still deletes the probe object.
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let broken: Arc<dyn ObjectStore> = Arc::new(FaultStore::new(
        Arc::clone(&inner),
        Faults {
            downgrade_create_to_overwrite: true,
            ..Faults::default()
        },
    ));
    let broken_writer = ObjectStoreCatalogWriter::new(broken, fast_config(10)).unwrap();
    let err = broken_writer.check_conditional_put().await.unwrap_err();
    assert!(
        matches!(err, CatalogError::UnsupportedConditionalPut { .. }),
        "expected UnsupportedConditionalPut, got {err:?}"
    );
    assert!(
        inner
            .list(Some(&probes_prefix))
            .collect::<Vec<_>>()
            .await
            .is_empty()
    );

    // An internal retry after a 5xx can return `AlreadyExists` for our own persisted first probe;
    // the second write still runs against the store and cleans up the probe object.
    let retried = Arc::new(FaultStore::new(
        Arc::clone(&inner),
        Faults {
            persist_then_already_exists_probe_once: true,
            ..Faults::default()
        },
    ));
    let retried_store = Arc::clone(&retried) as Arc<dyn ObjectStore>;
    let retried_writer = ObjectStoreCatalogWriter::new(retried_store, fast_config(10)).unwrap();
    retried_writer.check_conditional_put().await.unwrap();
    assert_eq!(retried.put_already_exists.load(Ordering::SeqCst), 1);
    assert!(
        inner
            .list(Some(&probes_prefix))
            .collect::<Vec<_>>()
            .await
            .is_empty()
    );

    // Store errors during the probe propagate as `CatalogError::ObjectStore`.
    let failing: Arc<dyn ObjectStore> = Arc::new(FaultStore::new(
        inner,
        Faults {
            fail_put_prefix: Some("v1/catalog/_probes/".to_owned()),
            ..Faults::default()
        },
    ));
    let failing_writer = ObjectStoreCatalogWriter::new(failing, fast_config(10)).unwrap();
    let err = failing_writer.check_conditional_put().await.unwrap_err();
    assert!(
        matches!(err, CatalogError::ObjectStore(_)),
        "expected ObjectStore error, got {err:?}"
    );
}

#[tokio::test]
async fn already_exists_after_own_write_persisted_succeeds() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let store: Arc<dyn ObjectStore> = Arc::new(FaultStore::new(
        Arc::clone(&inner),
        Faults {
            persist_then_already_exists_commits: true,
            ..Faults::default()
        },
    ));
    let writer = ObjectStoreCatalogWriter::new(store, fast_config(10)).unwrap();

    // `RegisterL0` sees its own `commit_id` at version 1 and does not append a duplicate commit 2.
    let v1 = writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "a",
            "t1",
            0,
            1_000,
            2_000,
            &["up"],
        )]))
        .await
        .unwrap();
    assert_eq!(v1, 1);

    // `Compact` sees its own `commit_id` at version 2 instead of returning Conflict.
    let v2 = writer
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["a".to_owned()],
            new_outputs: vec![descriptor("l1", "t1", 1, 1_000, 2_000, &["up"])],
            retired_at_ms: 5_000,
        }))
        .await
        .unwrap();
    assert_eq!(v2, 2);

    let reader = ObjectStoreCatalogReader::new(inner, fast_config(10)).unwrap();
    assert_eq!(reader.latest_version().await.unwrap(), 2);
    let active = reader
        .prune_files(&PruneQuery::new("t1", 0, 10_000))
        .await
        .unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].file_id, "l1");
}

#[tokio::test]
async fn compaction_retry_after_timeout_or_slow_checkpoint_succeeds_idempotently() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let faulty = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let writer =
        ObjectStoreCatalogWriter::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, fast_config(10))
            .unwrap();
    let reader = ObjectStoreCatalogReader::new(Arc::clone(&inner), fast_config(10)).unwrap();

    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "a",
            "t1",
            0,
            1_000,
            2_000,
            &["up"],
        )]))
        .await
        .unwrap();

    // First attempt persists commit 2 (`a` -> `l1`), then fails with an unknown transport error.
    let compaction = CompactionCommit {
        expected_active_inputs: vec!["a".to_owned()],
        new_outputs: vec![descriptor("l1", "t1", 1, 1_000, 2_000, &["up"])],
        retired_at_ms: 5_000,
    };
    faulty.faults.lock().unwrap().persist_then_error_commit_once = true;
    let first = writer
        .commit(CommitRequest::Compact(compaction.clone()))
        .await
        .unwrap_err();
    assert!(
        matches!(first, CatalogError::ObjectStore(_)),
        "expected ObjectStore error, got {first:?}"
    );

    // Caller retries with a new `commit_id` (and even a newer `retired_at_ms`): must succeed
    // idempotently rather than returning `Conflict` and causing the caller to delete live `l1`.
    let mut retry_req = compaction.clone();
    retry_req.retired_at_ms = 6_000;
    assert_eq!(
        writer
            .commit(CommitRequest::Compact(retry_req))
            .await
            .unwrap(),
        2
    );

    // A competing compactor with a different output still gets `Conflict`.
    let competitor = writer
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["a".to_owned()],
            new_outputs: vec![descriptor("l1-other", "t1", 1, 1_000, 2_000, &["up"])],
            retired_at_ms: 6_000,
        }))
        .await
        .unwrap_err();
    assert!(
        matches!(competitor, CatalogError::Conflict { .. }),
        "expected Conflict for competing output, got {competitor:?}"
    );

    // Retrying with an already-active output ID that does not match the landed compaction (for
    // example a modified descriptor or an extra/purged input) returns `InvalidInput` instead of
    // `Conflict` so the caller never deletes a live output file.
    let mut modified_output = descriptor("l1", "t1", 1, 1_000, 2_500, &["up"]);
    modified_output.sample_count = 101;
    let mismatched = writer
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["a".to_owned()],
            new_outputs: vec![modified_output],
            retired_at_ms: 6_000,
        }))
        .await
        .unwrap_err();
    assert!(
        matches!(mismatched, CatalogError::InvalidInput(_)),
        "expected InvalidInput for mismatched active output, got {mismatched:?}"
    );
    let extra_input = writer
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["a".to_owned(), "purged-or-extra".to_owned()],
            new_outputs: vec![descriptor("l1", "t1", 1, 1_000, 2_000, &["up"])],
            retired_at_ms: 6_000,
        }))
        .await
        .unwrap_err();
    assert!(
        matches!(extra_input, CatalogError::InvalidInput(_)),
        "expected InvalidInput for extra input with active output, got {extra_input:?}"
    );

    // A 0-output compaction over already-retired inputs must also still return `Conflict`.
    let zero_out = writer
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["a".to_owned()],
            new_outputs: Vec::new(),
            retired_at_ms: 6_000,
        }))
        .await
        .unwrap_err();
    assert!(
        matches!(zero_out, CatalogError::Conflict { .. }),
        "expected Conflict for 0-output compaction, got {zero_out:?}"
    );

    // Even if `l1` was subsequently compacted into `l2` (so `l1` is now retired), retrying the
    // original `a` -> `l1` compaction still recognizes it landed.
    let v3 = writer
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["l1".to_owned()],
            new_outputs: vec![descriptor("l2", "t1", 2, 1_000, 2_000, &["up"])],
            retired_at_ms: 7_000,
        }))
        .await
        .unwrap();
    assert_eq!(v3, 3);
    assert_eq!(
        writer
            .commit(CommitRequest::Compact(compaction))
            .await
            .unwrap(),
        3
    );

    // Caller-side timeout cancelling `commit()` during a slow automatic checkpoint also retries
    // cleanly without false `Conflict`.
    let cp_writer = Arc::new(
        ObjectStoreCatalogWriter::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, fast_config(1))
            .unwrap(),
    );
    let (cp_gate, cp_entered, _cp_release) = Gate::new();
    faulty.faults.lock().unwrap().gate_put_path_once = Some((
        "v1/catalog/checkpoints/00000000000000000004.checkpoint.json".to_owned(),
        cp_gate,
    ));
    let l2_to_l3 = CompactionCommit {
        expected_active_inputs: vec!["l2".to_owned()],
        new_outputs: vec![descriptor("l3", "t1", 3, 1_000, 2_000, &["up"])],
        retired_at_ms: 8_000,
    };
    let in_flight = {
        let w = Arc::clone(&cp_writer);
        let req = l2_to_l3.clone();
        tokio::spawn(async move { w.commit(CommitRequest::Compact(req)).await })
    };
    cp_entered.notified().await;
    in_flight.abort();
    let _ = in_flight.await;
    assert_eq!(
        cp_writer
            .commit(CommitRequest::Compact(l2_to_l3))
            .await
            .unwrap(),
        4
    );

    let active = reader
        .prune_files(&PruneQuery::new("t1", 0, 10_000))
        .await
        .unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].file_id, "l3");
}

#[tokio::test]
async fn rejects_unknown_format_version_in_commits_and_checkpoints() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&store), fast_config(10)).unwrap();
    let reader = ObjectStoreCatalogReader::new(Arc::clone(&store), fast_config(10)).unwrap();

    // Written commits and checkpoints persist `format_version: 1`.
    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f1",
            "t1",
            0,
            100,
            200,
            &["up"],
        )]))
        .await
        .unwrap();
    assert_eq!(writer.write_checkpoint().await.unwrap(), 1);

    let commit_bytes = store
        .get(&ObjectPath::from(
            "v1/catalog/commits/00000000000000000001.commit.json",
        ))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let commit_json: serde_json::Value = serde_json::from_slice(&commit_bytes).unwrap();
    assert_eq!(commit_json["format_version"], 1);

    let cp_bytes = store
        .get(&ObjectPath::from(
            "v1/catalog/checkpoints/00000000000000000001.checkpoint.json",
        ))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let cp_json: serde_json::Value = serde_json::from_slice(&cp_bytes).unwrap();
    assert_eq!(cp_json["format_version"], 1);

    // Commit with a future `format_version` and unknown field (for example a future `purge` field)
    // is rejected instead of silently skipping the unknown field.
    store
        .put(
            &ObjectPath::from("v1/catalog/commits/00000000000000000002.commit.json"),
            PutPayload::from(
                br#"{"format_version":2,"version":2,"commit_id":"abc","purge":["f1"]}"#.to_vec(),
            ),
        )
        .await
        .unwrap();
    let err = reader.latest_version().await.unwrap_err();
    assert!(
        matches!(
            err,
            CatalogError::UnsupportedFormatVersion {
                found: 2,
                supported: 1
            }
        ),
        "expected UnsupportedFormatVersion(2, 1), got {err:?}"
    );

    // Commit with a future `format_version` and incompatible schema still reports
    // `UnsupportedFormatVersion` rather than a generic codec error.
    store
        .put(
            &ObjectPath::from("v1/catalog/commits/00000000000000000002.commit.json"),
            PutPayload::from(br#"{"format_version":99}"#.to_vec()),
        )
        .await
        .unwrap();
    let err = reader.latest_version().await.unwrap_err();
    assert!(
        matches!(
            err,
            CatalogError::UnsupportedFormatVersion {
                found: 99,
                supported: 1
            }
        ),
        "expected UnsupportedFormatVersion(99, 1), got {err:?}"
    );

    // Checkpoint with an unknown `format_version` is also rejected on cold load.
    store
        .put(
            &ObjectPath::from("v1/catalog/checkpoints/00000000000000000002.checkpoint.json"),
            PutPayload::from(
                br#"{"format_version":2,"version":2,"active":{},"retired":{},"extra":true}"#
                    .to_vec(),
            ),
        )
        .await
        .unwrap();
    store
        .put(
            &ObjectPath::from("v1/catalog/_last_checkpoint"),
            PutPayload::from(br#"{"version":2}"#.to_vec()),
        )
        .await
        .unwrap();
    let cold_reader = ObjectStoreCatalogReader::new(store, fast_config(10)).unwrap();
    let err = cold_reader.latest_version().await.unwrap_err();
    assert!(
        matches!(
            err,
            CatalogError::UnsupportedFormatVersion {
                found: 2,
                supported: 1
            }
        ),
        "expected UnsupportedFormatVersion(2, 1) on checkpoint, got {err:?}"
    );
}

#[tokio::test]
async fn reports_corrupt_for_version_mismatches_and_sequence_overflow() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let reader = ObjectStoreCatalogReader::new(Arc::clone(&store), fast_config(10)).unwrap();

    // Commit whose embedded `version` disagrees with its sequence filename returns `Corrupt`.
    let bad_commit = "v1/catalog/commits/00000000000000000001.commit.json";
    store
        .put(
            &ObjectPath::from(bad_commit),
            PutPayload::from(br#"{"format_version":1,"version":99,"commit_id":"abc"}"#.to_vec()),
        )
        .await
        .unwrap();
    let err = reader.latest_version().await.unwrap_err();
    assert!(
        matches!(&err, CatalogError::Corrupt { path, .. } if path == bad_commit),
        "expected Corrupt for mismatched commit, got {err:?}"
    );

    // Checkpoint whose embedded `version` disagrees with `_last_checkpoint` returns `Corrupt`.
    let bad_cp = "v1/catalog/checkpoints/00000000000000000002.checkpoint.json";
    store
        .put(
            &ObjectPath::from(bad_cp),
            PutPayload::from(
                br#"{"format_version":1,"version":3,"active":{},"retired":{}}"#.to_vec(),
            ),
        )
        .await
        .unwrap();
    store
        .put(
            &ObjectPath::from("v1/catalog/_last_checkpoint"),
            PutPayload::from(br#"{"version":2}"#.to_vec()),
        )
        .await
        .unwrap();
    let err = reader.latest_version().await.unwrap_err();
    assert!(
        matches!(&err, CatalogError::Corrupt { path, .. } if path == bad_cp),
        "expected Corrupt for mismatched checkpoint, got {err:?}"
    );

    // Sequence version at `u64::MAX` returns `Corrupt` instead of `InvalidInput`.
    let max_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let max_commit = format!("v1/catalog/commits/{:020}.commit.json", u64::MAX);
    max_store
        .put(
            &ObjectPath::from(max_commit.as_str()),
            PutPayload::from(br#"{}"#.to_vec()),
        )
        .await
        .unwrap();
    let writer = ObjectStoreCatalogWriter::new(max_store, fast_config(10)).unwrap();
    let err = writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f1",
            "t1",
            0,
            100,
            200,
            &["up"],
        )]))
        .await
        .unwrap_err();
    assert!(
        matches!(&err, CatalogError::Corrupt { path, .. } if path == &max_commit),
        "expected Corrupt for sequence overflow, got {err:?}"
    );
}

#[tokio::test]
async fn sync_stops_at_missing_commit_and_recovers() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&inner), fast_config(10)).unwrap();
    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f1",
            "t1",
            0,
            100,
            200,
            &["up"],
        )]))
        .await
        .unwrap();

    let faulty = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let reader =
        ObjectStoreCatalogReader::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, fast_config(10))
            .unwrap();
    assert_eq!(reader.latest_version().await.unwrap(), 1);

    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f2",
            "t1",
            0,
            200,
            300,
            &["up"],
        )]))
        .await
        .unwrap();
    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f3",
            "t1",
            0,
            300,
            400,
            &["up"],
        )]))
        .await
        .unwrap();

    // Hide commit 2 persistently so both the initial list and re-list see [3] after version 1.
    let commit_2 = "v1/catalog/commits/00000000000000000002.commit.json".to_owned();
    faulty.faults.lock().unwrap().hidden_list_path = Some(commit_2.clone());
    let err = reader.latest_version().await.unwrap_err();
    assert!(
        matches!(
            err,
            CatalogError::MissingCommit {
                expected: 2,
                found: 3
            }
        ),
        "expected MissingCommit(2, 3), got {err:?}"
    );

    // Restore commit 2: warm reader did not advance past 1 and now sees all three files.
    faulty.faults.lock().unwrap().hidden_list_path = None;
    assert_eq!(reader.latest_version().await.unwrap(), 3);
    let ids: Vec<String> = reader
        .prune_files(&PruneQuery::new("t1", 0, 1_000))
        .await
        .unwrap()
        .into_iter()
        .map(|f| f.file_id.clone())
        .collect();
    assert_eq!(ids, vec!["f1", "f2", "f3"]);

    // A transient one-shot omission is recovered automatically on re-list.
    let transient = Arc::new(FaultStore::new(
        inner,
        Faults {
            hidden_list_path: Some(commit_2),
            hidden_list_calls: Some(1),
            ..Faults::default()
        },
    ));
    let transient_reader = ObjectStoreCatalogReader::new(transient, fast_config(10)).unwrap();
    assert_eq!(transient_reader.latest_version().await.unwrap(), 3);
}

#[tokio::test]
async fn sync_reloads_newer_checkpoint_when_commits_pruned() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&store), fast_config(4)).unwrap();
    let reader = ObjectStoreCatalogReader::new(Arc::clone(&store), fast_config(4)).unwrap();

    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f1",
            "t1",
            0,
            100,
            150,
            &["up"],
        )]))
        .await
        .unwrap();
    assert_eq!(reader.latest_version().await.unwrap(), 1);

    for i in 2..=5u64 {
        writer
            .commit(CommitRequest::RegisterL0(vec![descriptor(
                &format!("f{i}"),
                "t1",
                0,
                (i as i64) * 100,
                (i as i64) * 100 + 50,
                &["up"],
            )]))
            .await
            .unwrap();
        if i == 4 {
            assert_eq!(writer.write_checkpoint().await.unwrap(), 4);
        }
    }
    for v in 2..=4u64 {
        let p = ObjectPath::from(format!("v1/catalog/commits/{v:020}.commit.json"));
        store.delete(&p).await.unwrap();
    }

    assert_eq!(reader.latest_version().await.unwrap(), 5);
    assert_eq!(
        reader
            .prune_files(&PruneQuery::new("t1", 0, 10_000))
            .await
            .unwrap()
            .len(),
        5
    );
}

fn limited_config(max_object_bytes: u64) -> ObjectStoreCatalogConfig {
    ObjectStoreCatalogConfig {
        max_object_bytes,
        ..fast_config(0)
    }
}

async fn register_files(writer: &ObjectStoreCatalogWriter, ids: std::ops::RangeInclusive<i64>) {
    for i in ids {
        let file = descriptor(&format!("f{i}"), "t1", 0, i * 100, i * 100 + 50, &["up"]);
        writer
            .commit(CommitRequest::RegisterL0(vec![file]))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn oversized_objects_are_rejected_before_reading_the_body() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&store), fast_config(0)).unwrap();
    register_files(&writer, 1..=3).await;

    // Without a checkpoint, a cold reader starts at commit 1. With one, it reads the pointer, then
    // the checkpoint. The pointer is smaller than any limit that lets the checkpoint be reached.
    for (path, checkpoint) in [
        ("v1/catalog/commits/00000000000000000001.commit.json", false),
        (
            "v1/catalog/checkpoints/00000000000000000003.checkpoint.json",
            true,
        ),
        ("v1/catalog/_last_checkpoint", true),
    ] {
        if checkpoint {
            writer.write_checkpoint().await.unwrap();
        }
        let size = store.head(&ObjectPath::from(path)).await.unwrap().size;

        // The body of the oversized object fails when read, so this error proves that it was not.
        let unreadable = Arc::new(FaultStore::new(
            Arc::clone(&store),
            Faults {
                fail_get_body_prefix: Some(path.to_owned()),
                ..Faults::default()
            },
        ));
        let reader = ObjectStoreCatalogReader::new(unreadable, limited_config(size - 1)).unwrap();
        match reader.latest_version().await {
            Err(CatalogError::ObjectTooLarge {
                path: p,
                size: s,
                limit,
            }) => assert_eq!((p.as_str(), s, limit), (path, size, size - 1)),
            other => panic!("{path}: expected ObjectTooLarge, got {other:?}"),
        }
    }

    // An object of exactly the limit is accepted: the checkpoint is the largest object.
    let cp = ObjectPath::from("v1/catalog/checkpoints/00000000000000000003.checkpoint.json");
    let size = store.head(&cp).await.unwrap().size;
    let reader = ObjectStoreCatalogReader::new(store, limited_config(size)).unwrap();
    assert_eq!(reader.latest_version().await.unwrap(), 3);
}

#[tokio::test]
async fn oversized_commits_are_rejected_without_writing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&store), limited_config(1024)).unwrap();
    register_files(&writer, 1..=1).await;

    let long_name = "m".repeat(1024);
    let l0 = CommitRequest::RegisterL0(vec![descriptor("big", "t1", 0, 100, 200, &[&long_name])]);
    let compact = CommitRequest::Compact(CompactionCommit {
        expected_active_inputs: vec!["f1".to_owned()],
        new_outputs: vec![descriptor("big", "t1", 1, 100, 200, &[&long_name])],
        retired_at_ms: 5_000,
    });
    for request in [l0, compact] {
        match writer.commit(request).await {
            Err(CatalogError::InvalidInput(msg)) => {
                assert!(msg.contains("max_object_bytes"), "{msg}");
            }
            other => panic!("expected InvalidInput, got {other:?}"),
        }
    }

    // The log is still usable, by the same writer and by readers with the same limit.
    register_files(&writer, 2..=2).await;
    let reader = ObjectStoreCatalogReader::new(store, limited_config(1024)).unwrap();
    assert_eq!(reader.latest_version().await.unwrap(), 2);
}

#[tokio::test]
async fn oversized_checkpoint_is_not_written_and_commits_stay_readable() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&store), limited_config(1024)).unwrap();
    register_files(&writer, 1..=5).await;

    assert!(matches!(
        writer.write_checkpoint().await,
        Err(CatalogError::ObjectTooLarge { limit: 1024, .. })
    ));
    for prefix in ["v1/catalog/checkpoints", "v1/catalog/_last_checkpoint"] {
        let found = store
            .list(None)
            .filter(|m| {
                let path = m.as_ref().unwrap().location.to_string();
                future::ready(path.starts_with(prefix))
            })
            .count()
            .await;
        assert_eq!(found, 0, "{prefix}");
    }
    let reader = ObjectStoreCatalogReader::new(store, limited_config(1024)).unwrap();
    assert_eq!(reader.latest_version().await.unwrap(), 5);
}

#[tokio::test]
async fn write_limit_is_exact_for_commits_and_checkpoints() {
    const COMMIT: &str = "v1/catalog/commits/00000000000000000002.commit.json";
    const CHECKPOINT: &str = "v1/catalog/checkpoints/00000000000000000002.checkpoint.json";

    // Writes commit 1, then a larger commit 2, then a checkpoint, and returns the two results.
    // The same requests encode to the same sizes on every store: commit ids have a fixed width.
    async fn write(
        store: &Arc<dyn ObjectStore>,
        limit: u64,
    ) -> (
        prometheus_catalog::Result<u64>,
        prometheus_catalog::Result<u64>,
    ) {
        let writer = ObjectStoreCatalogWriter::new(Arc::clone(store), limited_config(limit));
        let writer = writer.unwrap();
        register_files(&writer, 1..=1).await;
        let big = descriptor("big", "t1", 0, 100, 200, &["a_longer_metric_name"]);
        let commit = writer.commit(CommitRequest::RegisterL0(vec![big])).await;
        (commit, writer.write_checkpoint().await)
    }
    async fn size(store: &Arc<dyn ObjectStore>, path: &str) -> u64 {
        store.head(&ObjectPath::from(path)).await.unwrap().size
    }

    let reference: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (commit, checkpoint) = write(&reference, u64::MAX).await;
    assert_eq!((commit.unwrap(), checkpoint.unwrap()), (2, 2));
    let commit_size = size(&reference, COMMIT).await;
    let checkpoint_size = size(&reference, CHECKPOINT).await;
    assert!(commit_size < checkpoint_size);

    // A commit of exactly the limit is written, one byte above it is not.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (commit, _) = write(&store, commit_size).await;
    assert_eq!(commit.unwrap(), 2);
    assert_eq!(size(&store, COMMIT).await, commit_size);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (commit, _) = write(&store, commit_size - 1).await;
    assert!(
        matches!(commit, Err(CatalogError::InvalidInput(_))),
        "{commit:?}"
    );

    // The same for a checkpoint.
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (_, checkpoint) = write(&store, checkpoint_size).await;
    assert_eq!(checkpoint.unwrap(), 2);
    assert_eq!(size(&store, CHECKPOINT).await, checkpoint_size);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (_, checkpoint) = write(&store, checkpoint_size - 1).await;
    match checkpoint {
        Err(CatalogError::ObjectTooLarge { size, limit, .. }) => {
            assert_eq!((size, limit), (checkpoint_size, checkpoint_size - 1));
        }
        other => panic!("expected ObjectTooLarge, got {other:?}"),
    }
}

#[tokio::test]
async fn oversized_checkpoint_is_retried_once_per_interval() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let config = ObjectStoreCatalogConfig {
        max_object_bytes: 4096,
        ..fast_config(2)
    };
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&store), config).unwrap();
    let long_name = "m".repeat(1024);
    for i in 1..=6 {
        let file = descriptor(&format!("f{i}"), "t1", 0, 100, 200, &[&long_name]);
        writer
            .commit(CommitRequest::RegisterL0(vec![file]))
            .await
            .unwrap();
    }

    // Compactions 7 to 9 keep six long descriptors active, above the limit. Compaction 10 replaces
    // them with a short one, which brings the snapshot below the limit again.
    let steps: [(&[&str], &str, &str, u64); 5] = [
        (&["f1"], "c7", &long_name, 1),
        (&["f2"], "c8", &long_name, 1),
        (&["f3"], "c9", &long_name, 2),
        (&["f4", "f5", "f6", "c7", "c8", "c9"], "c10", "up", 2),
        (&["c10"], "c11", "up", 2),
    ];
    for (version, (inputs, output, metric, failures)) in (7..).zip(steps) {
        let commit = CompactionCommit {
            expected_active_inputs: inputs.iter().map(|id| (*id).to_owned()).collect(),
            new_outputs: vec![descriptor(output, "t1", 1, 100, 200, &[metric])],
            retired_at_ms: 5_000,
        };
        let committed = writer.commit(CommitRequest::Compact(commit)).await.unwrap();
        assert_eq!(committed, version);
        assert_eq!(writer.checkpoint_failures(), failures, "version {version}");
    }

    // The next attempt, one interval after version 9, succeeds.
    let checkpoints: Vec<String> = store
        .list(Some(&ObjectPath::from("v1/catalog/checkpoints")))
        .map(|m| m.unwrap().location.to_string())
        .collect()
        .await;
    assert_eq!(
        checkpoints,
        ["v1/catalog/checkpoints/00000000000000000011.checkpoint.json"]
    );
}

#[tokio::test]
async fn oversized_checkpoint_retry_waits_from_the_serialized_version() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let config = ObjectStoreCatalogConfig {
        max_object_bytes: 2048,
        ..fast_config(3)
    };
    let faulty = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let compactor =
        ObjectStoreCatalogWriter::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, config.clone())
            .unwrap();
    let ingester = ObjectStoreCatalogWriter::new(inner, config).unwrap();
    let long_name = "m".repeat(1024);
    let register = |id: &str| {
        let file = descriptor(id, "t1", 0, 100, 200, &[&long_name]);
        ingester.commit(CommitRequest::RegisterL0(vec![file]))
    };
    let compact = |input: &str, output: &str| {
        compactor.commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec![input.to_owned()],
            new_outputs: vec![descriptor(output, "t1", 1, 100, 200, &[&long_name])],
            retired_at_ms: 5_000,
        }))
    };

    // Compaction 2 is below the interval. It only loads the snapshot of the compactor.
    register("f1").await.unwrap();
    assert_eq!(compact("f1", "c2").await.unwrap(), 2);
    register("f3").await.unwrap();

    // Commits 5 to 7 land between compaction 4 and its checkpoint, which then covers version 7.
    let (gate, entered, release) = Gate::new();
    faulty.faults.lock().unwrap().gate_get_prefix_once =
        Some(("v1/catalog/_last_checkpoint".to_owned(), gate));
    let (v4, ()) = tokio::join!(compact("f3", "c4"), async {
        entered.notified().await;
        for id in ["f5", "f6", "f7"] {
            register(id).await.unwrap();
        }
        release.notify_one();
    });
    assert_eq!(v4.unwrap(), 4);
    assert_eq!(compactor.checkpoint_failures(), 1);

    // The next attempt is due at version 10, not at version 7.
    for (input, output, failures) in [("c4", "c8", 1), ("c8", "c9", 1), ("c9", "c10", 2)] {
        compact(input, output).await.unwrap();
        assert_eq!(compactor.checkpoint_failures(), failures, "{output}");
    }
}

#[test]
fn zero_max_object_bytes_is_invalid() {
    assert!(matches!(
        limited_config(0).validate(),
        Err(CatalogError::InvalidInput(_))
    ));
}

#[tokio::test]
async fn automatic_checkpoint_failure_is_counted_without_failing_commit() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let faulty = Arc::new(FaultStore::new(
        Arc::clone(&inner),
        Faults {
            fail_put_prefix: Some("v1/catalog/checkpoints/".to_owned()),
            ..Faults::default()
        },
    ));
    let store = Arc::clone(&faulty) as Arc<dyn ObjectStore>;
    let writer = ObjectStoreCatalogWriter::new(store, fast_config(2)).unwrap();

    assert_eq!(writer.checkpoint_failures(), 0);
    let v1 = writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f1",
            "t1",
            0,
            100,
            200,
            &["up"],
        )]))
        .await
        .unwrap();
    assert_eq!(v1, 1);
    assert_eq!(writer.checkpoint_failures(), 0);

    let v2 = writer
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["f1".to_owned()],
            new_outputs: vec![descriptor("l1", "t1", 1, 100, 200, &["up"])],
            retired_at_ms: 5_000,
        }))
        .await
        .unwrap();
    assert_eq!(v2, 2);
    assert_eq!(writer.checkpoint_failures(), 1);

    // A store error is tried again on the next compaction, without waiting for another interval.
    faulty.faults.lock().unwrap().fail_put_prefix = None;
    let v3 = writer
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["l1".to_owned()],
            new_outputs: vec![descriptor("l2", "t1", 2, 100, 200, &["up"])],
            retired_at_ms: 6_000,
        }))
        .await
        .unwrap();
    assert_eq!(v3, 3);
    assert_eq!(writer.checkpoint_failures(), 1);
    let cp = ObjectPath::from("v1/catalog/checkpoints/00000000000000000003.checkpoint.json");
    assert!(inner.head(&cp).await.is_ok());
}

#[tokio::test]
async fn register_l0_skips_checkpoints_and_compaction_checkpoints_on_version_delta() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let ingester_store = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let ingester = ObjectStoreCatalogWriter::new(
        Arc::clone(&ingester_store) as Arc<dyn ObjectStore>,
        fast_config(4),
    )
    .unwrap();
    let compactor_a = ObjectStoreCatalogWriter::new(Arc::clone(&inner), fast_config(4)).unwrap();
    let compactor_b = ObjectStoreCatalogWriter::new(Arc::clone(&inner), fast_config(4)).unwrap();

    // Commits 1..=4 reach the interval of 4, yet `RegisterL0` stays blind-append with zero commit
    // GETs and writes no checkpoint.
    for i in 1..=4u64 {
        ingester
            .commit(CommitRequest::RegisterL0(vec![descriptor(
                &format!("f{i}"),
                "t1",
                0,
                (i as i64) * 100,
                (i as i64) * 100 + 50,
                &["up"],
            )]))
            .await
            .unwrap();
    }
    assert_eq!(ingester_store.commit_get_calls.load(Ordering::Relaxed), 0);
    assert!(
        inner
            .get(&ObjectPath::from("v1/catalog/_last_checkpoint"))
            .await
            .is_err()
    );

    // Compaction lands at version 5 (not a multiple of 4, but 5 - 0 >= 4) and writes checkpoint 5.
    let v5 = compactor_a
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["f1".to_owned(), "f2".to_owned()],
            new_outputs: vec![descriptor("l1-a", "t1", 1, 100, 250, &["up"])],
            retired_at_ms: 5_000,
        }))
        .await
        .unwrap();
    assert_eq!(v5, 5);
    assert!(
        inner
            .get(&ObjectPath::from(
                "v1/catalog/checkpoints/00000000000000000005.checkpoint.json"
            ))
            .await
            .is_ok()
    );

    // `compactor_b` still has local `last_checkpoint_version == 0` when committing version 6
    // (6 - 5 < 4): re-reading `_last_checkpoint` suppresses a duplicate checkpoint at version 6.
    let v6 = compactor_b
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["f3".to_owned()],
            new_outputs: vec![descriptor("l1-b", "t1", 1, 300, 350, &["up"])],
            retired_at_ms: 6_000,
        }))
        .await
        .unwrap();
    assert_eq!(v6, 6);
    assert!(
        inner
            .get(&ObjectPath::from(
                "v1/catalog/checkpoints/00000000000000000006.checkpoint.json"
            ))
            .await
            .is_err()
    );

    // Two more L0 registrations (versions 7, 8) plus a compaction at version 9 (9 - 5 >= 4, again
    // not a multiple of 4) triggers checkpoint 9.
    for i in 5..=6u64 {
        ingester
            .commit(CommitRequest::RegisterL0(vec![descriptor(
                &format!("f{i}"),
                "t1",
                0,
                (i as i64) * 100,
                (i as i64) * 100 + 50,
                &["up"],
            )]))
            .await
            .unwrap();
    }
    let v9 = compactor_b
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["f4".to_owned()],
            new_outputs: vec![descriptor("l1-c", "t1", 1, 400, 450, &["up"])],
            retired_at_ms: 9_000,
        }))
        .await
        .unwrap();
    assert_eq!(v9, 9);
    assert!(
        inner
            .get(&ObjectPath::from(
                "v1/catalog/checkpoints/00000000000000000009.checkpoint.json"
            ))
            .await
            .is_ok()
    );
    assert_eq!(ingester_store.commit_get_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn catalog_view_serves_cached_snapshot_within_max_staleness_and_refreshes_after() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&inner), fast_config(10)).unwrap();
    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f1",
            "t1",
            0,
            100,
            200,
            &["up"],
        )]))
        .await
        .unwrap();

    let faulty = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let reader =
        ObjectStoreCatalogReader::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, fast_config(10))
            .unwrap();
    let view = CatalogView::new(reader, Duration::from_millis(80));
    assert!(view.current().is_none());

    // First read lazily loads version 1.
    let active = view
        .prune_files(&PruneQuery::new("t1", 0, 1_000))
        .await
        .unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].file_id, "f1");
    assert_eq!(view.current().unwrap().version(), 1);
    assert_eq!(faulty.list_calls.load(Ordering::SeqCst), 1);

    // Compact to version 2; reads within `max_staleness` serve version 1 with zero extra listings.
    writer
        .commit(CommitRequest::Compact(CompactionCommit {
            expected_active_inputs: vec!["f1".to_owned()],
            new_outputs: vec![descriptor("l1", "t1", 1, 100, 200, &["up"])],
            retired_at_ms: 5_000,
        }))
        .await
        .unwrap();

    faulty.list_calls.store(0, Ordering::SeqCst);
    for _ in 0..5 {
        let cached = view
            .prune_files(&PruneQuery::new("t1", 0, 1_000))
            .await
            .unwrap();
        assert_eq!(cached.len(), 1);
        assert_eq!(cached[0].file_id, "f1");
        assert!(Arc::ptr_eq(&active[0], &cached[0]));
        assert!(view.retired_files().await.unwrap().is_empty());
    }
    assert_eq!(faulty.list_calls.load(Ordering::SeqCst), 0);

    // Advancing past `max_staleness` triggers a single refresh on the next read.
    tokio::time::advance(Duration::from_millis(100)).await;
    let active = view
        .prune_files(&PruneQuery::new("t1", 0, 1_000))
        .await
        .unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].file_id, "l1");
    assert_eq!(view.retired_files().await.unwrap().len(), 1);
    assert_eq!(faulty.list_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn catalog_view_concurrent_refreshes_coalesce_into_one_listing() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&inner), fast_config(10)).unwrap();
    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f1",
            "t1",
            0,
            100,
            200,
            &["up"],
        )]))
        .await
        .unwrap();

    let faulty = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let reader =
        ObjectStoreCatalogReader::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, fast_config(10))
            .unwrap();
    let view = Arc::new(CatalogView::new(reader, Duration::from_secs(30)));
    assert_eq!(view.refresh().await.unwrap().version(), 1);

    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f2",
            "t1",
            0,
            200,
            300,
            &["up"],
        )]))
        .await
        .unwrap();

    let (gate, entered, release) = Gate::new();
    faulty.faults.lock().unwrap().gate_list_once = Some(gate);
    faulty.list_calls.store(0, Ordering::SeqCst);

    let mut handles = Vec::new();
    for _ in 0..8 {
        let v = Arc::clone(&view);
        handles.push(tokio::spawn(async move { v.refresh().await }));
    }

    entered.notified().await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(faulty.list_calls.load(Ordering::SeqCst), 1);

    release.notify_one();
    for h in handles {
        assert_eq!(h.await.unwrap().unwrap().version(), 2);
    }
    assert_eq!(faulty.list_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn catalog_view_cancelled_and_failed_refreshes_release_leadership() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&inner), fast_config(10)).unwrap();
    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f1",
            "t1",
            0,
            100,
            200,
            &["up"],
        )]))
        .await
        .unwrap();

    let faulty = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let reader =
        ObjectStoreCatalogReader::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, fast_config(10))
            .unwrap();
    let view = Arc::new(CatalogView::new(reader, Duration::from_secs(30)));
    assert_eq!(view.refresh().await.unwrap().version(), 1);

    // Cancelled leader hands off cleanly to the waiting caller.
    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f2",
            "t1",
            0,
            200,
            300,
            &["up"],
        )]))
        .await
        .unwrap();
    let (gate, entered, _release) = Gate::new();
    faulty.faults.lock().unwrap().gate_list_once = Some(gate);

    let r1 = {
        let v = Arc::clone(&view);
        tokio::spawn(async move { v.refresh().await })
    };
    entered.notified().await;
    let r2 = {
        let v = Arc::clone(&view);
        tokio::spawn(async move { v.refresh().await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    r1.abort();
    assert_eq!(r2.await.unwrap().unwrap().version(), 2);

    // Failed leader hands off cleanly without leaving `generation` bumped.
    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f3",
            "t1",
            0,
            300,
            400,
            &["up"],
        )]))
        .await
        .unwrap();
    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f4",
            "t1",
            0,
            400,
            500,
            &["up"],
        )]))
        .await
        .unwrap();
    let (gate, entered, release) = Gate::new();
    {
        let mut f = faulty.faults.lock().unwrap();
        f.hidden_list_path = Some("v1/catalog/commits/00000000000000000003.commit.json".to_owned());
        f.hidden_list_calls = Some(2);
        f.gate_list_once = Some(gate);
    }

    let leader = {
        let v = Arc::clone(&view);
        tokio::spawn(async move { v.refresh().await })
    };
    entered.notified().await;
    let waiter = {
        let v = Arc::clone(&view);
        tokio::spawn(async move { v.refresh().await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    release.notify_one();

    let err = leader.await.unwrap().unwrap_err();
    assert!(
        matches!(
            err,
            CatalogError::MissingCommit {
                expected: 3,
                found: 4
            }
        ),
        "expected MissingCommit(3, 4), got {err:?}"
    );
    assert_eq!(waiter.await.unwrap().unwrap().version(), 4);
}

#[tokio::test]
async fn catalog_view_reads_do_not_block_during_in_flight_refresh() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&inner), fast_config(10)).unwrap();
    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f1",
            "t1",
            0,
            100,
            200,
            &["up"],
        )]))
        .await
        .unwrap();

    let faulty = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let reader =
        ObjectStoreCatalogReader::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, fast_config(10))
            .unwrap();
    let view = Arc::new(CatalogView::new(reader, Duration::from_secs(60)));
    assert_eq!(view.refresh().await.unwrap().version(), 1);

    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f2",
            "t1",
            0,
            200,
            300,
            &["up"],
        )]))
        .await
        .unwrap();

    let (gate, entered, release) = Gate::new();
    faulty.faults.lock().unwrap().gate_list_once = Some(gate);

    let refresh_task = {
        let v = Arc::clone(&view);
        tokio::spawn(async move { v.refresh().await })
    };
    entered.notified().await;

    let cached = tokio::time::timeout(
        Duration::from_secs(1),
        view.prune_files(&PruneQuery::new("t1", 0, 1_000)),
    )
    .await
    .expect("prune_files must not wait on in-flight refresh I/O")
    .unwrap();
    assert_eq!(cached.len(), 1);
    assert_eq!(cached[0].file_id, "f1");

    release.notify_one();
    assert_eq!(refresh_task.await.unwrap().unwrap().version(), 2);
    assert_eq!(
        view.prune_files(&PruneQuery::new("t1", 0, 1_000))
            .await
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn catalog_view_publish_is_forward_only() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&store), fast_config(10)).unwrap();
    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f1",
            "t1",
            0,
            100,
            200,
            &["up"],
        )]))
        .await
        .unwrap();

    let reader = ObjectStoreCatalogReader::new(Arc::clone(&store), fast_config(10)).unwrap();
    let view = CatalogView::new(reader, Duration::from_secs(30));

    let older_v1 = view.observe().await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let newer_v1 = view.refresh().await.unwrap();
    assert_eq!(newer_v1.version(), 1);
    assert!(!view.publish(older_v1.clone()));
    assert_eq!(
        view.current().unwrap().fetched_at(),
        newer_v1.fetched_at(),
        "older timestamp at same version must not overwrite newer observation"
    );

    writer
        .commit(CommitRequest::RegisterL0(vec![descriptor(
            "f2",
            "t1",
            0,
            200,
            300,
            &["up"],
        )]))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let v2 = view.observe().await.unwrap();
    assert_eq!(v2.version(), 2);
    assert!(view.publish(v2));
    assert!(!view.publish(newer_v1));
    assert_eq!(view.current().unwrap().version(), 2);
}

#[tokio::test]
async fn compaction_retry_is_isolated_from_stale_catalog_view_refresh() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let external = ObjectStoreCatalogWriter::new(Arc::clone(&inner), fast_config(10)).unwrap();
    external
        .commit(CommitRequest::RegisterL0(vec![
            descriptor("a", "t1", 0, 100, 200, &["up"]),
            descriptor("b", "t1", 0, 200, 300, &["up"]),
            descriptor("c", "t1", 0, 300, 400, &["cpu"]),
            descriptor("d", "t1", 0, 400, 500, &["cpu"]),
        ]))
        .await
        .unwrap();

    let view_store = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let view = Arc::new(CatalogView::new(
        ObjectStoreCatalogReader::new(
            Arc::clone(&view_store) as Arc<dyn ObjectStore>,
            fast_config(10),
        )
        .unwrap(),
        Duration::from_secs(30),
    ));
    assert_eq!(view.refresh().await.unwrap().version(), 1);

    let writer_store = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    // Allow only 2 attempts (initial try + 1 retry) so a stale retry would hit RetriesExhausted.
    let mut cfg = fast_config(10);
    cfg.max_commit_retries = 2;
    let writer = Arc::new(
        ObjectStoreCatalogWriter::new(Arc::clone(&writer_store) as Arc<dyn ObjectStore>, cfg)
            .unwrap(),
    );

    let (put_gate, put_entered, put_release) = Gate::new();
    writer_store.faults.lock().unwrap().gate_put_path_once = Some((
        "v1/catalog/commits/00000000000000000002.commit.json".to_owned(),
        put_gate,
    ));

    let compact_task = {
        let w = Arc::clone(&writer);
        tokio::spawn(async move {
            w.commit(CommitRequest::Compact(CompactionCommit {
                expected_active_inputs: vec!["a".to_owned(), "b".to_owned()],
                new_outputs: vec![descriptor("l1-ab", "t1", 1, 100, 300, &["up"])],
                retired_at_ms: 5_000,
            }))
            .await
        })
    };
    put_entered.notified().await;

    // Pause a `CatalogView` refresh on a stale listing of version 1.
    let (list_gate, list_entered, list_release) = Gate::new();
    view_store
        .faults
        .lock()
        .unwrap()
        .capture_then_gate_list_once = Some(list_gate);
    let stale_refresh = {
        let v = Arc::clone(&view);
        tokio::spawn(async move { v.refresh().await })
    };
    list_entered.notified().await;

    // Land a disjoint compaction at version 2 after the stale listing ran.
    assert_eq!(
        external
            .commit(CommitRequest::Compact(CompactionCommit {
                expected_active_inputs: vec!["c".to_owned(), "d".to_owned()],
                new_outputs: vec![descriptor("l1-cd", "t1", 1, 300, 500, &["cpu"])],
                retired_at_ms: 5_000,
            }))
            .await
            .unwrap(),
        2
    );

    // Writer retries and commits version 3 without waiting on or reusing the stale view refresh.
    put_release.notify_one();
    assert_eq!(compact_task.await.unwrap().unwrap(), 3);

    list_release.notify_one();
    assert_eq!(stale_refresh.await.unwrap().unwrap().version(), 1);
}

#[tokio::test]
async fn run_catalog_refresh_prewarms_added_tails_and_publishes() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&inner), fast_config(10)).unwrap();

    let mut f1 = descriptor("f1", "t1", 0, 100, 200, &["up"]);
    f1.size_bytes = 100;
    let mut f2 = descriptor("f2", "t1", 0, 200, 300, &["up"]);
    // Exercise a percent-encoded `ObjectPath` (for example `team~a` -> `team%7Ea`) to ensure
    // prewarming parses `FileDescriptor::path` without double-encoding.
    f2.path = ObjectPath::from("v1/data/tenant=team~a/res=raw/f2_L0.vortex").to_string();
    assert!(f2.path.contains("team%7Ea"));
    f2.size_bytes = 100;
    let mut f3 = descriptor("f3", "t1", 0, 300, 400, &["up"]);
    f3.size_bytes = 16;

    for f in [&f1, &f2, &f3] {
        inner
            .put(
                &ObjectPath::parse(f.path.as_str()).unwrap(),
                PutPayload::from(vec![0u8; f.size_bytes as usize]),
            )
            .await
            .unwrap();
    }

    writer
        .commit(CommitRequest::RegisterL0(vec![f1]))
        .await
        .unwrap();

    let reader = ObjectStoreCatalogReader::new(Arc::clone(&inner), fast_config(10)).unwrap();
    let view = Arc::new(CatalogView::new(reader, Duration::from_millis(200)));
    assert_eq!(view.refresh().await.unwrap().version(), 1);

    let prewarm_store = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let (get_gate, get_entered, get_release) = Gate::new();
    prewarm_store.faults.lock().unwrap().gate_get_prefix_once =
        Some(("v1/data/".to_owned(), get_gate));

    writer
        .commit(CommitRequest::RegisterL0(vec![f2.clone(), f3.clone()]))
        .await
        .unwrap();

    let shutdown = Arc::new(Notify::new());
    let task = tokio::spawn(run_catalog_refresh(
        Arc::clone(&view),
        CatalogRefreshConfig {
            interval: Some(Duration::from_millis(20)),
            prewarm_store: Some(Arc::clone(&prewarm_store) as Arc<dyn ObjectStore>),
            prewarm_tail_bytes: 32,
            prewarm_concurrency: 2,
            max_prewarm_files: None,
            prewarm_timeout: Some(Duration::from_secs(2)),
        },
        Arc::clone(&shutdown).notified_owned(),
    ));

    // While prewarming is in flight, `view` remains on version 1.
    get_entered.notified().await;
    assert_eq!(view.current().unwrap().version(), 1);

    get_release.notify_one();
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if view.current().is_some_and(|o| o.version() == 2) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("refresh loop should publish version 2 after prewarming");

    shutdown.notify_one();
    task.await.unwrap();

    // Only newly added `f2` (68..100) and `f3` (0..16, clamped) were fetched; `f1` was skipped.
    let mut gets = prewarm_store.range_gets.lock().unwrap().clone();
    gets.sort_by(|a, b| a.0.cmp(&b.0));
    let mut expected = vec![
        (f2.path, Some(GetRange::Bounded(68..100))),
        (f3.path, Some(GetRange::Bounded(0..16))),
    ];
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(gets, expected);
}

#[tokio::test]
async fn run_catalog_refresh_publishes_when_prewarm_times_out_and_caps_files() {
    assert_eq!(
        CatalogRefreshConfig::default().max_prewarm_files,
        Some(DEFAULT_MAX_PREWARM_FILES)
    );

    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&inner), fast_config(10)).unwrap();

    // Warm three views at version 0 so incremental ticks treat `f1..=f3` as newly added.
    let new_warm_view = || {
        Arc::new(CatalogView::new(
            ObjectStoreCatalogReader::new(Arc::clone(&inner), fast_config(10)).unwrap(),
            Duration::from_secs(5),
        ))
    };
    let view = new_warm_view();
    let capped_view = new_warm_view();
    let failing_view = new_warm_view();
    for v in [&view, &capped_view, &failing_view] {
        assert_eq!(v.refresh().await.unwrap().version(), 0);
    }

    let files = vec![
        descriptor("f1", "t1", 0, 100, 200, &["up"]),
        descriptor("f2", "t1", 0, 200, 300, &["up"]),
        descriptor("f3", "t1", 0, 300, 400, &["up"]),
    ];
    let f2_path = files[1].path.clone();
    let f3_path = files[2].path.clone();
    for f in &files {
        inner
            .put(
                &ObjectPath::from(f.path.as_str()),
                PutPayload::from(vec![0u8; f.size_bytes as usize]),
            )
            .await
            .unwrap();
    }
    writer
        .commit(CommitRequest::RegisterL0(files))
        .await
        .unwrap();

    // A cold view (`current() == None`) skips prewarming on its first tick and publishes right
    // away, even when `prewarm_store` would block indefinitely.
    let cold_view = new_warm_view();
    let cold_prewarm = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let (cold_gate, _cold_entered, _cold_release) = Gate::new();
    cold_prewarm.faults.lock().unwrap().gate_get_prefix_once =
        Some(("v1/data/".to_owned(), cold_gate));
    let shutdown = Arc::new(Notify::new());
    let task = tokio::spawn(run_catalog_refresh(
        Arc::clone(&cold_view),
        CatalogRefreshConfig {
            interval: Some(Duration::from_millis(20)),
            prewarm_store: Some(Arc::clone(&cold_prewarm) as Arc<dyn ObjectStore>),
            prewarm_tail_bytes: 64,
            prewarm_timeout: Some(Duration::from_secs(60)),
            ..CatalogRefreshConfig::default()
        },
        Arc::clone(&shutdown).notified_owned(),
    ));
    tokio::time::timeout(Duration::from_secs(1), async {
        while !cold_view.current().is_some_and(|o| o.version() == 1) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("cold refresh loop must publish without prewarming");
    shutdown.notify_one();
    task.await.unwrap();
    assert_eq!(cold_prewarm.range_gets.lock().unwrap().len(), 0);

    let prewarm_store = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let (get_gate, _get_entered, _get_release) = Gate::new();
    prewarm_store.faults.lock().unwrap().gate_get_prefix_once =
        Some(("v1/data/".to_owned(), get_gate));

    let shutdown = Arc::new(Notify::new());
    let task = tokio::spawn(run_catalog_refresh(
        Arc::clone(&view),
        CatalogRefreshConfig {
            interval: Some(Duration::from_millis(20)),
            prewarm_store: Some(Arc::clone(&prewarm_store) as Arc<dyn ObjectStore>),
            prewarm_tail_bytes: 64,
            prewarm_concurrency: 1,
            max_prewarm_files: Some(2),
            prewarm_timeout: Some(Duration::from_millis(30)),
        },
        Arc::clone(&shutdown).notified_owned(),
    ));

    tokio::time::timeout(Duration::from_secs(1), async {
        while !view.current().is_some_and(|o| o.version() == 1) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("refresh loop must publish even when prewarming times out");

    shutdown.notify_one();
    task.await.unwrap();
    assert_eq!(prewarm_store.range_gets.lock().unwrap().len(), 0);

    // Without a stall, `max_prewarm_files` caps tail GETs per tick and prefers the newest files.
    let shutdown = Arc::new(Notify::new());
    let task = tokio::spawn(run_catalog_refresh(
        Arc::clone(&capped_view),
        CatalogRefreshConfig {
            interval: Some(Duration::from_millis(20)),
            prewarm_store: Some(Arc::clone(&prewarm_store) as Arc<dyn ObjectStore>),
            prewarm_tail_bytes: 64,
            prewarm_concurrency: 2,
            max_prewarm_files: Some(2),
            prewarm_timeout: Some(Duration::from_secs(2)),
        },
        Arc::clone(&shutdown).notified_owned(),
    ));
    tokio::time::timeout(Duration::from_secs(1), async {
        while !capped_view.current().is_some_and(|o| o.version() == 1) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("capped refresh loop should publish version 1");
    shutdown.notify_one();
    task.await.unwrap();
    let mut warmed: Vec<String> = prewarm_store
        .range_gets
        .lock()
        .unwrap()
        .iter()
        .map(|(p, _)| p.clone())
        .collect();
    warmed.sort();
    assert_eq!(warmed, vec![f2_path, f3_path]);
    assert_eq!(capped_view.prewarm_failures(), 0);

    // Failed prewarm reads are counted without blocking publication.
    let failing_store: Arc<dyn ObjectStore> = Arc::new(FaultStore::new(
        inner,
        Faults {
            fail_get_prefix: Some("v1/data/".to_owned()),
            ..Faults::default()
        },
    ));
    let shutdown = Arc::new(Notify::new());
    let task = tokio::spawn(run_catalog_refresh(
        Arc::clone(&failing_view),
        CatalogRefreshConfig {
            interval: Some(Duration::from_millis(20)),
            prewarm_store: Some(failing_store),
            prewarm_tail_bytes: 64,
            prewarm_concurrency: 2,
            max_prewarm_files: Some(2),
            prewarm_timeout: Some(Duration::from_secs(2)),
        },
        Arc::clone(&shutdown).notified_owned(),
    ));
    tokio::time::timeout(Duration::from_secs(1), async {
        while !failing_view.current().is_some_and(|o| o.version() == 1) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("refresh loop should publish even when prewarm reads fail");
    shutdown.notify_one();
    task.await.unwrap();
    assert_eq!(failing_view.prewarm_failures(), 2);
}

#[tokio::test(start_paused = true)]
async fn run_catalog_refresh_default_prewarm_timeout_leaves_freshness_headroom() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalogWriter::new(Arc::clone(&inner), fast_config(10)).unwrap();

    let f1 = descriptor("f1", "t1", 0, 100, 200, &["up"]);
    let f2 = descriptor("f2", "t1", 0, 200, 300, &["up"]);
    for f in [&f1, &f2] {
        inner
            .put(
                &ObjectPath::from(f.path.as_str()),
                PutPayload::from(vec![0u8; f.size_bytes as usize]),
            )
            .await
            .unwrap();
    }
    writer
        .commit(CommitRequest::RegisterL0(vec![f1]))
        .await
        .unwrap();

    let view_store = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let reader = ObjectStoreCatalogReader::new(
        Arc::clone(&view_store) as Arc<dyn ObjectStore>,
        fast_config(10),
    )
    .unwrap();
    let view = Arc::new(CatalogView::new(reader, Duration::from_secs(10)));
    assert_eq!(view.refresh().await.unwrap().version(), 1);

    writer
        .commit(CommitRequest::RegisterL0(vec![f2]))
        .await
        .unwrap();

    let prewarm_store = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let (get_gate, get_entered, _get_release) = Gate::new();
    prewarm_store.faults.lock().unwrap().gate_get_prefix_once =
        Some(("v1/data/".to_owned(), get_gate));

    let shutdown = Arc::new(Notify::new());
    let task = tokio::spawn(run_catalog_refresh(
        Arc::clone(&view),
        CatalogRefreshConfig {
            interval: Some(Duration::from_secs(6)),
            prewarm_store: Some(Arc::clone(&prewarm_store) as Arc<dyn ObjectStore>),
            prewarm_tail_bytes: 64,
            prewarm_concurrency: 1,
            prewarm_timeout: None,
            ..CatalogRefreshConfig::default()
        },
        Arc::clone(&shutdown).notified_owned(),
    ));

    // Wait for the stalled prewarm at t=6s (remaining staleness budget is 10s -> 5s default cap).
    get_entered.notified().await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(view.current().unwrap().version(), 1);

    // Past the 5s half-budget (t=11.5s), version 2 is published with ~4.5s of freshness left so
    // `prune_files` serves it without triggering another listing.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(view.current().unwrap().version(), 2);
    view_store.list_calls.store(0, Ordering::SeqCst);
    assert_eq!(
        view.prune_files(&PruneQuery::new("t1", 0, 1_000))
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(view_store.list_calls.load(Ordering::SeqCst), 0);

    shutdown.notify_one();
    task.await.unwrap();
}

#[tokio::test]
async fn run_catalog_refresh_counts_failures_and_skips_zero_period() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let faulty = Arc::new(FaultStore::new(
        Arc::clone(&inner),
        Faults {
            fail_list: true,
            ..Faults::default()
        },
    ));
    let reader =
        ObjectStoreCatalogReader::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, fast_config(10))
            .unwrap();
    let view = Arc::new(CatalogView::new(reader, Duration::from_secs(1)));

    let shutdown = Arc::new(Notify::new());
    let task = tokio::spawn(run_catalog_refresh(
        Arc::clone(&view),
        CatalogRefreshConfig {
            interval: Some(Duration::from_millis(10)),
            ..CatalogRefreshConfig::default()
        },
        Arc::clone(&shutdown).notified_owned(),
    ));
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if view.refresh_failures() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("refresh loop should count failed observations");
    shutdown.notify_one();
    task.await.unwrap();

    // Zero effective period waits idly until cancellation without listing.
    let idle_store = Arc::new(FaultStore::new(inner, Faults::default()));
    let idle_reader = ObjectStoreCatalogReader::new(
        Arc::clone(&idle_store) as Arc<dyn ObjectStore>,
        fast_config(10),
    )
    .unwrap();
    let idle_view = Arc::new(CatalogView::new(idle_reader, Duration::ZERO));
    let shutdown = Arc::new(Notify::new());
    let idle_task = tokio::spawn(run_catalog_refresh(
        idle_view,
        CatalogRefreshConfig::default(),
        Arc::clone(&shutdown).notified_owned(),
    ));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(idle_store.list_calls.load(Ordering::SeqCst), 0);
    shutdown.notify_one();
    idle_task.await.unwrap();
}
