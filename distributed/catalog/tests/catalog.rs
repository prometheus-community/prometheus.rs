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

//! Deterministic tests for [`ObjectStoreCatalog`] on both `InMemory` and `LocalFileSystem` stores.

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
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use prometheus_catalog::{
    Catalog, CatalogError, CompactionCommit, FileDescriptor, ObjectStoreCatalog,
    ObjectStoreCatalogConfig, PruneQuery, Resolution,
};
use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig};
use tokio::sync::Notify;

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
    let mut handles = Vec::with_capacity(writers);
    for i in 0..writers {
        let store = Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            let cat = ObjectStoreCatalog::new(store, fast_config(5)).unwrap();
            let desc = descriptor(
                &format!("l0-{i:02}"),
                "team-a",
                0,
                (i as i64) * 1_000,
                (i as i64) * 1_000 + 999,
                &["up", &format!("metric_{i:02}")],
            );
            cat.register_l0(vec![desc]).await.unwrap()
        }));
    }

    let mut versions = Vec::with_capacity(writers);
    for h in handles {
        versions.push(h.await.unwrap());
    }
    versions.sort_unstable();
    assert_eq!(versions, (1..=writers as u64).collect::<Vec<_>>());

    // Fresh reader replays all committed L0 registrations.
    let reader = ObjectStoreCatalog::new(store, fast_config(5)).unwrap();
    assert_eq!(reader.refresh().await.unwrap(), writers as u64);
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
    let writer = ObjectStoreCatalog::new(Arc::clone(&store), fast_config(4)).unwrap();

    for i in 1..=6u64 {
        writer
            .register_l0(vec![descriptor(
                &format!("f-{i}"),
                "prod",
                0,
                (i as i64) * 100,
                (i as i64) * 100 + 50,
                &["http_requests_total"],
            )])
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

    let reader = ObjectStoreCatalog::new(Arc::clone(&store), fast_config(4)).unwrap();
    assert_eq!(reader.refresh().await.unwrap(), 6);
    let files = reader
        .prune_files(&PruneQuery::new("prod", 0, 10_000))
        .await
        .unwrap();
    assert_eq!(files.len(), 6);

    // Append commit 7 and verify incremental `list_with_offset` picks up only commit 7.
    writer
        .register_l0(vec![descriptor(
            "f-7",
            "prod",
            0,
            700,
            750,
            &["http_requests_total"],
        )])
        .await
        .unwrap();
    assert_eq!(reader.refresh().await.unwrap(), 7);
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
    let cat = ObjectStoreCatalog::new(store, fast_config(10)).unwrap();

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

    let mut rollup = descriptor("rollup-1", "t1", 1, 1_000, 5_000, &["up"]);
    rollup.resolution = Resolution::FiveMin;

    let mut v2_file = descriptor("v2-1", "t1", 0, 1_000, 2_000, &["up"]);
    v2_file.schema_version = "2".to_owned();

    cat.register_l0(vec![
        from_meta,
        descriptor("other-tenant", "t2", 0, 1_000, 2_000, &["up"]),
        descriptor("later-time", "t1", 0, 5_000, 6_000, &["up"]),
        descriptor("other-metric", "t1", 0, 1_000, 2_000, &["cpu_total"]),
        rollup,
        v2_file,
    ])
    .await
    .unwrap();

    assert_eq!(cat.refresh().await.unwrap(), 1);
    let hits = cat
        .prune_files(
            &PruneQuery::new("t1", 1_500, 2_500)
                .with_metric_names(["up"])
                .with_schema_version("1"),
        )
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].file_id, "meta-1");

    let rollup_hits = cat
        .prune_files(&PruneQuery::new("t1", 1_000, 5_000).with_resolution(Resolution::FiveMin))
        .await
        .unwrap();
    assert_eq!(rollup_hits.len(), 1);
    assert_eq!(rollup_hits[0].file_id, "rollup-1");

    // Inverted range yields empty result.
    assert!(
        cat.prune_files(&PruneQuery::new("t1", 3_000, 1_000))
            .await
            .unwrap()
            .is_empty()
    );
}

async fn run_compaction_cas_race_suite(store: Arc<dyn ObjectStore>) {
    let seed = ObjectStoreCatalog::new(Arc::clone(&store), fast_config(10)).unwrap();
    seed.register_l0(vec![
        descriptor("a", "t1", 0, 1_000, 2_000, &["up"]),
        descriptor("b", "t1", 0, 1_500, 2_500, &["up"]),
        descriptor("c", "t1", 0, 3_000, 4_000, &["cpu"]),
        descriptor("d", "t1", 0, 3_500, 4_500, &["cpu"]),
    ])
    .await
    .unwrap();

    // Two compactors race on overlapping inputs ["a", "b"]; one must succeed and one must fail
    // with Conflict. A third compactor compacts disjoint ["c", "d"] concurrently and must succeed.
    let c1_store = Arc::clone(&store);
    let c2_store = Arc::clone(&store);
    let c3_store = Arc::clone(&store);

    let h1 = tokio::spawn(async move {
        let cat = ObjectStoreCatalog::new(c1_store, fast_config(10)).unwrap();
        cat.commit_compaction(CompactionCommit {
            expected_active_inputs: vec!["a".to_owned(), "b".to_owned()],
            new_outputs: vec![descriptor("l1-ab-1", "t1", 1, 1_000, 2_500, &["up"])],
            retired_at_ms: 10_000,
        })
        .await
    });
    let h2 = tokio::spawn(async move {
        let cat = ObjectStoreCatalog::new(c2_store, fast_config(10)).unwrap();
        cat.commit_compaction(CompactionCommit {
            expected_active_inputs: vec!["a".to_owned(), "b".to_owned()],
            new_outputs: vec![descriptor("l1-ab-2", "t1", 1, 1_000, 2_500, &["up"])],
            retired_at_ms: 10_000,
        })
        .await
    });
    let h3 = tokio::spawn(async move {
        let cat = ObjectStoreCatalog::new(c3_store, fast_config(10)).unwrap();
        cat.commit_compaction(CompactionCommit {
            expected_active_inputs: vec!["c".to_owned(), "d".to_owned()],
            new_outputs: vec![descriptor("l1-cd", "t1", 1, 3_000, 4_500, &["cpu"])],
            retired_at_ms: 10_000,
        })
        .await
    });

    let r1 = h1.await.unwrap();
    let r2 = h2.await.unwrap();
    let r3 = h3.await.unwrap();

    assert!(r3.is_ok(), "disjoint compaction must succeed, got {r3:?}");
    match (&r1, &r2) {
        (Ok(_), Err(CatalogError::Conflict { missing_or_retired }))
        | (Err(CatalogError::Conflict { missing_or_retired }), Ok(_)) => {
            assert_eq!(missing_or_retired.len(), 2);
        }
        other => panic!("expected exactly one winner and one Conflict, got {other:?}"),
    }

    assert_eq!(seed.refresh().await.unwrap(), 3);
    let active = seed
        .prune_files(&PruneQuery::new("t1", 0, 10_000))
        .await
        .unwrap();
    assert_eq!(active.len(), 2);
    assert!(active.iter().all(|f| f.level == 1));

    let retired = seed.retired_files().await.unwrap();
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
    let cat = ObjectStoreCatalog::new(store, fast_config(10)).unwrap();

    for names in [vec!["up", "cpu", "a"], vec!["cpu", "cpu"]] {
        let mut desc = descriptor("bad", "t1", 0, 1_000, 2_000, &[]);
        desc.metric_names = names.into_iter().map(str::to_owned).collect();
        let err = cat.register_l0(vec![desc]).await.unwrap_err();
        assert!(
            matches!(err, CatalogError::InvalidInput(_)),
            "expected InvalidInput, got {err:?}"
        );
    }
}

#[tokio::test]
async fn checkpoint_reload_with_encoded_prefix() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut cfg = fast_config(4);
    cfg.prefix = "team~a/catalog".to_owned();
    let writer = ObjectStoreCatalog::new(Arc::clone(&store), cfg.clone()).unwrap();

    for i in 1..=5u64 {
        writer
            .register_l0(vec![descriptor(
                &format!("f-{i}"),
                "team~a",
                0,
                (i as i64) * 100,
                (i as i64) * 100 + 50,
                &["up"],
            )])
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

    let reader = ObjectStoreCatalog::new(store, cfg).unwrap();
    assert_eq!(reader.refresh().await.unwrap(), 5);
    let files = reader
        .prune_files(&PruneQuery::new("team~a", 0, 10_000))
        .await
        .unwrap();
    assert_eq!(files.len(), 5);
}

#[tokio::test]
async fn retired_files_cannot_be_resurrected_or_reused_as_outputs() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let cat = ObjectStoreCatalog::new(store, fast_config(10)).unwrap();

    cat.register_l0(vec![descriptor("a", "t1", 0, 1_000, 2_000, &["up"])])
        .await
        .unwrap();
    cat.commit_compaction(CompactionCommit {
        expected_active_inputs: vec!["a".to_owned()],
        new_outputs: vec![descriptor("l1", "t1", 1, 1_000, 2_000, &["up"])],
        retired_at_ms: 5_000,
    })
    .await
    .unwrap();

    // A late blind-append retry of `a` must not bring `a` back or remove its tombstone.
    cat.register_l0(vec![descriptor("a", "t1", 0, 1_000, 2_000, &["up"])])
        .await
        .unwrap();
    assert_eq!(cat.refresh().await.unwrap(), 3);
    let active = cat
        .prune_files(&PruneQuery::new("t1", 0, 10_000))
        .await
        .unwrap();
    let active_ids: Vec<&str> = active.iter().map(|f| f.file_id.as_str()).collect();
    assert_eq!(active_ids, vec!["l1"]);
    let retired = cat.retired_files().await.unwrap();
    assert_eq!(retired.len(), 1);
    assert_eq!(retired[0].file_id, "a");

    // Reusing a retired file ID as a compaction output is also rejected.
    let err = cat
        .commit_compaction(CompactionCommit {
            expected_active_inputs: vec!["l1".to_owned()],
            new_outputs: vec![descriptor("a", "t1", 2, 1_000, 2_000, &["up"])],
            retired_at_ms: 6_000,
        })
        .await
        .unwrap_err();
    assert!(
        matches!(err, CatalogError::InvalidInput(_)),
        "expected InvalidInput, got {err:?}"
    );
}

#[tokio::test]
async fn compaction_rejects_mixed_tenant_or_resolution() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let cat = ObjectStoreCatalog::new(store, fast_config(10)).unwrap();

    let mut t1_5m = descriptor("t1-5m", "t1", 0, 1_000, 2_000, &["up"]);
    t1_5m.resolution = Resolution::FiveMin;
    cat.register_l0(vec![
        descriptor("t1-a", "t1", 0, 1_000, 2_000, &["up"]),
        descriptor("t2-a", "t2", 0, 1_000, 2_000, &["up"]),
        t1_5m,
    ])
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
        let err = cat
            .commit_compaction(CompactionCommit {
                expected_active_inputs: inputs.into_iter().map(str::to_owned).collect(),
                new_outputs: vec![output],
                retired_at_ms: 5_000,
            })
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::InvalidInput(_)),
            "expected InvalidInput, got {err:?}"
        );
    }

    // All original inputs remain active.
    assert_eq!(cat.refresh().await.unwrap(), 1);
    assert_eq!(cat.retired_files().await.unwrap().len(), 0);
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
}

#[derive(Default, Debug)]
struct Faults {
    /// When true, `PutMode::Create` writes to `.commit.json` persist to `inner` and then return
    /// `AlreadyExists`, simulating an `object_store` retry after a 5xx on a persisted write.
    persist_then_already_exists_commits: bool,
    /// Optional object path omitted from `list` / `list_with_offset` results.
    hidden_list_path: Option<String>,
    /// Optional countdown of listing calls during which `hidden_list_path` stays hidden.
    hidden_list_calls: Option<usize>,
    /// Optional path prefix for which `put_opts` fails with a generic store error.
    fail_put_prefix: Option<String>,
    /// One-shot gate pausing the next `list` / `list_with_offset` before listing the inner store.
    gate_list_once: Option<Gate>,
    /// One-shot gate capturing the inner listing first and pausing before yielding it, simulating
    /// a listing that raced ahead of a newer commit.
    capture_then_gate_list_once: Option<Gate>,
    /// One-shot gate pausing the next `put_opts` for an exact object path before writing.
    gate_put_path_once: Option<(String, Gate)>,
}

#[derive(Debug)]
struct FaultStore {
    inner: Arc<dyn ObjectStore>,
    faults: Mutex<Faults>,
    commit_get_calls: AtomicU64,
    list_calls: AtomicUsize,
}

impl FaultStore {
    fn new(inner: Arc<dyn ObjectStore>, faults: Faults) -> Self {
        Self {
            inner,
            faults: Mutex::new(faults),
            commit_get_calls: AtomicU64::new(0),
            list_calls: AtomicUsize::new(0),
        }
    }

    fn take_list_gates(&self) -> (Option<Gate>, Option<Gate>) {
        let mut f = self.faults.lock().unwrap();
        (
            f.gate_list_once.take(),
            f.capture_then_gate_list_once.take(),
        )
    }

    fn take_put_gate(&self, path: &ObjectPath) -> Option<Gate> {
        let mut f = self.faults.lock().unwrap();
        let matches = f
            .gate_put_path_once
            .as_ref()
            .is_some_and(|(p, _)| p.as_str() == path.as_ref());
        if matches {
            f.gate_put_path_once.take().map(|(_, g)| g)
        } else {
            None
        }
    }

    fn wrap_list(
        &self,
        inner_stream: BoxStream<'static, object_store::Result<ObjectMeta>>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        let hidden = self.take_hidden_path();
        let (before_gate, capture_gate) = self.take_list_gates();
        let filtered = inner_stream
            .filter(move |item| {
                let keep = match (item, &hidden) {
                    (Ok(meta), Some(h)) => meta.location.as_ref() != h.as_str(),
                    _ => true,
                };
                future::ready(keep)
            })
            .boxed();
        if let Some(gate) = capture_gate {
            return stream::once(async move {
                let items: Vec<_> = filtered.collect().await;
                gate.entered.notify_one();
                gate.release.notified().await;
                stream::iter(items)
            })
            .flatten()
            .boxed();
        }
        if let Some(gate) = before_gate {
            return stream::once(async move {
                gate.entered.notify_one();
                gate.release.notified().await;
                filtered
            })
            .flatten()
            .boxed();
        }
        filtered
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
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        let (fail_put, fake_exists) = {
            let f = self.faults.lock().unwrap();
            let fail = f
                .fail_put_prefix
                .as_deref()
                .is_some_and(|p| location.as_ref().starts_with(p));
            let exists = matches!(opts.mode, PutMode::Create)
                && location.as_ref().ends_with(".commit.json")
                && f.persist_then_already_exists_commits;
            (fail, exists)
        };
        if fail_put {
            return Err(object_store::Error::Generic {
                store: "FaultStore",
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "injected put failure",
                )),
            });
        }
        let res = self.inner.put_opts(location, payload, opts).await?;
        if fake_exists {
            return Err(object_store::Error::AlreadyExists {
                path: location.to_string(),
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    "injected already exists after persist",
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
        if location.as_ref().ends_with(".commit.json") {
            self.commit_get_calls.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.get_opts(location, options).await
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
        self.wrap_list(self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&ObjectPath>,
        offset: &ObjectPath,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.wrap_list(self.inner.list_with_offset(prefix, offset))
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
async fn already_exists_after_own_write_persisted_succeeds() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let store: Arc<dyn ObjectStore> = Arc::new(FaultStore::new(
        Arc::clone(&inner),
        Faults {
            persist_then_already_exists_commits: true,
            ..Faults::default()
        },
    ));
    let cat = ObjectStoreCatalog::new(store, fast_config(10)).unwrap();

    // `register_l0` sees its own `commit_id` at version 1 and does not append a duplicate commit 2.
    let v1 = cat
        .register_l0(vec![descriptor("a", "t1", 0, 1_000, 2_000, &["up"])])
        .await
        .unwrap();
    assert_eq!(v1, 1);

    // `commit_compaction` sees its own `commit_id` at version 2 instead of returning Conflict.
    let v2 = cat
        .commit_compaction(CompactionCommit {
            expected_active_inputs: vec!["a".to_owned()],
            new_outputs: vec![descriptor("l1", "t1", 1, 1_000, 2_000, &["up"])],
            retired_at_ms: 5_000,
        })
        .await
        .unwrap();
    assert_eq!(v2, 2);

    let reader = ObjectStoreCatalog::new(inner, fast_config(10)).unwrap();
    assert_eq!(reader.refresh().await.unwrap(), 2);
    let active = reader
        .prune_files(&PruneQuery::new("t1", 0, 10_000))
        .await
        .unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].file_id, "l1");
}

#[tokio::test]
async fn sync_stops_at_missing_commit_and_recovers() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalog::new(Arc::clone(&inner), fast_config(10)).unwrap();
    writer
        .register_l0(vec![descriptor("f1", "t1", 0, 100, 200, &["up"])])
        .await
        .unwrap();

    let faulty = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let reader =
        ObjectStoreCatalog::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, fast_config(10))
            .unwrap();
    assert_eq!(reader.refresh().await.unwrap(), 1);

    writer
        .register_l0(vec![descriptor("f2", "t1", 0, 200, 300, &["up"])])
        .await
        .unwrap();
    writer
        .register_l0(vec![descriptor("f3", "t1", 0, 300, 400, &["up"])])
        .await
        .unwrap();

    // Hide commit 2 persistently so both the initial list and re-list see [3] after version 1.
    let commit_2 = "v1/catalog/commits/00000000000000000002.commit.json".to_owned();
    faulty.faults.lock().unwrap().hidden_list_path = Some(commit_2.clone());
    let err = reader.refresh().await.unwrap_err();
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
    assert_eq!(reader.refresh().await.unwrap(), 3);
    let ids: Vec<String> = reader
        .prune_files(&PruneQuery::new("t1", 0, 1_000))
        .await
        .unwrap()
        .into_iter()
        .map(|f| f.file_id)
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
    let transient_reader = ObjectStoreCatalog::new(transient, fast_config(10)).unwrap();
    assert_eq!(transient_reader.refresh().await.unwrap(), 3);
}

#[tokio::test]
async fn sync_reloads_newer_checkpoint_when_commits_pruned() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalog::new(Arc::clone(&store), fast_config(4)).unwrap();
    let reader = ObjectStoreCatalog::new(Arc::clone(&store), fast_config(4)).unwrap();

    writer
        .register_l0(vec![descriptor("f1", "t1", 0, 100, 150, &["up"])])
        .await
        .unwrap();
    assert_eq!(reader.refresh().await.unwrap(), 1);

    for i in 2..=5u64 {
        writer
            .register_l0(vec![descriptor(
                &format!("f{i}"),
                "t1",
                0,
                (i as i64) * 100,
                (i as i64) * 100 + 50,
                &["up"],
            )])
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

    assert_eq!(reader.refresh().await.unwrap(), 5);
    assert_eq!(
        reader
            .prune_files(&PruneQuery::new("t1", 0, 10_000))
            .await
            .unwrap()
            .len(),
        5
    );
}

#[tokio::test]
async fn automatic_checkpoint_failure_is_counted_without_failing_commit() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let store: Arc<dyn ObjectStore> = Arc::new(FaultStore::new(
        inner,
        Faults {
            fail_put_prefix: Some("v1/catalog/checkpoints/".to_owned()),
            ..Faults::default()
        },
    ));
    let cat = ObjectStoreCatalog::new(store, fast_config(1)).unwrap();

    assert_eq!(cat.checkpoint_failures(), 0);
    let v1 = cat
        .register_l0(vec![descriptor("f1", "t1", 0, 100, 200, &["up"])])
        .await
        .unwrap();
    assert_eq!(v1, 1);
    assert_eq!(cat.checkpoint_failures(), 0);

    let v2 = cat
        .commit_compaction(CompactionCommit {
            expected_active_inputs: vec!["f1".to_owned()],
            new_outputs: vec![descriptor("l1", "t1", 1, 100, 200, &["up"])],
            retired_at_ms: 5_000,
        })
        .await
        .unwrap();
    assert_eq!(v2, 2);
    assert_eq!(cat.checkpoint_failures(), 1);
}

#[tokio::test]
async fn register_l0_skips_checkpoints_and_compaction_checkpoints_on_version_delta() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let ingester_store = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let ingester = ObjectStoreCatalog::new(
        Arc::clone(&ingester_store) as Arc<dyn ObjectStore>,
        fast_config(4),
    )
    .unwrap();
    let compactor_a = ObjectStoreCatalog::new(Arc::clone(&inner), fast_config(4)).unwrap();
    let compactor_b = ObjectStoreCatalog::new(Arc::clone(&inner), fast_config(4)).unwrap();

    // Warm compactor_b before any checkpoint exists so its local `last_checkpoint_version` stays 0.
    ingester
        .register_l0(vec![descriptor("f1", "t1", 0, 100, 150, &["up"])])
        .await
        .unwrap();
    assert_eq!(compactor_b.refresh().await.unwrap(), 1);

    // Commits 2..=4 reach the interval of 4, yet `register_l0` stays blind-append with zero commit
    // GETs and writes no checkpoint.
    for i in 2..=4u64 {
        ingester
            .register_l0(vec![descriptor(
                &format!("f{i}"),
                "t1",
                0,
                (i as i64) * 100,
                (i as i64) * 100 + 50,
                &["up"],
            )])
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
        .commit_compaction(CompactionCommit {
            expected_active_inputs: vec!["f1".to_owned(), "f2".to_owned()],
            new_outputs: vec![descriptor("l1-a", "t1", 1, 100, 250, &["up"])],
            retired_at_ms: 5_000,
        })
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

    // Warm compactor_b commits version 6 (6 - 5 < 4): re-reading `_last_checkpoint` suppresses a
    // duplicate checkpoint at version 6.
    let v6 = compactor_b
        .commit_compaction(CompactionCommit {
            expected_active_inputs: vec!["f3".to_owned()],
            new_outputs: vec![descriptor("l1-b", "t1", 1, 300, 350, &["up"])],
            retired_at_ms: 6_000,
        })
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
            .register_l0(vec![descriptor(
                &format!("f{i}"),
                "t1",
                0,
                (i as i64) * 100,
                (i as i64) * 100 + 50,
                &["up"],
            )])
            .await
            .unwrap();
    }
    let v9 = compactor_b
        .commit_compaction(CompactionCommit {
            expected_active_inputs: vec!["f4".to_owned()],
            new_outputs: vec![descriptor("l1-c", "t1", 1, 400, 450, &["up"])],
            retired_at_ms: 9_000,
        })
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

#[tokio::test]
async fn concurrent_refreshes_coalesce_into_one_listing() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalog::new(Arc::clone(&inner), fast_config(10)).unwrap();
    writer
        .register_l0(vec![descriptor("f1", "t1", 0, 100, 200, &["up"])])
        .await
        .unwrap();

    let faulty = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let reader = Arc::new(
        ObjectStoreCatalog::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, fast_config(10))
            .unwrap(),
    );
    assert_eq!(reader.refresh().await.unwrap(), 1);

    writer
        .register_l0(vec![descriptor("f2", "t1", 0, 200, 300, &["up"])])
        .await
        .unwrap();

    let (gate, entered, release) = Gate::new();
    faulty.faults.lock().unwrap().gate_list_once = Some(gate);
    faulty.list_calls.store(0, Ordering::SeqCst);

    let mut handles = Vec::new();
    for _ in 0..8 {
        let cat = Arc::clone(&reader);
        handles.push(tokio::spawn(async move { cat.refresh().await }));
    }

    entered.notified().await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(faulty.list_calls.load(Ordering::SeqCst), 1);

    release.notify_one();
    for h in handles {
        assert_eq!(h.await.unwrap().unwrap(), 2);
    }
    assert_eq!(faulty.list_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cancelled_refresh_releases_leadership_for_waiter() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalog::new(Arc::clone(&inner), fast_config(10)).unwrap();
    writer
        .register_l0(vec![descriptor("f1", "t1", 0, 100, 200, &["up"])])
        .await
        .unwrap();

    let faulty = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let reader = Arc::new(
        ObjectStoreCatalog::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, fast_config(10))
            .unwrap(),
    );
    assert_eq!(reader.refresh().await.unwrap(), 1);

    writer
        .register_l0(vec![descriptor("f2", "t1", 0, 200, 300, &["up"])])
        .await
        .unwrap();

    let (gate, entered, _release) = Gate::new();
    faulty.faults.lock().unwrap().gate_list_once = Some(gate);

    let r1 = {
        let cat = Arc::clone(&reader);
        tokio::spawn(async move { cat.refresh().await })
    };
    entered.notified().await;

    let r2 = {
        let cat = Arc::clone(&reader);
        tokio::spawn(async move { cat.refresh().await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;

    r1.abort();
    assert_eq!(r2.await.unwrap().unwrap(), 2);
}

#[tokio::test]
async fn failed_refresh_releases_leadership_for_waiter() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalog::new(Arc::clone(&inner), fast_config(10)).unwrap();
    writer
        .register_l0(vec![descriptor("f1", "t1", 0, 100, 200, &["up"])])
        .await
        .unwrap();

    let faulty = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let reader = Arc::new(
        ObjectStoreCatalog::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, fast_config(10))
            .unwrap(),
    );
    assert_eq!(reader.refresh().await.unwrap(), 1);

    writer
        .register_l0(vec![descriptor("f2", "t1", 0, 200, 300, &["up"])])
        .await
        .unwrap();
    writer
        .register_l0(vec![descriptor("f3", "t1", 0, 300, 400, &["up"])])
        .await
        .unwrap();

    // Hide commit 2 from the leader's initial listing and its one gap re-list so the leader fails,
    // then let the waiting caller retry and advance the snapshot to version 3.
    let (gate, entered, release) = Gate::new();
    {
        let mut f = faulty.faults.lock().unwrap();
        f.hidden_list_path = Some("v1/catalog/commits/00000000000000000002.commit.json".to_owned());
        f.hidden_list_calls = Some(2);
        f.gate_list_once = Some(gate);
    }

    let leader = {
        let cat = Arc::clone(&reader);
        tokio::spawn(async move { cat.refresh().await })
    };
    entered.notified().await;

    let waiter = {
        let cat = Arc::clone(&reader);
        tokio::spawn(async move { cat.refresh().await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    release.notify_one();

    let err = leader.await.unwrap().unwrap_err();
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
    assert_eq!(waiter.await.unwrap().unwrap(), 3);
}

#[tokio::test]
async fn compaction_retry_does_not_join_stale_in_flight_refresh() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let external = ObjectStoreCatalog::new(Arc::clone(&inner), fast_config(10)).unwrap();
    external
        .register_l0(vec![
            descriptor("a", "t1", 0, 100, 200, &["up"]),
            descriptor("b", "t1", 0, 200, 300, &["up"]),
            descriptor("c", "t1", 0, 300, 400, &["cpu"]),
            descriptor("d", "t1", 0, 400, 500, &["cpu"]),
        ])
        .await
        .unwrap();

    let faulty = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    // Allow only 2 attempts (initial try + 1 retry) so reusing the stale in-flight refresh would
    // hit AlreadyExists on version 2 again and fail with RetriesExhausted.
    let mut cfg = fast_config(10);
    cfg.max_commit_retries = 2;
    let catalog = Arc::new(
        ObjectStoreCatalog::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, cfg).unwrap(),
    );
    assert_eq!(catalog.refresh().await.unwrap(), 1);

    let (put_gate, put_entered, put_release) = Gate::new();
    faulty.faults.lock().unwrap().gate_put_path_once = Some((
        "v1/catalog/commits/00000000000000000002.commit.json".to_owned(),
        put_gate,
    ));

    let compact_task = {
        let cat = Arc::clone(&catalog);
        tokio::spawn(async move {
            cat.commit_compaction(CompactionCommit {
                expected_active_inputs: vec!["a".to_owned(), "b".to_owned()],
                new_outputs: vec![descriptor("l1-ab", "t1", 1, 100, 300, &["up"])],
                retired_at_ms: 5_000,
            })
            .await
        })
    };
    put_entered.notified().await;

    // Start a refresh that lists stale version 1 and pauses before returning.
    let (list_gate, list_entered, list_release) = Gate::new();
    faulty.faults.lock().unwrap().capture_then_gate_list_once = Some(list_gate);
    let stale_refresh = {
        let cat = Arc::clone(&catalog);
        tokio::spawn(async move { cat.refresh().await })
    };
    list_entered.notified().await;

    // Land a disjoint compaction at version 2 after the stale refresh already listed version 1.
    assert_eq!(
        external
            .commit_compaction(CompactionCommit {
                expected_active_inputs: vec!["c".to_owned(), "d".to_owned()],
                new_outputs: vec![descriptor("l1-cd", "t1", 1, 300, 500, &["cpu"])],
                retired_at_ms: 5_000,
            })
            .await
            .unwrap(),
        2
    );

    // Let commit_compaction observe AlreadyExists on version 2 and wait behind the stale refresh.
    put_release.notify_one();
    tokio::time::sleep(Duration::from_millis(25)).await;
    list_release.notify_one();

    assert_eq!(stale_refresh.await.unwrap().unwrap(), 1);
    assert_eq!(compact_task.await.unwrap().unwrap(), 3);
}

#[tokio::test]
async fn prune_and_retired_read_cached_snapshot_without_listing() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalog::new(Arc::clone(&inner), fast_config(10)).unwrap();
    writer
        .register_l0(vec![descriptor("f1", "t1", 0, 100, 200, &["up"])])
        .await
        .unwrap();

    let faulty = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let reader =
        ObjectStoreCatalog::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, fast_config(10))
            .unwrap();

    // Before the first refresh, reads return the empty cached snapshot with zero listings.
    assert!(
        reader
            .prune_files(&PruneQuery::new("t1", 0, 1_000))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(reader.retired_files().await.unwrap().is_empty());
    assert_eq!(faulty.list_calls.load(Ordering::SeqCst), 0);

    assert_eq!(reader.refresh().await.unwrap(), 1);
    writer
        .commit_compaction(CompactionCommit {
            expected_active_inputs: vec!["f1".to_owned()],
            new_outputs: vec![descriptor("l1", "t1", 1, 100, 200, &["up"])],
            retired_at_ms: 5_000,
        })
        .await
        .unwrap();

    faulty.list_calls.store(0, Ordering::SeqCst);
    for _ in 0..5 {
        let active = reader
            .prune_files(&PruneQuery::new("t1", 0, 1_000))
            .await
            .unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].file_id, "f1");
        assert!(reader.retired_files().await.unwrap().is_empty());
    }
    assert_eq!(faulty.list_calls.load(Ordering::SeqCst), 0);

    assert_eq!(reader.refresh().await.unwrap(), 2);
    assert_eq!(faulty.list_calls.load(Ordering::SeqCst), 1);
    let active = reader
        .prune_files(&PruneQuery::new("t1", 0, 1_000))
        .await
        .unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].file_id, "l1");
    assert_eq!(reader.retired_files().await.unwrap().len(), 1);
    assert_eq!(faulty.list_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn prune_files_does_not_block_during_in_flight_refresh() {
    let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = ObjectStoreCatalog::new(Arc::clone(&inner), fast_config(10)).unwrap();
    writer
        .register_l0(vec![descriptor("f1", "t1", 0, 100, 200, &["up"])])
        .await
        .unwrap();

    let faulty = Arc::new(FaultStore::new(Arc::clone(&inner), Faults::default()));
    let reader = Arc::new(
        ObjectStoreCatalog::new(Arc::clone(&faulty) as Arc<dyn ObjectStore>, fast_config(10))
            .unwrap(),
    );
    assert_eq!(reader.refresh().await.unwrap(), 1);

    writer
        .register_l0(vec![descriptor("f2", "t1", 0, 200, 300, &["up"])])
        .await
        .unwrap();

    let (gate, entered, release) = Gate::new();
    faulty.faults.lock().unwrap().gate_list_once = Some(gate);

    let refresh_task = {
        let cat = Arc::clone(&reader);
        tokio::spawn(async move { cat.refresh().await })
    };
    entered.notified().await;

    let cached = tokio::time::timeout(
        Duration::from_secs(1),
        reader.prune_files(&PruneQuery::new("t1", 0, 1_000)),
    )
    .await
    .expect("prune_files must not wait on in-flight refresh I/O")
    .unwrap();
    assert_eq!(cached.len(), 1);
    assert_eq!(cached[0].file_id, "f1");

    release.notify_one();
    assert_eq!(refresh_task.await.unwrap().unwrap(), 2);

    let updated = reader
        .prune_files(&PruneQuery::new("t1", 0, 1_000))
        .await
        .unwrap();
    assert_eq!(updated.len(), 2);
}
