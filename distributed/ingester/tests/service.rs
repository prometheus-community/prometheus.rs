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

//! The background loop of `prom-ingester`, on Tokio's paused clock.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Series, TempDir, rw2_body};
use prometheus_ingest::RW2_CONTENT_TYPE;
use prometheus_ingester::{Error, Ingester, IngesterConfig, run_ingester_cut};
use prometheus_storage::{Limits, TenantLimits};
use prometheus_vortex::TEMP_FILE_PREFIX;

const UP: &[(&str, &str)] = &[("__name__", "up"), ("job", "api")];
/// Samples per memory segment of a `MemTable`, and per table in [`one_segment_tables`].
const SEGMENT: usize = 1024;
/// The name of the first part a fresh data directory gets.
const FIRST_PART: &str = "00000000000000000000.vortex";

fn try_push(ingester: &Ingester, from_ts: i64, count: usize) -> prometheus_ingester::Result<u64> {
    let samples: Vec<_> = (0..count as i64).map(|i| (from_ts + i, 1.0)).collect();
    let body = rw2_body(&[Series {
        labels: UP,
        samples: &samples,
    }]);
    ingester
        .push_rw2("team-a", RW2_CONTENT_TYPE, ["snappy"], &body)
        .map(|w| w.written_samples)
}

fn push(ingester: &Ingester, ts: i64) {
    try_push(ingester, ts, 1).unwrap();
}

/// Tables are sealed by size after one segment, which asks for an early flush.
fn one_segment_tables(config: &mut IngesterConfig) {
    let per_tenant = Limits::new(64 << 20, SEGMENT, 1 << 20);
    config.limits = TenantLimits::new(128 << 20, 10, per_tenant);
}

/// Makes writing the first part of `team-a` fail, because a directory is where it goes. Later
/// parts get other numbers and succeed.
fn block_first_part(dir: &TempDir) {
    std::fs::create_dir_all(dir.path().join("parts/team-a").join(FIRST_PART)).unwrap();
}

/// Makes writing every part of `team-a` fail, because a file is where its directory goes.
fn block_all_parts(dir: &TempDir) {
    std::fs::write(dir.path().join("parts/team-a"), b"").unwrap();
}

/// Lets the loop and the ingester's runtime run for `duration` of real time, without advancing
/// the paused clock. See [`wait_for_parts`].
async fn run_for(duration: Duration) {
    let until = std::time::Instant::now() + duration;
    while std::time::Instant::now() < until {
        tokio::task::yield_now().await;
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Lets the loop run until the write of the first part of `team-a` has failed: its sequence
/// number is taken, and the temporary file the write left is gone. Then lets the loop see the
/// failure, which takes no I/O.
async fn wait_for_failed_first_part(dir: &TempDir) {
    let tenant_dir = dir.path().join("parts/team-a");
    let failed = || {
        dir.path().join("next_seq").exists()
            && std::fs::read_dir(&tenant_dir).unwrap().all(|entry| {
                let name = entry.unwrap().file_name();
                !name.to_string_lossy().starts_with(TEMP_FILE_PREFIX)
            })
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !failed() {
        assert!(
            std::time::Instant::now() < deadline,
            "the write never failed"
        );
        tokio::task::yield_now().await;
        std::thread::sleep(Duration::from_millis(1));
    }
    run_for(Duration::from_millis(100)).await;
}

/// Lets the loop run until it waits on its timer again. Parts are written on the ingester's own
/// runtime, whose file I/O the paused clock does not track, so poll for the expected result
/// against the real clock instead of advancing once.
///
/// `tokio::time::sleep` would advance the paused clock to the next tick and start more cuts, so
/// this yields to the loop and then sleeps the thread, which does not hold up the writes on the
/// ingester's runtime. Parts are listed only once they are written and counted.
async fn wait_for_parts(ingester: &Ingester, parts: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while std::time::Instant::now() < deadline {
        if ingester.list_parts().unwrap().len() >= parts {
            assert!(ingester.local_bytes() > 0);
            return;
        }
        tokio::task::yield_now().await;
        std::thread::sleep(Duration::from_millis(1));
    }
    panic!("expected {parts} parts");
}

#[tokio::test(start_paused = true)]
async fn cuts_on_every_interval_and_on_shutdown() {
    let dir = TempDir::new("service");
    let mut config = IngesterConfig::new(dir.path());
    config.part_interval = Duration::from_secs(10);
    let ingester = Arc::new(Ingester::open(config).unwrap());

    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(run_ingester_cut(Arc::clone(&ingester), async {
        let _ = stopped.await;
    }));

    push(&ingester, 1_000);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(
        ingester.list_parts().unwrap().is_empty(),
        "no cut before the first interval"
    );

    tokio::time::sleep(Duration::from_secs(6)).await;
    wait_for_parts(&ingester, 1).await;

    // Shutting down cuts what was committed since, without waiting for the interval.
    push(&ingester, 2_000);
    stop.send(()).unwrap();
    let last = task.await.unwrap().unwrap();
    assert_eq!(last.parts, 1);
    assert_eq!(ingester.list_parts().unwrap().len(), 2);

    // Writes after shutdown fail with a status that senders retry elsewhere.
    let err = try_push(&ingester, 3_000, 1).unwrap_err();
    assert!(matches!(err, Error::Closed), "{err}");
    assert_eq!(err.http_status_code(), 503);
}

#[tokio::test(start_paused = true)]
async fn the_last_cut_is_retried_after_it_fails() {
    let dir = TempDir::new("service-retry");
    let ingester = Arc::new(Ingester::open(IngesterConfig::new(dir.path())).unwrap());
    block_first_part(&dir);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(run_ingester_cut(Arc::clone(&ingester), async {
        let _ = stopped.await;
    }));

    push(&ingester, 1_000);
    let started = tokio::time::Instant::now();
    stop.send(()).unwrap();
    let last = task.await.unwrap().unwrap();
    assert_eq!((last.parts, last.samples), (1, 1));
    assert!(started.elapsed() >= Duration::from_secs(1), "no retry");
    let parts = ingester.list_parts().unwrap();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].seq, 1, "the retry writes a new part");
}

#[tokio::test(start_paused = true)]
async fn the_last_cut_gives_up_after_three_attempts() {
    let dir = TempDir::new("service-give-up");
    let ingester = Arc::new(Ingester::open(IngesterConfig::new(dir.path())).unwrap());
    block_all_parts(&dir);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(run_ingester_cut(Arc::clone(&ingester), async {
        let _ = stopped.await;
    }));

    push(&ingester, 1_000);
    let started = tokio::time::Instant::now();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap_err();
    // Three attempts, a second apart.
    assert_eq!(started.elapsed(), Duration::from_secs(2));
    assert!(ingester.list_parts().unwrap().is_empty());
    assert!(
        ingester.memory_bytes() > 0,
        "the samples are still in memory"
    );
}

#[tokio::test(start_paused = true)]
async fn a_failed_cut_stops_early_flushes_until_the_next_tick() {
    let dir = TempDir::new("service-no-early");
    let mut config = IngesterConfig::new(dir.path());
    config.part_interval = Duration::from_secs(10);
    one_segment_tables(&mut config);
    let ingester = Arc::new(Ingester::open(config).unwrap());
    block_first_part(&dir);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(run_ingester_cut(Arc::clone(&ingester), async {
        let _ = stopped.await;
    }));

    // A full table asks for an early flush, which fails.
    try_push(&ingester, 0, SEGMENT).unwrap();
    wait_for_failed_first_part(&dir).await;
    assert!(ingester.list_parts().unwrap().is_empty());
    // Another one would succeed, but is not tried before the next tick, so that a broken disk is
    // not retried on every write.
    try_push(&ingester, 10_000, SEGMENT).unwrap();
    run_for(Duration::from_millis(300)).await;
    assert!(
        ingester.list_parts().unwrap().is_empty(),
        "flushed early after a failure"
    );

    tokio::time::sleep(Duration::from_secs(10)).await;
    wait_for_parts(&ingester, 2).await;

    // The tick succeeded, so full tables are flushed early again.
    try_push(&ingester, 20_000, SEGMENT).unwrap();
    wait_for_parts(&ingester, 3).await;
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
