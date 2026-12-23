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

//! Memory limits, early flushes, concurrency, and exclusive use of the data directory.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Series, TempDir, rw2_body};
use prometheus_ingest::RW2_CONTENT_TYPE;
use prometheus_ingester::{Error, Ingester, IngesterConfig, run_ingester_cut};
use prometheus_storage::{Limits, TenantLimits};

const UP: &[(&str, &str)] = &[("__name__", "up"), ("job", "api")];

/// Samples per memory segment of a `MemTable`, the unit in which sample memory is reserved.
const SEGMENT: usize = 1024;
/// Bytes reserved per segment: 20 bytes per sample plus a fixed overhead.
const SEGMENT_BYTES: usize = SEGMENT * 20 + 256;

fn push(ingester: &Ingester, from_ts: i64, count: usize) -> prometheus_ingester::Result<u64> {
    let samples: Vec<_> = (0..count as i64).map(|i| (from_ts + i, i as f64)).collect();
    let body = rw2_body(&[Series {
        labels: UP,
        samples: &samples,
    }]);
    ingester
        .push_rw2("team-a", RW2_CONTENT_TYPE, ["snappy"], &body)
        .map(|w| w.written_samples)
}

/// One segment per table, and room for two tables of samples.
fn tiny(dir: &TempDir) -> IngesterConfig {
    let mut config = IngesterConfig::new(dir.path());
    let per_tenant = Limits::new(2 * SEGMENT_BYTES, SEGMENT, 1 << 20);
    config.limits = TenantLimits::new(64 << 20, 10, per_tenant);
    config
}

#[tokio::test]
async fn full_memory_returns_429_until_flushed() {
    let dir = TempDir::new("mem-full");
    let ingester = Ingester::open(tiny(&dir)).unwrap();

    // Each push fills one table, which is sealed by size.
    push(&ingester, 0, SEGMENT).unwrap();
    push(&ingester, 10_000, SEGMENT).unwrap();
    let err = push(&ingester, 20_000, SEGMENT).unwrap_err();
    assert!(
        matches!(err, Error::Storage(prometheus_storage::Error::SamplesFull)),
        "{err}"
    );
    assert_eq!(err.http_status_code(), 429);

    // Writing the sealed tables frees their memory, without cutting a new part from nothing.
    let report = ingester.flush_sealed().await.unwrap();
    assert_eq!((report.parts, report.samples), (2, 2 * SEGMENT as u64));
    push(&ingester, 20_000, SEGMENT).unwrap();
}

#[tokio::test]
async fn request_larger_than_a_table_returns_413() {
    let dir = TempDir::new("too-large");
    let ingester = Ingester::open(tiny(&dir)).unwrap();
    let err = push(&ingester, 0, SEGMENT + 1).unwrap_err();
    assert!(
        matches!(err, Error::Storage(prometheus_storage::Error::AppenderFull)),
        "{err}"
    );
    assert_eq!(err.http_status_code(), 413);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cut_loop_flushes_sealed_tables_before_the_next_tick() {
    let dir = TempDir::new("early-flush");
    let mut config = tiny(&dir);
    // The tick never comes during the test.
    config.part_interval = Duration::from_secs(3600);
    let ingester = Arc::new(Ingester::open(config).unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let cutter = tokio::spawn(run_ingester_cut(Arc::clone(&ingester), async {
        let _ = stopped.await;
    }));

    // Ten tables' worth of samples through memory that holds two: only early flushes make room.
    let mut ts = 0;
    let mut accepted = 0;
    for _ in 0..1_000 {
        match push(&ingester, ts, SEGMENT) {
            Ok(_) => {
                accepted += 1;
                ts += 10_000;
                if accepted == 10 {
                    break;
                }
            }
            Err(e) if e.http_status_code() == 429 => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(e) => panic!("{e}"),
        }
    }
    assert_eq!(accepted, 10, "writes stayed rejected");
    assert!(ingester.list_parts().unwrap().len() >= 8);

    stop.send(()).unwrap();
    cutter.await.unwrap().unwrap();
    let parts = ingester.list_parts().unwrap();
    let mut samples = 0;
    for part in &parts {
        samples += common::read_part(part).await.1;
    }
    assert_eq!(samples, 10 * SEGMENT);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_and_cuts_lose_no_samples() {
    let dir = TempDir::new("concurrent");
    let ingester = Arc::new(Ingester::open(IngesterConfig::new(dir.path())).unwrap());

    const WRITERS: i64 = 4;
    const PUSHES: i64 = 200;
    let writers: Vec<_> = (0..WRITERS)
        .map(|w| {
            let ingester = Arc::clone(&ingester);
            tokio::task::spawn_blocking(move || {
                let job = format!("w{w}");
                for i in 0..PUSHES {
                    let labels = [("__name__", "up"), ("job", job.as_str())];
                    let body = rw2_body(&[Series {
                        labels: &labels,
                        samples: &[(i * 1_000, i as f64)],
                    }]);
                    ingester
                        .push_rw2("team-a", RW2_CONTENT_TYPE, ["snappy"], &body)
                        .unwrap();
                }
            })
        })
        .collect();
    let cutter = {
        let ingester = Arc::clone(&ingester);
        tokio::spawn(async move {
            let mut parts = 0;
            for _ in 0..50 {
                parts += ingester.cut_parts().await.unwrap().parts;
                tokio::task::yield_now().await;
            }
            parts
        })
    };
    for writer in writers {
        writer.await.unwrap();
    }
    cutter.await.unwrap();
    ingester.cut_parts().await.unwrap();

    // Every acknowledged sample is in exactly one part.
    let mut samples = 0;
    for part in ingester.list_parts().unwrap() {
        samples += common::read_part(&part).await.1;
    }
    assert_eq!(samples, (WRITERS * PUSHES) as usize);
}

#[test]
fn data_dir_is_used_by_one_ingester_at_a_time() {
    let dir = TempDir::new("lock");
    let first = Ingester::open(IngesterConfig::new(dir.path())).unwrap();
    let err = Ingester::open(IngesterConfig::new(dir.path())).unwrap_err();
    assert!(matches!(err, Error::DataDirLocked(_)), "{err}");
    drop(first);
    Ingester::open(IngesterConfig::new(dir.path())).unwrap();
}

fn push_tenant(
    ingester: &Ingester,
    tenant: &str,
    from_ts: i64,
    count: usize,
) -> prometheus_ingester::Result<u64> {
    let samples: Vec<_> = (0..count as i64).map(|i| (from_ts + i, i as f64)).collect();
    let body = rw2_body(&[Series {
        labels: UP,
        samples: &samples,
    }]);
    ingester
        .push_rw2(tenant, RW2_CONTENT_TYPE, ["snappy"], &body)
        .map(|w| w.written_samples)
}

#[tokio::test]
async fn nearly_full_memory_rejects_requests_before_decoding_them() {
    let dir = TempDir::new("headroom");
    let ingester = Ingester::open(tiny(&dir)).unwrap();
    push(&ingester, 0, SEGMENT).unwrap();
    push(&ingester, 10_000, SEGMENT).unwrap();
    // The tenant's sample memory is full up to the last partial segment. A body that is not even
    // valid Remote Write is rejected for memory, so it was never decoded.
    let err = ingester
        .push_rw2("team-a", RW2_CONTENT_TYPE, ["snappy"], b"junk")
        .unwrap_err();
    assert!(
        matches!(err, Error::Storage(prometheus_storage::Error::SamplesFull)),
        "{err}"
    );
    // Other tenants still decode.
    let err = ingester
        .push_rw2("team-b", RW2_CONTENT_TYPE, ["snappy"], b"junk")
        .unwrap_err();
    assert_eq!(err.http_status_code(), 400, "{err}");

    // Memory of all tenants that is within its headroom rejects every tenant before decoding.
    let dir = TempDir::new("headroom-total");
    let mut config = IngesterConfig::new(dir.path());
    let per_tenant = Limits::new(16 * SEGMENT_BYTES, SEGMENT, 2 << 10);
    config.limits = TenantLimits::new(16 * SEGMENT_BYTES + (2 << 10), 10, per_tenant);
    let ingester = Ingester::open(config).unwrap();
    for i in 0..16 {
        push_tenant(&ingester, "a", i * 10_000, SEGMENT).unwrap();
    }
    for tenant in ["a", "b"] {
        let err = ingester
            .push_rw2(tenant, RW2_CONTENT_TYPE, ["snappy"], b"junk")
            .unwrap_err();
        assert!(
            matches!(err, Error::Storage(prometheus_storage::Error::TotalFull)),
            "{err}"
        );
    }
}

#[tokio::test]
async fn low_memory_rejects_tenants_over_their_share_first() {
    let dir = TempDir::new("fair-share");
    let mut config = IngesterConfig::new(dir.path());
    // Room for 16 segments in total. One tenant may use 14 of them for samples, so two tenants
    // could fill the total, but the last quarter stays with tenants below half of it.
    let per_tenant = Limits::new(14 * SEGMENT_BYTES, SEGMENT, 2 * SEGMENT_BYTES);
    config.limits = TenantLimits::new(16 * SEGMENT_BYTES, 10, per_tenant);
    let ingester = Ingester::open(config).unwrap();

    push_tenant(&ingester, "small", 0, SEGMENT).unwrap();
    let mut accepted = 0;
    let err = loop {
        match push_tenant(&ingester, "large", accepted * 10_000, SEGMENT) {
            Ok(_) => accepted += 1,
            Err(e) => break e,
        }
    };
    assert!(matches!(err, Error::TenantOverShare { .. }), "{err}");
    assert_eq!(err.http_status_code(), 429);
    assert_eq!(accepted, 11, "rejected once three quarters were used");

    // The small tenant still gets the rest.
    for i in 0..2 {
        push_tenant(&ingester, "small", (i + 1) * 10_000, SEGMENT).unwrap();
    }

    // Writing parts frees memory, and the large tenant is accepted again.
    ingester.cut_parts().await.unwrap();
    push_tenant(&ingester, "large", 1 << 30, SEGMENT).unwrap();
}

#[tokio::test]
async fn series_over_the_limit_are_rejected_and_the_rest_written() {
    let dir = TempDir::new("series-limit");
    let mut config = IngesterConfig::new(dir.path());
    // Room for only a few series.
    let per_tenant = Limits::new(64 * SEGMENT_BYTES, 4 * SEGMENT, 2 << 10);
    config.limits = TenantLimits::new(64 << 20, 10, per_tenant);
    let ingester = Ingester::open(config).unwrap();

    let names: Vec<String> = (0..100).map(|i| format!("pod-{i:03}")).collect();
    let labels: Vec<[(&str, &str); 2]> = names
        .iter()
        .map(|pod| [("__name__", "up"), ("pod", pod.as_str())])
        .collect();
    let series: Vec<Series<'_>> = labels
        .iter()
        .map(|labels| Series {
            labels,
            samples: &[(1_000, 1.0), (2_000, 2.0)],
        })
        .collect();
    let body = rw2_body(&series);
    let err = ingester
        .push_rw2("team-a", RW2_CONTENT_TYPE, ["snappy"], &body)
        .unwrap_err();
    let Error::SeriesLimit {
        rejected_series,
        rejected_samples,
        written,
        ..
    } = &err
    else {
        panic!("{err}");
    };
    assert!(*rejected_series > 0 && *rejected_series < 100, "{err}");
    assert_eq!(*rejected_samples, 2 * rejected_series);
    let accepted = 2 * (100 - rejected_series) as u64;
    assert_eq!(written.written_samples, accepted);
    assert_eq!(err.written(), Some(*written));
    // Retrying cannot help, so senders must not.
    assert_eq!(err.http_status_code(), 400);

    // Series that fit keep working.
    let first = rw2_body(&series[..1]);
    ingester
        .push_rw2("team-a", RW2_CONTENT_TYPE, ["snappy"], &first)
        .unwrap();
    let report = ingester.cut_parts().await.unwrap();
    assert_eq!(report.samples, accepted);
}
