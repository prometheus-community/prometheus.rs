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

//! Remote Write into local parts, restarts, and local disk backpressure.

mod common;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use common::{Series, TempDir, read_part, read_rows, rw2_body};
use prometheus_ingest::{IngestConfig, RW2_CONTENT_TYPE, Rw2Config};
use prometheus_ingester::{Error, Ingester, IngesterConfig};
use prometheus_vortex::TEMP_FILE_PREFIX;
use serde::Deserialize;

const UP: &[(&str, &str)] = &[("__name__", "up"), ("job", "api"), ("instance", "a:9090")];
const UP_B: &[(&str, &str)] = &[("__name__", "up"), ("job", "api"), ("instance", "b:9090")];

fn open(dir: &Path) -> Ingester {
    Ingester::open(IngesterConfig::new(dir)).unwrap()
}

fn push(
    ingester: &Ingester,
    tenant_id: &str,
    series: &[Series<'_>],
) -> prometheus_ingester::Result<u64> {
    let body = rw2_body(series);
    ingester
        .push_rw2(tenant_id, RW2_CONTENT_TYPE, ["snappy"], &body)
        .map(|written| written.written_samples)
}

/// `expected.json` of the Go Remote Write 2.0 fixtures in `testdata/ingest/rw2`.
#[derive(Deserialize)]
struct ExpectedFixture {
    written_samples: u64,
    rows: Vec<ExpectedRow>,
}

#[derive(Deserialize)]
struct ExpectedRow {
    name: String,
    timestamp_ms: i64,
    value_bits: u64,
    labels: BTreeMap<String, String>,
}

/// A sample with its series: metric name, labels, and timestamp, and the bits of its value.
type Samples = BTreeMap<(String, BTreeMap<String, String>, i64), u64>;

#[tokio::test]
async fn go_fixtures_are_cut_into_parts_with_their_samples_and_labels() {
    let fixtures = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/ingest/rw2");
    let expected: ExpectedFixture =
        serde_json::from_slice(&std::fs::read(fixtures.join("expected.json")).unwrap()).unwrap();
    // A series repeats a timestamp with the same value, which a part keeps once.
    let mut want = Samples::new();
    for row in &expected.rows {
        let key = (row.name.clone(), row.labels.clone(), row.timestamp_ms);
        if let Some(bits) = want.insert(key, row.value_bits) {
            assert_eq!(bits, row.value_bits, "{}", row.name);
        }
    }
    assert!(want.len() < expected.rows.len());

    let dir = TempDir::new("go-fixtures");
    let mut config = IngesterConfig::new(dir.path());
    // As in the Go encoder, which writes two HA replicas of one series.
    config.rw2 = Rw2Config::default().with_ingest(
        IngestConfig::default()
            .with_replica_labels(["replica"])
            .unwrap(),
    );
    let ingester = Ingester::open(config).unwrap();
    for (tenant_id, file, encoding) in [
        ("snappy", "basic.snappy.bin", "snappy"),
        ("zstd", "basic.zstd.bin", "zstd"),
    ] {
        let body = std::fs::read(fixtures.join(file)).unwrap();
        let written = ingester
            .push_rw2(tenant_id, RW2_CONTENT_TYPE, [encoding], &body)
            .unwrap();
        assert_eq!(written.written_samples, expected.written_samples, "{file}");
    }
    let report = ingester.cut_parts().await.unwrap();
    assert_eq!(report.parts, 2);
    assert_eq!(report.samples, 2 * want.len() as u64);

    let parts = ingester.list_parts().unwrap();
    for part in &parts {
        let mut got = Samples::new();
        for row in read_rows(part).await {
            for (ts, bits) in row.samples {
                let key = (row.name.clone(), row.labels.clone(), ts);
                assert!(got.insert(key, bits).is_none(), "{} repeats {ts}", row.name);
            }
        }
        assert_eq!(got, want, "{}", part.tenant_id);
    }
    let tenants: Vec<_> = parts.iter().map(|p| p.tenant_id.as_str()).collect();
    assert_eq!(tenants, ["snappy", "zstd"]);
}

#[tokio::test]
async fn cuts_one_part_per_tenant() {
    let dir = TempDir::new("cut");
    let ingester = open(dir.path());

    let written = push(
        &ingester,
        "team-a",
        &[
            Series {
                labels: UP,
                samples: &[(1_000, 1.0), (2_000, 1.0)],
            },
            Series {
                labels: UP_B,
                samples: &[(1_000, 0.0)],
            },
        ],
    )
    .unwrap();
    assert_eq!(written, 3);
    push(
        &ingester,
        "team-b",
        &[Series {
            labels: UP,
            samples: &[(1_000, 1.0)],
        }],
    )
    .unwrap();
    assert!(
        ingester.list_parts().unwrap().is_empty(),
        "nothing is cut before cut_parts"
    );

    let report = ingester.cut_parts().await.unwrap();
    assert_eq!((report.parts, report.samples), (2, 4));

    let parts = ingester.list_parts().unwrap();
    let tenants: Vec<_> = parts.iter().map(|p| p.tenant_id.as_str()).collect();
    assert_eq!(tenants, ["team-a", "team-b"]);
    assert_eq!(read_part(&parts[0]).await, (2, 3));
    assert_eq!(read_part(&parts[1]).await, (1, 1));
    assert_eq!(
        ingester.local_bytes(),
        parts.iter().map(|p| p.size_bytes).sum::<u64>()
    );
    assert_eq!(report.bytes, ingester.local_bytes());

    // Everything was cut, so the next cut has nothing to write.
    assert_eq!(ingester.cut_parts().await.unwrap().parts, 0);
}

#[tokio::test]
async fn later_parts_get_higher_sequence_numbers() {
    let dir = TempDir::new("seq");
    let ingester = open(dir.path());
    for ts in [1_000, 2_000, 3_000] {
        push(
            &ingester,
            "team-a",
            &[Series {
                labels: UP,
                samples: &[(ts, 1.0)],
            }],
        )
        .unwrap();
        ingester.cut_parts().await.unwrap();
    }
    let seqs: Vec<_> = ingester
        .list_parts()
        .unwrap()
        .iter()
        .map(|p| p.seq)
        .collect();
    assert_eq!(seqs, [0, 1, 2]);
}

#[tokio::test]
async fn restart_recovers_parts_and_continues_sequence() {
    let dir = TempDir::new("restart");
    let before = {
        let ingester = open(dir.path());
        push(
            &ingester,
            "team-a",
            &[Series {
                labels: UP,
                samples: &[(1_000, 1.0)],
            }],
        )
        .unwrap();
        ingester.cut_parts().await.unwrap();
        ingester.list_parts().unwrap()
    };
    assert_eq!(before.len(), 1);

    // A write interrupted by a crash leaves a temporary file behind.
    let tmp = before[0]
        .path
        .with_file_name(format!("{TEMP_FILE_PREFIX}1.0.0"));
    std::fs::write(&tmp, b"partial").unwrap();

    let ingester = open(dir.path());
    assert!(!tmp.exists(), "open removes temporary files");
    assert_eq!(ingester.list_parts().unwrap(), before);
    assert_eq!(ingester.local_bytes(), before[0].size_bytes);

    push(
        &ingester,
        "team-a",
        &[Series {
            labels: UP,
            samples: &[(2_000, 1.0)],
        }],
    )
    .unwrap();
    ingester.cut_parts().await.unwrap();
    let after = ingester.list_parts().unwrap();
    assert_eq!(after.len(), 2);
    assert!(after[1].seq > before[0].seq);
}

#[tokio::test]
async fn crash_loses_only_samples_that_were_not_cut() {
    let dir = TempDir::new("crash");
    {
        let ingester = open(dir.path());
        push(
            &ingester,
            "team-a",
            &[Series {
                labels: UP,
                samples: &[(1_000, 1.0)],
            }],
        )
        .unwrap();
        ingester.cut_parts().await.unwrap();
        // Acknowledged, but the process dies before the next cut.
        push(
            &ingester,
            "team-a",
            &[Series {
                labels: UP,
                samples: &[(2_000, 1.0)],
            }],
        )
        .unwrap();
    }
    let ingester = open(dir.path());
    let parts = ingester.list_parts().unwrap();
    assert_eq!(parts.len(), 1);
    assert_eq!(read_part(&parts[0]).await, (1, 1));
}

#[tokio::test]
async fn rejects_writes_while_local_parts_are_full() {
    let dir = TempDir::new("full");
    let mut config = IngesterConfig::new(dir.path());
    config.max_local_bytes = 1;
    let ingester = Ingester::open(config).unwrap();

    push(
        &ingester,
        "team-a",
        &[Series {
            labels: UP,
            samples: &[(1_000, 1.0)],
        }],
    )
    .unwrap();
    ingester.cut_parts().await.unwrap();

    let err = push(
        &ingester,
        "team-a",
        &[Series {
            labels: UP,
            samples: &[(2_000, 1.0)],
        }],
    )
    .unwrap_err();
    assert!(
        matches!(err, Error::LocalPartsFull { limit: 1, .. }),
        "{err}"
    );
    assert_eq!(err.http_status_code(), 503);

    // Removing parts, as the uploader will once they are on object storage, makes room again.
    for part in ingester.list_parts().unwrap() {
        ingester.remove_part(&part).unwrap();
    }
    assert_eq!(ingester.local_bytes(), 0);
    push(
        &ingester,
        "team-a",
        &[Series {
            labels: UP,
            samples: &[(2_000, 1.0)],
        }],
    )
    .unwrap();
}

#[tokio::test]
async fn recounts_local_parts_deleted_from_disk() {
    let dir = TempDir::new("deleted");
    let mut config = IngesterConfig::new(dir.path());
    config.max_local_bytes = 1;
    let ingester = Ingester::open(config).unwrap();
    let up = |samples| {
        [Series {
            labels: UP,
            samples,
        }]
    };
    push(&ingester, "team-a", &up(&[(1_000, 1.0)])).unwrap();
    ingester.cut_parts().await.unwrap();
    assert!(ingester.local_bytes() > 0);

    // An operator deletes the parts by hand instead of through `remove_part`.
    for part in ingester.list_parts().unwrap() {
        std::fs::remove_file(&part.path).unwrap();
    }
    push(&ingester, "team-a", &up(&[(2_000, 1.0)])).unwrap();
    assert_eq!(ingester.local_bytes(), 0);
}

#[tokio::test]
async fn rejects_invalid_requests() {
    let dir = TempDir::new("invalid");
    let ingester = open(dir.path());
    let series = [Series {
        labels: UP,
        samples: &[(1_000, 1.0)],
    }];

    // `.team` would hide in the parts directory, and `Team-A` would share a directory with
    // `team-a` on case-insensitive filesystems.
    for tenant_id in ["../etc", ".team", "Team-A"] {
        let err = push(&ingester, tenant_id, &series).unwrap_err();
        assert!(matches!(err, Error::InvalidTenant { .. }), "{err}");
        assert_eq!(err.http_status_code(), 400);
    }

    let body = rw2_body(&series);
    let err = ingester
        .push_rw2("team-a", "application/json", ["snappy"], &body)
        .unwrap_err();
    assert_eq!(err.http_status_code(), 415);

    let err = ingester
        .push_rw2("team-a", RW2_CONTENT_TYPE, ["snappy"], b"not snappy")
        .unwrap_err();
    assert_eq!(err.http_status_code(), 400);

    // Nothing was committed.
    ingester.cut_parts().await.unwrap();
    assert!(ingester.list_parts().unwrap().is_empty());
}

#[test]
fn unsupported_protocols_get_415_before_any_other_rejection() {
    let dir = TempDir::new("negotiate-first");
    let ingester = open(dir.path());
    let body = rw2_body(&[Series {
        labels: UP,
        samples: &[(1_000, 1.0)],
    }]);
    let unsupported = |tenant_id| {
        for (content_type, encoding) in [("application/json", "snappy"), (RW2_CONTENT_TYPE, "gzip")]
        {
            let err = ingester
                .push_rw2(tenant_id, content_type, [encoding], &body)
                .unwrap_err();
            assert_eq!(err.http_status_code(), 415, "{tenant_id}: {err}");
        }
    };

    // An invalid tenant would get 400.
    unsupported("Team-A");
    // A closed ingester rejects every write with 503.
    ingester.close();
    unsupported("team-a");
}

#[test]
fn open_ignores_foreign_files() {
    let dir = TempDir::new("foreign");
    drop(open(dir.path()));
    let parts = dir.path().join("parts");
    let stray = parts.join("team-a");
    std::fs::create_dir_all(stray.join("subdir")).unwrap();
    std::fs::write(stray.join("01.tsdb"), b"x").unwrap();
    std::fs::write(parts.join("notes.txt"), b"x").unwrap();
    std::fs::create_dir_all(parts.join("Team-B")).unwrap();
    // A stray file must not keep the ingester, and the parts it waits to upload, from starting.
    let ingester = open(dir.path());
    assert!(ingester.list_parts().unwrap().is_empty());
    assert_eq!(ingester.local_bytes(), 0);
    assert!(
        stray.join("01.tsdb").exists(),
        "foreign files are left alone"
    );
}

#[tokio::test]
async fn parts_hold_sorted_deduplicated_samples_with_exact_bits() {
    let dir = TempDir::new("content");
    let ingester = open(dir.path());
    let stale = prometheus_schema::STALE_NAN;

    // Out of order within a request, and a repeated timestamp in a later request.
    push(
        &ingester,
        "team-a",
        &[Series {
            labels: UP,
            samples: &[(3_000, 3.0), (1_000, 1.0), (2_000, stale)],
        }],
    )
    .unwrap();
    push(
        &ingester,
        "team-a",
        &[Series {
            labels: UP,
            samples: &[(1_000, 10.0)],
        }],
    )
    .unwrap();
    push(
        &ingester,
        "team-a",
        &[Series {
            labels: UP_B,
            samples: &[(1_000, -0.0)],
        }],
    )
    .unwrap();
    ingester.cut_parts().await.unwrap();

    let parts = ingester.list_parts().unwrap();
    assert_eq!(parts.len(), 1);
    let rows = common::read_rows(&parts[0]).await;
    assert_eq!(rows.len(), 2);
    let mut series: Vec<_> = rows.iter().map(|r| r.samples.clone()).collect();
    series.sort_by_key(|samples| samples.len());
    assert_eq!(series[0], [(1_000, (-0.0f64).to_bits())]);
    // The later commit wins, and the stale marker keeps its exact bits.
    assert_eq!(
        series[1],
        [
            (1_000, 10.0f64.to_bits()),
            (2_000, stale.to_bits()),
            (3_000, 3.0f64.to_bits()),
        ]
    );
    assert!(rows.iter().all(|r| r.name == "up"));
}

/// Compressing and writing a part must not take up the workers of the runtime that serves HTTP,
/// so no task of the cut may be spawned on the caller's runtime.
#[tokio::test(flavor = "current_thread")]
async fn cuts_parts_off_the_callers_runtime() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let dir = TempDir::new("cut-runtime");
    let ingester = open(dir.path());
    let names: Vec<String> = (0..64).map(|i| format!("m{i}")).collect();
    let labels: Vec<[(&str, &str); 2]> = names
        .iter()
        .map(|name| [("__name__", name.as_str()), ("job", "api")])
        .collect();
    let samples: Vec<(i64, f64)> = (0..512).map(|i| (i * 1_000, i as f64)).collect();
    let series: Vec<Series<'_>> = labels
        .iter()
        .map(|labels| Series {
            labels,
            samples: &samples,
        })
        .collect();
    push(&ingester, "team-a", &series).unwrap();

    let metrics = tokio::runtime::Handle::current().metrics();
    let done = Arc::new(AtomicBool::new(false));
    let most_tasks = Arc::new(AtomicUsize::new(0));
    let monitor = tokio::spawn({
        let done = Arc::clone(&done);
        let most_tasks = Arc::clone(&most_tasks);
        async move {
            while !done.load(Ordering::Relaxed) {
                most_tasks.fetch_max(metrics.num_alive_tasks(), Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        }
    });

    let report = ingester.cut_parts().await.unwrap();
    done.store(true, Ordering::Relaxed);
    monitor.await.unwrap();

    assert_eq!(report.samples, 64 * 512);
    assert_eq!(
        most_tasks.load(Ordering::Relaxed),
        1,
        "only the monitor may run on the caller's runtime during a cut"
    );
}
