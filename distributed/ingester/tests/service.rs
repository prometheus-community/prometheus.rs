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
use prometheus_ingester::{Ingester, IngesterConfig, run_ingester_cut};

const UP: &[(&str, &str)] = &[("__name__", "up"), ("job", "api")];

fn push(ingester: &Ingester, ts: i64) {
    let body = rw2_body(&[Series {
        labels: UP,
        samples: &[(ts, 1.0)],
    }]);
    ingester
        .push_rw2("team-a", RW2_CONTENT_TYPE, ["snappy"], &body)
        .unwrap();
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
}
