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

//! `prom-router` in front of `prom-ingester`s, each in a container, written to over Remote
//! Write 2.0 and OTAP and read back from the parts the ingesters cut.
//!
//! Needs Docker. Run with `mise run e2e`.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{SystemTime, UNIX_EPOCH};

use std::time::Duration;

use futures_util::future::try_join_all;
use prometheus_e2e::wait::eventually;
use prometheus_e2e::write::{Encoding, Series, WriteRequest, merged, sample_bits};
use prometheus_e2e::{Cluster, Parts, Result, otap};
use prometheus_ingest::DEFAULT_TENANT_ID;
use prometheus_schema::STALE_NAN;

const STEP_MS: i64 = 15_000;

/// A timestamp ten minutes ago, on a whole minute, so that every query below sees samples well
/// inside the default 5m lookback of the last one.
fn base_ms() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let now_ms = i64::try_from(now.as_millis()).unwrap();
    now_ms - now_ms % 60_000 - 10 * 60_000
}

/// `http_requests_total` of `instances` instances of each job, with a sample every
/// [`STEP_MS`] at `steps`, counting up by the instance number plus one.
fn counters(
    jobs: &[&str],
    instances: usize,
    base: i64,
    steps: std::ops::Range<i64>,
) -> Vec<Series> {
    jobs.iter()
        .flat_map(|job| {
            let steps = steps.clone();
            (0..instances).map(move |i| {
                Series::new(
                    "http_requests_total",
                    [
                        ("job", job.to_string()),
                        ("instance", format!("10.0.0.{i}:9090")),
                    ],
                )
                .samples(
                    steps
                        .clone()
                        .map(|s| (base + s * STEP_MS, (s * (i as i64 + 1)) as f64)),
                )
            })
        })
        .collect()
}

fn label_sets(series: &[Series]) -> BTreeSet<BTreeMap<String, String>> {
    series.iter().map(|s| s.labels().clone()).collect()
}

#[tokio::test]
#[ignore = "needs Docker, run with `mise run e2e`"]
async fn remote_write_through_the_router_reads_back_exactly() -> Result<()> {
    let cluster = Cluster::builder().ingesters(2).start().await?;
    let router = cluster.router();
    let base = base_ms();

    // The first request is cut into parts before the second one is sent, so that every series
    // has rows in at least two parts and reading them back has to stitch them together.
    let first = WriteRequest::new(counters(&["api", "worker"], 5, base, 0..3));
    router
        .remote_write(&first)
        .send()
        .await?
        .expect_written(first.sample_count())?;
    let parts = cluster
        .wait_for_samples(DEFAULT_TENANT_ID, first.sample_count() as u64)
        .await?;
    assert_eq!(parts.raw_series().await?, merged(first.series()));

    let second = WriteRequest::new(counters(&["api", "worker"], 5, base, 3..5));
    router
        .remote_write(&second)
        .encoding(Encoding::Zstd)
        .send()
        .await?
        .expect_written(second.sample_count())?;
    let total = (first.sample_count() + second.sample_count()) as u64;
    let parts = cluster.wait_for_samples(DEFAULT_TENANT_ID, total).await?;

    // Raw samples: every series with every sample, nothing else, each stored once.
    let written = first.series().iter().chain(second.series());
    assert_eq!(parts.sample_bits(), sample_bits(written.clone()));
    let expected = merged(written);
    assert_eq!(parts.raw_series().await?, expected);
    assert!(
        parts.row_count() > expected.len() as u64,
        "every series should have rows in more than one part: {parts:?}"
    );

    // Selectors and aggregations over the same parts.
    let last = base + 4 * STEP_MS;
    let api = parts.select(r#"http_requests_total{job="api"}"#).await?;
    assert_eq!(
        api,
        merged(expected.iter().filter(|s| s.label("job") == Some("api")))
    );

    let by_job = parts
        .instant_query("sum by (job) (http_requests_total)", last)
        .await?;
    // Each job's instances end at 4, 8, 12, 16, and 20.
    let sums: Vec<_> = by_job
        .iter()
        .map(|s| (s.label("job").unwrap(), s.sample_pairs()))
        .collect();
    assert_eq!(
        sums,
        [
            ("api", &[(last, 60.0)][..]),
            ("worker", &[(last, 60.0)][..])
        ]
    );

    let count = parts
        .instant_query(
            r#"count(http_requests_total{instance=~"10.0.0.[0-2]:9090"})"#,
            last,
        )
        .await?;
    assert_eq!(count[0].sample_pairs(), [(last, 6.0)]);

    // A range query steps through the samples of both requests.
    let range = parts
        .range_query(
            r#"sum(http_requests_total{job="worker"})"#,
            base,
            last,
            STEP_MS,
        )
        .await?;
    let steps: Vec<_> = (0..5)
        .map(|s| (base + s * STEP_MS, (s * 15) as f64))
        .collect();
    assert_eq!(range.len(), 1);
    assert_eq!(range[0].sample_pairs(), steps);
    Ok(())
}

#[tokio::test]
#[ignore = "needs Docker, run with `mise run e2e`"]
async fn router_shards_each_series_to_exactly_one_ingester() -> Result<()> {
    let cluster = Cluster::builder().ingesters(2).start().await?;
    let request = WriteRequest::new(counters(
        &["api", "worker", "db", "cache"],
        10,
        base_ms(),
        0..2,
    ));
    cluster
        .router()
        .remote_write(&request)
        .send()
        .await?
        .expect_written(request.sample_count())?;
    cluster
        .wait_for_samples(DEFAULT_TENANT_ID, request.sample_count() as u64)
        .await?;

    let mut owned = Vec::new();
    for (ingester, parts) in cluster.ingesters().iter().zip(cluster.parts().await?) {
        let series = parts.raw_series().await?;
        assert!(
            !series.is_empty(),
            "{} got none of {} series",
            ingester.alias(),
            request.series().len()
        );
        owned.push(label_sets(&series));
    }
    assert!(
        owned[0].is_disjoint(&owned[1]),
        "a series landed on both ingesters"
    );
    let union: BTreeSet<_> = owned.into_iter().flatten().collect();
    assert_eq!(union, label_sets(request.series()));
    Ok(())
}

#[tokio::test]
#[ignore = "needs Docker, run with `mise run e2e`"]
async fn shard_by_job_keeps_every_job_on_one_ingester() -> Result<()> {
    let cluster = Cluster::builder()
        .ingesters(2)
        .router_arg("--shard.by-labels=job")
        .start()
        .await?;
    let jobs = ["api", "worker", "db", "cache", "queue", "auth"];
    let request = WriteRequest::new(counters(&jobs, 6, base_ms(), 0..1));
    cluster
        .router()
        .remote_write(&request)
        .send()
        .await?
        .expect_written(request.sample_count())?;
    let parts = cluster
        .wait_for_samples(DEFAULT_TENANT_ID, request.sample_count() as u64)
        .await?;
    assert_eq!(parts.raw_series().await?, merged(request.series()));

    let mut owners: BTreeMap<String, BTreeSet<&str>> = BTreeMap::new();
    let snapshots = cluster.parts().await?;
    for (ingester, parts) in cluster.ingesters().iter().zip(&snapshots) {
        for series in parts.raw_series().await? {
            owners
                .entry(series.label("job").unwrap().to_owned())
                .or_default()
                .insert(ingester.alias());
        }
    }
    assert_eq!(owners.len(), jobs.len());
    for (job, ingesters) in &owners {
        assert_eq!(
            ingesters.len(),
            1,
            "job {job} is split across {ingesters:?}"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs Docker, run with `mise run e2e`"]
async fn tenants_land_in_parts_of_their_own() -> Result<()> {
    let cluster = Cluster::builder().ingesters(2).start().await?;
    let router = cluster.router();
    let base = base_ms();

    let team_a = WriteRequest::new(counters(&["api"], 4, base, 0..2));
    let team_b = WriteRequest::new(counters(&["api", "db"], 3, base, 0..3));
    let anonymous = WriteRequest::new(counters(&["worker"], 2, base, 0..1));
    router
        .remote_write(&team_a)
        .tenant("team-a")
        .send()
        .await?
        .expect_written(team_a.sample_count())?;
    router
        .remote_write(&team_b)
        .tenant("team-b")
        .encoding(Encoding::Zstd)
        .send()
        .await?
        .expect_written(team_b.sample_count())?;
    router
        .remote_write(&anonymous)
        .send()
        .await?
        .expect_written(anonymous.sample_count())?;

    // Series with equal labels in different tenants stay apart.
    for (tenant, request) in [
        ("team-a", &team_a),
        ("team-b", &team_b),
        (DEFAULT_TENANT_ID, &anonymous),
    ] {
        let parts = cluster
            .wait_for_samples(tenant, request.sample_count() as u64)
            .await?;
        assert_eq!(
            parts.raw_series().await?,
            merged(request.series()),
            "{tenant}"
        );
        assert!(
            parts
                .paths()
                .iter()
                .all(|p| p.starts_with(&format!("/data/parts/{tenant}/"))),
            "{tenant}: {parts:?}"
        );
    }
    let tenants = Parts::merge(cluster.parts().await?).tenants();
    assert_eq!(
        tenants,
        BTreeSet::from(["team-a".into(), "team-b".into(), DEFAULT_TENANT_ID.into()])
    );
    Ok(())
}

#[tokio::test]
#[ignore = "needs Docker, run with `mise run e2e`"]
async fn otap_over_flight_reads_back_like_remote_write() -> Result<()> {
    let cluster = Cluster::builder().ingesters(2).start().await?;
    let base = base_ms();
    let series: Vec<Series> = ["kitchen", "garage", "attic"]
        .into_iter()
        .flat_map(|room| {
            [
                Series::new("temperature_celsius", [("room", room)])
                    .samples([(base, 20.5), (base + STEP_MS, 21.0)]),
                Series::new("humidity_ratio", [("room", room)]).sample(base, 0.4),
            ]
        })
        .collect();

    let written = cluster
        .router()
        .send_otap(&otap::gauges(&series)?, Some("team-otap"))
        .await?;
    assert_eq!(written, 9);
    let parts = cluster.wait_for_samples("team-otap", written).await?;
    assert_eq!(parts.sample_bits(), sample_bits(&series));
    assert_eq!(parts.raw_series().await?, merged(&series));

    let rooms = parts
        .instant_query("count(temperature_celsius > 20.7)", base + STEP_MS)
        .await?;
    assert_eq!(rooms[0].sample_pairs(), [(base + STEP_MS, 3.0)]);
    Ok(())
}

#[tokio::test]
#[ignore = "needs Docker, run with `mise run e2e`"]
async fn router_and_direct_writes_to_an_ingester_end_up_together() -> Result<()> {
    let cluster = Cluster::builder().start().await?;
    let base = base_ms();
    let via_router = WriteRequest::new(counters(&["api"], 3, base, 0..2));
    let direct = WriteRequest::new(counters(&["api"], 3, base, 2..4));
    cluster
        .router()
        .remote_write(&via_router)
        .tenant("team-a")
        .send()
        .await?
        .expect_written(via_router.sample_count())?;
    cluster.ingesters()[0]
        .remote_write(&direct)
        .tenant("team-a")
        .send()
        .await?
        .expect_written(direct.sample_count())?;

    let total = (via_router.sample_count() + direct.sample_count()) as u64;
    let parts = cluster.wait_for_samples("team-a", total).await?;
    let written = via_router.series().iter().chain(direct.series());
    assert_eq!(parts.sample_bits(), sample_bits(written.clone()));
    assert_eq!(parts.raw_series().await?, merged(written));
    Ok(())
}

#[tokio::test]
#[ignore = "needs Docker, run with `mise run e2e`"]
async fn stale_markers_and_special_values_are_stored_bit_exact() -> Result<()> {
    let cluster = Cluster::builder().start().await?;
    let base = base_ms();
    let series = vec![
        Series::new("up", [("job", "api")]).samples([
            (base, 1.0),
            (base + STEP_MS, STALE_NAN),
            (base + 2 * STEP_MS, 1.0),
        ]),
        Series::new("edge_values", [("job", "api")]).samples([
            (base, -0.0),
            (base + STEP_MS, f64::INFINITY),
            (base + 2 * STEP_MS, f64::NEG_INFINITY),
            (base + 3 * STEP_MS, f64::MIN_POSITIVE),
        ]),
    ];
    let request = WriteRequest::new(series.clone());
    cluster
        .router()
        .remote_write(&request)
        .send()
        .await?
        .expect_written(request.sample_count())?;
    let parts = cluster
        .wait_for_samples(DEFAULT_TENANT_ID, request.sample_count() as u64)
        .await?;

    // The stale marker keeps its exact bits, and -0.0 is not turned into 0.0.
    assert_eq!(parts.sample_bits(), sample_bits(&series));
    // PromQL hides the stale marker from range selectors, as Prometheus does.
    let up = parts.select("up").await?;
    assert_eq!(
        up[0].sample_pairs(),
        [(base, 1.0), (base + 2 * STEP_MS, 1.0)]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "needs Docker, run with `mise run e2e`"]
async fn concurrent_writers_racing_cuts_store_every_sample_once() -> Result<()> {
    // Cuts every 100ms, so that many of them run while requests are being committed.
    let cluster = Cluster::builder()
        .ingesters(2)
        .part_interval(Duration::from_millis(100))
        .start()
        .await?;
    let base = base_ms();
    const WRITERS: usize = 8;
    const REQUESTS: i64 = 20;
    let requests: Vec<Vec<WriteRequest>> = (0..WRITERS)
        .map(|w| {
            (0..REQUESTS)
                .map(|r| {
                    WriteRequest::new((0..10).map(|i| {
                        Series::new(
                            "writes_total",
                            [("writer", w.to_string()), ("instance", i.to_string())],
                        )
                        .sample(base + r * 1_000, (r * 10 + i) as f64)
                    }))
                })
                .collect()
        })
        .collect();

    let router = cluster.router();
    try_join_all(requests.iter().map(|writer| async move {
        for request in writer {
            router
                .remote_write(request)
                .send()
                .await?
                .expect_written(request.sample_count())?;
        }
        Result::<()>::Ok(())
    }))
    .await?;

    let all: Vec<&Series> = requests.iter().flatten().flat_map(|r| r.series()).collect();
    let parts = cluster
        .wait_for_samples(DEFAULT_TENANT_ID, all.len() as u64)
        .await?;
    assert_eq!(parts.sample_bits(), sample_bits(all.iter().copied()));
    assert!(
        parts.len() > cluster.ingesters().len(),
        "writes should have spanned several cuts: {parts:?}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "needs Docker, run with `mise run e2e`"]
async fn sigterm_cuts_a_last_part_that_a_restart_finds_again() -> Result<()> {
    // No cut runs on its own during the test: only shutdown writes parts.
    let mut cluster = Cluster::builder()
        .part_interval(Duration::from_secs(3600))
        .start()
        .await?;
    let base = base_ms();
    let before = WriteRequest::new(counters(&["api"], 3, base, 0..2));
    cluster
        .router()
        .remote_write(&before)
        .send()
        .await?
        .expect_written(before.sample_count())?;
    assert_eq!(cluster.parts().await?[0].sample_count(), 0);

    let ingester = &mut cluster.ingesters_mut()[0];
    assert_eq!(
        ingester.stop().await?,
        Some(0),
        "{}",
        ingester.logs().await?
    );
    ingester.start().await?;
    let logs = ingester.logs().await?;
    assert!(logs.contains("found 1 local parts"), "{logs}");
    let parts = cluster
        .wait_for_samples(DEFAULT_TENANT_ID, before.sample_count() as u64)
        .await?;
    assert_eq!(parts.sample_bits(), sample_bits(before.series()));

    // The router reconnects to the restarted ingester, whose address changed.
    let after = WriteRequest::new(counters(&["api"], 3, base, 2..4));
    eventually(
        "a write after the restart",
        Duration::from_secs(30),
        || async {
            let response = cluster.router().remote_write(&after).send().await?;
            Ok((response.status == 204).then_some(response))
        },
    )
    .await?
    .expect_written(after.sample_count())?;

    let ingester = &mut cluster.ingesters_mut()[0];
    assert_eq!(
        ingester.stop().await?,
        Some(0),
        "{}",
        ingester.logs().await?
    );
    ingester.start().await?;
    let total = (before.sample_count() + after.sample_count()) as u64;
    let parts = cluster.wait_for_samples(DEFAULT_TENANT_ID, total).await?;
    assert_eq!(
        parts.sample_bits(),
        sample_bits(before.series().iter().chain(after.series()))
    );
    assert_eq!(parts.len(), 2, "{parts:?}");
    Ok(())
}
