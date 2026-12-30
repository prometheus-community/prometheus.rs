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

//! The background loop that cuts parts on a timer.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior};

use crate::{CutReport, Error, Ingester, Result};

/// How often the last cut before exit is tried.
const LAST_CUT_ATTEMPTS: u32 = 3;
/// Wait between attempts of the last cut. With [`LAST_CUT_ATTEMPTS`], it fits in the time that
/// `prom-ingester` leaves after draining requests within Kubernetes' default grace period.
const LAST_CUT_RETRY_DELAY: Duration = Duration::from_secs(1);
/// Most cuts that run at a time before early flushes wait for one to finish. Ticks always start a
/// cut. A cut that waits on a stuck tenant never finishes, but later cuts skip that tenant.
const MAX_RUNNING_CUTS: usize = 4;

/// Cuts parts every [`IngesterConfig::part_interval`](crate::IngesterConfig::part_interval) until
/// `shutdown` completes, then cuts one last time so that no committed sample stays only in memory.
///
/// Between ticks, it also writes tables that are sealed early, when writes fill a table or half of a
/// tenant's sample memory, so that memory frees up without waiting for the next tick.
///
/// Each cut runs as a task of its own, so that a tenant whose part is large or slow to write does not
/// hold up the next tick for the others. A cut skips tenants that an earlier one still writes.
///
/// Errors are printed to stderr and retried later, since samples whose part could not be written
/// stay in memory. After a cut fails, early flushes wait until a tick that starts after the failure
/// succeeds, so that a broken disk is not retried on every write.
///
/// Once `shutdown` completes, it [closes](Ingester::close) the ingester, so that no write commits
/// samples after the last cut, which would lose them.
///
/// The last cut is tried up to three times, a second apart. Its error is returned, because the samples
/// still in memory are lost once the process exits.
pub async fn run_ingester_cut(
    ingester: Arc<Ingester>,
    shutdown: impl Future<Output = ()>,
) -> Result<CutReport> {
    let period = ingester.config().part_interval;
    let mut ticks = tokio::time::interval_at(Instant::now() + period, period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    tokio::pin!(shutdown);
    let mut early_flush = EarlyFlush::default();
    let mut cuts = JoinSet::new();
    let spawn =
        |cuts: &mut JoinSet<(u64, Result<CutReport>)>, early_flush: &mut EarlyFlush, rotate_all| {
            let ingester = Arc::clone(&ingester);
            let id = early_flush.start();
            cuts.spawn(async move { (id, ingester.cut_in_background(rotate_all).await) });
        };
    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => break,
            Some(done) = cuts.join_next(), if !cuts.is_empty() => match done {
                Ok((id, cut)) => early_flush.finished(id, report(cut)),
                // A cut that panicked counts as one that failed last.
                Err(e) => early_flush.finished(early_flush.last(), report(Err(e.into()))),
            },
            _ = ticks.tick() => spawn(&mut cuts, &mut early_flush, true),
            () = ingester.flush_requested(),
                if early_flush.enabled() && cuts.len() < MAX_RUNNING_CUTS =>
            {
                spawn(&mut cuts, &mut early_flush, false);
            }
        }
    }
    // A write that commits after this would be acknowledged and then lost with the process.
    ingester.close();
    finish(&ingester, cuts).await
}

/// Cuts one last time while the `cuts` still running finish, and waits for both.
///
/// They run at the same time, so that a tenant whose part is slow to write does not keep the
/// others from being cut before the grace period ends. The last cut seals every tenant's table;
/// for a tenant that a running cut still writes, it waits for that cut and then writes what is
/// left, including tables whose write failed in it. A running cut may write some of the tables
/// the last cut sealed, which the returned report then does not count.
async fn finish(
    ingester: &Ingester,
    mut cuts: JoinSet<(u64, Result<CutReport>)>,
) -> Result<CutReport> {
    let running = async {
        while let Some(done) = cuts.join_next().await {
            report(done.map_err(Error::from).and_then(|(_, cut)| cut));
        }
    };
    let last = async {
        let mut attempt = 1;
        loop {
            match ingester.cut_parts().await {
                Ok(cut) => return Ok(cut),
                Err(e) if attempt < LAST_CUT_ATTEMPTS => {
                    eprintln!(
                        "error: cutting local parts before exit (attempt {attempt} of \
                         {LAST_CUT_ATTEMPTS}): {e}"
                    );
                    tokio::time::sleep(LAST_CUT_RETRY_DELAY).await;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    };
    let ((), last) = tokio::join!(running, last);
    last
}

/// Whether full tables are flushed between ticks.
///
/// After a cut fails, early flushes wait until a cut that started after the failure succeeds,
/// which is a tick, so that a broken disk is not retried on every write. A cut that was already
/// running when another failed, such as an early flush that skipped the failing tenant because it
/// was busy, says nothing about that tenant, so it does not turn early flushes back on.
#[derive(Debug, Default)]
struct EarlyFlush {
    /// Id of the next cut.
    next: u64,
    /// Cuts with this id or higher turn early flushes back on when they succeed: those that
    /// started after the last failure was seen.
    since: u64,
    disabled: bool,
}

impl EarlyFlush {
    /// Returns the id of a cut that starts now.
    fn start(&mut self) -> u64 {
        let id = self.next;
        self.next += 1;
        id
    }

    /// Returns the id of the cut started last.
    fn last(&self) -> u64 {
        self.next.saturating_sub(1)
    }

    /// Records that the cut `id` finished, and whether it succeeded.
    fn finished(&mut self, id: u64, ok: bool) {
        if !ok {
            self.disabled = true;
            self.since = self.next;
        } else if id >= self.since {
            self.disabled = false;
        }
    }

    fn enabled(&self) -> bool {
        !self.disabled
    }
}

/// Prints problems and returns whether the cut succeeded.
fn report(result: Result<CutReport>) -> bool {
    match result {
        Ok(cut) => {
            if cut.dropped_samples > 0 {
                eprintln!(
                    "error: dropped {} acknowledged samples whose table could not be built into a part",
                    cut.dropped_samples
                );
            }
            true
        }
        Err(e) => {
            eprintln!("error: cutting local parts: {e}");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use prometheus_ingest::RW2_CONTENT_TYPE;

    use super::*;
    use crate::IngesterConfig;

    #[tokio::test]
    async fn the_last_cut_does_not_wait_for_a_slow_tenant() {
        let dir =
            std::env::temp_dir().join(format!("prom-ingester-last-cut-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let ingester = Arc::new(Ingester::open(IngesterConfig::new(&dir)).unwrap());
        // Encoded by Go Prometheus `writev2`, see crates/ingest/tools/rw2-fixtures.
        let body = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../testdata/ingest/rw2/basic.snappy.bin"
        ));
        for tenant in ["slow", "fast"] {
            ingester
                .push_rw2(tenant, RW2_CONTENT_TYPE, ["snappy"], body)
                .unwrap();
        }
        ingester.close();

        // A cut still writes a part of `slow` when shutdown starts.
        let busy = ingester.tenant_cut("slow").lock().await;
        let (written, slow_written) = tokio::sync::oneshot::channel::<()>();
        let mut cuts = JoinSet::new();
        cuts.spawn(async move {
            let _ = slow_written.await;
            (0, Ok(CutReport::default()))
        });
        let finished = tokio::spawn({
            let ingester = Arc::clone(&ingester);
            async move { finish(&ingester, cuts).await }
        });

        let tenants = || -> Vec<String> {
            let parts = ingester.list_parts().unwrap();
            parts.into_iter().map(|p| p.tenant_id).collect()
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while tenants().is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "the last cut waited for the slow tenant"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(tenants(), ["fast"]);

        // The last cut writes `slow` once its lock is free, and `finish` still waits for the
        // running cut.
        drop(busy);
        while tenants() != ["fast", "slow"] {
            assert!(
                std::time::Instant::now() < deadline,
                "the last cut did not write the slow tenant"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::task::yield_now().await;
        assert!(
            !finished.is_finished(),
            "finished without waiting for the running cut"
        );
        written.send(()).unwrap();
        let report = finished.await.unwrap().unwrap();
        assert_eq!(report.parts, 2);
        assert_eq!(tenants(), ["fast", "slow"]);
        drop(ingester);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn only_a_cut_started_after_a_failure_turns_early_flushes_back_on() {
        let mut early = EarlyFlush::default();
        assert!(early.enabled());
        let early_flush = early.start();
        let failing_tick = early.start();
        early.finished(failing_tick, false);
        assert!(!early.enabled());
        // An early flush that was running during the failure succeeds, for example because it
        // skipped the failing tenant.
        early.finished(early_flush, true);
        assert!(
            !early.enabled(),
            "turned back on by a cut older than the failure"
        );

        // The next tick succeeds.
        let tick = early.start();
        early.finished(tick, true);
        assert!(early.enabled());
    }
}
