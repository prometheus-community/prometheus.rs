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
/// stay in memory. After a cut fails, early flushes wait for the next tick, so that a broken disk
/// is not retried on every write.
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
    // After a cut fails, wait for the next tick, so that a broken disk is not retried on every
    // write.
    let mut early_flush = true;
    let mut cuts = JoinSet::new();
    let spawn = |cuts: &mut JoinSet<Result<CutReport>>, rotate_all| {
        let ingester = Arc::clone(&ingester);
        cuts.spawn(async move { ingester.cut_in_background(rotate_all).await });
    };
    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => break,
            Some(done) = cuts.join_next(), if !cuts.is_empty() => {
                early_flush = report(done.map_err(Error::from).and_then(|cut| cut));
            }
            _ = ticks.tick() => spawn(&mut cuts, true),
            () = ingester.flush_requested(), if early_flush && cuts.len() < MAX_RUNNING_CUTS => {
                spawn(&mut cuts, false);
            }
        }
    }
    // A write that commits after this would be acknowledged and then lost with the process.
    ingester.close();
    // Let running cuts finish first, so that they do not take over tables that the last cut
    // seals. The last cut would wait for their tenants anyway.
    while let Some(done) = cuts.join_next().await {
        report(done.map_err(Error::from).and_then(|cut| cut));
    }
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
