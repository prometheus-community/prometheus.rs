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

use tokio::time::{Instant, MissedTickBehavior};

use crate::{CutReport, Ingester, Result};

/// How often the last cut before exit is tried.
const LAST_CUT_ATTEMPTS: u32 = 3;
/// Wait between attempts of the last cut. With [`LAST_CUT_ATTEMPTS`], it fits in the time that
/// `prom-ingester` leaves after draining requests within Kubernetes' default grace period.
const LAST_CUT_RETRY_DELAY: Duration = Duration::from_secs(1);

/// Cuts parts every [`IngesterConfig::part_interval`](crate::IngesterConfig::part_interval) until
/// `shutdown` completes, then cuts one last time so that no committed sample stays only in memory.
///
/// Between ticks, it also writes tables that are sealed early, when writes fill a table or half of a
/// tenant's sample memory, so that memory frees up without waiting for the next tick.
///
/// Errors are printed to stderr and retried later, since samples whose part could not be written
/// stay in memory. Stop accepting writes before `shutdown` completes, or samples committed after
/// the last cut are lost.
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
    // After an early flush fails, wait for the next tick, so that a broken disk is not retried on
    // every write.
    let mut early_flush = true;
    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => break,
            _ = ticks.tick() => early_flush = report(ingester.cut_parts().await),
            () = ingester.flush_requested(), if early_flush => {
                early_flush = report(ingester.flush_sealed().await);
            }
        }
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
    let ok = result.is_ok();
    if let Err(e) = result {
        eprintln!("error: cutting local parts: {e}");
    }
    ok
}
