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
    // Let running cuts finish first, so that they do not take over tables that the last cut
    // seals. The last cut would wait for their tenants anyway.
    while let Some(done) = cuts.join_next().await {
        report(done.map_err(Error::from).and_then(|(_, cut)| cut));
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
    use super::*;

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
