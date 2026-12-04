use crate::ErrorKind;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Instant;

use crate::Result;

/// Thread-safe, shared cooperative query cancellation.
#[derive(Clone, Debug, Default)]
pub struct CancellationToken(Arc<AtomicBool>);

impl CancellationToken {
    /// Create a fresh, uncancelled token.
    pub fn new() -> Self {
        Self::default()
    }
    /// Permanently cancel all queries sharing this token.
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Relaxed);
    }
    /// Return whether cancellation was requested.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

/// Shared limits for a querier and the handles/iterators produced from it.
///
/// Counts are cumulative across calls on that querier, including discovery.
/// `None` means unlimited; zero permits none. Cancellation is cooperative and
/// cannot interrupt an operating-system read already in progress.
#[derive(Clone, Debug, Default)]
pub struct QueryOptions {
    /// Maximum selected series, counted once per emitted result.
    pub max_series: Option<usize>,
    /// Maximum emitted samples; merged duplicates and seek-skipped samples do not count.
    /// Encoded query chunks charge their entire header count atomically.
    pub max_samples: Option<usize>,
    /// Maximum accounted query working bytes, released as workspaces are dropped.
    ///
    /// Covers candidate references, metadata/merge workspaces, and conservative
    /// chunk decoder/recoding allowances, and cloned head histogram lookaheads. Excludes
    /// opened block indexes/maps, the already replayed head snapshot, compiled
    /// matchers, allocator overhead and output values retained by the caller.
    /// [`crate::ReplayOptions`] separately bounds replayed head storage.
    /// This is a working-memory allowance, not a process RSS limit.
    pub max_memory_bytes: Option<usize>,
    /// Maximum encoded size of an individual chunk accessed by the query.
    pub max_chunk_bytes: Option<usize>,
    /// Cancellation shared with the caller and optionally other queries.
    ///
    /// Checked more often than Go's context, including during series iteration
    /// and unfiltered head label discovery. Low-level [`crate::Index`] methods
    /// take no cancellation.
    pub cancellation: CancellationToken,
    /// Optional monotonic deadline checked at cooperative work boundaries.
    pub deadline: Option<Instant>,
}

#[derive(Clone, Debug)]
pub(crate) struct QueryContext(Arc<State>);

#[derive(Debug)]
struct State {
    options: QueryOptions,
    series: AtomicUsize,
    samples: AtomicUsize,
    memory: AtomicUsize,
    // Reservations created, so tests can see which paths reserve.
    #[cfg(test)]
    reservations: AtomicUsize,
}

impl QueryContext {
    pub(crate) fn new(options: QueryOptions) -> Self {
        Self(Arc::new(State {
            options,
            series: AtomicUsize::new(0),
            samples: AtomicUsize::new(0),
            memory: AtomicUsize::new(0),
            #[cfg(test)]
            reservations: AtomicUsize::new(0),
        }))
    }
    #[inline]
    pub(crate) fn check(&self) -> Result<()> {
        if self.0.options.cancellation.is_cancelled() {
            return Err(ErrorKind::Cancelled.into());
        }
        if self
            .0
            .options
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(ErrorKind::DeadlineExceeded.into());
        }
        Ok(())
    }
    #[inline]
    pub(crate) fn reserve(&self, bytes: usize) -> Result<MemoryReservation> {
        self.check()?;
        #[cfg(test)]
        self.0.reservations.fetch_add(1, Ordering::Relaxed);
        // Unlimited memory is not counted: nothing reads the total then, and
        // omitting the context avoids cloning and dropping `Arc<State>` on
        // every reservation.
        let context = if self.0.options.max_memory_bytes.is_some() {
            if bytes > 0 {
                charge(
                    &self.0.memory,
                    bytes,
                    self.0.options.max_memory_bytes,
                    "memory bytes",
                )?;
            }
            Some(self.clone())
        } else {
            None
        };
        Ok(MemoryReservation { context, bytes })
    }
    /// Bytes reserved under a memory limit.
    #[cfg(test)]
    pub(crate) fn reserved(&self) -> usize {
        self.0.memory.load(Ordering::Relaxed)
    }
    /// Reservations created so far, successful or not.
    #[cfg(test)]
    pub(crate) fn reservations(&self) -> usize {
        self.0.reservations.load(Ordering::Relaxed)
    }
    pub(crate) fn series(&self) -> Result<()> {
        self.check()?;
        if let Some(limit) = self.0.options.max_series {
            charge(&self.0.series, 1, Some(limit), "series")?;
        }
        Ok(())
    }
    pub(crate) fn sample(&self) -> Result<()> {
        self.samples(1)
    }
    /// Like [`Self::check`] for per-sample iteration: cancellation is checked
    /// every time, the deadline on an iterator's first sample and then every
    /// 64 samples, counted in `poll`, so iteration does not read the clock for
    /// every sample.
    #[inline]
    pub(crate) fn check_polled(&self, poll: &mut u8) -> Result<()> {
        if self.0.options.cancellation.is_cancelled() {
            return Err(ErrorKind::Cancelled.into());
        }
        if let Some(deadline) = self.0.options.deadline {
            if *poll == 0 && Instant::now() >= deadline {
                return Err(ErrorKind::DeadlineExceeded.into());
            }
            *poll = (*poll + 1) & 63;
        }
        Ok(())
    }
    /// [`Self::sample`] with [`Self::check_polled`]'s deadline polling.
    #[inline]
    pub(crate) fn sample_polled(&self, poll: &mut u8) -> Result<()> {
        self.check_polled(poll)?;
        if let Some(limit) = self.0.options.max_samples {
            charge(&self.0.samples, 1, Some(limit), "samples")?;
        }
        Ok(())
    }
    pub(crate) fn samples(&self, count: usize) -> Result<()> {
        self.check()?;
        if let Some(limit) = self.0.options.max_samples {
            charge(&self.0.samples, count, Some(limit), "samples")?;
        }
        Ok(())
    }
    pub(crate) fn max_chunk_bytes(&self) -> Option<usize> {
        self.0.options.max_chunk_bytes
    }
    pub(crate) fn cancellation(&self) -> CancellationToken {
        self.0.options.cancellation.clone()
    }
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.0.options.deadline
    }
    /// Whether the query's working memory is limited.
    pub(crate) fn memory_limited(&self) -> bool {
        self.0.options.max_memory_bytes.is_some()
    }
}

fn charge(
    counter: &AtomicUsize,
    amount: usize,
    maximum: Option<usize>,
    resource: &'static str,
) -> Result<()> {
    let limit = maximum.unwrap_or(usize::MAX);
    let mut old = counter.load(Ordering::Relaxed);
    loop {
        let new = old
            .checked_add(amount)
            .filter(|new| *new <= limit)
            .ok_or_else(|| crate::Error::from(ErrorKind::LimitExceeded { resource, limit }))?;
        match counter.compare_exchange_weak(old, new, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return Ok(()),
            Err(actual) => old = actual,
        }
    }
}

#[derive(Debug)]
pub(crate) struct MemoryReservation {
    // Only set when `max_memory_bytes` is configured, so unlimited
    // reservations never touch `Arc<State>`'s reference count.
    context: Option<QueryContext>,
    bytes: usize,
}

impl MemoryReservation {
    #[inline]
    pub(crate) fn grow(&mut self, context: &QueryContext, additional: usize) -> Result<()> {
        debug_assert!(match &self.context {
            Some(held) => Arc::ptr_eq(&held.0, &context.0),
            None => context.0.options.max_memory_bytes.is_none(),
        });
        context.check()?;
        let bytes = self.bytes.checked_add(additional).ok_or_else(|| {
            crate::Error::from(ErrorKind::LimitExceeded {
                resource: "memory bytes",
                limit: usize::MAX,
            })
        })?;
        if let Some(held) = &self.context
            && additional > 0
        {
            charge(
                &held.0.memory,
                additional,
                held.0.options.max_memory_bytes,
                "memory bytes",
            )?;
        }
        self.bytes = bytes;
        Ok(())
    }

    /// Bytes this reservation holds.
    #[cfg(test)]
    pub(crate) fn charged(&self) -> usize {
        self.bytes
    }

    /// Move up to `bytes` of this reservation's charge to `other`, from the
    /// same query, without changing the shared total, then charge `other`
    /// for any remainder. Retained memory changes owner without a moment
    /// where another query could take its budget, and is not charged twice.
    pub(crate) fn transfer(
        &mut self,
        other: &mut MemoryReservation,
        context: &QueryContext,
        bytes: usize,
    ) -> Result<()> {
        debug_assert!(match (&self.context, &other.context) {
            (Some(left), Some(right)) => {
                Arc::ptr_eq(&left.0, &right.0) && Arc::ptr_eq(&left.0, &context.0)
            }
            (None, None) => context.0.options.max_memory_bytes.is_none(),
            _ => false,
        });
        let moved = bytes.min(self.bytes);
        let total = other.bytes.checked_add(moved).ok_or_else(|| {
            crate::Error::from(ErrorKind::LimitExceeded {
                resource: "memory bytes",
                limit: usize::MAX,
            })
        })?;
        self.bytes -= moved;
        other.bytes = total;
        other.grow(context, bytes - moved)
    }
}

impl Drop for MemoryReservation {
    #[inline]
    fn drop(&mut self) {
        if let Some(context) = &self.context
            && self.bytes > 0
        {
            context.0.memory.fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::Barrier, thread};

    #[test]
    fn concurrent_output_limits_accept_exactly_the_shared_caps() {
        let context = QueryContext::new(QueryOptions {
            max_series: Some(127),
            max_samples: Some(73),
            ..Default::default()
        });
        let start = Barrier::new(8);
        let totals = thread::scope(|scope| {
            let workers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        let mut accepted = (0, 0);
                        for _ in 0..64 {
                            match context.series().as_ref().map_err(|e| e.kind()) {
                                Ok(()) => accepted.0 += 1,
                                Err(ErrorKind::LimitExceeded {
                                    resource: "series",
                                    limit: 127,
                                }) => {}
                                result => panic!("unexpected series result: {result:?}"),
                            }
                            match context.sample().as_ref().map_err(|e| e.kind()) {
                                Ok(()) => accepted.1 += 1,
                                Err(ErrorKind::LimitExceeded {
                                    resource: "samples",
                                    limit: 73,
                                }) => {}
                                result => panic!("unexpected sample result: {result:?}"),
                            }
                        }
                        accepted
                    })
                })
                .collect();
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .fold((0, 0), |total, accepted| {
                    (total.0 + accepted.0, total.1 + accepted.1)
                })
        });
        assert_eq!(totals, (127, 73));
    }

    #[test]
    fn concurrent_reservations_hold_the_cap_until_every_worker_releases() {
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(32),
            ..Default::default()
        });
        let start = Barrier::new(8);
        let held = Barrier::new(8);
        let accepted = thread::scope(|scope| {
            let workers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        let reservation = context.reserve(8);
                        held.wait();
                        let accepted = match &reservation.as_ref().map_err(|e| e.kind()) {
                            Ok(_) => 1,
                            Err(ErrorKind::LimitExceeded {
                                resource: "memory bytes",
                                limit: 32,
                            }) => 0,
                            result => panic!("unexpected reservation: {result:?}"),
                        };
                        drop(reservation);
                        accepted
                    })
                })
                .collect();
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .sum::<usize>()
        });
        assert_eq!(accepted, 4);
        let all = context.reserve(32).unwrap();
        assert!(context.reserve(1).is_err());
        drop(all);
        assert!(context.reserve(32).is_ok());
    }

    #[test]
    fn accounting_overflow_does_not_wrap_or_modify_reservations() {
        // Without a limit, reservations are not added to a shared total, but
        // one reservation still never wraps.
        let context = QueryContext::new(QueryOptions::default());
        let mut reservation = context.reserve(usize::MAX - 1).unwrap();
        assert!(matches!(
            (reservation.grow(&context, 2))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "memory bytes",
                limit: usize::MAX
            })
        ));
        assert_eq!(reservation.bytes, usize::MAX - 1);
        reservation.grow(&context, 1).unwrap();
        reservation.grow(&context, 0).unwrap();
        assert!(context.reserve(1).is_ok());
        drop(reservation);
        assert_eq!(context.0.memory.load(Ordering::Relaxed), 0);
        // With a limit, the shared total does not wrap either.
        let limited = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(usize::MAX),
            ..Default::default()
        });
        let mut reservation = limited.reserve(usize::MAX - 1).unwrap();
        assert!(reservation.grow(&limited, 2).is_err());
        reservation.grow(&limited, 1).unwrap();
        assert!(limited.reserve(1).is_err());
        drop(reservation);
        assert!(limited.reserve(usize::MAX).is_ok());
    }

    #[test]
    fn failed_counter_charge_preserves_room_for_smaller_charge() {
        let counter = AtomicUsize::new(3);
        assert!(charge(&counter, 8, Some(10), "series").is_err());
        assert_eq!(counter.load(Ordering::Relaxed), 3);
        charge(&counter, 7, Some(10), "series").unwrap();
        assert_eq!(counter.load(Ordering::Relaxed), 10);
        assert!(charge(&counter, 1, Some(10), "series").is_err());
        assert_eq!(counter.load(Ordering::Relaxed), 10);
    }

    #[test]
    fn zero_limits_reject_outputs_but_allow_zero_byte_reservations() {
        let context = QueryContext::new(QueryOptions {
            max_series: Some(0),
            max_samples: Some(0),
            max_memory_bytes: Some(0),
            ..Default::default()
        });
        assert!(matches!(
            context.series().as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "series",
                limit: 0
            })
        ));
        assert!(matches!(
            context.sample().as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "samples",
                limit: 0
            })
        ));
        let mut empty = context.reserve(0).unwrap();
        empty.grow(&context, 0).unwrap();
        assert!(empty.grow(&context, 1).is_err());
        assert!(context.reserve(1).is_err());
        drop(empty);
        assert!(context.reserve(0).is_ok());
    }

    #[test]
    fn unlimited_outputs_still_check_cancellation_and_deadlines() {
        let context = QueryContext::new(QueryOptions::default());
        context.series().unwrap();
        context.sample().unwrap();
        let mut reservation = context.reserve(1).unwrap();
        let mut destination = context.reserve(0).unwrap();
        let cancellation = context.0.options.cancellation.clone();
        thread::spawn(move || cancellation.cancel()).join().unwrap();
        assert!(matches!(
            context.series().as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        assert!(matches!(
            context.sample().as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        assert!(matches!(
            (context.reserve(0)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        assert!(matches!(
            (reservation.grow(&context, 0))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        assert!(matches!(
            (reservation.transfer(&mut destination, &context, 1))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        assert_eq!((reservation.bytes, destination.bytes), (0, 1));
        drop((reservation, destination));
        assert_eq!(context.0.memory.load(Ordering::Relaxed), 0);

        let expired = QueryContext::new(QueryOptions {
            deadline: Some(Instant::now()),
            ..Default::default()
        });
        assert!(matches!(
            expired.series().as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::DeadlineExceeded)
        ));
        assert!(matches!(
            expired.sample().as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::DeadlineExceeded)
        ));
        assert!(matches!(
            (expired.reserve(0)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::DeadlineExceeded)
        ));
    }

    #[test]
    fn unlimited_reservations_skip_context_refcount_updates() {
        assert_eq!(
            std::mem::size_of::<MemoryReservation>(),
            2 * std::mem::size_of::<usize>()
        );
        let unlimited = QueryContext::new(QueryOptions::default());
        assert_eq!(Arc::strong_count(&unlimited.0), 1);
        let mut first = unlimited.reserve(64).unwrap();
        let mut second = unlimited.reserve(0).unwrap();
        assert_eq!(Arc::strong_count(&unlimited.0), 1);
        first.grow(&unlimited, 32).unwrap();
        first.transfer(&mut second, &unlimited, 48).unwrap();
        assert_eq!(Arc::strong_count(&unlimited.0), 1);
        assert_eq!((first.bytes, second.bytes), (48, 48));
        drop((first, second));
        assert_eq!(Arc::strong_count(&unlimited.0), 1);

        // With a deadline but no memory limit, reservations still skip Arc
        // refcount churn while grow checks the deadline.
        let timed = QueryContext::new(QueryOptions {
            deadline: Some(Instant::now() + std::time::Duration::from_secs(60)),
            ..Default::default()
        });
        let mut held = timed.reserve(16).unwrap();
        assert_eq!(Arc::strong_count(&timed.0), 1);
        held.grow(&timed, 16).unwrap();
        assert_eq!(Arc::strong_count(&timed.0), 1);
        drop(held);

        // With a memory limit, reservations hold the shared context so Drop
        // releases their bytes even after other handles are gone.
        let limited = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(128),
            ..Default::default()
        });
        assert_eq!(Arc::strong_count(&limited.0), 1);
        let held = limited.reserve(64).unwrap();
        assert_eq!(Arc::strong_count(&limited.0), 2);
        assert_eq!(limited.reserved(), 64);
        drop(held);
        assert_eq!(Arc::strong_count(&limited.0), 1);
        assert_eq!(limited.reserved(), 0);
    }

    #[test]
    fn transfer_moves_charge_without_changing_the_total() {
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(10),
            ..Default::default()
        });
        let mut from = context.reserve(8).unwrap();
        let mut to = context.reserve(0).unwrap();
        from.transfer(&mut to, &context, 6).unwrap();
        assert_eq!((from.bytes, to.bytes, context.reserved()), (2, 6, 8));
        // Beyond the source's charge, the remainder is charged.
        from.transfer(&mut to, &context, 4).unwrap();
        assert_eq!((from.bytes, to.bytes, context.reserved()), (0, 10, 10));
        assert!(from.transfer(&mut to, &context, 1).is_err());
        drop(from);
        assert_eq!(context.reserved(), 10);
        drop(to);
        assert_eq!(context.reserved(), 0);
    }

    #[test]
    fn reservations_are_shared_released_and_failed_growth_is_atomic() {
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(10),
            ..Default::default()
        });
        let mut first = context.reserve(6).unwrap();
        assert!(context.clone().reserve(5).is_err());
        assert!(first.grow(&context, 5).is_err());
        let second = context.reserve(4).unwrap();
        drop(first);
        let third = context.reserve(6).unwrap();
        drop((second, third));
        assert!(context.reserve(10).is_ok());
    }
}
