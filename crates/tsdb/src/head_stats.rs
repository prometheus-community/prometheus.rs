//! Go `Head.Stats`, cardinality statistics and head time bounds.
//!
//! Go reports an empty head with `MinTime = MaxInt64` and `MaxTime = MinInt64`
//! (and the same sentinels for out-of-order bounds). Rust maps each sentinel
//! to `None`; [`HeadReader::meta`] keeps Go's raw values.
use std::{cmp::Ordering, collections::BinaryHeap};

use crate::{
    BlockCompaction, BlockMeta, BlockStats, HeadReader, Tsdb,
    head::{HeadSeries, HeadValue},
    histogram_common::STALE_NAN,
};

/// Go's fixed head identity, `0000000000XXXXXXXXXXXXHEAD`.
pub const HEAD_ULID: &str = "0000000000XXXXXXXXXXXXHEAD";

/// One cardinality statistic, like Go `index.Stat`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostingsStat {
    /// Metric name, label name, or `name=value` pair.
    pub name: String,
    /// Series count, distinct value count or label memory size.
    pub count: u64,
}

/// Highest-cardinality statistics, like Go `index.PostingsStats`.
///
/// Each list holds at most `limit` entries in descending count order. Go
/// breaks ties by map iteration order, which is randomized; Rust selects and
/// orders equal counts by ascending name, which is one of Go's possible results.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PostingsStats {
    /// Series per value of the requested label (`seriesCountByMetricName`).
    pub cardinality_metrics_stats: Vec<PostingsStat>,
    /// Distinct values per label name (`labelValueCountByLabelName`).
    pub cardinality_label_stats: Vec<PostingsStat>,
    /// Approximate label memory per label name (`memoryInBytesByLabelName`).
    pub label_value_stats: Vec<PostingsStat>,
    /// Series per `name=value` pair (`seriesCountByLabelValuePair`).
    pub label_value_pairs_stats: Vec<PostingsStat>,
    /// Number of distinct label pairs.
    pub num_label_pairs: usize,
}

/// Go `Head.Stats`, as served by `/api/v1/status/tsdb`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeadStats {
    /// Retained head series.
    pub num_series: u64,
    /// Lowest in-order head time, or `None` for Go's `MaxInt64` sentinel.
    pub min_time: Option<i64>,
    /// Highest in-order head time, or `None` for Go's `MinInt64` sentinel.
    pub max_time: Option<i64>,
    /// Cardinality statistics.
    pub index_posting_stats: PostingsStats,
}

/// Go stringlabels `labels.SizeOfLabels` for one copy of a label.
///
/// Go panics for strings longer than 2^24 bytes; Rust counts their four-byte
/// length prefix instead.
fn label_size(name: &str, value: &str) -> u64 {
    let size = |s: &str| s.len() as u64 + if s.len() < 255 { 1 } else { 4 };
    size(name).wrapping_add(size(value))
}

struct Entry {
    count: u64,
    name: String,
}

// The heap top is the worst retained entry: lowest count, then largest name.
impl Ord for Entry {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .count
            .cmp(&self.count)
            .then_with(|| self.name.cmp(&other.name))
    }
}
impl PartialOrd for Entry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Entry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Entry {}

/// A bounded top-N selection holding at most `limit` names.
struct TopN {
    limit: usize,
    heap: BinaryHeap<Entry>,
}

impl TopN {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            heap: BinaryHeap::new(),
        }
    }
    fn offer(&mut self, count: u64, parts: &[&str]) {
        if self.limit == 0 {
            return;
        }
        if self.heap.len() < self.limit {
            self.heap.push(Entry {
                count,
                name: parts.concat(),
            });
            return;
        }
        let mut worst = self.heap.peek_mut().expect("nonzero limit");
        let better = count > worst.count
            || (count == worst.count
                && parts.iter().flat_map(|p| p.bytes()).lt(worst.name.bytes()));
        if better {
            // Reuse the evicted allocation; dropping `PeekMut` restores order.
            worst.count = count;
            worst.name.clear();
            for part in parts {
                worst.name.push_str(part);
            }
        }
    }
    fn finish(self) -> Vec<PostingsStat> {
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|e| PostingsStat {
                name: e.name,
                count: e.count,
            })
            .collect()
    }
}

fn postings_stats_from_runs<'a>(
    runs: impl Iterator<Item = (&'a str, &'a str, u64)>,
    label: &str,
    limit: usize,
) -> PostingsStats {
    let mut metrics = TopN::new(limit);
    let mut labels = TopN::new(limit);
    let mut memory = TopN::new(limit);
    let mut value_pairs = TopN::new(limit);
    let mut num_label_pairs = 0usize;
    // Runs arrive sorted by name and value; each entry is one Go postings list.
    let mut runs = runs.peekable();
    while let Some((name, first_value, first_count)) = runs.next() {
        let (mut values, mut size) = (0u64, 0u64);
        let mut value = first_value;
        let mut count = first_count;
        loop {
            values += 1;
            if name == label {
                metrics.offer(count, &[value]);
            }
            value_pairs.offer(count, &[name, "=", value]);
            size = size.wrapping_add(label_size(name, value).wrapping_mul(count));
            match runs.next_if(|&(n, _, _)| n == name) {
                Some((_, v, c)) => {
                    value = v;
                    count = c;
                }
                None => break,
            }
        }
        labels.offer(values, &[name]);
        num_label_pairs += values as usize;
        memory.offer(size, &[name]);
    }
    PostingsStats {
        cardinality_metrics_stats: metrics.finish(),
        cardinality_label_stats: labels.finish(),
        label_value_stats: memory.finish(),
        label_value_pairs_stats: value_pairs.finish(),
        num_label_pairs,
    }
}

#[cfg(test)]
fn postings_stats<'a>(
    pairs: impl Iterator<Item = (&'a str, &'a str)>,
    label: &str,
    limit: usize,
) -> PostingsStats {
    let mut pairs = pairs.peekable();
    let runs = std::iter::from_fn(move || {
        let (name, value) = pairs.next()?;
        let mut count = 1u64;
        while pairs.next_if(|&(n, v)| n == name && v == value).is_some() {
            count += 1;
        }
        Some((name, value, count))
    });
    postings_stats_from_runs(runs, label, limit)
}

/// The staleness and type of the newest in-order WAL sample, like Go
/// `memSeries.sampleState`. Persisted head chunks do not set this state; a
/// chunk snapshot restores it.
fn sample_state(series: &HeadSeries) -> (bool, bool) {
    // Scalar runs are encoded; the newest chunk then holds the newest sample.
    if let Some(chunk) = series.in_order_chunks.last().filter(|c| c.is_encoded()) {
        if let Some(stale) = chunk.last_stale {
            return (stale, false);
        }
        let last = crate::ChunkSamples::new(chunk.encoding, &chunk.data)
            .ok()
            .and_then(|samples| samples.map_while(Result::ok).last());
        if let Some(crate::Sample {
            value: crate::SampleValue::Float(value),
            ..
        }) = last
        {
            return (value.to_bits() == STALE_NAN, false);
        }
    }
    match series.samples.last().map(|s| &s.value) {
        None => series.restored_state.unwrap_or((false, false)),
        Some(HeadValue::Float(v)) => (v.to_bits() == STALE_NAN, false),
        Some(HeadValue::Histogram(h)) => (h.sum.to_bits() == STALE_NAN, true),
        Some(HeadValue::FloatHistogram(h)) => (h.sum.to_bits() == STALE_NAN, true),
    }
}

/// [`sample_state`]'s type alone. An encoded newest chunk holds scalars, so
/// cached scalar state decides immediately and uncached chunks need only their
/// first sample rather than decoding the whole chunk.
fn is_native_histogram(series: &HeadSeries) -> bool {
    if let Some(chunk) = series.in_order_chunks.last().filter(|c| c.is_encoded())
        && chunk.last_stale.is_none()
        && crate::ChunkSamples::new(chunk.encoding, &chunk.data)
            .ok()
            .and_then(|mut samples| samples.next())
            .is_some_and(|sample| {
                matches!(
                    sample,
                    Ok(crate::Sample {
                        value: crate::SampleValue::Float(_),
                        ..
                    })
                )
            })
    {
        return false;
    }
    sample_state(series).1
}

impl<'a> HeadReader<'a> {
    /// Retained head series, like Go `Head.NumSeries`.
    pub fn num_series(self) -> u64 {
        self.head.series.len() as u64
    }

    /// Lowest in-order head time, like Go `Head.MinTime`.
    ///
    /// `None` is Go's `MaxInt64` uninitialized sentinel. A default
    /// [`Tsdb`] with in-order blocks starts at the last block's maximum time.
    pub fn min_time(self) -> Option<i64> {
        self.head.time_range.as_ref().map(|r| *r.start())
    }

    /// Highest in-order head time, like Go `Head.MaxTime`.
    /// `None` is Go's `MinInt64` sentinel.
    pub fn max_time(self) -> Option<i64> {
        self.head.time_range.as_ref().map(|r| *r.end())
    }

    /// Lowest replayed out-of-order time, like Go `Head.MinOOOTime`.
    /// `None` is Go's `MaxInt64` sentinel.
    pub fn min_ooo_time(self) -> Option<i64> {
        self.head
            .out_of_order_time_range
            .as_ref()
            .map(|r| *r.start())
    }

    /// Highest replayed out-of-order time, like Go `Head.MaxOOOTime`.
    /// `None` is Go's `MinInt64` sentinel.
    pub fn max_ooo_time(self) -> Option<i64> {
        self.head.out_of_order_time_range.as_ref().map(|r| *r.end())
    }

    /// Go `Head.Meta`: [`HEAD_ULID`], raw Go time sentinels and series count.
    ///
    /// Unlike persisted blocks, `max_time` is the inclusive newest timestamp.
    pub fn meta(self) -> BlockMeta {
        BlockMeta {
            ulid: HEAD_ULID.to_owned(),
            min_time: self.min_time().unwrap_or(i64::MAX),
            max_time: self.max_time().unwrap_or(i64::MIN),
            version: 0,
            stats: BlockStats {
                num_series: self.num_series(),
                ..Default::default()
            },
            compaction: BlockCompaction::default(),
        }
    }

    /// Series whose newest in-order WAL sample is a stale marker, like Go
    /// `Head.NumStaleSeries` after replay. Persisted-chunk samples do not count.
    ///
    /// With a chunk snapshot, restored last values count too. Go keeps the
    /// gauge across the head reset after a failed or discarded snapshot, so
    /// the stale series that snapshot loaded stay counted.
    pub fn num_stale_series(self) -> u64 {
        self.head.stale_series_drift
            + self
                .head
                .series
                .iter_batched()
                .filter(|s| sample_state(s).0)
                .count() as u64
    }

    /// Series whose newest in-order WAL sample is a native histogram, like Go
    /// `Head.NumNativeHistogramSeries` after replay.
    pub fn num_native_histogram_series(self) -> u64 {
        self.head
            .series
            .iter_batched()
            .filter(|s| is_native_histogram(s))
            .count() as u64
    }

    /// Retained head tombstone intervals, like Go `Head.Tombstones().Total()`.
    ///
    /// Includes chunk-snapshot tombstones of references without a series.
    pub fn tombstones_total(self) -> u64 {
        self.head.orphan_tombstones
            + self
                .head
                .series
                .iter_batched()
                .map(|s| s.tombstones.as_slice().len() as u64)
                .sum::<u64>()
    }

    /// Go `Head.PostingsCardinalityStats` over retained head series.
    ///
    /// `label` selects the metric-style statistics, normally `__name__`.
    /// This scans every retained label pair once and allocates at most `limit`
    /// entries per list. Go caches results for 30 seconds; an immutable snapshot
    /// needs no cache.
    pub fn postings_cardinality_stats(self, label: &str, limit: usize) -> PostingsStats {
        let runs = self
            .head
            .index
            .label_pair_runs(&self.head.series)
            .map(|((n, v), count)| (n.as_str(), v.as_str(), count));
        postings_stats_from_runs(runs, label, limit)
    }

    /// Go `Head.Stats`: series count, in-order bounds and cardinality statistics.
    pub fn stats(self, label: &str, limit: usize) -> HeadStats {
        HeadStats {
            num_series: self.num_series(),
            min_time: self.min_time(),
            max_time: self.max_time(),
            index_posting_stats: self.postings_cardinality_stats(label, limit),
        }
    }
}

impl Tsdb {
    /// Go `DB.StartTime`: the first block's minimum time, else the head minimum.
    ///
    /// Blocks are ordered by minimum time. `None` is Go's `MaxInt64` empty-head
    /// sentinel when no block is retained.
    pub fn start_time(&self) -> Option<i64> {
        self.store()
            .blocks()
            .first()
            .map(|b| b.meta().min_time)
            .or_else(|| self.head_reader().min_time())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(stats: &[PostingsStat]) -> Vec<(&str, u64)> {
        stats.iter().map(|s| (s.name.as_str(), s.count)).collect()
    }

    #[test]
    fn ties_prefer_smaller_names_and_sizes_follow_stringlabels() {
        let pairs = [
            ("__name__", "a"),
            ("__name__", "b"),
            ("__name__", "b"),
            ("__name__", "c"),
            ("__name__", "c"),
            ("job", "x"),
        ];
        let stats = postings_stats(pairs.into_iter(), "__name__", 2);
        assert_eq!(
            names(&stats.cardinality_metrics_stats),
            [("b", 2), ("c", 2)]
        );
        assert_eq!(
            names(&stats.cardinality_label_stats),
            [("__name__", 3), ("job", 1)]
        );
        assert_eq!(stats.num_label_pairs, 4);
        assert_eq!(
            names(&stats.label_value_stats),
            [("__name__", 5 * 11), ("job", 4 + 2)]
        );
        assert_eq!(label_size(&"n".repeat(254), ""), 255 + 1);
        assert_eq!(label_size(&"n".repeat(255), ""), 259 + 1);
        let empty = PostingsStats {
            num_label_pairs: 4,
            ..Default::default()
        };
        assert_eq!(postings_stats(pairs.into_iter(), "", 0), empty);
    }

    fn empty_series() -> HeadSeries {
        HeadSeries {
            reference: 1,
            labels: std::sync::Arc::from([]),
            chunks: Vec::new(),
            samples: Vec::new(),
            in_order_chunks: Vec::new(),
            out_of_order: Vec::new(),
            out_of_order_chunks: Vec::new(),
            out_of_order_active_start: 0,
            tombstones: crate::tombstones::IntervalSet::default(),
            open_snapshot_chunk: false,
            restored_state: None,
        }
    }

    // Reference implementation that always decodes an encoded newest scalar chunk.
    fn decoded_sample_state(series: &HeadSeries) -> (bool, bool) {
        if let Some(chunk) = series.in_order_chunks.last().filter(|c| c.is_encoded()) {
            let last = crate::ChunkSamples::new(chunk.encoding, &chunk.data)
                .ok()
                .and_then(|samples| samples.map_while(Result::ok).last());
            if let Some(crate::Sample {
                value: crate::SampleValue::Float(value),
                ..
            }) = last
            {
                return (value.to_bits() == STALE_NAN, false);
            }
        }
        match series.samples.last().map(|s| &s.value) {
            None => series.restored_state.unwrap_or((false, false)),
            Some(HeadValue::Float(v)) => (v.to_bits() == STALE_NAN, false),
            Some(HeadValue::Histogram(h)) => (h.sum.to_bits() == STALE_NAN, true),
            Some(HeadValue::FloatHistogram(h)) => (h.sum.to_bits() == STALE_NAN, true),
        }
    }

    #[test]
    fn cached_scalar_state_avoids_decoding_and_keeps_layout_size() {
        use crate::head::{ChunkPayload, HeadChunk, ReplayedChunk};
        use std::mem::size_of;

        // `last_stale: Option<bool>` fits into `ReplayedChunk`'s existing padding.
        assert_eq!(
            size_of::<ReplayedChunk>(),
            4 * size_of::<usize>() + size_of::<ChunkPayload>() + 2 * size_of::<i64>()
        );

        // Undecodable bytes prove `sample_state` and `is_native_histogram` use
        // `last_stale` without decoding `chunk.data`.
        let mut stale = empty_series();
        let mut chunk = ReplayedChunk::new(0..0, 1, 0);
        chunk.data = vec![0xff].into();
        chunk.last_stale = Some(true);
        stale.in_order_chunks.push(chunk);
        assert_eq!(sample_state(&stale), (true, false));
        assert!(!is_native_histogram(&stale));

        let mut fresh = empty_series();
        fresh.restored_state = Some((true, true));
        let mut chunk = ReplayedChunk::new(0..0, 4, 0);
        chunk.data = vec![0xff].into();
        chunk.last_stale = Some(false);
        fresh.in_order_chunks.push(chunk);
        assert_eq!(sample_state(&fresh), (false, false));
        assert!(!is_native_histogram(&fresh));

        // Without cached state, fallback matches full-chunk decoding and
        // preserves restored-state fallback on corrupt payloads.
        let mut uncached_corrupt = empty_series();
        uncached_corrupt.restored_state = Some((true, true));
        let mut chunk = ReplayedChunk::new(0..0, 1, 0);
        chunk.data = vec![0xff].into();
        uncached_corrupt.in_order_chunks.push(chunk);
        assert_eq!(sample_state(&uncached_corrupt), (true, true));
        assert!(is_native_histogram(&uncached_corrupt));

        for encoding in [
            crate::FloatChunkEncoding::Xor,
            crate::FloatChunkEncoding::Xor2,
        ] {
            let tag = match encoding {
                crate::FloatChunkEncoding::Xor => 1,
                crate::FloatChunkEncoding::Xor2 => 4,
            };
            for (value, expected) in [(1.5, false), (f64::from_bits(STALE_NAN), true)] {
                let mut builder = crate::scalar_chunk::ScalarChunk::encoded(encoding).unwrap();
                builder.append(10, None, 1.0);
                builder.append(20, None, value);
                let mut uncached = empty_series();
                let mut chunk = ReplayedChunk::new(0..0, tag, 0);
                chunk.data = builder.bytes().into();
                uncached.in_order_chunks.push(chunk);
                assert_eq!(sample_state(&uncached), (expected, false));
                assert!(!is_native_histogram(&uncached));
            }
        }

        // Corrupt persisted head chunks never affect `sample_state` and keep
        // snapshot-restored state intact.
        let mut disk = empty_series();
        disk.restored_state = Some((true, false));
        disk.chunks.push(HeadChunk {
            out_of_order: false,
            encoding: 1,
            data: vec![0xffu8].into(),
            min_time: 10,
            max_time: 20,
            min_valid_time: 0,
        });
        assert_eq!(sample_state(&disk), (true, false));
        assert!(!is_native_histogram(&disk));
    }

    #[test]
    fn num_stale_series_matches_full_decode_across_replay_and_live_refresh() -> crate::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static NEXT: AtomicUsize = AtomicUsize::new(0);

        let stale_f64 = f64::from_bits(STALE_NAN);
        let check_head = |reader: HeadReader<'_>, expected_stale: u64, expected_hist: u64| {
            assert_eq!(reader.num_stale_series(), expected_stale);
            assert_eq!(reader.num_native_histogram_series(), expected_hist);
            for series in reader.head.series.iter() {
                if let Some(chunk) = series.in_order_chunks.last().filter(|c| c.is_encoded()) {
                    assert!(
                        chunk.last_stale.is_some(),
                        "replayed/live encoded scalar chunk must cache last_stale"
                    );
                }
                assert_eq!(sample_state(series), decoded_sample_state(series));
                assert_eq!(is_native_histogram(series), decoded_sample_state(series).1);
            }
        };

        for encoding in [
            crate::FloatChunkEncoding::Xor,
            crate::FloatChunkEncoding::Xor2,
        ] {
            let dir = std::env::temp_dir().join(format!(
                "tsdb-head-stats-stale-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&dir)?;
            let _cleanup = DeferRemove(dir.clone());

            let replay = crate::ReplayOptions {
                float_chunk_encoding: encoding,
                samples_per_chunk: 2,
                chunk_range_ms: 100,
                ..Default::default()
            };
            let options = crate::DbOptions {
                replay: replay.clone(),
                ..Default::default()
            };
            let db = crate::Db::open_with_options(&dir, options)?;

            let hist = |count: u64, sum: f64| crate::Histogram {
                count,
                zero_count: count,
                sum,
                ..Default::default()
            };
            let fhist = |count: f64, sum: f64| crate::FloatHistogram {
                count,
                zero_count: count,
                sum,
                ..Default::default()
            };

            // Commit 1: fresh float, non-stale NaN float, int histogram, float
            // histogram, and mixed float->histogram->float series.
            let mut app = db.appender();
            let s_toggle = app.append(None, &[("__name__", "toggle")], 10, 1.0)?;
            let s_nan = app.append(None, &[("__name__", "nan")], 10, f64::NAN)?;
            let s_hist = app.append_histogram(None, &[("__name__", "hist")], 10, hist(1, 2.0))?;
            let s_fhist =
                app.append_float_histogram(None, &[("__name__", "fhist")], 10, fhist(1.0, 3.0))?;
            let s_mixed = app.append(None, &[("__name__", "mixed")], 10, 4.0)?;
            app.commit()?;
            check_head(db.view()?.head_reader(), 0, 2);

            // Commit 2: in-place `refresh` marks `s_toggle` stale and marks both
            // histograms stale; `s_mixed` switches to a histogram.
            let mut app = db.appender();
            app.append(Some(s_toggle), &[("__name__", "toggle")], 20, stale_f64)?;
            app.append(Some(s_nan), &[("__name__", "nan")], 20, f64::NAN)?;
            app.append_histogram(
                Some(s_hist),
                &[("__name__", "hist")],
                20,
                crate::Histogram {
                    sum: stale_f64,
                    ..Default::default()
                },
            )?;
            app.append_float_histogram(
                Some(s_fhist),
                &[("__name__", "fhist")],
                20,
                crate::FloatHistogram {
                    sum: stale_f64,
                    ..Default::default()
                },
            )?;
            app.append_histogram(Some(s_mixed), &[("__name__", "mixed")], 20, hist(2, 5.0))?;
            app.commit()?;
            check_head(db.view()?.head_reader(), 3, 3);

            // Commit 3: in-place `refresh` clears `s_toggle` staleness, then a
            // chunk cut (past chunk_range_ms=100) seals the old scalar chunk
            // and appends a stale marker in a new chunk; `s_mixed` returns to a
            // stale float; `s_hist` becomes non-stale again.
            let mut app = db.appender();
            app.append(Some(s_toggle), &[("__name__", "toggle")], 30, 9.0)?;
            app.commit()?;
            check_head(db.view()?.head_reader(), 2, 3);

            let mut app = db.appender();
            app.append(Some(s_toggle), &[("__name__", "toggle")], 250, stale_f64)?;
            app.append_histogram(Some(s_hist), &[("__name__", "hist")], 250, hist(3, 7.0))?;
            app.append(Some(s_mixed), &[("__name__", "mixed")], 240, 6.0)?;
            app.append(Some(s_mixed), &[("__name__", "mixed")], 250, stale_f64)?;
            app.commit()?;
            // Stale: s_toggle (float), s_fhist (float histogram), s_mixed (float).
            // Native histograms: s_hist, s_fhist.
            check_head(db.view()?.head_reader(), 3, 2);

            // Tombstones covering the stale sample do not change num_stale_series.
            db.delete(0..=1000, &[crate::Matcher::equal("__name__", "toggle")])?;
            check_head(db.view()?.head_reader(), 3, 2);

            drop(db);

            // Reopen via WAL replay and verify identical cached state and counts.
            let tsdb = Tsdb::open_with_options(&dir, replay)?;
            check_head(tsdb.head_reader(), 3, 2);
        }
        Ok(())
    }

    struct DeferRemove(std::path::PathBuf);
    impl Drop for DeferRemove {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}
