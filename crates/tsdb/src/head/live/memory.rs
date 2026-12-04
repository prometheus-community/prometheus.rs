//! Memory held by the writable head and its live views, counted on demand.
//!
//! Nothing here runs on the commit or view path: [`LiveHead::memory_stats`]
//! walks the head when asked. Shared allocations (sealed chunk payloads, open
//! chunk buffers, labels, published series) are counted once, by pointer, in
//! the first category that reaches them.

use super::LiveHead;
use crate::head::{
    ChunkPayload, DiskChunk, HeadChunk, HeadChunkData, HeadChunkFile, HeadSample, HeadSeries,
    HeadValue, PendingSeries, ReplayedChunk, float_histogram_bytes, histogram_bytes,
};
use std::{collections::HashSet, ops::RangeInclusive, sync::Arc};

/// Memory a writable [`Db`](crate::Db) head and its live views hold, from
/// [`Db::memory_stats`](crate::Db::memory_stats).
///
/// Byte counts estimate heap payloads: encoded chunks, decoded samples,
/// labels and per-series structures. They exclude the postings index, exemplar
/// storage, WAL buffers and allocator overhead, so they are not a process RSS.
/// The byte categories are disjoint: an allocation several of them reach is
/// counted once, in the first one listed.
///
/// Go has no such statistic: it reports head series and chunk counts only, and
/// its queriers read the live head instead of keeping versions.
///
/// [`Db::memory_stats`](crate::Db::memory_stats) walks every series under the
/// write lock, so it is too slow to poll on every scrape.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct MemoryStats {
    /// Series in the head, like Go's `prometheus_tsdb_head_series`.
    /// Series removed by head truncation are not counted.
    pub series: usize,
    /// Live head versions of views returned by [`Db::view`],
    /// and of a head compaction while it reads the head. [`Db::view`] calls
    /// made while nothing changed return one view once its index is published,
    /// which counts once; concurrent [`Db::view`] calls arriving while an
    /// out-of-lock index or exemplar build is still in flight, or a head
    /// compaction, each register their own version.
    ///
    /// [`Db::view`]: crate::Db::view
    pub views: usize,
    /// Bytes of the head's own state: labels, in-memory chunks (chunks written
    /// to `chunks_head` are disk-backed and keep only their small metadata),
    /// open chunk appenders and decoded histogram and out-of-order samples, and
    /// the series vector's capacity: head GC drops removed series' slots but
    /// keeps the capacity, so this follows the most series the head held
    /// between two collections.
    pub head_bytes: usize,
    /// Older series versions kept because a live view still reads them: one
    /// per series and view version, for each series changed since the view.
    pub kept_series: usize,
    /// Bytes the kept versions hold: their structures, their open chunk
    /// buffers, and chunks the head has dropped since, for example by
    /// truncation after compaction. Dropping the views releases them.
    pub kept_bytes: usize,
    /// Bytes of the buffers that current published open chunks share with
    /// views. Each holds one to two times its open chunk, on top of the
    /// appender's own copy in [`Self::head_bytes`].
    pub open_chunk_buffer_bytes: usize,
    /// Other bytes of the current published series that views read: their
    /// structures and chunk lists. Sealed chunks are shared with the head.
    pub published_bytes: usize,
    /// Bytes of the live views themselves: the series slots each view fills
    /// as it reads, and the lists of positions they cover. A view that reads
    /// every series holds one slot per series, even when the series it reads
    /// are shared with other views.
    pub view_bytes: usize,
}

impl MemoryStats {
    /// The sum of the byte categories.
    pub fn total_bytes(&self) -> usize {
        self.head_bytes
            .saturating_add(self.kept_bytes)
            .saturating_add(self.open_chunk_buffer_bytes)
            .saturating_add(self.published_bytes)
            .saturating_add(self.view_bytes)
    }
}

// Bytes reached since the last `take`, with every shared allocation seen.
#[derive(Default)]
struct Tally {
    seen: HashSet<usize>,
    bytes: usize,
}

impl Tally {
    fn take(&mut self) -> usize {
        std::mem::take(&mut self.bytes)
    }

    fn owned(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_add(bytes);
    }

    // Whether `arc` is reached for the first time; counts it then.
    fn shared<T: ?Sized>(&mut self, arc: &Arc<T>, bytes: impl FnOnce(&T) -> usize) -> bool {
        let first = self.seen.insert(Arc::as_ptr(arc).cast::<()>() as usize);
        if first {
            self.owned(bytes(arc));
        }
        first
    }

    fn vec<T>(&mut self, values: &Vec<T>) {
        self.owned(values.capacity().saturating_mul(size_of::<T>()));
    }

    fn payload(&mut self, payload: &ChunkPayload) {
        self.shared(&payload.bytes, <[u8]>::len);
    }

    fn labels(&mut self, labels: &Arc<[(String, String)]>) {
        self.shared(labels, |labels| {
            labels
                .iter()
                .fold(size_of_val(labels), |total, (name, value)| {
                    total
                        .saturating_add(name.capacity())
                        .saturating_add(value.capacity())
                })
        });
    }

    fn samples(&mut self, samples: &Vec<HeadSample>) {
        self.vec(samples);
        for sample in samples {
            // The sizes of allocated vectors cannot overflow; skip if they did.
            self.owned(match &sample.value {
                HeadValue::Float(_) => 0,
                HeadValue::Histogram(value) => histogram_bytes(value).unwrap_or(0),
                HeadValue::FloatHistogram(value) => float_histogram_bytes(value).unwrap_or(0),
            });
        }
    }

    fn chunks(&mut self, chunks: &Vec<ReplayedChunk>) {
        self.vec(chunks);
        for chunk in chunks {
            self.payload(&chunk.data);
        }
    }

    fn head_chunk_data(&mut self, data: &HeadChunkData) {
        match data {
            HeadChunkData::Owned(bytes) => {
                self.shared(bytes, <[u8]>::len);
            }
            HeadChunkData::Disk { file, .. } => {
                self.shared(file, |_| size_of::<HeadChunkFile>());
            }
        }
    }

    fn head_chunks(&mut self, chunks: &Vec<HeadChunk>) {
        self.vec(chunks);
        for chunk in chunks {
            self.head_chunk_data(&chunk.data);
        }
    }

    fn disk_chunks(&mut self, chunks: &Vec<DiskChunk>) {
        self.vec(chunks);
        for chunk in chunks {
            self.head_chunk_data(&chunk.chunk.data);
        }
    }

    fn pending(&mut self, series: &PendingSeries) {
        self.labels(&series.labels);
        if let Some(aliases) = &series.aliases {
            self.owned(size_of::<Vec<u64>>());
            self.vec(aliases);
        }
        self.disk_chunks(&series.chunks);
        self.samples(&series.in_order);
        self.chunks(&series.in_order_chunks);
        if let Some(chunk) = &series.scalar_chunk {
            self.owned(chunk.capacity());
        }
        self.samples(&series.out_of_order);
        self.chunks(&series.out_of_order_chunks);
        self.vec(&series.tombstones);
        if let Some(head) = &series.snapshot_head {
            self.owned(head.data.capacity());
        }
        if let Some(metadata) = &series.metadata {
            let (_, unit, help) = &**metadata;
            self.owned(size_of::<(u8, String, String)>() + unit.capacity() + help.capacity());
        }
    }

    fn series(&mut self, series: &Arc<HeadSeries>) {
        if !self.shared(series, |_| size_of::<HeadSeries>()) {
            return;
        }
        self.labels(&series.labels);
        self.head_chunks(&series.chunks);
        self.samples(&series.samples);
        self.chunks(&series.in_order_chunks);
        self.samples(&series.out_of_order);
        self.chunks(&series.out_of_order_chunks);
        self.owned(
            series
                .tombstones
                .as_slice()
                .len()
                .saturating_mul(size_of::<RangeInclusive<i64>>()),
        );
    }
}

impl LiveHead {
    /// What the head and its live views hold now; see [`MemoryStats`].
    pub(crate) fn memory_stats(&self) -> MemoryStats {
        let mut tally = Tally::default();
        for handle in self.stripes.iter() {
            let stripe = handle
                .data
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            tally.vec(&stripe.series);
            for series in &stripe.series {
                tally.pending(series);
            }
        }
        {
            let bounds = self
                .bounds
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            tally.vec(&bounds.orphan_tombstones);
            for (_, set) in &bounds.orphan_tombstones {
                tally.owned(
                    set.as_slice()
                        .len()
                        .saturating_mul(size_of::<RangeInclusive<i64>>()),
                );
            }
        }
        let head_bytes = tally.take();
        // Before the published series: a kept version can still be the stale
        // published form of its series until a read rebuilds it.
        let mut kept_series = 0;
        for handle in self.stripes.iter() {
            if !handle.has_kept.load(std::sync::atomic::Ordering::Acquire) {
                continue;
            }
            let stripe = handle
                .data
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for versions in stripe.kept.values() {
                kept_series += versions.len();
                for (_, _, built) in versions {
                    tally.series(&built.0);
                }
            }
        }
        let kept_bytes = tally.take();
        for handle in self.stripes.iter() {
            let stripe = handle
                .data
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for finished in stripe.cache.iter().flatten().flatten() {
                // The open chunk's published payload is its buffer.
                if let Some(chunk) = finished
                    .open
                    .as_ref()
                    .and_then(|open| finished.series.in_order_chunks.get(open.chunk.0))
                {
                    tally.payload(&chunk.data);
                }
            }
        }
        let open_chunk_buffer_bytes = tally.take();
        for handle in self.stripes.iter() {
            let stripe = handle
                .data
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            tally.vec(&stripe.cache);
            for finished in stripe.cache.iter().flatten().flatten() {
                tally.series(&finished.series);
            }
        }
        let published_bytes = tally.take();
        // Snapshot upgraded cells and view count under `view_mtx`, then tally
        // and drop them outside `view_mtx`.
        let (views, active_cells): (usize, Vec<Arc<crate::head::LazyCells>>) = {
            let view = self
                .view
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let views = view.views.values().sum();
            let active_cells = view
                .view_cells
                .iter()
                .filter_map(std::sync::Weak::upgrade)
                .collect();
            (views, active_cells)
        };
        for cells in active_cells {
            tally.shared(&cells.positions, |positions| {
                positions
                    .capacity()
                    .saturating_mul(size_of::<super::SlotId>())
            });
            tally.shared(&cells, |cells| {
                size_of_val(cells) + size_of_val(&*cells.chunks)
            });
            for chunk in cells.chunks.iter().filter_map(std::sync::OnceLock::get) {
                tally.owned(size_of_val(&**chunk));
                for built in chunk.iter().filter_map(std::sync::OnceLock::get) {
                    tally.series(&built.0);
                }
            }
        }
        MemoryStats {
            series: self.live_count(),
            views,
            head_bytes,
            kept_series,
            kept_bytes,
            open_chunk_buffer_bytes,
            published_bytes,
            view_bytes: tally.take(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Db, DbOptions, Histogram, Result};

    fn open(name: &str) -> Result<(std::path::PathBuf, Db)> {
        let path =
            std::env::temp_dir().join(format!("tsdb-rs-memory-unit-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        let db = Db::open_with_options(&path, options())?;
        Ok((path, db))
    }

    fn options() -> DbOptions {
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        }
    }

    // A value whose XOR encoding takes most of its 64 bits.
    fn noisy(i: i64) -> f64 {
        (i as f64 + 0.5).sqrt() * 1e3
    }

    #[test]
    fn head_bytes_count_a_slot_per_series() -> Result<()> {
        let (_path, db) = open("slots")?;
        let mut app = db.appender();
        for s in 0..1000 {
            app.append(None, &[("s", s.to_string())], 0, 1.0)?;
        }
        app.commit()?;
        // Each series has its slot, two labels, a chunk entry and an open
        // chunk buffer of at least 64 bytes; the slot alone is 400+ bytes.
        let per_series = size_of::<PendingSeries>()
            + size_of::<(String, String)>()
            + size_of::<ReplayedChunk>()
            + 64;
        assert!(db.memory_stats()?.head_bytes >= 1000 * per_series);
        Ok(())
    }

    #[test]
    fn head_bytes_grow_with_the_open_chunk() -> Result<()> {
        let (_path, db) = open("open")?;
        let mut app = db.appender();
        let series = app.append(None, &[("s", "a")], 0, noisy(0))?;
        app.commit()?;
        let start = db.memory_stats()?.head_bytes;
        let mut app = db.appender();
        for i in 1..100 {
            app.append(Some(series), &[("s", "a")], i * 1000, noisy(i))?;
        }
        app.commit()?;
        // 99 more samples in the same open chunk, at 4+ bytes each.
        assert!(db.memory_stats()?.head_bytes >= start + 99 * 4);
        Ok(())
    }

    #[test]
    fn head_bytes_count_decoded_histograms() -> Result<()> {
        let (_path, db) = open("histograms")?;
        let mut app = db.appender();
        let histogram = Histogram {
            count: 5,
            zero_count: 5,
            ..Default::default()
        };
        let mut series = None;
        for i in 0..100 {
            series =
                Some(app.append_histogram(series, &[("s", "h")], i * 1000, histogram.clone())?);
        }
        app.commit()?;
        let decoded = size_of::<HeadSample>() + size_of::<Histogram>();
        assert!(db.memory_stats()?.head_bytes >= 100 * decoded);
        Ok(())
    }

    #[test]
    fn head_bytes_exclude_disk_backed_reloaded_head_chunks() -> Result<()> {
        let (path, db) = open("reloaded")?;
        let mut app = db.appender();
        let mut refs = [None; 10];
        for i in 0..1200 {
            for (s, reference) in refs.iter_mut().enumerate() {
                *reference =
                    Some(app.append(*reference, &[("s", s.to_string())], i * 1000, noisy(i))?);
            }
        }
        app.commit()?;
        // Closing writes all but each series' newest chunk to chunks_head;
        // reopening loads them as disk-backed persisted head chunks.
        drop(db);
        let db = Db::open_with_options(&path, options())?;
        let mut persisted = 0;
        {
            let view = db.view()?;
            for series in view.head_reader().series() {
                for chunk in series.chunks().filter(|chunk| chunk.is_persisted()) {
                    persisted += chunk.encoded()?.bytes().len();
                }
            }
        }
        assert!(persisted >= 10 * 8 * 120 * 4);
        let slots = 10 * size_of::<PendingSeries>();
        let head_bytes = db.memory_stats()?.head_bytes;
        assert!(head_bytes >= slots);
        assert!(
            head_bytes < slots + persisted / 2,
            "reloaded disk-backed chunks should not sit in head_bytes: head_bytes={head_bytes}, slots={slots}, persisted={persisted}"
        );
        let _ = std::fs::remove_dir_all(&path);
        Ok(())
    }
}
