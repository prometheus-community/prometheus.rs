//! Immutable compatibility with Go's separate DBReadOnly query path.
use crate::ErrorKind;
use crate::{
    Block, ReplayOptions, Result, Store, TsdbQuerier,
    head::{HeadSnapshot, head_files},
};
use std::{
    fs,
    ops::Range,
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
};

/// An immutable directory view using Go DBReadOnly block and replay semantics.
///
/// Block discovery and head replay are lazy. Healthy parents and deletable blocks
/// remain visible. Queries ending before the last block's maximum time skip WAL
/// replay, even after another query has loaded the head. Files must remain stable
/// for the handle's entire lifetime; there is no live refresh or ingestion API.
///
/// Like Go `OpenDBReadOnly`, opening takes no directory lock and never creates a
/// lock file, so it can read a directory owned by a running Prometheus or a
/// locked [`crate::Tsdb`]. Nothing then prevents that owner from compacting or
/// deleting blocks; buffered reads may fail and mapped reads require the
/// [`Self::open_mmap`] immutability contract regardless.
///
/// Every method takes `&self` and the handle is `Send + Sync`: several queriers,
/// direct blocks and [`Self::replay_stats`] can be used at the same time, from
/// one thread or many. Returned stores and queriers borrow this handle.
/// Successful loading is cached and runs once even under concurrent callers;
/// queries over the same immutable snapshot share the loaded data while
/// retaining independent cursors and query budgets. A failed load is not
/// cached, so a later call retries it.
#[derive(Debug)]
pub struct ReadOnlyDb {
    root: PathBuf,
    options: ReplayOptions,
    store: OnceLock<Store>,
    head: OnceLock<HeadSnapshot>,
    empty_head: HeadSnapshot,
    head_files: OnceLock<Vec<(u64, PathBuf)>>,
    /// Serializes lazy loading so concurrent callers do not replay twice.
    loading: Mutex<()>,
    #[cfg(feature = "mmap")]
    mapped: bool,
}
impl ReadOnlyDb {
    /// Resolve the directory without locking, opening blocks or replaying its WAL.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_options(path, ReplayOptions::read_only())
    }
    /// Open with explicit replay policies and limits.
    /// Start with [`ReplayOptions::read_only`] to retain Go DBReadOnly defaults.
    pub fn open_with_options(path: impl AsRef<Path>, options: ReplayOptions) -> Result<Self> {
        let root = path.as_ref().canonicalize()?;
        Ok(Self {
            root,
            options,
            store: OnceLock::new(),
            head: OnceLock::new(),
            empty_head: HeadSnapshot::empty(),
            head_files: OnceLock::new(),
            loading: Mutex::new(()),
            #[cfg(feature = "mmap")]
            mapped: false,
        })
    }
    /// Lazily map immutable block and `chunks_head` files, with Go DBReadOnly replay defaults.
    ///
    /// # Safety
    /// Every block and `chunks_head` file opened through this handle must remain
    /// unchanged and untruncated until the handle, its borrowers and every
    /// [`Block`] returned by [`Self::block`] are dropped: an owned block keeps
    /// its files mapped after the handle is gone.
    #[cfg(feature = "mmap")]
    #[allow(unsafe_code)]
    pub unsafe fn open_mmap(path: impl AsRef<Path>) -> Result<Self> {
        // SAFETY: the caller guarantees immutability of every opened block and head-chunk file.
        unsafe { Self::open_mmap_with_options(path, ReplayOptions::read_only()) }
    }
    /// Lazily map immutable block and `chunks_head` files with explicit replay policies and limits.
    ///
    /// # Safety
    /// The immutability requirements of [`Self::open_mmap`] apply to every block
    /// and `chunks_head` file.
    #[cfg(feature = "mmap")]
    #[allow(unsafe_code)]
    pub unsafe fn open_mmap_with_options(
        path: impl AsRef<Path>,
        options: ReplayOptions,
    ) -> Result<Self> {
        let mut db = Self::open_with_options(path, options)?;
        db.mapped = true;
        Ok(db)
    }
    /// Return the cached value, or run `load` once under the loading lock.
    /// A failed load leaves the cell empty so a later call retries it.
    fn get_or_load<'a, T>(
        &self,
        cell: &'a OnceLock<T>,
        load: impl FnOnce() -> Result<T>,
    ) -> Result<&'a T> {
        if let Some(value) = cell.get() {
            return Ok(value);
        }
        // A panic in another loader leaves no partial state behind the guard.
        let _guard = self.loading.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(value) = cell.get() {
            return Ok(value);
        }
        let value = load()?;
        Ok(cell.get_or_init(|| value))
    }
    /// Inspect retained blocks and opening diagnostics, loading them once if needed.
    #[cfg_attr(feature = "mmap", allow(unsafe_code))]
    pub fn store(&self) -> Result<&Store> {
        self.get_or_load(&self.store, || {
            #[cfg(feature = "mmap")]
            if self.mapped {
                // SAFETY: open_mmap's caller guarantees all block-file immutability.
                return unsafe { Store::open_read_only_mmap(&self.root) };
            }
            Store::open_read_only(&self.root)
        })
    }
    /// Check head-file headers once, as every query does before its replay gate.
    fn head_files(&self) -> Result<&[(u64, PathBuf)]> {
        self.get_or_load(&self.head_files, || head_files(&self.root))
            .map(Vec::as_slice)
    }
    /// Replay the head once, with the last block in minimum-time order as cutoff.
    #[cfg_attr(feature = "mmap", allow(unsafe_code))]
    fn head(&self, cutoff: i64) -> Result<&HeadSnapshot> {
        let files = self.head_files()?;
        self.get_or_load(&self.head, || {
            #[cfg(feature = "mmap")]
            if self.mapped {
                // SAFETY: open_mmap's caller guarantees `chunks_head` file immutability.
                return unsafe {
                    HeadSnapshot::open_read_only_mmap(&self.root, cutoff, &self.options, files)
                };
            }
            HeadSnapshot::open_read_only(&self.root, cutoff, &self.options, files)
        })
    }
    /// The replay cutoff: the last block's maximum time, or `i64::MIN` without blocks.
    fn cutoff(store: &Store) -> i64 {
        store
            .blocks()
            .last()
            .map_or(i64::MIN, |b| b.meta().max_time)
    }
    /// Query samples or encoded chunks over a half-open millisecond range.
    /// Head replay uses the last block in minimum-time order, not the largest end.
    /// As in Go DBReadOnly, shard hints fail when a head reader participates.
    /// Empty and reversed ranges are accepted and use Go's `maxt = end - 1`.
    pub fn querier(&self, range: Range<i64>) -> Result<TsdbQuerier<'_>> {
        let store = self.store()?;
        self.head_files()?;
        let cutoff = Self::cutoff(store);
        let head = if range.end.saturating_sub(1) >= cutoff {
            self.head(cutoff)?
        } else {
            &self.empty_head
        };
        Ok(
            TsdbQuerier::new(store, head, self.options.float_chunk_encoding, range)?
                .with_head_sharding(false),
        )
    }
    /// Load the head as a query reaching the last block's maximum time would.
    ///
    /// Go DBReadOnly exposes no head; this view reports the head its queries
    /// build, for [`crate::HeadReader`] statistics and time bounds.
    pub fn head_reader(&self) -> Result<crate::HeadReader<'_>> {
        let cutoff = Self::cutoff(self.store()?);
        Ok(crate::HeadReader {
            head: self.head(cutoff)?,
        })
    }
    /// Inspect successful replay observations, or `None` before head loading succeeds.
    /// An earlier-ending query may omit the cached head without clearing these stats.
    pub fn replay_stats(&self) -> Option<&crate::ReplayStats> {
        self.head.get().map(|head| head.stats())
    }

    /// Open a named block independently of discovery filtering or metadata identity.
    /// Validate chunk-directory presence and segment headers before returning it.
    /// Like Go `DBReadOnly.Block`, each call opens a new, caller-owned block.
    /// A block from a mapped handle stays mapped, under `open_mmap`'s
    /// immutability contract, until it is dropped, even after the handle.
    #[cfg_attr(feature = "mmap", allow(unsafe_code))]
    pub fn block(&self, name: &str) -> Result<Block> {
        let path = self.root.join(name);
        #[cfg(feature = "mmap")]
        if self.mapped {
            // SAFETY: open_mmap's caller guarantees all opened block-file immutability.
            return unsafe { Block::open_mmap(path) };
        }
        Block::open(path)
    }
    /// Return the first lexicographic entry with the largest positive ULID timestamp.
    /// Entry type and block metadata are not consulted; zero timestamps do not qualify.
    pub fn last_block_id(&self) -> Result<String> {
        let mut names = fs::read_dir(&self.root)?
            .map(|e| e.map(|e| e.file_name()))
            .collect::<std::io::Result<Vec<_>>>()?;
        names.sort();
        let mut latest = None;
        let mut max_time = 0;
        for name in names {
            let Some(name) = name.to_str() else { continue };
            if let Some(time) = crate::block_meta::ulid_time(name)
                && time > max_time
            {
                max_time = time;
                latest = Some(name.to_owned());
            }
        }
        latest.ok_or_else(|| crate::Error::from(ErrorKind::InvalidData("no blocks found")))
    }
}
