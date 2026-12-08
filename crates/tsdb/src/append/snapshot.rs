//! Snapshots for [`Db`], following Go's `DB.Snapshot` and `Block.Snapshot`.

use super::compaction::{head_block_series, write_block};
use super::*;
use crate::{Block, BlockCompaction};
use std::fs;
use std::path::{Component, Path, PathBuf};

impl Db {
    /// Snapshot the current persisted blocks into `dir` and, when `with_head`
    /// is true, write the in-order head as one additional block there, like Go
    /// `DB.Snapshot`.
    ///
    /// Persisted blocks are hard-linked into `dir` (so `dir` must be on the
    /// same filesystem), preserving each block's discovered directory name,
    /// linking only the validated chunk segments, and resolving symlinked
    /// block files before linking. Because this database replaces `meta.json`
    /// and `tombstones` by atomic rename and never mutates block files in
    /// place, subsequent deletions, compactions, and tombstone cleanups on the
    /// source database leave the snapshot untouched.
    ///
    /// As in Go (`RangeHead.Chunks`), `with_head` writes in-order head samples
    /// only (out-of-order head samples are excluded), leaves the live head and
    /// WAL untouched, and writes no head block when the in-order head is empty.
    /// Returns an error if an included head sample is at `i64::MAX`, which
    /// cannot fit in a block's half-open `[min_time, max_time)` range.
    ///
    /// `dir` must not already exist, must not name the database's root
    /// directory or any database-managed storage path (`wal`, `wbl`,
    /// `chunks_head`, `lock`, block directories, or temporary directories),
    /// and must not have a valid ULID as its directory name. Subdirectories
    /// like `<root>/snapshots/<name>` are allowed. The entire backup is
    /// assembled in an exclusively created sibling staging directory and
    /// published in one atomic rename, so a failed or interrupted snapshot
    /// leaves no partial backup, never replaces an existing directory's
    /// ACLs/permissions, and never deletes pre-existing files.
    pub fn snapshot(&self, dir: impl AsRef<Path>, with_head: bool) -> Result<()> {
        if self.inner.is_closed() {
            return Err(ErrorKind::Closed.into());
        }
        let raw = dir.as_ref();
        if is_ulid_name(raw) {
            return Err(
                ErrorKind::InvalidData("cannot snapshot into directory with ULID name").into(),
            );
        }
        let resolved = resolve_path(raw, true)?;
        validate_target_path(&resolved, &self.inner.root, &[])?;

        // Require a fresh destination before taking locks or creating anything
        // on disk so we never mix old/new blocks, follow a dangling symlink at
        // the destination name, or replace an existing directory's ACLs.
        for candidate in [raw, resolved.as_path()] {
            match fs::symlink_metadata(candidate) {
                Ok(_) => {
                    return Err(ErrorKind::InvalidData("snapshot directory already exists").into());
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }

        let name = resolved
            .file_name()
            .ok_or(ErrorKind::InvalidData("invalid snapshot directory"))?;
        let parent_path = resolved
            .parent()
            .ok_or(ErrorKind::InvalidData("invalid snapshot directory"))?;

        let inner = &*self.inner;
        let _compacting = inner
            .compacting
            .lock()
            .map_err(|_| crate::Error::from(ErrorKind::WritesDisabled))?;

        // Validate against loaded blocks (including symlinked `chunks`
        // directories) before creating destination parent directories.
        {
            if inner.is_closed() {
                return Err(ErrorKind::Closed.into());
            }
            let db_bounds = inner.db_bounds_read()?;
            validate_target_path(&resolved, &self.inner.root, db_bounds.store.blocks())?;
        }

        fs::create_dir_all(parent_path)?;
        let parent = parent_path.canonicalize()?;
        let final_dir = parent.join(name);
        if fs::symlink_metadata(&final_dir).is_ok() {
            return Err(ErrorKind::InvalidData("snapshot directory already exists").into());
        }

        // Open the parent directory for syncing before publishing so a
        // non-readable parent (e.g. mode 0300) fails before rename rather than
        // after publishing the snapshot.
        #[cfg(unix)]
        let parent_dir = fs::File::open(&parent)?;

        // Fence briefly under `epoch_gate.write()` (~2 µs) to snapshot blocks
        // and register the lazy view epoch, then run the stripe scan off-lock!
        let (blocks, head_scan) = {
            let _gate = inner.epoch_gate_write()?;
            if inner.is_closed() {
                return Err(ErrorKind::Closed.into());
            }
            let (store, float_encoding) = inner.store_and_encoding();
            let blocks: Vec<Arc<Block>> = store.blocks().to_vec();
            validate_target_path(&final_dir, &self.inner.root, &blocks)?;
            let head_scan = if with_head {
                inner.head.time_range().map(|(mint, maxt)| {
                    let scan = inner.head.begin_lazy_series_scan();
                    (scan, mint, maxt, float_encoding)
                })
            } else {
                None
            };
            (blocks, head_scan)
        };
        let head = head_scan.map(|(scan, mint, maxt, float_encoding)| {
            let weak = Arc::downgrade(&self.inner);
            let (series, symbols) = inner.head.complete_lazy_series_scan(
                scan,
                |epoch, min_valid_time, gc_cutoff, gc_active_mint| {
                    Arc::new(ViewSource {
                        inner: weak,
                        epoch,
                        min_valid_time,
                        gc_cutoff,
                        gc_active_mint,
                    }) as Arc<dyn crate::head::SeriesSource>
                },
            );
            (series, mint, maxt, symbols, float_encoding)
        });

        // Stage the complete backup beside the destination and publish it in
        // one atomic rename.
        let stage = create_exclusive_stage(&parent)?;
        let result = (|| -> Result<()> {
            for block in &blocks {
                snapshot_block(block, &stage)?;
            }
            if let Some((series, mint, maxt, symbols, float_encoding)) = head {
                write_head_snapshot(
                    &stage,
                    series,
                    mint,
                    maxt,
                    inner.max_block_chunk_segment_size,
                    &symbols,
                    float_encoding,
                )?;
            }
            crate::head::live::sync_dir(&stage)?;
            if fs::symlink_metadata(&final_dir).is_ok() {
                return Err(ErrorKind::InvalidData("snapshot directory already exists").into());
            }
            fs::rename(&stage, &final_dir)?;
            Ok(())
        })();
        if let Err(error) = result {
            let _ = fs::remove_dir_all(&stage);
            return Err(error);
        }
        #[cfg(unix)]
        parent_dir.sync_all()?;
        Ok(())
    }
}

fn write_head_snapshot(
    stage: &Path,
    series: crate::head::SeriesSet,
    mint: i64,
    maxt: i64,
    segment_size: u64,
    symbols: &[Arc<[(String, String)]>],
    encoding: crate::FloatChunkEncoding,
) -> Result<()> {
    let block_max = match maxt.checked_add(1) {
        Some(block_max) => block_max,
        None => {
            // A half-open block [mint, max_time) cannot represent a sample at
            // i64::MAX (deletions and queries require timestamp < max_time).
            // Check whether any non-deleted in-order sample actually exists at
            // i64::MAX; an empty head (e.g. after rollback) writes no block.
            let mut max_chunk_end: Option<i64> = None;
            head_block_series(
                &series,
                mint,
                i128::from(i64::MAX) + 1,
                encoding,
                &mut |(_, chunks)| {
                    for (_, end, _, _) in chunks {
                        if end == i64::MAX {
                            return Err(ErrorKind::InvalidData(
                                "head sample at i64::MAX cannot fit half-open block range",
                            )
                            .into());
                        }
                        max_chunk_end = Some(max_chunk_end.map_or(end, |prev| prev.max(end)));
                    }
                    Ok(())
                },
            )?;
            let Some(actual_max) = max_chunk_end else {
                drop(series);
                return Ok(());
            };
            actual_max + 1
        }
    };
    let table = std::cell::OnceCell::new();
    write_block(
        stage,
        mint,
        block_max,
        segment_size,
        || table.get_or_init(|| crate::head::live::symbol_table(symbols)),
        |sink| {
            let produced = head_block_series(&series, mint, i128::from(block_max), encoding, sink);
            drop(series);
            produced
        },
        |_| Ok(BlockCompaction::default()),
    )?;
    Ok(())
}

// Resolve `raw` from its deepest existing canonical ancestor, following any
// symlinks (including dangling symlinks in intermediate ancestors) so
// validation catches managed paths before creating any directory on disk.
fn resolve_path(raw: &Path, reject_missing_parent_dir: bool) -> Result<PathBuf> {
    let mut current = if raw.is_absolute() {
        raw.to_path_buf()
    } else {
        std::env::current_dir()?.join(raw)
    };
    let mut hops = 0usize;
    'resolve: loop {
        let mut existing = current.as_path();
        let mut tail = Vec::new();
        loop {
            match existing.canonicalize() {
                Ok(mut resolved) => {
                    for component in tail.into_iter().rev() {
                        match component {
                            Component::Normal(part) => resolved.push(part),
                            Component::CurDir => {}
                            Component::ParentDir => {
                                if reject_missing_parent_dir {
                                    return Err(ErrorKind::InvalidData(
                                        "snapshot path traverses a non-existent directory",
                                    )
                                    .into());
                                }
                                resolved.pop();
                            }
                            Component::RootDir | Component::Prefix(_) => {}
                        }
                    }
                    return Ok(resolved);
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    if let Ok(meta) = fs::symlink_metadata(existing)
                        && meta.file_type().is_symlink()
                    {
                        hops += 1;
                        if hops > 40 {
                            return Err(ErrorKind::InvalidData(
                                "too many symbolic links in snapshot path",
                            )
                            .into());
                        }
                        let link = fs::read_link(existing)?;
                        let mut next = if link.is_absolute() {
                            link
                        } else {
                            existing
                                .parent()
                                .unwrap_or_else(|| Path::new("/"))
                                .join(link)
                        };
                        for component in tail.into_iter().rev() {
                            match component {
                                Component::Normal(part) => next.push(part),
                                Component::CurDir => {}
                                Component::ParentDir => {
                                    if reject_missing_parent_dir {
                                        return Err(ErrorKind::InvalidData(
                                            "snapshot path traverses a non-existent directory",
                                        )
                                        .into());
                                    }
                                    next.push("..");
                                }
                                Component::RootDir | Component::Prefix(_) => {}
                            }
                        }
                        current = next;
                        continue 'resolve;
                    }
                    let Some(component) = existing.components().next_back() else {
                        return Ok(current);
                    };
                    tail.push(component);
                    let Some(parent) = existing.parent() else {
                        return Ok(current);
                    };
                    existing = parent;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
}

fn validate_target_path(resolved: &Path, root: &Path, blocks: &[Arc<Block>]) -> Result<()> {
    if resolved == root {
        return Err(ErrorKind::InvalidData("cannot snapshot into base directory").into());
    }
    if is_ulid_name(resolved) {
        return Err(ErrorKind::InvalidData("cannot snapshot into directory with ULID name").into());
    }
    if let Ok(rel) = resolved.strip_prefix(root)
        && let Some(Component::Normal(first)) = rel.components().next()
        && is_db_managed_child(first)
    {
        return Err(
            ErrorKind::InvalidData("cannot snapshot into database-managed directory").into(),
        );
    }
    let check_managed = |path: &Path| -> Result<()> {
        if let Ok(managed) = resolve_path(path, false)
            && (resolved == managed || resolved.starts_with(&managed))
        {
            return Err(
                ErrorKind::InvalidData("cannot snapshot into database-managed directory").into(),
            );
        }
        Ok(())
    };
    // Check against canonicalized targets of existing managed entries under
    // `root` (e.g. symlinked `wal`, `wbl`, `chunks_head`, block dirs, their
    // `chunks/` subdirs, and `wal/checkpoint.*` directories).
    if let Ok(entries) = fs::read_dir(root) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            if is_db_managed_child(&name) {
                let entry_path = entry.path();
                check_managed(&entry_path)?;
                if name.as_encoded_bytes() == b"wal" {
                    if let Ok(wal_entries) = fs::read_dir(&entry_path) {
                        for wal_entry in wal_entries.flatten() {
                            if wal_entry
                                .file_name()
                                .as_encoded_bytes()
                                .starts_with(b"checkpoint.")
                            {
                                check_managed(&wal_entry.path())?;
                            }
                        }
                    }
                } else {
                    check_managed(&entry_path.join("chunks"))?;
                }
            }
        }
    }
    for block in blocks {
        check_managed(block.path())?;
        check_managed(&block.path().join("chunks"))?;
    }
    Ok(())
}

fn is_db_managed_child(name: &std::ffi::OsStr) -> bool {
    let bytes = name.as_encoded_bytes();
    matches!(bytes, b"wal" | b"wbl" | b"chunks_head" | b"lock")
        || bytes.starts_with(b"chunk_snapshot.")
        || is_tmp_dir(bytes)
        || is_temp_checkpoint(bytes)
        || name
            .to_str()
            .is_some_and(|s| s.parse::<crate::ulid::Ulid>().is_ok())
}

fn is_ulid_name(path: &Path) -> bool {
    path.to_str()
        .is_some_and(|s| s.parse::<crate::ulid::Ulid>().is_ok())
        || path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|s| s.parse::<crate::ulid::Ulid>().is_ok())
}

fn create_exclusive_stage(parent: &Path) -> Result<PathBuf> {
    for _ in 0..8 {
        let nonce = crate::ulid::Ulid::generate()?;
        let candidate = parent.join(format!(".snapshot-{nonce}.tmp"));
        match fs::create_dir(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(ErrorKind::InvalidData("failed to create exclusive snapshot staging directory").into())
}

fn hard_link_file(src: &Path, dst: &Path) -> Result<()> {
    let resolved = if fs::symlink_metadata(src)?.file_type().is_symlink() {
        fs::canonicalize(src)?
    } else {
        src.to_path_buf()
    };
    fs::hard_link(resolved, dst)?;
    Ok(())
}

// Hard-link a block's immutable files into `<stage>/<discovered_name>`,
// preserving the discovered block directory name, linking only validated chunk
// segments, and resolving symlinks.
fn snapshot_block(block: &Block, stage: &Path) -> Result<()> {
    let name = block
        .path()
        .file_name()
        .ok_or(ErrorKind::InvalidData("block directory has no name"))?;
    let block_dir = stage.join(name);
    let chunks_dir = block_dir.join("chunks");
    fs::create_dir(&block_dir)?;
    fs::create_dir(&chunks_dir)?;
    for file in ["meta.json", "index"] {
        hard_link_file(&block.path().join(file), &block_dir.join(file))?;
    }
    let tombstones = block.path().join("tombstones");
    match fs::symlink_metadata(&tombstones) {
        Ok(_) => hard_link_file(&tombstones, &block_dir.join("tombstones"))?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    for segment in block.segment_paths() {
        let file_name = segment
            .file_name()
            .ok_or(ErrorKind::InvalidData("chunk segment has no file name"))?;
        hard_link_file(segment, &chunks_dir.join(file_name))?;
    }
    crate::head::live::sync_dir(&chunks_dir)?;
    crate::head::live::sync_dir(&block_dir)?;
    Ok(())
}
