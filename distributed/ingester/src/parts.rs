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

//! Local `.vortex` parts on disk.
//!
//! Parts live at `<data_dir>/parts/<tenant_id>/<seq>.vortex`, where `<seq>` is a zero-padded,
//! 20-digit number that increases with every part across all tenants and restarts. Within a
//! tenant, a part with a higher `<seq>` holds samples committed later, so merges that let later
//! inputs win must read parts in `<seq>` order.
//!
//! Parts are removed once they are uploaded, so the parts on disk cannot tell which sequence
//! numbers were used. `<data_dir>/next_seq` records a high-water mark instead: no part ever got a
//! number at or above it. It is raised 1024 numbers at a time, with `write`, `fsync`, and
//! rename, before any of them is used.
//!
//! A part is listed only once it is durable and counted in [`LocalParts::bytes`], so that an
//! uploader never ships, or removes, a part that is still being written.

use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use prometheus_vortex::TEMP_FILE_PREFIX;

use crate::{Error, Result, validate_tenant_id};

/// File extension of local parts.
pub const PART_EXTENSION: &str = "vortex";
/// Subdirectory of the data directory that holds one directory of parts per tenant.
const PARTS_DIR: &str = "parts";
/// Digits of the zero-padded sequence number in part file names.
const SEQ_DIGITS: usize = 20;
/// File in the data directory that one ingester at a time holds a lock on.
const LOCK_FILE: &str = "lock";
/// File in the data directory that holds the sequence high-water mark.
const SEQ_FILE: &str = "next_seq";
/// Temporary file that [`SEQ_FILE`] is written to before it is renamed into place.
const SEQ_TMP_FILE: &str = ".next_seq.tmp";
/// Sequence numbers reserved with one write of [`SEQ_FILE`]. A restart skips the unused ones.
const SEQ_BLOCK: u64 = 1024;
/// Entries of the data directory that the ingester writes itself.
const OWN_ENTRIES: [&str; 4] = [LOCK_FILE, PARTS_DIR, SEQ_FILE, SEQ_TMP_FILE];
/// Entries that a freshly formatted volume already has, which do not make it someone else's.
const VOLUME_ENTRIES: [&str; 1] = ["lost+found"];

/// An immutable `.vortex` part on local disk.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Part {
    /// Tenant the samples belong to.
    pub tenant_id: String,
    /// Sequence number. Within a tenant, higher numbers hold samples committed later.
    pub seq: u64,
    /// Path of the file.
    pub path: PathBuf,
    /// Size of the file in bytes.
    pub size_bytes: u64,
}

/// The parts directory, with the next sequence number and the bytes all parts take up.
#[derive(Debug)]
pub(crate) struct LocalParts {
    /// Locked for as long as this exists, so that a second ingester cannot reuse sequence numbers.
    _lock: fs::File,
    data_dir: PathBuf,
    dir: PathBuf,
    /// Also holds the parts that are being written, so that a part gets its number and is hidden
    /// at once.
    seq: Mutex<SeqRange>,
    bytes: AtomicU64,
    /// Counts the changes of `bytes` by [`NewPart::added`] and [`LocalParts::remove`], which hold
    /// it while they change `bytes`, so that [`LocalParts::recount`] can tell whether its scan is
    /// stale.
    changes: Mutex<u64>,
    /// Removals that may have deleted their file without changing `bytes` yet, which a recount
    /// would subtract a second time. A recount keeps the old count while there are any.
    removing: AtomicUsize,
}

/// A part that is being written, from [`LocalParts::next`].
///
/// [`LocalParts::list`] does not return it until [`added`](Self::added) counts its bytes.
/// Dropping it without that or [`discard`](Self::discard), for example on a panic between the
/// rename and the count, keeps it hidden until the ingester restarts, because its file may not be
/// durable.
#[derive(Debug)]
pub(crate) struct NewPart {
    parts: Arc<LocalParts>,
    seq: u64,
    path: PathBuf,
    /// Keeps the part from being listed after it is dropped. Cleared only once the part is counted
    /// or its file is gone.
    hidden: bool,
}

impl NewPart {
    /// Returns where to write the part.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Records that the part was written durably with `size_bytes`, and lists it.
    pub(crate) fn added(mut self, size_bytes: u64) {
        // Counted before it is listed, so that a concurrent `remove` subtracts what was added.
        self.parts
            .change_bytes(|bytes| bytes.saturating_add(size_bytes));
        self.hidden = false;
    }

    /// Removes the file of a part whose write failed, so that its table is written into a new part
    /// and the file, which may not be durable, is never listed.
    ///
    /// If the file cannot be removed, the part stays hidden from [`LocalParts::list`] until the
    /// ingester restarts, so that no uploader takes it and [`LocalParts::remove`] never subtracts
    /// its bytes, which were never added.
    pub(crate) fn discard(self) {
        self.discard_with(|path| fs::remove_file(path));
    }

    /// Like [`discard`](Self::discard), removing the file with `remove`, which tests make fail.
    fn discard_with(mut self, remove: impl FnOnce(&Path) -> io::Result<()>) {
        match skip_not_found(remove(&self.path)) {
            Ok(_) => self.hidden = false,
            Err(e) => eprintln!(
                "warning: could not remove {} after writing it failed, so it is not listed until \
                 restart: {e}",
                self.path.display()
            ),
        }
    }
}

impl Drop for NewPart {
    fn drop(&mut self) {
        if !self.hidden {
            self.parts.lock_seq().pending.remove(&self.seq);
        }
    }
}

/// Sequence numbers that can be used without writing [`SEQ_FILE`], and those in use.
#[derive(Debug)]
struct SeqRange {
    next: u64,
    /// The high-water mark on disk.
    end: u64,
    /// Sequence numbers of parts that are being written, which [`LocalParts::list`] hides.
    pending: HashSet<u64>,
}

impl LocalParts {
    /// Opens the parts directory under `data_dir`, creating it if missing, and counts the parts
    /// found in it.
    ///
    /// Fails with [`Error::DataDirLocked`] while another ingester has `data_dir` open.
    ///
    /// Fails with [`Error::UnexpectedFile`] when `data_dir` holds files of something else and no
    /// parts directory yet, so that a mistyped path, such as a Prometheus TSDB directory, is not
    /// filled. Hidden entries and `lost+found` are allowed.
    ///
    /// Removes temporary files of writes that a crash interrupted. Once the parts directory exists,
    /// files and directories that are neither parts nor hidden are left alone, ignored, and
    /// reported on stderr, so that a stray file does not keep the ingester from starting while its
    /// parts wait on disk.
    pub(crate) fn open(data_dir: &Path) -> Result<Self> {
        let dir = data_dir.join(PARTS_DIR);
        if !dir.is_dir() {
            check_unused(data_dir)?;
        }
        create_dir_synced(data_dir)?;
        let lock_path = data_dir.join(LOCK_FILE);
        let lock = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&lock_path)?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => return Err(Error::DataDirLocked(lock_path)),
            Err(fs::TryLockError::Error(e)) => return Err(e.into()),
        }
        create_dir_synced(&dir)?;
        let mut parts = Self {
            _lock: lock,
            data_dir: data_dir.to_owned(),
            dir,
            seq: Mutex::new(SeqRange {
                next: 0,
                end: 0,
                pending: HashSet::new(),
            }),
            bytes: AtomicU64::new(0),
            changes: Mutex::new(0),
            removing: AtomicUsize::new(0),
        };
        let found = parts.scan(true)?;
        // Parts written by a version without the high-water mark, or one that lost it, still count.
        // `found` is sorted by tenant first, so the highest seq may be in any tenant.
        let after_found = match found.iter().max_by_key(|p| p.seq) {
            None => 0,
            Some(max) => max
                .seq
                .checked_add(1)
                .ok_or_else(|| Error::UnexpectedFile(max.path.clone()))?,
        };
        let next = read_seq_file(&data_dir.join(SEQ_FILE))?.max(after_found);
        let bytes = found.iter().map(|p| p.size_bytes).sum();
        let range = parts.seq.get_mut().unwrap_or_else(PoisonError::into_inner);
        range.next = next;
        range.end = next;
        parts.bytes.store(bytes, Ordering::Relaxed);
        Ok(parts)
    }

    /// Returns the bytes all parts take up on disk.
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// Returns all parts that are written and counted, sorted by tenant and then by sequence
    /// number.
    pub(crate) fn list(&self) -> Result<Vec<Part>> {
        self.list_with(|| {}, || {})
    }

    /// Like [`list`](Self::list), calling `before_scan` between taking what is pending and the
    /// scan, and `after_scan` between the scan and the filtering, where tests change what is
    /// pending.
    fn list_with(
        &self,
        before_scan: impl FnOnce(),
        after_scan: impl FnOnce(),
    ) -> Result<Vec<Part>> {
        // Taken before the scan: a part that was being written then may have failed and been
        // removed by the time the scan finds it, and one that got its number after this has not
        // been counted yet. Both are left for the next call.
        let (next, pending) = {
            let range = self.lock_seq();
            (range.next, range.pending.clone())
        };
        before_scan();
        let mut parts = self.scan(false)?;
        after_scan();
        parts.retain(|p| p.seq < next && !pending.contains(&p.seq));
        Ok(parts)
    }

    fn lock_seq(&self) -> std::sync::MutexGuard<'_, SeqRange> {
        self.seq.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Changes `bytes` with `f` and counts the change, see [`recount`](Self::recount).
    fn change_bytes(&self, f: impl Fn(u64) -> u64) {
        let mut changes = self.changes.lock().unwrap_or_else(PoisonError::into_inner);
        let bytes = self.bytes.load(Ordering::Relaxed);
        self.bytes.store(f(bytes), Ordering::Relaxed);
        *changes += 1;
    }

    /// Returns the next part of `tenant_id`, creating its directory if missing. This does blocking
    /// file I/O.
    ///
    /// Fails with [`Error::UnexpectedFile`] if the tenant's entry is not a directory, such as a
    /// symlink, which [`list`](Self::list) would skip, or a file.
    pub(crate) fn next(self: &Arc<Self>, tenant_id: &str) -> Result<NewPart> {
        validate_tenant_id(tenant_id)?;
        let dir = self.dir.join(tenant_id);
        match fs::symlink_metadata(&dir) {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => return Err(Error::UnexpectedFile(dir)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                match fs::create_dir(&dir) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                        if !fs::symlink_metadata(&dir)?.is_dir() {
                            return Err(Error::UnexpectedFile(dir));
                        }
                    }
                    Err(e) => return Err(e.into()),
                }
                sync_dir(&self.dir)?;
            }
            Err(e) => return Err(e.into()),
        }
        let seq = self.next_seq()?;
        Ok(NewPart {
            parts: Arc::clone(self),
            seq,
            path: dir.join(part_file_name(seq)),
            hidden: true,
        })
    }

    /// Takes the next sequence number, raising the high-water mark on disk first if needed, and
    /// hides it from [`list`](Self::list) before the file can exist.
    fn next_seq(&self) -> Result<u64> {
        let mut range = self.lock_seq();
        let seq = range.next;
        let after = seq
            .checked_add(1)
            .ok_or_else(|| io::Error::other("part sequence numbers are exhausted"))?;
        if seq >= range.end {
            let end = seq.saturating_add(SEQ_BLOCK);
            write_seq_file(&self.data_dir, end)?;
            range.end = end;
        }
        range.next = after;
        range.pending.insert(seq);
        Ok(seq)
    }

    /// Deletes a part. Deleting a part that is already gone succeeds.
    ///
    /// Fails with [`Error::UnknownPart`] unless `part` is one that [`list`](Self::list) can return:
    /// its path must be where its tenant and sequence number put it, it must not be being
    /// written, and it and its tenant's entry must be a file and a directory, not symlinks. The
    /// bytes it frees are taken from the file, not from `part`.
    pub(crate) fn remove(&self, part: &Part) -> Result<()> {
        self.remove_with(part, || {})
    }

    /// Like [`remove`](Self::remove), calling `after_unlink` between deleting the file and
    /// counting it, where tests recount.
    fn remove_with(&self, part: &Part, after_unlink: impl FnOnce()) -> Result<()> {
        validate_tenant_id(&part.tenant_id)?;
        let unknown = || Error::UnknownPart(part.path.clone());
        let path = self
            .dir
            .join(&part.tenant_id)
            .join(part_file_name(part.seq));
        if part.path != path {
            return Err(unknown());
        }
        {
            let range = self.lock_seq();
            if part.seq >= range.next || range.pending.contains(&part.seq) {
                return Err(unknown());
            }
        }
        /// Ends the removal once `bytes` reflects it, or the file was not deleted.
        struct Removing<'a>(&'a AtomicUsize);
        impl Drop for Removing<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        // Like `next` and `list`, which skip a tenant entry that is not a directory. Through a
        // symlink, the file to delete would be outside the parts directory and never counted.
        let tenant_dir = parent_dir(&path);
        match skip_not_found(fs::symlink_metadata(tenant_dir))? {
            None => return Ok(()),
            Some(metadata) if metadata.is_dir() => {}
            Some(_) => return Err(unknown()),
        }
        self.removing.fetch_add(1, Ordering::SeqCst);
        let removing = Removing(&self.removing);
        let size_bytes = match skip_not_found(fs::symlink_metadata(&path))? {
            None => return Ok(()),
            Some(metadata) if metadata.is_file() => metadata.len(),
            Some(_) => return Err(unknown()),
        };
        let removed = fs::remove_file(&path);
        after_unlink();
        match removed {
            Ok(()) => {
                // Saturate, so that the count cannot wrap if parts were deleted behind our back.
                self.change_bytes(|bytes| bytes.saturating_sub(size_bytes));
                drop(removing);
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        }
        if let Some(dir) = path.parent() {
            sync_dir(dir)?;
        }
        Ok(())
    }

    /// Recounts the bytes of the parts on disk, so that parts deleted behind
    /// [`remove`](Self::remove)'s back stop counting. Returns the new count.
    ///
    /// Must not run while a part is being written, which [`NewPart::added`] could otherwise count
    /// twice or not at all. Keeps the old count if the directory cannot be read, or if a part was
    /// added or removed during the scan, or is being removed, which the scan may then have seen
    /// or not. Counts only listed parts: a part whose failed write could not be removed was never
    /// added, so it is never subtracted either.
    pub(crate) fn recount(&self) -> u64 {
        self.recount_with(|| {})
    }

    /// Like [`recount`](Self::recount), calling `after_scan` before the count is stored, where
    /// tests remove parts.
    fn recount_with(&self, after_scan: impl FnOnce()) -> u64 {
        let before = *self.changes.lock().unwrap_or_else(PoisonError::into_inner);
        let Ok(found) = self.list() else {
            return self.bytes();
        };
        let bytes = found.iter().map(|p| p.size_bytes).sum();
        after_scan();
        let changes = self.changes.lock().unwrap_or_else(PoisonError::into_inner);
        // A removal ends only after it changed `bytes`, which counts as a change, so one that
        // deleted its file before the scan is seen here either way.
        if *changes != before || self.removing.load(Ordering::SeqCst) > 0 {
            return self.bytes();
        }
        self.bytes.store(bytes, Ordering::Relaxed);
        bytes
    }

    /// Lists the parts. Entries that disappear while scanning, because a part was removed at the
    /// same time, are skipped.
    ///
    /// When `opening`, temporary files are removed and ignored entries are reported.
    fn scan(&self, opening: bool) -> Result<Vec<Part>> {
        let ignore = |path: PathBuf| {
            if opening {
                eprintln!(
                    "warning: ignoring {}, which is not a part; move it out of the data directory",
                    path.display()
                );
            }
        };
        let mut parts = Vec::new();
        for tenant in fs::read_dir(&self.dir)? {
            let tenant = tenant?;
            let name = tenant.file_name();
            let Some(name) = name.to_str() else {
                ignore(tenant.path());
                continue;
            };
            if name.starts_with('.') {
                continue;
            }
            let Some(file_type) = skip_not_found(tenant.file_type())? else {
                continue;
            };
            if !file_type.is_dir() || validate_tenant_id(name).is_err() {
                ignore(tenant.path());
                continue;
            }
            let Some(files) = skip_not_found(fs::read_dir(tenant.path()))? else {
                continue;
            };
            let mut removed = false;
            for file in files {
                let file = file?;
                let path = file.path();
                let file_name = file.file_name();
                let Some(file_name) = file_name.to_str() else {
                    ignore(path);
                    continue;
                };
                if file_name.starts_with(TEMP_FILE_PREFIX) {
                    if opening && skip_not_found(fs::remove_file(&path))?.is_some() {
                        removed = true;
                    }
                    continue;
                }
                if file_name.starts_with('.') {
                    continue;
                }
                let Some(seq) = parse_part_file_name(file_name) else {
                    ignore(path);
                    continue;
                };
                let Some(metadata) = skip_not_found(file.metadata())? else {
                    continue;
                };
                if !metadata.is_file() {
                    ignore(path);
                    continue;
                }
                parts.push(Part {
                    tenant_id: name.to_owned(),
                    seq,
                    path,
                    size_bytes: metadata.len(),
                });
            }
            if removed {
                sync_dir(&tenant.path())?;
            }
        }
        parts.sort_by(|a, b| a.tenant_id.cmp(&b.tenant_id).then(a.seq.cmp(&b.seq)));
        Ok(parts)
    }
}

/// Turns `NotFound` into `None`, for entries that were removed after the directory was read.
fn skip_not_found<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Fails if `data_dir` has entries that are neither the ingester's own, hidden, nor those of a fresh
/// volume.
fn check_unused(data_dir: &Path) -> Result<()> {
    let entries = match fs::read_dir(data_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let known = name.to_str().is_some_and(|name| {
            name.starts_with('.') || OWN_ENTRIES.contains(&name) || VOLUME_ENTRIES.contains(&name)
        });
        if !known {
            return Err(Error::UnexpectedFile(entry.path()));
        }
    }
    Ok(())
}

/// Reads the high-water mark, or 0 if there is none yet.
fn read_seq_file(path: &Path) -> Result<u64> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e.into()),
    };
    text.trim()
        .parse()
        .map_err(|_| Error::UnexpectedFile(path.to_owned()))
}

/// Replaces the high-water mark with `end`, durably.
fn write_seq_file(data_dir: &Path, end: u64) -> io::Result<()> {
    use std::io::Write;

    let tmp = data_dir.join(SEQ_TMP_FILE);
    let mut file = fs::File::create(&tmp)?;
    writeln!(file, "{end}")?;
    file.sync_all()?;
    drop(file);
    fs::rename(&tmp, data_dir.join(SEQ_FILE))?;
    sync_dir(data_dir)
}

fn part_file_name(seq: u64) -> String {
    format!("{seq:0SEQ_DIGITS$}.{PART_EXTENSION}")
}

fn parse_part_file_name(name: &str) -> Option<u64> {
    let digits = name.strip_suffix(PART_EXTENSION)?.strip_suffix('.')?;
    if digits.len() != SEQ_DIGITS || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// Creates `dir` and its missing ancestors, and syncs the parent of each, so that the new
/// entries survive a crash.
fn create_dir_synced(dir: &Path) -> io::Result<()> {
    create_dir_synced_with(dir, sync_dir)
}

/// Like [`create_dir_synced`], syncing with `sync`, which tests record.
fn create_dir_synced_with(
    dir: &Path,
    mut sync: impl FnMut(&Path) -> io::Result<()>,
) -> io::Result<()> {
    // Deepest first. The empty path is the current directory of a relative `dir`.
    let missing: Vec<&Path> = dir
        .ancestors()
        .take_while(|d| !d.as_os_str().is_empty() && !d.is_dir())
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    fs::create_dir_all(dir)?;
    for created in missing {
        sync(parent_dir(created))?;
    }
    Ok(())
}

/// Returns the directory that holds `path`'s entry, `.` for a single relative component.
fn parent_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

/// Makes renames, creations, and deletions in `dir` durable.
fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    fs::File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sequence_numbers_keep_increasing_after_parts_are_removed() {
        let dir = std::env::temp_dir().join(format!("prom-ingester-seq-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let take = |parts: &Arc<LocalParts>| {
            let part = parts.next("a").unwrap();
            let seq = part.seq;
            fs::write(part.path(), b"part").unwrap();
            part.added(4);
            seq
        };
        let open = |dir: &Path| LocalParts::open(dir).map(Arc::new);
        let used = {
            let parts = open(&dir).unwrap();
            let used: Vec<_> = (0..3).map(|_| take(&parts)).collect();
            assert_eq!(used, [0, 1, 2]);
            for part in parts.list().unwrap() {
                parts.remove(&part).unwrap();
            }
            used
        };
        let parts = open(&dir).unwrap();
        assert!(parts.list().unwrap().is_empty());
        let next = take(&parts);
        assert!(next > used[2], "{next} reuses a removed part's number");

        // Crossing a block raises the mark again, and a restart never goes back.
        let mut last = next;
        for _ in 0..SEQ_BLOCK {
            last = take(&parts);
        }
        drop(parts);
        let parts = open(&dir).unwrap();
        assert!(take(&parts) > last);

        // A corrupted mark is not silently replaced.
        drop(parts);
        fs::write(dir.join(SEQ_FILE), b"junk").unwrap();
        assert!(matches!(
            LocalParts::open(&dir),
            Err(Error::UnexpectedFile(_))
        ));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn exhausted_sequence_numbers_name_the_highest_part() {
        let dir =
            std::env::temp_dir().join(format!("prom-ingester-seq-max-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        drop(LocalParts::open(&dir).unwrap());
        // Listed by tenant first, so the highest part is not the last one found.
        let highest = dir.join(PARTS_DIR).join("a").join(part_file_name(u64::MAX));
        for (tenant, seq) in [("a", u64::MAX), ("b", 1)] {
            let tenant_dir = dir.join(PARTS_DIR).join(tenant);
            fs::create_dir_all(&tenant_dir).unwrap();
            fs::write(tenant_dir.join(part_file_name(seq)), b"part").unwrap();
        }
        match LocalParts::open(&dir) {
            Err(Error::UnexpectedFile(path)) => assert_eq!(path, highest),
            other => panic!("{other:?}"),
        }
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn parts_are_listed_once_written_and_counted() {
        let dir =
            std::env::temp_dir().join(format!("prom-ingester-pending-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let parts = Arc::new(LocalParts::open(&dir).unwrap());

        // Renamed into place, but not yet durable and counted: an uploader must not see it.
        let part = parts.next("a").unwrap();
        fs::write(part.path(), b"part").unwrap();
        assert!(parts.list().unwrap().is_empty());
        assert_eq!(parts.bytes(), 0);
        part.added(4);
        let listed = parts.list().unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(parts.bytes(), 4);
        parts.remove(&listed[0]).unwrap();
        assert_eq!(parts.bytes(), 0);

        // A part whose write failed is discarded and never listed.
        let failed = parts.next("a").unwrap();
        let path = failed.path().to_owned();
        fs::write(&path, b"partial").unwrap();
        assert!(parts.list().unwrap().is_empty());
        failed.discard();
        assert!(!path.exists());
        assert!(parts.list().unwrap().is_empty());
        assert_eq!(parts.bytes(), 0);
        // Also if the write left no file.
        parts.next("a").unwrap().discard();
        assert!(parts.list().unwrap().is_empty());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_failed_part_that_cannot_be_removed_stays_hidden() {
        let dir = std::env::temp_dir().join(format!("prom-ingester-stuck-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let parts = Arc::new(LocalParts::open(&dir).unwrap());

        let failed = parts.next("a").unwrap();
        let path = failed.path().to_owned();
        fs::write(&path, b"partial").unwrap();
        failed.discard_with(|_| Err(io::Error::other("read-only file system")));
        assert!(path.exists());
        // No uploader gets it, so no removal subtracts bytes that were never added, and no
        // recount adds them.
        assert!(parts.list().unwrap().is_empty());
        assert_eq!(parts.bytes(), 0);
        assert_eq!(parts.recount(), 0);

        // Later parts are listed as usual.
        let part = parts.next("a").unwrap();
        fs::write(part.path(), b"part").unwrap();
        part.added(4);
        assert_eq!(parts.list().unwrap().len(), 1);
        assert_eq!(parts.recount(), 4);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_part_dropped_before_it_is_counted_stays_hidden() {
        let dir =
            std::env::temp_dir().join(format!("prom-ingester-dropped-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let parts = Arc::new(LocalParts::open(&dir).unwrap());

        // As if the write panicked between the rename and the count: the file may not be durable.
        let part = parts.next("a").unwrap();
        fs::write(part.path(), b"part").unwrap();
        drop(part);
        assert!(parts.list().unwrap().is_empty());
        assert_eq!(parts.recount(), 0);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_tenant_entry_that_is_not_a_directory_is_not_written() {
        let dir =
            std::env::temp_dir().join(format!("prom-ingester-not-dir-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let parts = Arc::new(LocalParts::open(&dir).unwrap());
        fs::write(dir.join(PARTS_DIR).join("file"), b"x").unwrap();
        let mut entries = vec!["file"];
        #[cfg(unix)]
        {
            // A symlink, which listings and restarts skip.
            let target = dir.join("elsewhere");
            fs::create_dir(&target).unwrap();
            std::os::unix::fs::symlink(&target, dir.join(PARTS_DIR).join("link")).unwrap();
            entries.push("link");
        }
        for tenant in entries {
            assert!(
                matches!(parts.next(tenant), Err(Error::UnexpectedFile(_))),
                "{tenant}"
            );
        }
        // No sequence number was taken or left pending.
        assert!(parts.lock_seq().pending.is_empty());
        assert_eq!(parts.next("a").unwrap().seq, 0);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn removes_only_its_own_listed_parts() {
        let dir = std::env::temp_dir().join(format!("prom-ingester-remove-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let parts = Arc::new(LocalParts::open(&dir).unwrap());
        for _ in 0..2 {
            let part = parts.next("a").unwrap();
            fs::write(part.path(), b"part").unwrap();
            part.added(4);
        }
        let listed = parts.list().unwrap();
        let victim = dir.join("victim");
        fs::write(&victim, b"x").unwrap();

        let mut moved = listed[0].clone();
        moved.path = victim.clone();
        assert!(matches!(parts.remove(&moved), Err(Error::UnknownPart(_))));
        let mut escaped = listed[0].clone();
        escaped.tenant_id = "..".to_owned();
        assert!(matches!(
            parts.remove(&escaped),
            Err(Error::InvalidTenant { .. })
        ));
        assert!(victim.exists());

        // A part that is still being written, or that never got its number.
        let pending = parts.next("a").unwrap();
        fs::write(pending.path(), b"part").unwrap();
        for seq in [pending.seq, pending.seq + 1] {
            let part = Part {
                tenant_id: "a".to_owned(),
                seq,
                path: dir.join(PARTS_DIR).join("a").join(part_file_name(seq)),
                size_bytes: 4,
            };
            assert!(
                matches!(parts.remove(&part), Err(Error::UnknownPart(_))),
                "{seq}"
            );
        }
        assert!(pending.path().exists());
        pending.added(4);
        assert_eq!(parts.bytes(), 12);

        // The bytes freed come from the file, not from what the caller says.
        let mut wrong_size = listed[0].clone();
        wrong_size.size_bytes = 1_000;
        parts.remove(&wrong_size).unwrap();
        assert_eq!(parts.bytes(), 8);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn removes_nothing_through_a_tenant_entry_that_is_not_a_directory() {
        let dir = std::env::temp_dir().join(format!(
            "prom-ingester-remove-not-dir-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let parts = Arc::new(LocalParts::open(&dir).unwrap());
        // Issues sequence number 0, so that a part with it is not rejected as never issued.
        let part = parts.next("a").unwrap();
        fs::write(part.path(), b"part").unwrap();
        part.added(4);
        let part_of = |tenant: &str| Part {
            tenant_id: tenant.to_owned(),
            seq: 0,
            path: dir.join(PARTS_DIR).join(tenant).join(part_file_name(0)),
            size_bytes: 4,
        };

        // A tenant without a directory has nothing to remove.
        parts.remove(&part_of("gone")).unwrap();
        // A file where the tenant's directory would be.
        fs::write(dir.join(PARTS_DIR).join("file"), b"x").unwrap();
        assert!(matches!(
            parts.remove(&part_of("file")),
            Err(Error::UnknownPart(_))
        ));
        #[cfg(unix)]
        {
            // A symlink to a directory outside the parts directory, holding a file with the
            // part's name.
            let elsewhere = dir.join("elsewhere");
            fs::create_dir(&elsewhere).unwrap();
            let victim = elsewhere.join(part_file_name(0));
            fs::write(&victim, b"victim").unwrap();
            std::os::unix::fs::symlink(&elsewhere, dir.join(PARTS_DIR).join("link")).unwrap();
            assert!(matches!(
                parts.remove(&part_of("link")),
                Err(Error::UnknownPart(_))
            ));
            assert!(victim.exists());
        }
        assert_eq!(parts.bytes(), 4);
        parts.remove(&part_of("a")).unwrap();
        assert_eq!(parts.bytes(), 0);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn creating_the_data_dir_syncs_every_new_entry() {
        let base = std::env::temp_dir().join(format!("prom-ingester-mkdir-{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir(&base).unwrap();
        let dir = base.join("x").join("y").join("z");
        let mut synced = Vec::new();
        create_dir_synced_with(&dir, |d| {
            synced.push(d.to_owned());
            Ok(())
        })
        .unwrap();
        assert!(dir.is_dir());
        assert_eq!(
            synced,
            [base.join("x").join("y"), base.join("x"), base.clone()]
        );

        // Nothing is created, so nothing is synced.
        synced.clear();
        create_dir_synced_with(&dir, |d| {
            synced.push(d.to_owned());
            Ok(())
        })
        .unwrap();
        assert!(synced.is_empty());

        // A relative directory of one component is an entry of the current directory.
        assert_eq!(parent_dir(Path::new("data")), Path::new("."));
        assert_eq!(parent_dir(Path::new("a/data")), Path::new("a"));
        fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn a_part_that_fails_during_a_listing_is_not_listed() {
        let dir = std::env::temp_dir().join(format!("prom-ingester-fail-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let parts = Arc::new(LocalParts::open(&dir).unwrap());

        // The scan finds the renamed file, then its write fails, and the file is removed.
        let failed = parts.next("a").unwrap();
        fs::write(failed.path(), b"partial").unwrap();
        let listed = parts
            .list_with(
                || {},
                || {
                    fs::remove_file(failed.path()).unwrap();
                    drop(failed);
                },
            )
            .unwrap();
        assert!(listed.is_empty(), "{listed:?}");

        // A part that gets its number, and is counted, after the listing took what is pending is
        // not listed either, although the scan finds it: the listing does not know it is durable.
        let listed = parts
            .list_with(
                || {
                    let part = parts.next("a").unwrap();
                    fs::write(part.path(), b"part").unwrap();
                    part.added(4);
                },
                || {},
            )
            .unwrap();
        assert!(listed.is_empty(), "{listed:?}");
        assert_eq!(parts.list().unwrap().len(), 1);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_recount_does_not_undo_a_removal_during_its_scan() {
        let dir =
            std::env::temp_dir().join(format!("prom-ingester-recount-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let parts = Arc::new(LocalParts::open(&dir).unwrap());
        for _ in 0..2 {
            let part = parts.next("a").unwrap();
            fs::write(part.path(), b"part").unwrap();
            part.added(4);
        }
        let listed = parts.list().unwrap();
        assert_eq!(parts.bytes(), 8);

        // An uploader removes a part after the scan counted it.
        let bytes = parts.recount_with(|| parts.remove(&listed[0]).unwrap());
        assert_eq!(bytes, 4);
        assert_eq!(parts.bytes(), 4);
        parts.remove(&listed[1]).unwrap();
        assert_eq!(parts.bytes(), 0, "nothing is left counted");

        // A recount between a removal's unlink and its count keeps the old count, so that the
        // removal does not subtract the part a second time.
        for _ in 0..2 {
            let part = parts.next("a").unwrap();
            fs::write(part.path(), b"part").unwrap();
            part.added(4);
        }
        let listed = parts.list().unwrap();
        parts
            .remove_with(&listed[0], || assert_eq!(parts.recount(), 8))
            .unwrap();
        assert_eq!(parts.bytes(), 4);
        parts.remove(&listed[1]).unwrap();
        assert_eq!(parts.bytes(), 0);

        // Without changes, a recount drops what was deleted behind its back.
        let part = parts.next("a").unwrap();
        fs::write(part.path(), b"part").unwrap();
        part.added(4);
        for part in parts.list().unwrap() {
            fs::remove_file(&part.path).unwrap();
        }
        assert_eq!(parts.recount(), 0);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn refuses_a_data_dir_of_something_else() {
        let dir =
            std::env::temp_dir().join(format!("prom-ingester-foreign-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        // A Prometheus TSDB directory, given by mistake.
        fs::create_dir_all(dir.join("wal")).unwrap();
        fs::write(dir.join("lock"), b"").unwrap();
        assert!(matches!(
            LocalParts::open(&dir),
            Err(Error::UnexpectedFile(path)) if path == dir.join("wal")
        ));
        assert!(!dir.join(PARTS_DIR).exists(), "nothing was written");

        // A fresh volume and hidden files are fine.
        fs::remove_dir_all(dir.join("wal")).unwrap();
        fs::create_dir_all(dir.join("lost+found")).unwrap();
        fs::write(dir.join(".keep"), b"").unwrap();
        drop(LocalParts::open(&dir).unwrap());

        // Once the directory is the ingester's, a stray file does not keep it from starting.
        fs::write(dir.join("notes.txt"), b"x").unwrap();
        drop(LocalParts::open(&dir).unwrap());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn part_file_names_round_trip() {
        for seq in [0, 1, 42, u64::MAX] {
            let name = part_file_name(seq);
            assert_eq!(name.len(), SEQ_DIGITS + 1 + PART_EXTENSION.len());
            assert_eq!(parse_part_file_name(&name), Some(seq));
        }
        // Sorting names sorts sequence numbers.
        assert!(part_file_name(9) < part_file_name(10));
        for name in [
            "1.vortex",
            "0000000000000000000a.vortex",
            "00000000000000000001.parquet",
            "00000000000000000001vortex",
            "+0000000000000000001.vortex",
            "99999999999999999999.vortex",
        ] {
            assert_eq!(parse_part_file_name(name), None, "{name}");
        }
    }
}
