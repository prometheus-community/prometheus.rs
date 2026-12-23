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

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::{Error, Result, validate_tenant_id};

/// File extension of local parts.
pub const PART_EXTENSION: &str = "vortex";
/// Subdirectory of the data directory that holds one directory of parts per tenant.
const PARTS_DIR: &str = "parts";
/// Prefix of the temporary files that `prometheus_vortex::write_vortex_file` renames into place.
const TMP_PREFIX: &str = ".prom-vortex.tmp.";
/// Digits of the zero-padded sequence number in part file names.
const SEQ_DIGITS: usize = 20;
/// File in the data directory that one ingester at a time holds a lock on.
const LOCK_FILE: &str = "lock";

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
    dir: PathBuf,
    next_seq: AtomicU64,
    bytes: AtomicU64,
}

impl LocalParts {
    /// Opens the parts directory under `data_dir`, creating it if missing, and counts the parts
    /// found in it.
    ///
    /// Fails with [`Error::DataDirLocked`] while another ingester has `data_dir` open.
    ///
    /// Removes temporary files of writes that a crash interrupted. Fails with
    /// [`Error::UnexpectedFile`] on files and directories that are neither parts nor hidden, so that
    /// a mistyped data directory is not silently filled.
    pub(crate) fn open(data_dir: &Path) -> Result<Self> {
        let dir = data_dir.join(PARTS_DIR);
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
        let parts = Self {
            _lock: lock,
            dir,
            next_seq: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        };
        let found = parts.scan(true)?;
        let next = match found.iter().map(|p| p.seq).max() {
            None => 0,
            Some(max) => max.checked_add(1).ok_or_else(|| {
                Error::UnexpectedFile(found.last().map(|p| p.path.clone()).unwrap_or_default())
            })?,
        };
        let bytes = found.iter().map(|p| p.size_bytes).sum();
        parts.next_seq.store(next, Ordering::Relaxed);
        parts.bytes.store(bytes, Ordering::Relaxed);
        Ok(parts)
    }

    /// Returns the bytes all parts take up on disk.
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// Returns all parts, sorted by tenant and then by sequence number.
    pub(crate) fn list(&self) -> Result<Vec<Part>> {
        self.scan(false)
    }

    /// Returns the sequence number and path for the next part of `tenant_id`, creating its
    /// directory if missing.
    pub(crate) fn next(&self, tenant_id: &str) -> Result<(u64, PathBuf)> {
        validate_tenant_id(tenant_id)?;
        let dir = self.dir.join(tenant_id);
        if !dir.is_dir() {
            fs::create_dir(&dir).or_else(|e| match e.kind() {
                io::ErrorKind::AlreadyExists => Ok(()),
                _ => Err(e),
            })?;
            sync_dir(&self.dir)?;
        }
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        Ok((seq, dir.join(part_file_name(seq))))
    }

    /// Records a part of `size_bytes` that was written to a path from [`next`](Self::next).
    pub(crate) fn added(&self, size_bytes: u64) {
        self.bytes.fetch_add(size_bytes, Ordering::Relaxed);
    }

    /// Deletes a part. Deleting a part that is already gone succeeds.
    pub(crate) fn remove(&self, part: &Part) -> Result<()> {
        match fs::remove_file(&part.path) {
            Ok(()) => {
                // Saturate, so that the count cannot wrap if the file changed size behind our back.
                let mut current = self.bytes.load(Ordering::Relaxed);
                while let Err(actual) = self.bytes.compare_exchange_weak(
                    current,
                    current.saturating_sub(part.size_bytes),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    current = actual;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        }
        if let Some(dir) = part.path.parent() {
            sync_dir(dir)?;
        }
        Ok(())
    }

    /// Recounts the bytes of the parts on disk, so that parts deleted behind
    /// [`remove`](Self::remove)'s back stop counting. Returns the new count.
    ///
    /// Must not run while a part is being written, which [`added`](Self::added) could otherwise
    /// count twice or not at all. Keeps the old count if the directory cannot be read.
    pub(crate) fn recount(&self) -> u64 {
        match self.scan(false) {
            Ok(found) => {
                let bytes = found.iter().map(|p| p.size_bytes).sum();
                self.bytes.store(bytes, Ordering::Relaxed);
                bytes
            }
            Err(_) => self.bytes(),
        }
    }

    /// Lists the parts. Entries that disappear while scanning, because a part was removed at the
    /// same time, are skipped.
    fn scan(&self, remove_tmp: bool) -> Result<Vec<Part>> {
        let mut parts = Vec::new();
        for tenant in fs::read_dir(&self.dir)? {
            let tenant = tenant?;
            let name = tenant.file_name();
            let Some(name) = name.to_str() else {
                return Err(Error::UnexpectedFile(tenant.path()));
            };
            if name.starts_with('.') {
                continue;
            }
            let Some(file_type) = skip_not_found(tenant.file_type())? else {
                continue;
            };
            if !file_type.is_dir() || validate_tenant_id(name).is_err() {
                return Err(Error::UnexpectedFile(tenant.path()));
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
                    return Err(Error::UnexpectedFile(path));
                };
                if file_name.starts_with(TMP_PREFIX) {
                    if remove_tmp && skip_not_found(fs::remove_file(&path))?.is_some() {
                        removed = true;
                    }
                    continue;
                }
                if file_name.starts_with('.') {
                    continue;
                }
                let Some(seq) = parse_part_file_name(file_name) else {
                    return Err(Error::UnexpectedFile(path));
                };
                let Some(metadata) = skip_not_found(file.metadata())? else {
                    continue;
                };
                if !metadata.is_file() {
                    return Err(Error::UnexpectedFile(path));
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

/// Creates `dir` if missing and syncs its parent, so that the new entry survives a crash.
fn create_dir_synced(dir: &Path) -> io::Result<()> {
    if dir.is_dir() {
        return Ok(());
    }
    fs::create_dir_all(dir)?;
    match dir.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => sync_dir(parent),
        _ => Ok(()),
    }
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
