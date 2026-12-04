use crate::ErrorKind;
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
};

use crate::Result;

/// Owns the same exclusive directory lock used by Prometheus.
#[derive(Debug)]
pub(crate) struct DirectoryLock {
    file: Option<File>,
    path: PathBuf,
}

impl DirectoryLock {
    pub(crate) fn acquire(directory: &Path) -> Result<Self> {
        let path = directory.join("lock");
        let file = acquire_file(&path)?;
        Ok(Self {
            file: Some(file),
            path,
        })
    }
}

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        if let Some(file) = self.file.take() {
            // Match Prometheus: explicitly unlock before closing. A concurrent
            // process spawn may briefly inherit a descriptor before exec.
            #[cfg(unix)]
            let _ = file.unlock();
            drop(file);
        }
        // Match DirLocker cleanup, including its Unix unlock/unlink handoff race.
        // A failed contender never constructs this guard or removes the file.
        let _ = fs::remove_file(&self.path);
    }
}

#[cfg(any(
    target_os = "linux",
    target_os = "macos",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly"
))]
fn acquire_file(path: &Path) -> Result<File> {
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    // File::try_lock uses flock(LOCK_EX | LOCK_NB) on these platforms.
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => {
            Err(ErrorKind::DatabaseLocked(path.to_owned()).into())
        }
        Err(std::fs::TryLockError::Error(error)) => Err(error.into()),
    }
}

#[cfg(windows)]
fn acquire_file(path: &Path) -> Result<File> {
    use std::os::windows::fs::OpenOptionsExt;

    // Prometheus uses CreateFile(GENERIC_READ | GENERIC_WRITE, share=0,
    // CREATE_ALWAYS). A byte-range lock alone would not match its protocol.
    fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .share_mode(0)
        .open(path)
        .map_err(|error| {
            if error.raw_os_error() == Some(32) {
                ErrorKind::DatabaseLocked(path.to_owned()).into()
            } else {
                error.into()
            }
        })
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "macos",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
    windows
)))]
fn acquire_file(_path: &Path) -> Result<File> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "Prometheus directory locking is unsupported on this platform",
    )
    .into())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn release_unlocks_even_if_a_duplicate_handle_is_still_open() {
        let directory =
            std::env::temp_dir().join(format!("tsdb-rs-duplicated-lock-{}", std::process::id()));
        fs::create_dir(&directory).unwrap();
        let owner = DirectoryLock::acquire(&directory).unwrap();
        // A fork during process creation can temporarily duplicate a file handle.
        let duplicate = owner.file.as_ref().unwrap().try_clone().unwrap();
        let contender = File::open(directory.join("lock")).unwrap();
        drop(owner);
        let result = contender.try_lock();
        drop(duplicate);
        drop(contender);
        fs::remove_dir(directory).unwrap();
        assert!(
            result.is_ok(),
            "lock survived explicit owner release: {result:?}"
        );
    }
}
