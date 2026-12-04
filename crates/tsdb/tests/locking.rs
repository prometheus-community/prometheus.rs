//! Exclusive Prometheus directory ownership across handles and processes.

use prometheus_tsdb::ErrorKind;
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdout, Command, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
};

use prometheus_tsdb::{Db, DbOptions, ReadOnlyDb, Tsdb};

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-lock-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn assert_locked(path: &Path) {
    let error = Tsdb::open(path).unwrap_err();
    match error.kind() {
        ErrorKind::DatabaseLocked(lock) => {
            assert_eq!(*lock, path.canonicalize().unwrap().join("lock"))
        }
        other => panic!("expected lock contention, got {other}"),
    }
}

struct Owner(Child, BufReader<ChildStdout>);

impl Owner {
    fn spawn(path: &Path) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "lock_owner_process", "--ignored", "--nocapture"])
            .env("TSDB_RS_LOCK_TEST_DIRECTORY", path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        loop {
            let mut line = String::new();
            assert_ne!(
                output.read_line(&mut line).unwrap(),
                0,
                "owner exited before locking"
            );
            if line.trim() == "LOCKED" {
                break;
            }
        }
        Self(child, output)
    }

    fn finish(&mut self) {
        self.0
            .stdin
            .take()
            .unwrap()
            .write_all(b"release\n")
            .unwrap();
        // Drain the harness output before closing its stdout pipe.
        let mut rest = String::new();
        std::io::Read::read_to_string(&mut self.1, &mut rest).unwrap();
        assert!(self.0.wait().unwrap().success(), "{rest}");
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
#[ignore = "subprocess entry point invoked by process ownership tests"]
fn lock_owner_process() {
    let directory = std::env::var_os("TSDB_RS_LOCK_TEST_DIRECTORY").unwrap();
    let database = Tsdb::open(directory).unwrap();
    println!("LOCKED");
    std::io::stdout().flush().unwrap();
    let mut input = String::new();
    std::io::stdin().read_line(&mut input).unwrap();
    drop(database);
}

#[test]
fn exclusive_owner_rejects_second_open_without_removing_its_lock() {
    let directory = Directory::new();
    let first = Tsdb::open(&directory.0).unwrap();
    assert!(directory.0.join("lock").is_file());
    for _ in 0..3 {
        assert_locked(&directory.0);
        assert!(directory.0.join("lock").exists());
    }
    let query = first.querier(0..1).unwrap();
    let handles = query.select(&[]).unwrap();
    drop(query);
    assert_locked(&directory.0);
    drop(handles);
    drop(first);
    assert!(!directory.0.join("lock").exists());
    drop(Tsdb::open(&directory.0).unwrap());
}

#[test]
fn read_only_open_ignores_a_held_lock_like_go_dbreadonly() {
    let directory = Directory::new();
    // Go DBReadOnly queries require a WAL directory, even an empty one.
    fs::create_dir(directory.0.join("wal")).unwrap();
    let owner = Tsdb::open(&directory.0).unwrap();
    let read_only = ReadOnlyDb::open(&directory.0).unwrap();
    assert!(read_only.querier(0..1).is_ok());
    drop(read_only);
    // The owner's lock survives the read-only handle.
    assert!(directory.0.join("lock").is_file());
    assert_locked(&directory.0);
    drop(owner);
    assert!(!directory.0.join("lock").exists());
}

#[test]
fn existing_unheld_lock_is_accepted_and_removed_on_drop() {
    let directory = Directory::new();
    fs::write(directory.0.join("lock"), b"not a pid or ownership token").unwrap();
    let db = Tsdb::open(&directory.0).unwrap();
    assert_locked(&directory.0);
    #[cfg(unix)]
    assert_eq!(
        fs::read(directory.0.join("lock")).unwrap(),
        b"not a pid or ownership token"
    );
    drop(db);
    assert!(!directory.0.join("lock").exists());
}

#[test]
fn replay_failure_releases_directory_ownership() {
    let directory = Directory::new();
    fs::create_dir(directory.0.join("wal")).unwrap();
    fs::write(directory.0.join("wal/00000000"), b"bad WAL").unwrap();
    // Go cannot repair the corruption: it would have to delete a non-empty directory.
    fs::create_dir(directory.0.join("wal/00000001")).unwrap();
    fs::write(directory.0.join("wal/00000001/x"), b"").unwrap();
    assert!(!matches!(
        (Tsdb::open(&directory.0).unwrap_err()).kind(),
        ErrorKind::DatabaseLocked(_)
    ));
    assert!(!directory.0.join("lock").exists());
    fs::remove_file(directory.0.join("wal/00000000")).unwrap();
    fs::remove_dir_all(directory.0.join("wal/00000001")).unwrap();
    drop(Tsdb::open(&directory.0).unwrap());
}

#[test]
fn lock_file_open_failure_does_not_remove_existing_path() {
    let directory = Directory::new();
    fs::create_dir(directory.0.join("lock")).unwrap();
    assert!(matches!(
        (Tsdb::open(&directory.0)).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::Io(_))
    ));
    assert!(directory.0.join("lock").is_dir());
}

#[test]
fn another_process_blocks_open_before_replay_and_releases_on_close() {
    let directory = Directory::new();
    let mut owner = Owner::spawn(&directory.0);
    // Deliberately invalid data proves lock contention takes precedence over replay.
    fs::create_dir(directory.0.join("wal")).unwrap();
    fs::write(directory.0.join("wal/00000000"), b"bad WAL").unwrap();
    assert_locked(&directory.0);
    fs::remove_file(directory.0.join("wal/00000000")).unwrap();
    owner.finish();
    assert!(!directory.0.join("lock").exists());
    drop(Tsdb::open(&directory.0).unwrap());
}

#[test]
fn crashed_process_releases_os_lock_despite_stale_file() {
    let directory = Directory::new();
    let mut owner = Owner::spawn(&directory.0);
    assert_locked(&directory.0);
    owner.0.kill().unwrap();
    owner.0.wait().unwrap();
    assert!(directory.0.join("lock").exists());
    drop(Tsdb::open(&directory.0).unwrap());
    assert!(!directory.0.join("lock").exists());
}

#[cfg(unix)]
#[test]
fn symlink_directory_alias_cannot_bypass_lock() {
    let directory = Directory::new();
    let parent = Directory::new();
    let alias = parent.0.join("alias");
    std::os::unix::fs::symlink(&directory.0, &alias).unwrap();
    let database = Tsdb::open(&directory.0).unwrap();
    assert_locked(&alias);
    drop(database);
    drop(Tsdb::open(alias).unwrap());
}

#[cfg(feature = "mmap")]
#[allow(unsafe_code)]
#[test]
fn mmap_and_buffered_opens_share_the_same_lock() {
    let directory = Directory::new();
    let buffered = Tsdb::open(&directory.0).unwrap();
    // SAFETY: This empty directory has no mapped files and is not externally modified.
    assert!(matches!(
        (unsafe { Tsdb::open_mmap(&directory.0) })
            .as_ref()
            .map_err(|e| e.kind()),
        Err(ErrorKind::DatabaseLocked(_))
    ));
    drop(buffered);
    // SAFETY: The same empty directory stays unchanged while the handle exists.
    let mapped = unsafe { Tsdb::open_mmap(&directory.0) }.unwrap();
    assert_locked(&directory.0);
    drop(mapped);
    drop(Tsdb::open(&directory.0).unwrap());
}

#[test]
fn no_lockfile_creates_no_lock_and_opens_while_locked() {
    let directory = Directory::new();
    let opts = DbOptions {
        no_lockfile: true,
        auto_compaction: false,
        ..DbOptions::default()
    };
    let db = Db::open_with_options(&directory.0, opts.clone()).unwrap();
    assert!(!directory.0.join("lock").exists());
    let mut app = db.appender();
    app.append(None, &[("__name__", "m")], 1_000, 1.0).unwrap();
    app.commit().unwrap();
    let view = db.view().unwrap();
    assert!(!directory.0.join("lock").exists());
    drop(view);
    drop(db);

    // Another owner holds the lock; opening with no_lockfile succeeds and
    // dropping it leaves the owner's lock intact.
    let owner = Tsdb::open(&directory.0).unwrap();
    assert!(directory.0.join("lock").is_file());
    let second = Db::open_with_options(&directory.0, opts).unwrap();
    let view = second.view().unwrap();
    drop(view);
    drop(second);
    assert!(directory.0.join("lock").is_file());
    assert_locked(&directory.0);
    drop(owner);
    assert!(!directory.0.join("lock").exists());
}
