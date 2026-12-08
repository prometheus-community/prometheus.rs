//! Full-directory discovery and immutable head-file failure boundaries.

use prometheus_tsdb::ErrorKind;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

use prometheus_tsdb::{Error, ReplayOptions, SampleValue, Tsdb, WalRepair, WalReplayStatus};

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-head-files-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn write(&self, path: &str, bytes: &[u8]) {
        let path = self.0.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
    }

    fn populated() -> Self {
        let dir = Self::new();
        dir.write("wal/00000000", &wal_frame(&series_record()));
        dir.write("chunks_head/000001", &head_file(1, &xor_payload()));
        dir
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Debug, PartialEq)]
enum Entry {
    Directory,
    File(Vec<u8>),
    Symlink(PathBuf),
}

fn snapshot(root: &Path) -> BTreeMap<PathBuf, Entry> {
    fn visit(root: &Path, current: &Path, entries: &mut BTreeMap<PathBuf, Entry>) {
        for entry in fs::read_dir(current).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let relative = path.strip_prefix(root).unwrap().to_path_buf();
            // Lock-file creation/removal is the only supported directory mutation.
            if relative == Path::new("lock") {
                continue;
            }
            let kind = entry.file_type().unwrap();
            if kind.is_symlink() {
                entries.insert(relative, Entry::Symlink(fs::read_link(path).unwrap()));
            } else if kind.is_dir() {
                entries.insert(relative, Entry::Directory);
                visit(root, &path, entries);
            } else {
                entries.insert(relative, Entry::File(fs::read(path).unwrap()));
            }
        }
    }
    let mut entries = BTreeMap::new();
    visit(root, root, &mut entries);
    entries
}

fn unchanged_error(dir: &Directory) -> Error {
    let before = snapshot(&dir.0);
    let first = match Tsdb::open(&dir.0) {
        Ok(_) => panic!("expected opening to fail"),
        Err(error) => error,
    };
    assert_eq!(snapshot(&dir.0), before);
    assert!(Tsdb::open(&dir.0).is_err());
    assert_eq!(snapshot(&dir.0), before);
    first
}

fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0x82f6_3b78 & 0u32.wrapping_sub(crc & 1));
        }
    }
    !crc
}

fn wal_frame(record: &[u8]) -> Vec<u8> {
    let mut bytes = vec![1];
    bytes.extend_from_slice(&(record.len() as u16).to_be_bytes());
    bytes.extend_from_slice(&crc32c(record).to_be_bytes());
    bytes.extend_from_slice(record);
    bytes
}

fn series_record() -> Vec<u8> {
    let mut record = vec![1];
    record.extend_from_slice(&1u64.to_be_bytes());
    record.extend_from_slice(&[1, 8]);
    record.extend_from_slice(b"__name__");
    record.push(6);
    record.extend_from_slice(b"metric");
    record
}

fn xor_payload() -> Vec<u8> {
    // One classic XOR sample: timestamp zero, value 1.0.
    vec![0, 1, 0, 0x3f, 0xf0, 0, 0, 0, 0, 0, 0]
}

fn head_header() -> Vec<u8> {
    vec![1, 0x30, 0xbc, 0x91, 1, 0, 0, 0]
}

fn chunk_prefix(encoding: u8) -> Vec<u8> {
    let mut bytes = 1u64.to_be_bytes().to_vec();
    bytes.extend_from_slice(&0i64.to_be_bytes());
    bytes.extend_from_slice(&0i64.to_be_bytes());
    bytes.push(encoding);
    bytes
}

fn head_file(encoding: u8, payload: &[u8]) -> Vec<u8> {
    assert!(payload.len() < 128);
    let mut chunk = chunk_prefix(encoding);
    chunk.push(payload.len() as u8);
    chunk.extend_from_slice(payload);
    let checksum = crc32c(&chunk);
    let mut bytes = head_header();
    bytes.extend(chunk);
    bytes.extend_from_slice(&checksum.to_be_bytes());
    bytes
}

fn assert_head_sample(db: &Tsdb) {
    let query = db.querier(-1..1).unwrap();
    assert_eq!(query.label_names(&[]).unwrap(), ["__name__"]);
    assert_eq!(query.label_values("__name__", &[]).unwrap(), ["metric"]);
    let mut series = query.select(&[]).unwrap();
    let handle = series.next().unwrap().unwrap();
    let samples = handle
        .samples()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].timestamp, 0);
    assert!(
        matches!(samples[0].value, SampleValue::Float(value) if value.to_bits() == 1f64.to_bits())
    );
    assert!(series.next().is_none());
}

#[test]
fn valid_head_files_are_queryable_and_repeated_opens_do_not_mutate_input() {
    let dir = Directory::populated();
    let before = snapshot(&dir.0);
    for _ in 0..2 {
        let db = Tsdb::open(&dir.0).unwrap();
        assert_head_sample(&db);
        assert_eq!(db.replay_stats().head_chunks, 1);
        assert_eq!(db.replay_stats().wal_records, 1);
        assert_eq!(snapshot(&dir.0), before);
    }
}

#[test]
fn empty_directory_and_unrelated_temporary_files_are_ignored() {
    let dir = Directory::new();
    dir.write("wal/00000000.tmp", b"broken");
    dir.write("wal/notes", b"broken");
    dir.write("wal/checkpoint.00000010.tmp/00000000", b"broken");
    dir.write("chunks_head/000001.tmp", b"broken");
    let before = snapshot(&dir.0);
    let db = Tsdb::open(&dir.0).unwrap();
    assert_eq!(db.replay_stats().series, 0);
    assert!(
        db.querier(-1..1)
            .unwrap()
            .select(&[])
            .unwrap()
            .next()
            .is_none()
    );
    assert_eq!(snapshot(&dir.0), before);
}

#[test]
fn wal_and_wbl_segment_gaps_are_rejected() {
    // Go wlog.Segments fails before replay, for the WAL and a WBL holding data.
    for folder in ["wal", "wbl"] {
        let dir = Directory::new();
        dir.write(&format!("{folder}/00000004"), &wal_frame(&[42]));
        dir.write(&format!("{folder}/00000006"), &wal_frame(&[42]));
        assert!(matches!(
            (unchanged_error(&dir)).kind(),
            ErrorKind::InvalidData("segments are not sequential")
        ));
    }
}

#[test]
fn numeric_aliases_are_rejected_in_wal_directories() {
    for folder in ["wal", "wbl"] {
        let dir = Directory::new();
        dir.write(&format!("{folder}/1"), &[0]);
        dir.write(&format!("{folder}/000001"), &[0]);
        assert!(matches!(
            (unchanged_error(&dir)).kind(),
            ErrorKind::InvalidData("segments are not sequential")
        ));
    }
}

#[test]
fn retained_wal_segments_may_start_above_zero_and_sort_numerically() {
    let dir = Directory::new();
    dir.write("wal/checkpoint.00000008/00000000", &wal_frame(&[42]));
    for name in ["00000010", "00000009", "00000011"] {
        dir.write(&format!("wal/{name}"), &wal_frame(&[42]));
    }
    let db = Tsdb::open(&dir.0).unwrap();
    assert_eq!(db.replay_stats().wal_records, 3);
    assert_eq!(db.replay_stats().unknown_records, 4);
    // Go DB.Open replays from segment 0 without a checkpoint and opens `%08d` names.
    for names in [&["00000009", "00000010"][..], &["0", "1"]] {
        let dir = Directory::new();
        for name in names {
            dir.write(&format!("wal/{name}"), &wal_frame(&[42]));
        }
        assert!(matches!(
            (Tsdb::open(&dir.0)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::Io(error)) if error.kind() == std::io::ErrorKind::NotFound
        ));
    }
}

#[test]
fn latest_checkpoint_skips_corrupt_older_checkpoints_and_old_wal_segments() {
    let dir = Directory::new();
    dir.write("wal/checkpoint.00000009/00000000", b"broken");
    dir.write(
        "wal/checkpoint.00000010/00000000",
        &wal_frame(&series_record()),
    );
    dir.write("wal/checkpoint.00000011.tmp/00000000", b"broken");
    // Go lists every WAL segment, so older ones must still be consecutive.
    dir.write("wal/00000009", b"broken");
    dir.write("wal/00000010", b"broken");
    dir.write("wal/00000011", &wal_frame(&[42]));
    dir.write("chunks_head/000001", &head_file(1, &xor_payload()));
    let before = snapshot(&dir.0);
    let db = Tsdb::open(&dir.0).unwrap();
    assert_head_sample(&db);
    assert_eq!(db.replay_stats().checkpoint_records, 1);
    assert_eq!(db.replay_stats().wal_records, 1);
    assert_eq!(snapshot(&dir.0), before);
}

#[test]
fn duplicate_checkpoint_aliases_follow_go_last_checkpoint() {
    // Go keeps every alias; among equal indexes the last name in byte order wins.
    for order in [["10", "1", "01"], ["1", "10", "01"], ["1", "01", "10"]] {
        let dir = Directory::new();
        for name in order {
            dir.write(
                &format!("wal/checkpoint.{name}/00000000"),
                &wal_frame(&[42]),
            );
        }
        dir.write("wal/checkpoint.01/00000001", &wal_frame(&[42]));
        let before = snapshot(&dir.0);
        let db = Tsdb::open(&dir.0).unwrap();
        assert_eq!(db.replay_stats().checkpoint_records, 1);
        assert_eq!(snapshot(&dir.0), before);
    }
    let dir = Directory::new();
    dir.write("wal/checkpoint.01/00000000", &wal_frame(&[42]));
    dir.write("wal/checkpoint.1/00000000", &wal_frame(&[42]));
    dir.write("wal/checkpoint.01/00000001", &wal_frame(&[42]));
    let db = Tsdb::open(&dir.0).unwrap();
    assert_eq!(db.replay_stats().checkpoint_records, 1);
}

#[test]
fn checkpoints_may_be_empty_but_replay_needs_go_segment_names() {
    // Go replays an empty checkpoint as no records.
    let empty = Directory::new();
    fs::create_dir_all(empty.0.join("wal/checkpoint.10")).unwrap();
    let db = Tsdb::open(&empty.0).unwrap();
    assert_eq!(db.replay_stats().checkpoint_records, 0);
    assert_eq!(
        db.replay_stats().wal_replay_status,
        Some(WalReplayStatus {
            min: 10,
            max: 0,
            current: 10
        })
    );
    // Go then opens `SegmentName(11)`, which is missing.
    let gap = Directory::new();
    gap.write("wal/checkpoint.10/00000000", &wal_frame(&[42]));
    gap.write("wal/00000012", &wal_frame(&[42]));
    assert!(matches!(
        (unchanged_error(&gap)).kind(),
        ErrorKind::Io(error) if error.kind() == std::io::ErrorKind::NotFound
    ));
    let internal = Directory::new();
    internal.write("wal/checkpoint.10/00000000", &wal_frame(&[42]));
    internal.write("wal/checkpoint.10/00000002", &wal_frame(&[42]));
    assert!(matches!(
        (unchanged_error(&internal)).kind(),
        ErrorKind::InvalidData("segments are not sequential")
    ));
}

#[test]
fn numeric_wal_directories_follow_go_repair_and_checkpoints_must_be_directories() {
    // Reading a directory segment is a Go corruption; DB.Open repairs it.
    let dir = Directory::new();
    fs::create_dir_all(dir.0.join("wal/00000000")).unwrap();
    let before = snapshot(&dir.0);
    let db = Tsdb::open(&dir.0).unwrap();
    assert_eq!(
        db.replay_stats().wal_repair,
        Some(WalRepair {
            wbl: false,
            segment: 0,
            offset: 0
        })
    );
    assert_eq!(snapshot(&dir.0), before);
    // A WBL without file bytes is not opened by Go.
    let dir = Directory::new();
    fs::create_dir_all(dir.0.join("wbl/00000000")).unwrap();
    assert_eq!(Tsdb::open(&dir.0).unwrap().replay_stats().wal_repair, None);
    let dir = Directory::new();
    dir.write("wal/checkpoint.1", &[]);
    assert!(matches!(
        (unchanged_error(&dir)).kind(),
        ErrorKind::InvalidData("checkpoint is not a directory")
    ));
}

#[test]
fn overflowing_wal_names_are_ignored_and_head_names_fail() {
    // Go strconv.Atoi rejects these names, so wlog ignores them.
    for folder in ["wal", "wbl"] {
        let dir = Directory::new();
        dir.write(&format!("{folder}/18446744073709551616"), b"broken");
        let before = snapshot(&dir.0);
        assert_eq!(Tsdb::open(&dir.0).unwrap().replay_stats().wal_records, 0);
        assert_eq!(snapshot(&dir.0), before);
    }
    let dir = Directory::new();
    dir.write("wal/checkpoint.18446744073709551616/00000000", b"broken");
    assert_eq!(
        Tsdb::open(&dir.0)
            .unwrap()
            .replay_stats()
            .checkpoint_records,
        0
    );
    let dir = Directory::new();
    dir.write("chunks_head/4294967296", &head_header());
    assert!(matches!(
        (unchanged_error(&dir)).kind(),
        ErrorKind::InvalidData("head segment sequence exceeds u32")
    ));
}

#[test]
fn head_headers_validate_magic_version_and_truncation() {
    for length in 4..8 {
        let dir = Directory::new();
        dir.write("chunks_head/000001", &head_header()[..length]);
        unchanged_error(&dir);
    }
    let dir = Directory::new();
    let mut magic = head_header();
    magic[0] ^= 1;
    dir.write("chunks_head/000001", &magic);
    assert!(matches!(
        (unchanged_error(&dir)).kind(),
        ErrorKind::InvalidData("head chunk segment magic")
    ));
    let mut version = head_header();
    version[4] = 2;
    dir.write("chunks_head/000001", &version);
    assert!(matches!(
        (unchanged_error(&dir)).kind(),
        ErrorKind::UnsupportedVersion {
            format: "head chunks",
            version: 2
        }
    ));
}

#[test]
fn head_chunk_checksum_damage_discards_the_file_without_writes() {
    for position in [8, 16, 24, 33, 36, 48] {
        let dir = Directory::populated();
        let mut bytes = head_file(1, &xor_payload());
        bytes[position] ^= 1;
        dir.write("chunks_head/000001", &bytes);
        let before = snapshot(&dir.0);
        let db = Tsdb::open(&dir.0).unwrap();
        assert_eq!(db.replay_stats().discarded_head_files, 1);
        assert_eq!(db.replay_stats().head_chunks, 0);
        assert_eq!(snapshot(&dir.0), before);
    }
}

#[test]
fn truncated_and_unfinished_head_frames_are_recovered() {
    for suffix in [vec![], vec![0x80], vec![0xff; 10], vec![0x80; 10]] {
        let dir = Directory::new();
        let mut bytes = head_header();
        bytes.extend(chunk_prefix(1));
        bytes.extend(suffix);
        dir.write("chunks_head/000001", &bytes);
        let before = snapshot(&dir.0);
        let db = Tsdb::open(&dir.0).unwrap();
        assert_eq!(db.replay_stats().discarded_head_files, 1);
        assert_eq!(snapshot(&dir.0), before);
    }
    let complete = head_file(1, &xor_payload());
    for length in 34..complete.len() {
        let dir = Directory::new();
        dir.write("chunks_head/000001", &complete[..length]);
        let before = snapshot(&dir.0);
        let db = Tsdb::open(&dir.0).unwrap();
        assert_eq!(db.replay_stats().discarded_head_files, 1);
        assert_eq!(snapshot(&dir.0), before);
    }
}

#[test]
fn head_zero_padding_and_short_nonzero_tail_match_go() {
    for count in [1, 24, 25, 8193] {
        let dir = Directory::populated();
        let mut bytes = head_file(1, &xor_payload());
        bytes.resize(bytes.len() + count, 0);
        dir.write("chunks_head/000001", &bytes);
        assert_head_sample(&Tsdb::open(&dir.0).unwrap());
    }
    let dir = Directory::populated();
    let mut bytes = head_file(1, &xor_payload());
    bytes.extend([0; 25]);
    bytes.push(1);
    dir.write("chunks_head/000001", &bytes);
    let before = snapshot(&dir.0);
    let db = Tsdb::open(&dir.0).unwrap();
    assert_eq!(db.replay_stats().discarded_head_files, 1);
    assert_eq!(snapshot(&dir.0), before);
}

#[test]
fn unknown_head_encodings_are_ignored_and_reversed_metadata_is_retained() {
    let dir = Directory::populated();
    dir.write("chunks_head/000001", &head_file(7, &xor_payload()));
    let before = snapshot(&dir.0);
    let db = Tsdb::open(&dir.0).unwrap();
    assert_eq!(db.replay_stats().head_chunks, 0);
    assert_eq!(db.replay_stats().discarded_head_files, 0);
    assert_eq!(snapshot(&dir.0), before);
    drop(db);
    let mut bytes = head_file(1, &xor_payload());
    bytes[16..24].copy_from_slice(&1i64.to_be_bytes());
    let end = bytes.len() - 4;
    let checksum = crc32c(&bytes[8..end]);
    bytes[end..].copy_from_slice(&checksum.to_be_bytes());
    dir.write("chunks_head/000001", &bytes);
    let before = snapshot(&dir.0);
    let db = Tsdb::open(&dir.0).unwrap();
    assert_eq!(db.replay_stats().head_chunks, 1);
    assert_eq!(snapshot(&dir.0), before);
}

#[test]
fn head_chunk_lengths_past_the_file_end_are_corruption_before_the_size_limit() {
    // A corrupt varint claims 100 payload bytes in a 42-byte file. Like Go,
    // the frame does not fit, so the file is discarded instead of failing
    // the opening on the record limit.
    let dir = Directory::new();
    let mut bytes = head_header();
    bytes.extend(chunk_prefix(1));
    bytes.push(100);
    bytes.resize(8 + 34, 0);
    dir.write("chunks_head/000001", &bytes);
    let before = snapshot(&dir.0);
    let db = Tsdb::open_with_options(
        &dir.0,
        ReplayOptions {
            max_record_bytes: 99,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(db.replay_stats().discarded_head_files, 1);
    assert_eq!(db.replay_stats().head_chunks, 0);
    assert_eq!(snapshot(&dir.0), before);
}

#[test]
fn head_chunk_size_limit_is_checked_before_reading_claimed_payload() {
    // The claimed payload fits in the file, so the record limit applies, and
    // before the payload and its checksum are read.
    let dir = Directory::new();
    let mut bytes = head_header();
    bytes.extend(chunk_prefix(1));
    bytes.push(100);
    bytes.resize(8 + 25 + 1 + 100 + 4, 0);
    dir.write("chunks_head/000001", &bytes);
    let before = snapshot(&dir.0);
    let result = Tsdb::open_with_options(
        &dir.0,
        ReplayOptions {
            max_record_bytes: 99,
            ..Default::default()
        },
    );
    assert!(matches!(
        result.as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::LimitExceeded {
            resource: "head chunk bytes",
            limit: 99
        })
    ));
    assert_eq!(snapshot(&dir.0), before);
}

#[test]
fn head_chunks_longer_than_the_cap_are_corruption_when_the_record_cap_is_lifted() {
    // A varint claiming 64 MiB + 1 bytes of payload, first past the end of
    // the file, then in a sparse file long enough to hold it.
    let length = 8 + 25 + 4 + (64 << 20) + 1 + 4;
    for file_length in [8 + 37, length] {
        let dir = Directory::new();
        let mut bytes = head_header();
        bytes.extend(chunk_prefix(1));
        bytes.extend([0x81, 0x80, 0x80, 0x20]);
        bytes.resize(8 + 37, 0);
        dir.write("chunks_head/000001", &bytes);
        fs::OpenOptions::new()
            .write(true)
            .open(dir.0.join("chunks_head/000001"))
            .unwrap()
            .set_len(file_length)
            .unwrap();
        let db = Tsdb::open_with_options(
            &dir.0,
            ReplayOptions {
                max_record_bytes: usize::MAX,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(db.replay_stats().discarded_head_files, 1, "{file_length}");
        assert_eq!(db.replay_stats().head_chunks, 0);
        assert_eq!(
            fs::metadata(dir.0.join("chunks_head/000001"))
                .unwrap()
                .len(),
            file_length
        );
    }
}

#[test]
fn head_payloads_too_short_for_their_encoding_are_corruption() {
    // Valid checksums over payloads shorter than the encoding's header: two
    // bytes for XOR, three for the others.
    for (encoding, length) in [(1, 0), (1, 1), (2, 2), (3, 0), (4, 2), (5, 1), (6, 2)] {
        // A second file after the healthy one, so recovery keeps the first.
        // Zero padding keeps the frame from being read as a short file tail,
        // which needs fewer than 34 bytes after it.
        let dir = Directory::populated();
        let mut bytes = head_file(encoding, &vec![0; length]);
        bytes.resize(bytes.len() + 8, 0);
        dir.write("chunks_head/000002", &bytes);
        let before = snapshot(&dir.0);
        let db = Tsdb::open(&dir.0).unwrap();
        assert_eq!(
            db.replay_stats().discarded_head_files,
            1,
            "encoding {encoding}, {length} bytes"
        );
        assert_eq!(db.replay_stats().head_chunks, 1);
        assert_head_sample(&db);
        assert_eq!(snapshot(&dir.0), before);
    }
}

#[cfg(unix)]
#[test]
fn wal_segment_symlinks_are_followed_but_checkpoint_symlinks_are_rejected() {
    use std::os::unix::fs::symlink;
    let target = Directory::populated();
    let target_before = snapshot(&target.0);
    let dir = Directory::new();
    fs::create_dir(dir.0.join("wal")).unwrap();
    symlink(
        target.0.join("wal/00000000"),
        dir.0.join("wal").join("00000000"),
    )
    .unwrap();
    let before = snapshot(&dir.0);
    assert_eq!(Tsdb::open(&dir.0).unwrap().replay_stats().wal_records, 1);
    assert_eq!(snapshot(&dir.0), before);
    let dir = Directory::new();
    fs::create_dir(dir.0.join("wal")).unwrap();
    symlink(target.0.join("wal"), dir.0.join("wal/checkpoint.1")).unwrap();
    assert!(matches!(
        (unchanged_error(&dir)).kind(),
        ErrorKind::InvalidData("checkpoint is not a directory")
    ));
    assert_eq!(snapshot(&target.0), target_before);
}

#[test]
fn empty_wal_records_and_unsupported_wbl_records_are_ignored() {
    let dir = Directory::populated();
    let mut wal = wal_frame(&[]);
    wal.extend(wal_frame(&series_record()));
    dir.write("wal/00000000", &wal);
    // Invalid payloads for unsupported WBL kinds must not reach the decoder.
    let mut wbl = wal_frame(&[1, 255]);
    wbl.extend(wal_frame(&[3, 255]));
    dir.write("wbl/00000000", &wbl);
    let db = Tsdb::open(&dir.0).unwrap();
    assert_eq!(db.replay_stats().unknown_records, 3);
    assert_eq!(db.querier(0..1).unwrap().select(&[]).unwrap().count(), 1);
}

#[test]
fn empty_first_checkpoint_record_is_not_a_cutoff_or_end_of_file() {
    let dir = Directory::new();
    let mut checkpoint = wal_frame(&[]);
    checkpoint.extend(wal_frame(&series_record()));
    dir.write("wal/checkpoint.10/00000000", &checkpoint);
    dir.write("chunks_head/000001", &head_file(1, &xor_payload()));
    let db = Tsdb::open(&dir.0).unwrap();
    assert_head_sample(&db);
    assert_eq!(db.replay_stats().min_valid_time, i64::MIN);
    assert_eq!(db.replay_stats().checkpoint_records, 2);
    assert_eq!(db.replay_stats().unknown_records, 1);
}

#[test]
fn compaction_hints_control_cutoff_and_malformed_metadata_is_reported() {
    fn copy_tree(from: &Path, to: &Path) {
        fs::create_dir_all(to).unwrap();
        for entry in fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy_tree(&entry.path(), &target);
            } else {
                fs::copy(entry.path(), target).unwrap();
            }
        }
    }
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/xor");
    let original: serde_json::Value =
        serde_json::from_slice(&fs::read(source.join("meta.json")).unwrap()).unwrap();
    for (compaction, excluded, valid) in [
        (serde_json::json!(null), false, true),
        (serde_json::json!({"hints": null}), false, true),
        (serde_json::json!({"hints": []}), false, true),
        (
            serde_json::json!({"hints": ["from-out-of-order"]}),
            true,
            true,
        ),
        (
            serde_json::json!({"hints": ["from-stale-series"]}),
            true,
            true,
        ),
        (
            serde_json::json!({"hints": ["from-selected-series"]}),
            true,
            true,
        ),
        (serde_json::json!({"hints": ["future-hint"]}), false, true),
        (
            serde_json::json!({"hints": "from-out-of-order"}),
            false,
            false,
        ),
        (serde_json::json!({"hints": [42]}), false, false),
    ] {
        let dir = Directory::new();
        let name = original["ulid"].as_str().unwrap();
        copy_tree(&source, &dir.0.join(name));
        let mut metadata = original.clone();
        metadata["compaction"] = compaction;
        dir.write(
            &format!("{name}/meta.json"),
            &serde_json::to_vec(&metadata).unwrap(),
        );
        if valid {
            let db = Tsdb::open(&dir.0).unwrap();
            assert_eq!(
                db.replay_stats().min_valid_time,
                if excluded {
                    i64::MIN
                } else {
                    original["maxTime"].as_i64().unwrap()
                }
            );
        } else {
            let before = snapshot(&dir.0);
            let db = Tsdb::open(&dir.0).unwrap();
            assert!(db.store().blocks().is_empty());
            assert_eq!(db.replay_stats().min_valid_time, i64::MIN);
            assert_eq!(db.store().open_warnings().len(), 1);
            assert!(matches!(
                (db.store().open_warnings()[0].error).kind(),
                ErrorKind::Json(_)
            ));
            drop(db);
            assert_eq!(snapshot(&dir.0), before);
        }
    }
}
