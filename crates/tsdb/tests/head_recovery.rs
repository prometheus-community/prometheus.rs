//! Persisted-head recovery against real Go DB and DBReadOnly queries.
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    FloatChunkEncoding, Matcher, ReadOnlyDb, ReplayOptions, Result, Tsdb, TsdbQuerier,
};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};
#[derive(Deserialize)]
struct Case {
    name: String,
    block: bool,
    files: BTreeMap<String, String>,
    queries: Vec<Query>,
}
#[derive(Deserialize)]
struct Query {
    read_only: bool,
    range: [i64; 2],
    error: bool,
    panic: bool,
    series: usize,
    points: Vec<Point>,
    chunks: Vec<Encoded>,
    iterator_error: bool,
    chunk_error: bool,
}
#[derive(Debug, Deserialize, PartialEq)]
struct Point {
    t: i64,
    bits: String,
    st: i64,
}
#[derive(Debug, Deserialize, PartialEq)]
struct Encoded {
    min: i64,
    max: i64,
    encoding: u8,
    hex: String,
}
fn decode(s: &str) -> Vec<u8> {
    assert_eq!(s.len() % 2, 0);
    s.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
struct Directory(PathBuf);
impl Directory {
    fn new(c: &Case) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let d = Self(std::env::temp_dir().join(format!(
            "head-recovery-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )));
        fs::create_dir(&d.0)?;
        for (name, hex) in &c.files {
            let p = d.0.join(name);
            fs::create_dir_all(p.parent().unwrap())?;
            fs::write(p, decode(hex))?;
        }
        if c.block {
            let name = "00000000000000000000000001";
            let src = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb/block-order/blocks")
                .join(name);
            let dst = d.0.join(name);
            fs::create_dir_all(dst.join("chunks"))?;
            for f in ["index", "chunks/000001"] {
                fs::copy(src.join(f), dst.join(f))?;
            }
            fs::write(
                dst.join("meta.json"),
                format!(r#"{{"ulid":"{name}","version":1,"minTime":-10,"maxTime":15}}"#),
            )?;
        }
        Ok(d)
    }
    fn snapshot(&self) -> Result<BTreeMap<PathBuf, Vec<u8>>> {
        fn visit(root: &Path, p: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) -> Result<()> {
            for e in fs::read_dir(p)? {
                let e = e?;
                if e.file_type()?.is_dir() {
                    visit(root, &e.path(), out)?;
                } else if e.file_name() != "lock" {
                    out.insert(
                        e.path().strip_prefix(root).unwrap().to_owned(),
                        fs::read(e.path())?,
                    );
                }
            }
            Ok(())
        }
        let mut out = BTreeMap::new();
        visit(&self.0, &self.0, &mut out)?;
        Ok(out)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn compare_query(q: TsdbQuerier<'_>, expected: &Query, name: &str) -> Result<[usize; 3]> {
    let ms = [Matcher::equal("__name__", "recovery")];
    let mut points = vec![];
    let mut chunks = vec![];
    let mut sample_error = false;
    let mut chunk_error = false;
    let mut series_count = 0;
    for s in q.select(&ms)? {
        let s = s?;
        series_count += 1;
        match s.samples() {
            Err(_) => sample_error = true,
            Ok(samples) => {
                for p in samples {
                    match p {
                        Err(_) => {
                            sample_error = true;
                            break;
                        }
                        Ok(p) => points.push(Point {
                            t: p.timestamp,
                            bits: format!("{:016x}", p.value.as_float().unwrap().to_bits()),
                            st: p.start_timestamp.unwrap_or(0),
                        }),
                    }
                }
            }
        }
        match s.chunks() {
            Err(_) => chunk_error = true,
            Ok(it) => {
                for c in it {
                    match c {
                        Err(_) => {
                            chunk_error = true;
                            break;
                        }
                        Ok(c) => chunks.push(Encoded {
                            min: c.min_time,
                            max: c.max_time,
                            encoding: c.chunk.encoding(),
                            hex: c.chunk.bytes().iter().map(|b| format!("{b:02x}")).collect(),
                        }),
                    }
                }
            }
        }
    }
    let desc = format!(
        "{name} read_only={} range={:?}",
        expected.read_only, expected.range
    );
    assert_eq!(series_count, expected.series, "{desc} selected series");
    assert_eq!(points, expected.points, "{desc} samples");
    assert_eq!(chunks, expected.chunks, "{desc} chunks");
    assert_eq!(sample_error, expected.iterator_error, "{desc} sample error");
    assert_eq!(chunk_error, expected.chunk_error, "{desc} chunk error");
    Ok([series_count, points.len(), chunks.len()])
}
#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn run(mapped: bool) -> Result<()> {
    let input = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/head-recovery.jsonl.zst")[..],
    )
    .unwrap();
    let mut counts = [0; 5];
    for line in BufReader::new(input).lines() {
        let c: Case = serde_json::from_str(&line?)?;
        for ro in [false, true] {
            let dir = Directory::new(&c)?;
            let before = dir.snapshot()?;
            let options = ReplayOptions {
                float_chunk_encoding: FloatChunkEncoding::Xor,
                store_histogram_start_timestamps: false,
                ..Default::default()
            };
            #[cfg(feature = "mmap")]
            let db = if ro {
                None
            } else {
                Some(if mapped {
                    // SAFETY: private immutable files remain until the handle and its borrowers drop.
                    unsafe { Tsdb::open_mmap_with_options(&dir.0, options) }
                } else {
                    Tsdb::open_with_options(&dir.0, options)
                })
            };
            #[cfg(not(feature = "mmap"))]
            let db = {
                let _ = mapped;
                if ro {
                    None
                } else {
                    Some(Tsdb::open_with_options(&dir.0, options))
                }
            };
            #[cfg(feature = "mmap")]
            let mut readonly = if ro {
                Some(if mapped {
                    // SAFETY: private immutable files remain until the handle and its borrowers drop.
                    unsafe { ReadOnlyDb::open_mmap(&dir.0)? }
                } else {
                    ReadOnlyDb::open(&dir.0)?
                })
            } else {
                None
            };
            #[cfg(not(feature = "mmap"))]
            let mut readonly = if ro {
                Some(ReadOnlyDb::open(&dir.0)?)
            } else {
                None
            };
            for expected in c.queries.iter().filter(|q| q.read_only == ro) {
                assert!(!expected.panic, "Go panicked in fixture {}", c.name);
                counts[0] += 1;
                let result = if ro {
                    readonly
                        .as_mut()
                        .unwrap()
                        .querier(expected.range[0]..expected.range[1])
                } else {
                    match db.as_ref().unwrap() {
                        Ok(db) => db.querier(expected.range[0]..expected.range[1]),
                        Err(_) => {
                            assert!(
                                expected.error,
                                "{} unexpected opening error {:?}",
                                c.name, db
                            );
                            counts[1] += 1;
                            continue;
                        }
                    }
                };
                assert_eq!(
                    result.is_err(),
                    expected.error,
                    "{} read_only={ro} range={:?} {result:?}",
                    c.name,
                    expected.range
                );
                if expected.error {
                    counts[1] += 1;
                    continue;
                }
                let output = compare_query(result?, expected, &c.name)?;
                for (i, n) in output.into_iter().enumerate() {
                    counts[i + 2] += n;
                }
            }
            let stats = if ro {
                readonly.as_ref().and_then(ReadOnlyDb::replay_stats)
            } else {
                db.as_ref()
                    .and_then(|r| r.as_ref().ok())
                    .map(Tsdb::replay_stats)
            };
            if let Some(stats) = stats {
                let damage = c.name.split("-ooo-").next().unwrap();
                let expected = match damage {
                    "crc-first" | "short-first" => Some(3),
                    "crc-middle" | "short-middle" | "short-frame" | "short-payload"
                    | "zero-tail" => Some(2),
                    "crc-last" | "short-last" => Some(1),
                    "overlap-same-file" => Some(if c.name.contains("-ooo-false-") { 3 } else { 0 }),
                    "overlap-cross-file" => Some(if c.name.contains("-ooo-false-") && !c.block {
                        3
                    } else {
                        0
                    }),
                    "healthy"
                    | "unknown-encoding"
                    | "unknown-encoding-short"
                    | "zero-long-tail"
                    | "zero-prefix-tag" => Some(0),
                    _ => None,
                };
                if let Some(expected) = expected {
                    assert_eq!(
                        stats.discarded_head_files, expected,
                        "{} recovery diagnostics",
                        c.name
                    );
                }
            }
            assert_eq!(dir.snapshot()?, before, "{} changed files", c.name);
        }
    }
    assert_eq!(counts, [2784, 240, 1898, 11816, 4318]);
    Ok(())
}
#[test]
fn buffered_head_recovery_matches_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_head_recovery_matches_go() -> Result<()> {
    run(true)
}

#[test]
fn recovery_preserves_cancellation_deadlines_and_resource_failures() -> Result<()> {
    use prometheus_tsdb::Error;
    use std::time::Instant;
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/head-recovery.jsonl.zst")[..],
    )
    .unwrap();
    let case = BufReader::new(decoder)
        .lines()
        .map(|line| serde_json::from_str::<Case>(&line.unwrap()).unwrap())
        .find(|c| c.name == "crc-middle-ooo-false-wal-true-block-false")
        .unwrap();
    let dir = Directory::new(&case)?;
    let before = dir.snapshot()?;
    for mode in 0..4 {
        let mut options = ReplayOptions::read_only();
        match mode {
            0 => options.cancellation.cancel(),
            1 => options.deadline = Some(Instant::now()),
            2 => options.max_head_bytes = Some(0),
            3 => options.max_record_bytes = 8,
            _ => unreachable!(),
        }
        let verify = |error: Error| match (mode, error.kind()) {
            (0, ErrorKind::Cancelled)
            | (1, ErrorKind::DeadlineExceeded)
            | (
                2,
                ErrorKind::LimitExceeded {
                    resource: "head bytes",
                    limit: 0,
                },
            )
            | (
                3,
                ErrorKind::LimitExceeded {
                    resource: "head chunk bytes",
                    limit: 8,
                },
            ) => {}
            (_, other) => panic!("control {mode} was replaced by {other:?}"),
        };
        verify(Tsdb::open_with_options(&dir.0, options.clone()).unwrap_err());
        let db = ReadOnlyDb::open_with_options(&dir.0, options)?;
        verify(db.querier(0..61).unwrap_err());
        assert!(db.replay_stats().is_none());
        assert_eq!(dir.snapshot()?, before);
    }
    let db = ReadOnlyDb::open(&dir.0)?;
    let expected = case
        .queries
        .iter()
        .find(|q| q.read_only && q.range == [0, 61])
        .unwrap();
    compare_query(db.querier(0..61)?, expected, &case.name)?;
    assert_eq!(db.replay_stats().unwrap().discarded_head_files, 2);
    assert_eq!(dir.snapshot()?, before);
    Ok(())
}

#[test]
fn truncated_large_payload_is_recovered_before_workspace_allocation() -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/head-recovery.jsonl.zst")[..],
    )
    .unwrap();
    let case = BufReader::new(decoder)
        .lines()
        .map(|line| serde_json::from_str::<Case>(&line.unwrap()).unwrap())
        .find(|c| c.name == "length-large-valid-ooo-false-wal-true-block-false")
        .unwrap();
    let dir = Directory::new(&case)?;
    let before = dir.snapshot()?;
    // The damaged frame claims 32 MiB. The complete recovered head fits in 32 KiB.
    let options = ReplayOptions {
        max_head_bytes: Some(32 * 1024),
        ..ReplayOptions::read_only()
    };
    let db = Tsdb::open_with_options(&dir.0, options.clone())?;
    let expected = case
        .queries
        .iter()
        .find(|q| !q.read_only && q.range == [0, 61])
        .unwrap();
    compare_query(db.querier(0..61)?, expected, &case.name)?;
    assert_eq!(db.replay_stats().discarded_head_files, 2);
    drop(db);
    let db = ReadOnlyDb::open_with_options(&dir.0, options)?;
    let expected = case
        .queries
        .iter()
        .find(|q| q.read_only && q.range == [0, 61])
        .unwrap();
    compare_query(db.querier(0..61)?, expected, &case.name)?;
    assert_eq!(db.replay_stats().unwrap().discarded_head_files, 2);
    assert_eq!(dir.snapshot()?, before);
    Ok(())
}
