use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use super::*;
use crate::{
    Block, CounterResetHint, FloatChunkEncoding, FloatHistogram, Histogram, Matcher, Sample,
    SampleValue, SeriesRef, Span,
};

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-rs-block-writer-{name}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn fixed_ulid(last: u8) -> Ulid {
    let mut bytes = [0x01; 16];
    bytes[15] = last;
    Ulid::from_bytes(bytes)
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

fn files(root: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else {
                let name = path
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .into_owned();
                out.insert(name, fs::read(&path).unwrap());
            }
        }
    }
    out
}

fn compaction_from_json(value: &serde_json::Value) -> BlockCompaction {
    let strings = |key: &str| -> Vec<String> {
        value[key]
            .as_array()
            .map(|a| a.iter().map(|s| s.as_str().unwrap().to_owned()).collect())
            .unwrap_or_default()
    };
    BlockCompaction {
        level: value["level"].as_i64().unwrap(),
        sources: strings("sources"),
        deletable: value["deletable"].as_bool().unwrap_or(false),
        parents: value["parents"]
            .as_array()
            .map(|a| {
                a.iter()
                    .map(|p| BlockDesc {
                        ulid: p["ulid"].as_str().unwrap().to_owned(),
                        min_time: p["minTime"].as_i64().unwrap(),
                        max_time: p["maxTime"].as_i64().unwrap(),
                    })
                    .collect()
            })
            .unwrap_or_default(),
        failed: value["failed"].as_bool().unwrap_or(false),
        hints: strings("hints"),
    }
}

/// Rebuild the Go-written fixture from its input and compare every file.
#[test]
fn go_fixture_is_reproduced_byte_for_byte() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/block-writer");
    let input: serde_json::Value =
        serde_json::from_slice(&fs::read(fixture.join("input.json")).unwrap()).unwrap();
    let ulid: Ulid = input["ulid"].as_str().unwrap().parse().unwrap();
    let dir = TempDir::new("go-fixture");
    let mut writer = BlockWriter::create_with_segment_size(
        &dir.0,
        ulid,
        input["minTime"].as_i64().unwrap(),
        input["maxTime"].as_i64().unwrap(),
        input["segmentSize"].as_u64().unwrap(),
    )
    .unwrap();
    let extra: Vec<&str> = input["extraSymbols"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s.as_str().unwrap())
        .collect();
    writer.add_symbols(&extra).unwrap();
    for series in input["series"].as_array().unwrap() {
        let labels: Vec<(String, String)> = series["labels"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| (l[0].as_str().unwrap().into(), l[1].as_str().unwrap().into()))
            .collect();
        let payloads: Vec<(i64, i64, u8, Vec<u8>)> = series["chunks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| {
                (
                    c["minTime"].as_i64().unwrap(),
                    c["maxTime"].as_i64().unwrap(),
                    c["encoding"].as_u64().unwrap() as u8,
                    unhex(c["data"].as_str().unwrap()),
                )
            })
            .collect();
        writer
            .add_series(
                &labels,
                payloads
                    .iter()
                    .map(|(a, b, e, d)| (*a, *b, *e, d.as_slice())),
            )
            .unwrap();
    }
    for stone in input["tombstones"].as_array().unwrap() {
        writer
            .add_tombstone(
                stone["series"].as_u64().unwrap() as usize,
                stone["minTime"].as_i64().unwrap(),
                stone["maxTime"].as_i64().unwrap(),
            )
            .unwrap();
    }
    let (path, meta) = writer
        .finish(compaction_from_json(&input["compaction"]))
        .unwrap()
        .unwrap();
    assert_eq!(path, dir.0.join(ulid.to_string()));
    assert_eq!(meta.stats.num_series, 24);

    let expected = files(&fixture.join(ulid.to_string()));
    let actual = files(&path);
    assert_eq!(
        expected.keys().collect::<Vec<_>>(),
        actual.keys().collect::<Vec<_>>()
    );
    assert!(expected.keys().filter(|k| k.starts_with("chunks")).count() > 10);
    for (name, bytes) in &expected {
        assert!(actual[name] == *bytes, "{name} differs from Go");
    }
    // Only the block directory remains: no temporary files or directories.
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
    assert_eq!(Block::open(&path).unwrap().meta(), &meta);
}

#[derive(Clone)]
struct Expected {
    labels: Vec<(String, String)>,
    chunks: Vec<(i64, i64, EncodedChunk<'static>)>,
}

fn float_bits_equal(a: &Sample<SampleValue>, b: &Sample<SampleValue>) -> bool {
    match (&a.value, &b.value) {
        (SampleValue::Float(x), SampleValue::Float(y)) => {
            a.timestamp == b.timestamp
                && a.start_timestamp == b.start_timestamp
                && x.to_bits() == y.to_bits()
        }
        _ => a == b,
    }
}

fn histogram(i: u64, custom: bool) -> Histogram {
    let mut h = Histogram {
        counter_reset_hint: CounterResetHint::Unknown,
        schema: 1,
        zero_threshold: 0.001,
        zero_count: i,
        count: 3 * i + 3,
        sum: i as f64 * 2.5,
        positive_spans: vec![Span {
            offset: 0,
            length: 2,
        }],
        positive_buckets: vec![i as i64 + 1, 1],
        ..Histogram::default()
    };
    if custom {
        h.schema = -53;
        h.zero_threshold = 0.0;
        h.zero_count = 0;
        h.count = 2 * i + 3;
        h.custom_values = vec![1.0, 2.5];
    }
    h
}

fn float_histogram(i: u64) -> FloatHistogram {
    FloatHistogram {
        schema: -2,
        zero_threshold: 0.5,
        zero_count: i as f64 + 0.25,
        count: 3.0 * i as f64 + 4.25,
        sum: i as f64 * -1.25,
        positive_spans: vec![
            Span {
                offset: -1,
                length: 1,
            },
            Span {
                offset: 2,
                length: 1,
            },
        ],
        positive_buckets: vec![i as f64 + 1.5, i as f64 + 2.5],
        negative_spans: vec![Span {
            offset: 0,
            length: 1,
        }],
        negative_buckets: vec![0.5],
        ..FloatHistogram::default()
    }
}

/// A deterministic corpus encoded with this crate's encoders.
fn corpus(series: usize) -> Vec<Expected> {
    let mut state = 7_u64;
    let mut next = move |n: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % n
    };
    let names = [
        "up",
        "process_cpu_seconds_total",
        "température_°C",
        "請求_合計",
        "a",
    ];
    let mut sets = BTreeSet::new();
    for i in 0..series {
        let mut labels = vec![
            ("__name__".to_owned(), names[i % names.len()].to_owned()),
            ("instance".to_owned(), format!("host-{}", i % 37)),
            ("série".to_owned(), format!("{i:05}")),
        ];
        if i % 4 == 0 {
            labels.push((
                "zone".to_owned(),
                ["東京", "Zürich", "😀", "x"][i / 4 % 4].to_owned(),
            ));
        }
        if i % 7 == 0 {
            labels.push(("Émoji".to_owned(), "🦀".to_owned()));
        }
        labels.sort();
        sets.insert(labels);
    }
    let specials = [
        0x8000_0000_0000_0000_u64,
        0x7ff8_0000_0000_1234,
        0x7ff0_0000_0000_0002,
        0x7ff0_0000_0000_0000,
        1,
    ];
    sets.into_iter()
        .enumerate()
        .map(|(i, labels)| {
            let mut start = -10_000 + next(5_000) as i64;
            let mut chunks = Vec::new();
            for j in 0..1 + next(4) as usize {
                let encoding = [1, 4, 2, 3, 5, 6][(i + j) % 6];
                let count = 1 + next(if i % 50 == 0 { 400 } else { 60 });
                let mut times = vec![start];
                for _ in 1..count {
                    times.push(times.last().unwrap() + 1 + next(20_000) as i64);
                }
                let st = (encoding >= 4 && j % 2 == 0).then_some(start - 1_000);
                let chunk = match encoding {
                    1 | 4 => EncodedChunk::from_float_samples(
                        if encoding == 1 {
                            FloatChunkEncoding::Xor
                        } else {
                            FloatChunkEncoding::Xor2
                        },
                        times.iter().enumerate().map(|(k, t)| Sample {
                            timestamp: *t,
                            start_timestamp: if encoding == 4 { st } else { None },
                            value: if next(6) == 0 {
                                f64::from_bits(specials[next(5) as usize])
                            } else {
                                k as f64 * 0.5 + next(100) as f64
                            },
                        }),
                    ),
                    2 | 5 => {
                        let custom = count % 2 == 0;
                        let samples: Vec<_> = times
                            .iter()
                            .enumerate()
                            .map(|(k, t)| Sample {
                                timestamp: *t,
                                start_timestamp: st,
                                value: histogram(k as u64, custom),
                            })
                            .collect();
                        EncodedChunk::from_histogram_samples(&samples, encoding == 5)
                    }
                    _ => {
                        let samples: Vec<_> = times
                            .iter()
                            .enumerate()
                            .map(|(k, t)| Sample {
                                timestamp: *t,
                                start_timestamp: st,
                                value: float_histogram(k as u64),
                            })
                            .collect();
                        EncodedChunk::from_float_histogram_samples(&samples, encoding == 6)
                    }
                }
                .unwrap();
                assert_eq!(chunk.encoding(), encoding);
                let max = *times.last().unwrap();
                chunks.push((start, max, chunk));
                start = max + 1 + next(1_000) as i64;
            }
            Expected { labels, chunks }
        })
        .collect()
}

fn write_corpus(
    parent: &Path,
    ulid: Ulid,
    corpus: &[Expected],
    segment_size: u64,
    tombstones: &[(usize, i64, i64)],
) -> (PathBuf, BlockMeta) {
    let mut writer =
        BlockWriter::create_with_segment_size(parent, ulid, -20_000, 100_000_000, segment_size)
            .unwrap();
    for (ordinal, series) in corpus.iter().enumerate() {
        let got = writer
            .add_series(
                &series.labels,
                series
                    .chunks
                    .iter()
                    .map(|(a, b, c)| (*a, *b, c.encoding(), c.bytes())),
            )
            .unwrap();
        assert_eq!(got, ordinal);
    }
    for (series, min, max) in tombstones {
        writer.add_tombstone(*series, *min, *max).unwrap();
    }
    let mut compaction = BlockCompaction {
        level: 1,
        sources: vec![ulid.to_string().to_lowercase()],
        ..BlockCompaction::default()
    };
    set_hint(&mut compaction, "from-out-of-order");
    set_hint(&mut compaction, "from-out-of-order");
    writer.finish(compaction).unwrap().unwrap()
}

fn check_round_trip(block: &Block, corpus: &[Expected]) {
    let index = block.index();
    let series: Vec<_> = index.series().map(|s| s.unwrap()).collect();
    assert_eq!(series.len(), corpus.len());
    let mut by_label: BTreeMap<(&str, &str), Vec<SeriesRef>> = BTreeMap::new();
    let mut samples_total = 0;
    for (got, want) in series.iter().zip(corpus) {
        let labels: Vec<(&str, &str)> = got.labels.iter().map(|l| (l.name, l.value)).collect();
        let want_labels: Vec<(&str, &str)> = want
            .labels
            .iter()
            .map(|(n, v)| (n.as_str(), v.as_str()))
            .collect();
        assert_eq!(labels, want_labels);
        for (name, value) in &want_labels {
            by_label
                .entry((name, value))
                .or_default()
                .push(got.reference);
        }
        assert_eq!(got.chunks.len(), want.chunks.len());
        let mut expected_samples = Vec::new();
        for (meta, (min, max, chunk)) in got.chunks.iter().zip(&want.chunks) {
            assert_eq!((meta.min_time, meta.max_time), (*min, *max));
            let read = block.chunk(meta.reference).unwrap();
            assert_eq!(read.encoding(), chunk.encoding());
            assert_eq!(read.bytes(), chunk.bytes());
            expected_samples.extend(chunk.samples().unwrap().map(|s| s.unwrap()));
        }
        let samples: Vec<_> = block
            .samples(got.reference, i64::MIN..i64::MAX)
            .unwrap()
            .map(|s| s.unwrap())
            .collect();
        samples_total += samples.len();
        assert_eq!(samples.len(), expected_samples.len());
        for (a, b) in samples.iter().zip(&expected_samples) {
            assert!(float_bits_equal(a, b), "{a:?} != {b:?}");
        }
    }
    assert_eq!(block.meta().stats.num_samples, samples_total as u64);

    let names: BTreeSet<&str> = by_label.keys().map(|(n, _)| *n).collect();
    assert_eq!(
        index.label_names(),
        names.iter().copied().collect::<Vec<_>>()
    );
    for name in &names {
        let values: Vec<&str> = by_label
            .keys()
            .filter(|(n, _)| n == name)
            .map(|(_, v)| *v)
            .collect();
        assert_eq!(index.label_values(name), values);
    }
    for ((name, value), refs) in &by_label {
        assert_eq!(
            &index.postings(name, value).unwrap().collect::<Vec<_>>(),
            refs
        );
    }
    let all: Vec<_> = series.iter().map(|s| s.reference).collect();
    assert_eq!(index.all_postings().collect::<Vec<_>>(), all);
    assert!(all.iter().all(|r| r.get() > 0));

    let querier = block.querier(i64::MIN..i64::MAX).unwrap();
    for ((name, value), refs) in by_label.iter().take(40) {
        let selected: Vec<_> = querier
            .select(&[Matcher::equal(*name, *value)])
            .unwrap()
            .map(|s| s.unwrap().reference)
            .collect();
        assert_eq!(&selected, refs);
    }
    assert_eq!(
        querier.label_values("__name__", &[]).unwrap(),
        index.label_values("__name__")
    );
}

#[test]
fn round_trip_through_block_open_with_many_segments() {
    let corpus = corpus(600);
    let dir = TempDir::new("round-trip");
    let (path, meta) = write_corpus(&dir.0, fixed_ulid(1), &corpus, 4096, &[]);
    let block = Block::open(&path).unwrap();
    assert_eq!(block.meta(), &meta);
    assert_eq!(meta.version, 1);
    assert_eq!(meta.ulid, fixed_ulid(1).to_string());
    assert_eq!(meta.compaction.sources, vec![meta.ulid.clone()]);
    assert_eq!(meta.compaction.hints, vec!["from-out-of-order".to_owned()]);
    assert_eq!(meta.stats.num_series, corpus.len() as u64);
    let chunks: usize = corpus.iter().map(|s| s.chunks.len()).sum();
    assert_eq!(meta.stats.num_chunks, chunks as u64);
    let count = |encodings: &[u8]| -> u64 {
        corpus
            .iter()
            .flat_map(|s| &s.chunks)
            .filter(|(_, _, c)| encodings.contains(&c.encoding()))
            .map(|(_, _, c)| c.num_samples() as u64)
            .sum()
    };
    assert_eq!(meta.stats.num_float_samples, count(&[1, 4]));
    assert_eq!(meta.stats.num_histogram_samples, count(&[2, 3, 5, 6]));
    assert_eq!(meta.stats.num_tombstones, 0);
    assert!(block.tombstones().iter().next().is_none());

    let segments = fs::read_dir(path.join("chunks")).unwrap().count();
    assert!(segments > 20, "{segments}");
    for entry in fs::read_dir(path.join("chunks")).unwrap() {
        let entry = entry.unwrap();
        assert_eq!(entry.file_name().len(), 6);
        // A segment exceeds the limit only when one chunk alone does not fit.
        assert!(entry.metadata().unwrap().len() <= 4096 + 8 * 1024);
    }
    check_round_trip(&block, &corpus);

    // The default segment size keeps everything in one segment.
    let single = TempDir::new("round-trip-single");
    let (path, _) = write_corpus(&single.0, fixed_ulid(2), &corpus, 0, &[]);
    assert_eq!(fs::read_dir(path.join("chunks")).unwrap().count(), 1);
    check_round_trip(&Block::open(&path).unwrap(), &corpus);

    if let Some(out) = std::env::var_os("BLOCK_WRITER_DUMP_DIR") {
        // Dev-time check: keep the block and a dump for the Go reader to compare.
        let out = PathBuf::from(out);
        let _ = fs::remove_dir_all(&out);
        fs::create_dir_all(&out).unwrap();
        let stones = [
            (3, 0, 50_000),
            (3, 60_000, 70_000),
            (10, i64::MIN, i64::MAX),
        ];
        let (path, _) = write_corpus(&out, fixed_ulid(3), &corpus, 4096, &stones);
        fs::write(
            out.join("rust-dump.txt"),
            dump(&Block::open(&path).unwrap()),
        )
        .unwrap();
    }
}

#[test]
fn tombstones_are_written_by_series_reference() {
    let corpus = corpus(30);
    let dir = TempDir::new("tombstones");
    let stones = [
        (3, 100, 200),
        (3, 201, 300),
        (3, -5, -1),
        (0, i64::MIN, i64::MAX),
        (29, 7, 7),
    ];
    let (path, meta) = write_corpus(&dir.0, fixed_ulid(4), &corpus, 0, &stones);
    let block = Block::open(&path).unwrap();
    assert_eq!(meta.stats.num_tombstones, 4);
    let refs: Vec<_> = block.index().all_postings().collect();
    assert_eq!(block.tombstones().get(refs[3]), &[-5..=-1, 100..=300]);
    assert_eq!(
        block.tombstones().get(refs[0]),
        std::slice::from_ref(&(i64::MIN..=i64::MAX))
    );
    assert_eq!(
        block.tombstones().get(refs[29]),
        std::slice::from_ref(&(7..=7))
    );
    assert!(block.tombstones().get(refs[1]).is_empty());
    assert_eq!(
        block.samples(refs[0], i64::MIN..i64::MAX).unwrap().count(),
        0
    );
    let kept = block
        .samples(refs[3], i64::MIN..i64::MAX)
        .unwrap()
        .map(|s| s.unwrap().timestamp)
        .collect::<Vec<_>>();
    assert!(
        kept.iter()
            .all(|t| !(100..=300).contains(t) && !(-5..=-1).contains(t))
    );
}

#[test]
fn invalid_input_is_rejected_without_changing_the_writer() {
    let dir = TempDir::new("invalid");
    let chunk = EncodedChunk::from_float_samples(
        FloatChunkEncoding::Xor,
        [Sample {
            timestamp: 10,
            start_timestamp: None,
            value: 1.0,
        }],
    )
    .unwrap();
    let one = |min: i64, max: i64| vec![(min, max, 1_u8, chunk.bytes())];
    let mut writer = BlockWriter::create(&dir.0, fixed_ulid(5), 0, 100).unwrap();
    let tmp = dir
        .0
        .join(format!("{}{TMP_FOR_CREATION_SUFFIX}", fixed_ulid(5)));
    assert!(tmp.join("chunks").is_dir());
    let empty: [(&str, &str); 0] = [];
    assert!(writer.add_series(&empty, one(10, 10)).is_err());
    assert!(
        writer
            .add_series(&[("b", "1"), ("a", "1")], one(10, 10))
            .is_err()
    );
    assert!(
        writer
            .add_series(&[("a", "1"), ("a", "2")], one(10, 10))
            .is_err()
    );
    assert!(writer.add_series(&[("a", "")], one(10, 10)).is_err());
    assert!(writer.add_series(&[("", "x")], one(10, 10)).is_err());
    assert!(writer.add_series(&[("a", "1")], Vec::new()).is_err());
    assert!(writer.add_series(&[("a", "1")], one(11, 10)).is_err());
    let overlapping = [(0, 10, 1, chunk.bytes()), (10, 20, 1, chunk.bytes())];
    assert!(writer.add_series(&[("a", "1")], overlapping).is_err());
    assert!(
        writer
            .add_series(&[("a", "1")], [(0, 10, 7, chunk.bytes())])
            .is_err()
    );
    assert!(
        writer
            .add_series(&[("a", "1")], [(0, 10, 1, &[0_u8][..])])
            .is_err()
    );
    assert!(writer.add_tombstone(0, 0, 1).is_err());
    assert_eq!(writer.num_series(), 0);
    // No segment was cut by rejected calls.
    assert_eq!(fs::read_dir(tmp.join("chunks")).unwrap().count(), 0);

    assert_eq!(
        writer
            .add_series(&[("a", "1"), ("b", "2")], one(10, 10))
            .unwrap(),
        0
    );
    for labels in [
        &[("a", "1"), ("b", "2")][..],
        &[("a", "1")],
        &[("a", "0"), ("c", "1")],
    ] {
        assert!(
            writer.add_series(labels, one(10, 10)).is_err(),
            "{labels:?}"
        );
    }
    assert!(writer.add_tombstone(0, 2, 1).is_err());
    assert!(writer.add_tombstone(1, 1, 2).is_err());
    assert_eq!(
        writer
            .add_series(&[("a", "1"), ("b", "3")], one(10, 10))
            .unwrap(),
        1
    );
    assert_eq!(writer.add_series(&[("a", "2")], one(10, 10)).unwrap(), 2);
    let bad_source = BlockCompaction {
        level: 1,
        sources: vec!["not a ulid".into()],
        ..BlockCompaction::default()
    };
    assert!(writer.finish(bad_source).is_err());
    // A failed finish removes the temporary directory.
    assert!(!tmp.exists());
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 0);
}

#[test]
fn empty_blocks_are_discarded_and_drop_cleans_up() {
    let dir = TempDir::new("empty");
    let writer = BlockWriter::create(&dir.0, fixed_ulid(6), 0, 100).unwrap();
    assert!(writer.finish(BlockCompaction::default()).unwrap().is_none());
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 0);

    // A chunk without samples still yields no block, as in Go.
    let mut writer = BlockWriter::create(&dir.0, fixed_ulid(6), 0, 100).unwrap();
    let empty = EncodedChunk::from_float_samples(FloatChunkEncoding::Xor, []).unwrap();
    writer
        .add_series(&[("a", "1")], [(0, 0, 1, empty.bytes())])
        .unwrap();
    assert!(writer.finish(BlockCompaction::default()).unwrap().is_none());
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 0);

    let mut writer = BlockWriter::create(&dir.0, fixed_ulid(7), 0, 100).unwrap();
    let chunk = EncodedChunk::from_float_samples(
        FloatChunkEncoding::Xor,
        [Sample {
            timestamp: 1,
            start_timestamp: None,
            value: 1.0,
        }],
    )
    .unwrap();
    writer
        .add_series(&[("a", "1")], [(1, 1, 1, chunk.bytes())])
        .unwrap();
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
    drop(writer);
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 0);
}

#[test]
fn existing_block_and_stale_temporary_directories_are_replaced() {
    let dir = TempDir::new("replace");
    let ulid = fixed_ulid(8);
    let stale = dir.0.join(format!("{ulid}{TMP_FOR_CREATION_SUFFIX}"));
    fs::create_dir_all(stale.join("junk")).unwrap();
    fs::create_dir_all(dir.0.join(ulid.to_string()).join("old")).unwrap();
    let corpus = corpus(3);
    let (path, _) = write_corpus(&dir.0, ulid, &corpus, 0, &[]);
    assert!(!stale.exists());
    assert!(!path.join("old").exists());
    let names: BTreeSet<String> = fs::read_dir(&path)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(
        names,
        ["chunks", "index", "meta.json", "tombstones"]
            .map(String::from)
            .into()
    );
    check_round_trip(&Block::open(&path).unwrap(), &corpus);
}

#[test]
// Expected strings were printed by Go 1.26.11 json.MarshalIndent of tsdb.BlockMeta
// at the pinned Prometheus commit.
fn meta_json_matches_go_marshal_indent() {
    let mut meta = BlockMeta {
        ulid: "01JBWRTFX0000000000000BKWR".into(),
        min_time: -1,
        max_time: 2,
        version: 1,
        stats: BlockStats::default(),
        compaction: BlockCompaction {
            level: 3,
            deletable: true,
            failed: true,
            hints: vec!["a<b>&\"\\\n\u{1}\u{2028}é".into()],
            ..BlockCompaction::default()
        },
    };
    let expected = "{\n\t\"ulid\": \"01JBWRTFX0000000000000BKWR\",\n\t\"minTime\": -1,\n\t\"maxTime\": 2,\n\t\"stats\": {},\n\t\"compaction\": {\n\t\t\"level\": 3,\n\t\t\"deletable\": true,\n\t\t\"failed\": true,\n\t\t\"hints\": [\n\t\t\t\"a\\u003cb\\u003e\\u0026\\\"\\\\\\n\\u0001\\u2028é\"\n\t\t]\n\t},\n\t\"version\": 1\n}";
    assert_eq!(String::from_utf8(meta_json(&meta)).unwrap(), expected);
    meta.stats.num_chunks = 5;
    meta.compaction = BlockCompaction::default();
    let expected = "{\n\t\"ulid\": \"01JBWRTFX0000000000000BKWR\",\n\t\"minTime\": -1,\n\t\"maxTime\": 2,\n\t\"stats\": {\n\t\t\"numChunks\": 5\n\t},\n\t\"compaction\": {\n\t\t\"level\": 0\n\t},\n\t\"version\": 1\n}";
    assert_eq!(String::from_utf8(meta_json(&meta)).unwrap(), expected);
}

fn bits(value: f64) -> String {
    format!("{:016x}", value.to_bits())
}

fn join<T>(values: &[T], f: impl Fn(&T) -> String) -> String {
    values.iter().map(f).collect::<Vec<_>>().join(",")
}

fn spans(spans: &[Span]) -> String {
    join(spans, |s| format!("{}:{}", s.offset, s.length))
}

fn hint(hint: CounterResetHint) -> u8 {
    match hint {
        CounterResetHint::Unknown => 0,
        CounterResetHint::Reset => 1,
        CounterResetHint::NotReset => 2,
        CounterResetHint::Gauge => 3,
    }
}

/// The text format of `tools/generate-block-writer-fixtures.go dump`.
fn dump(block: &Block) -> String {
    let mut out = String::new();
    let m = block.meta();
    let c = &m.compaction;
    let parents = join(&c.parents, |p| {
        format!("{}:{}:{}", p.ulid, p.min_time, p.max_time)
    });
    let _ = writeln!(
        out,
        "meta {} {} {} {} samples={}/{}/{} series={} chunks={} tombstones={} level={} sources={} parents={parents} deletable={} failed={} hints={}",
        m.ulid,
        m.min_time,
        m.max_time,
        m.version,
        m.stats.num_samples,
        m.stats.num_float_samples,
        m.stats.num_histogram_samples,
        m.stats.num_series,
        m.stats.num_chunks,
        m.stats.num_tombstones,
        c.level,
        c.sources.join(","),
        c.deletable,
        c.failed,
        c.hints.join(","),
    );
    for (reference, intervals) in block.tombstones().iter() {
        for interval in intervals {
            let _ = writeln!(
                out,
                "tombstone {:020} {} {}",
                reference.get(),
                interval.start(),
                interval.end()
            );
        }
    }
    for series in block.index().series() {
        let series = series.unwrap();
        let labels = join(&series.labels, |l| format!("{}={}", l.name, l.value));
        let _ = writeln!(out, "series {} {labels}", series.reference.get());
        for meta in &series.chunks {
            let chunk = block.chunk(meta.reference).unwrap();
            let hex: String = chunk.bytes().iter().map(|b| format!("{b:02x}")).collect();
            let _ = writeln!(
                out,
                "chunk {} {} {} {} {hex}",
                meta.min_time,
                meta.max_time,
                meta.reference.get(),
                chunk.encoding()
            );
            for sample in chunk.samples().unwrap() {
                let s = sample.unwrap();
                let (t, st) = (s.timestamp, s.start_timestamp.unwrap_or(0));
                let line = match s.value {
                    SampleValue::Float(f) => format!("{t} {st} F {}", bits(f)),
                    SampleValue::Histogram(h) => format!(
                        "{t} {st} H {} {} {} {} {} {} p[{}] {} n[{}] {} c[{}]",
                        hint(h.counter_reset_hint),
                        h.schema,
                        bits(h.zero_threshold),
                        h.zero_count,
                        h.count,
                        bits(h.sum),
                        spans(&h.positive_spans),
                        join(&h.positive_buckets, |v| v.to_string()),
                        spans(&h.negative_spans),
                        join(&h.negative_buckets, |v| v.to_string()),
                        join(&h.custom_values, |v| bits(*v)),
                    ),
                    SampleValue::FloatHistogram(h) => format!(
                        "{t} {st} FH {} {} {} {} {} {} p[{}] {} n[{}] {} c[{}]",
                        hint(h.counter_reset_hint),
                        h.schema,
                        bits(h.zero_threshold),
                        bits(h.zero_count),
                        bits(h.count),
                        bits(h.sum),
                        spans(&h.positive_spans),
                        join(&h.positive_buckets, |v| bits(*v)),
                        spans(&h.negative_spans),
                        join(&h.negative_buckets, |v| bits(*v)),
                        join(&h.custom_values, |v| bits(*v)),
                    ),
                };
                let _ = writeln!(out, "{line}");
            }
        }
        let queried = block
            .samples(series.reference, i64::MIN..i64::MAX)
            .unwrap()
            .count();
        let _ = writeln!(out, "queried {queried}");
    }
    out
}

/// Segment cuts at the boundaries of Go's `WriteChunks` arithmetic, which
/// budgets 5 length bytes, the encoding, the payload and the CRC per chunk.
#[test]
fn segments_are_cut_at_go_batch_boundaries() {
    let dir = TempDir::new("cuts");
    let mut writer =
        BlockWriter::create_with_segment_size(&dir.0, fixed_ulid(9), 0, 100, 100).unwrap();
    // Sample-less XOR payloads: a zero sample count followed by padding.
    let payloads: Vec<Vec<u8>> = [35, 40, 30, 10, 70].iter().map(|n| vec![0; *n]).collect();
    let chunk = |i: usize, t: i64| (t, t, 1_u8, payloads[i].as_slice());
    // The chunk references of the series just added.
    let mut refs: Vec<(u64, u64)> = Vec::new();
    let mut record = |writer: &BlockWriter| {
        refs.extend(
            writer
                .metas
                .iter()
                .map(|(_, _, r)| (r >> 32, r & 0xffff_ffff)),
        )
    };
    // 45 + 50 budgeted bytes plus the 8-byte header exceed 100: a fresh
    // segment's second batch is cut although 95 alone would fit.
    writer
        .add_series(&[("a", "1")], [chunk(0, 0), chunk(1, 1)])
        .unwrap();
    record(&writer);
    // The tail holds 54 bytes: 54 + 40 fits, 54 + 40 + 20 does not.
    writer
        .add_series(&[("a", "2")], [chunk(2, 0), chunk(3, 1)])
        .unwrap();
    record(&writer);
    // The tail holds 24 bytes: 24 + 80 does not fit, so the first chunk
    // already goes to a new segment and the previous one keeps its data.
    writer.add_series(&[("a", "3")], [chunk(4, 0)]).unwrap();
    record(&writer);
    assert_eq!(refs, [(0, 8), (1, 8), (1, 54), (2, 8), (3, 8)]);
}

#[test]
fn stack_uvarint_matches_put_uvarint() {
    for value in [
        0,
        1,
        0x7f,
        0x80,
        0x3fff,
        0x4000,
        u64::from(u32::MAX),
        u64::MAX >> 1,
        u64::MAX,
    ] {
        let mut expected = Vec::new();
        put_uvarint(&mut expected, value);
        let (bytes, size) = uvarint(value);
        assert_eq!(&bytes[..size], expected.as_slice(), "{value:#x}");
        assert_eq!(uvarint_len(value), expected.len() as u64, "{value:#x}");
    }
}

fn added(writer: &mut BlockWriter, labels: &[(&str, &str)], chunk: &[u8]) -> bool {
    writer.add_series(labels, [(10, 10, 1, chunk)]).is_ok()
}

#[test]
fn series_order_is_checked_against_the_interned_previous_series() {
    let dir = TempDir::new("series-order");
    let chunk = EncodedChunk::from_float_samples(
        FloatChunkEncoding::Xor,
        [Sample {
            timestamp: 10,
            start_timestamp: None,
            value: 1.0,
        }],
    )
    .unwrap();
    let bytes = chunk.bytes();
    let mut w = BlockWriter::create(&dir.0, fixed_ulid(9), 0, 100).unwrap();
    assert!(added(&mut w, &[("a", "1"), ("b", "2")], bytes));
    // A prefix of the previous series sorts before it.
    assert!(!added(&mut w, &[("a", "1")], bytes));
    // The same series again is not strictly greater.
    assert!(!added(&mut w, &[("a", "1"), ("b", "2")], bytes));
    assert!(!added(&mut w, &[("a", "0"), ("c", "3")], bytes));
    // A longer series with the previous one as prefix sorts after it.
    assert!(added(&mut w, &[("a", "1"), ("b", "2"), ("c", "3")], bytes));
    assert!(added(&mut w, &[("a", "1"), ("b", "3")], bytes));
    assert!(added(&mut w, &[("b", "0")], bytes));
    assert_eq!(w.num_series(), 4);
}

// Fails without closing the tail segment first: Windows cannot remove a
// directory that holds an open file. Elsewhere it guards the same cleanup.
#[test]
fn drop_removes_the_temporary_directory_with_an_open_segment() {
    let dir = TempDir::new("drop-open-segment");
    let chunk = EncodedChunk::from_float_samples(
        FloatChunkEncoding::Xor,
        [Sample {
            timestamp: 10,
            start_timestamp: None,
            value: 1.0,
        }],
    )
    .unwrap();
    let mut w = BlockWriter::create(&dir.0, fixed_ulid(10), 0, 100).unwrap();
    assert!(added(&mut w, &[("a", "1")], chunk.bytes()));
    let tmp = dir
        .0
        .join(format!("{}{TMP_FOR_CREATION_SUFFIX}", fixed_ulid(10)));
    assert!(tmp.join("chunks").join("000001").is_file());
    drop(w);
    assert!(!tmp.exists());
}

// Fails while series are buffered in memory: their labels and chunk
// descriptors go to a spill file in the temporary directory, which the
// finished block does not contain.
#[test]
fn series_are_spilled_until_finish_and_the_spill_files_removed() {
    let dir = TempDir::new("spill");
    let chunk = EncodedChunk::from_float_samples(
        FloatChunkEncoding::Xor,
        [Sample {
            timestamp: 10,
            start_timestamp: None,
            value: 1.0,
        }],
    )
    .unwrap();
    let ulid = fixed_ulid(11);
    let mut w = BlockWriter::create(&dir.0, ulid, 0, 100).unwrap();
    let tmp = dir.0.join(format!("{ulid}{TMP_FOR_CREATION_SUFFIX}"));
    for value in ["1", "2", "3"] {
        assert!(added(&mut w, &[("a", value), ("b", "x")], chunk.bytes()));
    }
    w.spill.as_mut().unwrap().flush().unwrap();
    // Per series: label count, two pairs, chunk count, one descriptor.
    let spilled = fs::metadata(tmp.join(SERIES_SPILL)).unwrap().len();
    assert_eq!(spilled, 3 * (4 + 2 * 8 + 4 + 24));
    let compaction = BlockCompaction {
        level: 1,
        sources: vec![ulid.to_string()],
        ..BlockCompaction::default()
    };
    let (path, _) = w.finish(compaction).unwrap().unwrap();
    let names: BTreeSet<String> = fs::read_dir(&path)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(
        names,
        ["chunks", "index", "meta.json", "tombstones"]
            .map(String::from)
            .into()
    );
    let block = Block::open(&path).unwrap();
    let series: Vec<Vec<(String, String)>> = block
        .index()
        .series()
        .map(|series| {
            series
                .unwrap()
                .labels
                .iter()
                .map(|label| (label.name.to_owned(), label.value.to_owned()))
                .collect()
        })
        .collect();
    assert_eq!(series.len(), 3);
    let pair = |name: &str, value: &str| (name.to_owned(), value.to_owned());
    assert_eq!(series[2], [pair("a", "3"), pair("b", "x")]);
    assert_eq!(block.index().postings("b", "x").unwrap().count(), 3);
}
