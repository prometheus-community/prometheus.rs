//! Canonical head references, postings and index bounds from direct Go readers.
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    FloatChunkEncoding, HeadIndexReader, HeadPostings, HeadSeriesRef, LabelHints, Matcher,
    ReplayOptions, Result, Shard, Tsdb,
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
struct Chunk {
    r#ref: u64,
    min: i64,
    max: i64,
}
#[derive(Deserialize)]
struct Series {
    r#ref: u64,
    labels: Vec<(String, String)>,
    chunks: Vec<Chunk>,
}
#[derive(Deserialize)]
struct Window {
    discovery: Vec<Discovery>,
    range: Option<[i64; 2]>,
    names: Vec<String>,
    values: BTreeMap<String, Vec<String>>,
    series: Vec<Series>,
}
#[derive(Debug, Deserialize)]
struct Discovery {
    matchers: Vec<[String; 3]>,
    names: Vec<String>,
    values: BTreeMap<String, Vec<String>>,
    smallest: BTreeMap<String, Vec<String>>,
}
#[derive(Debug, Deserialize)]
struct Posting {
    op: String,
    name: String,
    values: Option<Vec<String>>,
    filter: String,
    input: Option<Vec<u64>>,
    refs: Vec<u64>,
    seek: Vec<Option<u64>>,
    names: Vec<String>,
    shards: Vec<Vec<u64>>,
}
#[derive(Deserialize)]
struct Case {
    input: String,
    st: bool,
    range: i64,
    target: u16,
    encoding: u8,
    cap: u8,
    symbols: Vec<String>,
    targets: Vec<u64>,
    postings: Vec<Posting>,
    windows: Vec<Window>,
    missing: Vec<u64>,
}
struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-head-index-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let result = Self(path);
        fn copy(a: &Path, b: &Path) -> Result<()> {
            for e in fs::read_dir(a)? {
                let e = e?;
                let dst = b.join(e.file_name());
                if e.file_type()?.is_dir() {
                    fs::create_dir(&dst)?;
                    copy(&e.path(), &dst)?;
                } else {
                    fs::copy(e.path(), dst)?;
                }
            }
            Ok(())
        }
        copy(source, &result.0)?;
        Ok(result)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn make<'a>(reader: HeadIndexReader<'a>, q: &Posting) -> Result<HeadPostings<'a>> {
    match q.op.as_str() {
        "all" => Ok(reader.all_postings()),
        "values" => reader.postings_for_values(
            &q.name,
            q.values.as_ref().unwrap().iter().map(String::as_str),
        ),
        "all_values" => reader.postings_for_all_label_values(&q.name),
        "filter" => reader.postings_for_label_matching(&q.name, |value| match q.filter.as_str() {
            "all" => true,
            "empty" => value.is_empty(),
            "a" => value.contains('a'),
            _ => unreachable!(),
        }),
        _ => panic!("unknown operation"),
    }
}
#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn run(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/head-index/expected.jsonl.zst")[..],
    )
    .unwrap();
    let mut count = 0;
    for line in BufReader::new(decoder).lines() {
        let c: Case = serde_json::from_str(&line?)?;
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../testdata/tsdb")
            .join(if !c.input.contains('/') {
                format!("head-index/{}", c.input)
            } else {
                c.input.clone()
            });
        let directory = Directory::copy(&path)?;
        let options = ReplayOptions {
            // Go oracle generators set EnableSharding = true.
            enable_head_sharding: true,
            store_histogram_start_timestamps: c.st,
            chunk_range_ms: c.range,
            samples_per_chunk: c.target,
            float_chunk_encoding: if c.encoding == 1 {
                FloatChunkEncoding::Xor
            } else {
                FloatChunkEncoding::Xor2
            },
            out_of_order_cap_max: c.cap,
            ..Default::default()
        };
        #[cfg(feature = "mmap")]
        let db = if mapped {
            unsafe { Tsdb::open_mmap_with_options(&directory.0, options)? }
        } else {
            Tsdb::open_with_options(&directory.0, options)?
        };
        #[cfg(not(feature = "mmap"))]
        let db = {
            let _ = mapped;
            Tsdb::open_with_options(&directory.0, options)?
        };
        let reader = db.head_reader().index();
        assert_eq!(
            reader.len(),
            c.windows[0].series.len(),
            "{} series",
            c.input
        );
        assert_eq!(reader.is_empty(), c.windows[0].series.is_empty());
        assert_eq!(
            reader.symbols().collect::<Vec<_>>(),
            c.symbols,
            "{} symbols",
            c.input
        );
        let sorted = reader.sorted_postings(reader.all_postings())?;
        assert_eq!(
            db.head_reader()
                .series()
                .map(|s| s.reference())
                .collect::<Vec<_>>(),
            sorted
        );
        for reference in &c.missing {
            assert!(
                reader.series(HeadSeriesRef::from_raw(*reference)).is_none(),
                "{} missing {reference}",
                c.input
            );
        }
        for q in &c.postings {
            let refs = if q.op == "sorted" {
                reader.sorted_postings(
                    q.input
                        .as_ref()
                        .unwrap()
                        .iter()
                        .copied()
                        .map(HeadSeriesRef::from_raw),
                )?
            } else {
                make(reader, q)?.collect()
            };
            if q.op == "values"
                && let Some(values) = &q.values
                && values.len() == 1
            {
                assert_eq!(
                    reader.postings(&q.name, &values[0]).collect::<Vec<_>>(),
                    refs
                );
            }
            assert_eq!(
                refs.iter().map(|r| r.get()).collect::<Vec<_>>(),
                q.refs,
                "{} {q:?}",
                c.input
            );
            assert_eq!(
                reader.label_names_for(refs.iter().copied())?,
                q.names,
                "{} names {q:?}",
                c.input
            );
            for (i, want) in q.shards.iter().enumerate() {
                assert_eq!(
                    reader
                        .sharded_postings(refs.iter().copied(), Shard::new(i as u64, 3)?)
                        .map(HeadSeriesRef::get)
                        .collect::<Vec<_>>(),
                    *want,
                    "{} shard {i} {q:?}",
                    c.input
                );
            }
            if q.op != "sorted" {
                let mut postings = make(reader, q)?;
                for (&target, want) in c.targets.iter().zip(&q.seek) {
                    assert_eq!(
                        postings
                            .seek(HeadSeriesRef::from_raw(target))
                            .map(HeadSeriesRef::get),
                        *want,
                        "{} seek {target} {q:?}",
                        c.input
                    );
                }
                assert_eq!(postings.next(), None);
                assert_eq!(postings.seek(HeadSeriesRef::from_raw(0)), None);
            }
        }
        for w in &c.windows {
            let r = match w.range {
                None => reader,
                Some([start, end]) => reader.with_range(start..end)?,
            };
            assert_eq!(r.label_names(), w.names, "{} {:?} names", c.input, w.range);
            for (name, want) in &w.values {
                assert_eq!(
                    r.label_values(name),
                    *want,
                    "{} {:?} values {name}",
                    c.input,
                    w.range
                );
            }
            for s in &w.series {
                let series = r.series(HeadSeriesRef::from_raw(s.r#ref)).unwrap();
                assert_eq!(series.reference().get(), s.r#ref);
                assert_eq!(
                    series
                        .labels()
                        .map(|l| (l.name, l.value))
                        .collect::<Vec<_>>(),
                    s.labels
                        .iter()
                        .map(|(a, b)| (a.as_str(), b.as_str()))
                        .collect::<Vec<_>>()
                );
                let got = series.chunks().collect::<Result<Vec<_>>>()?;
                assert_eq!(
                    got.iter()
                        .map(|c| (c.reference.get(), c.min_time, c.max_time))
                        .collect::<Vec<_>>(),
                    s.chunks
                        .iter()
                        .map(|c| (c.r#ref, c.min, c.max))
                        .collect::<Vec<_>>(),
                    "{} range {:?} ref {} labels {:?}",
                    c.input,
                    w.range,
                    s.r#ref,
                    s.labels
                );
                for chunk in got {
                    assert_eq!(chunk.reference.series(), series.reference());
                    assert!(!chunk.reference.is_out_of_order());
                }
            }
            for d in &w.discovery {
                let matchers = d
                    .matchers
                    .iter()
                    .map(|[op, name, value]| match op.as_str() {
                        "eq" => Ok(Matcher::equal(name, value)),
                        "ne" => Ok(Matcher::not_equal(name, value)),
                        "re" => Matcher::regex(name, value),
                        "nre" => Matcher::not_regex(name, value),
                        _ => unreachable!(),
                    })
                    .collect::<Result<Vec<_>>>()?;
                assert_eq!(
                    r.label_names_with_matchers(&matchers)?,
                    d.names,
                    "{} {:?} {:?} names",
                    c.input,
                    w.range,
                    d.matchers
                );
                for (limit, expected) in [(0, &d.values), (1, &d.smallest)] {
                    for (name, want) in expected {
                        assert_eq!(
                            r.label_values_with_matchers(
                                name,
                                &matchers,
                                LabelHints {
                                    limit,
                                    ..Default::default()
                                }
                            )?,
                            *want,
                            "{} {:?} {:?} values {name:?} limit {limit}",
                            c.input,
                            w.range,
                            d.matchers
                        );
                    }
                }
            }
        }
        assert!(matches!(
            (reader.try_sorted_postings([Err(ErrorKind::Cancelled.into())]))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        assert!(matches!(
            (reader.try_label_names_for([Err(ErrorKind::Cancelled.into())]))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        // Go's mint = MaxInt64 is after the head, so discovery and chunks are empty.
        let empty = reader.with_range(i64::MAX..i64::MAX)?;
        assert!(empty.label_names().is_empty());
        assert!(empty.label_values("__name__").is_empty());
        assert_eq!(empty.all_postings().count(), reader.len());
        for reference in empty.all_postings() {
            assert!(empty.series(reference).unwrap().chunks().next().is_none());
        }
        // Reversed windows are accepted, as in Go; see the empty-range oracle.
        reader.with_range(std::ops::Range { start: 1, end: 0 })?;
        assert!(
            reader
                .postings_for_values("__name__", [])
                .unwrap()
                .next()
                .is_none()
        );
        count += 1;
    }
    assert_eq!(count, 48);
    Ok(())
}
#[test]
fn buffered_head_index_matches_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_head_index_matches_go() -> Result<()> {
    run(true)
}
