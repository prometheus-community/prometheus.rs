//! Exact merged block/head encoded queries against the real Go ChunkQuerier.
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    FloatChunkEncoding, Matcher, ReplayOptions, Result, SelectHints, Shard, StoreSeries, Tsdb,
    TsdbSeries,
};
use serde::Deserialize;
use std::{
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};
#[derive(Deserialize)]
struct Case {
    layer: String,
    input: String,
    st: bool,
    range: i64,
    target: u16,
    encoding: u8,
    cap: u8,
    chunks: Vec<Chunk>,
    queries: Vec<Query>,
}
#[derive(Deserialize)]
struct Chunk {
    min: i64,
    max: i64,
    encoding: u8,
    count: usize,
    hex: String,
}
#[derive(Deserialize)]
struct Query {
    #[serde(default)]
    unsupported: bool,
    range: [i64; 2],
    selection: [i64; 2],
    untrimmed: bool,
    mode: u8,
    series: Vec<Series>,
}
#[derive(Deserialize)]
struct Series {
    labels: Vec<(String, String)>,
    chunks: Vec<usize>,
    error: bool,
}
struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-merged-chunks-{}-{}",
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
#[cfg_attr(feature = "mmap", allow(unsafe_code))]
fn compare(mapped: bool, cost_sampling: bool) -> Result<()> {
    let fixture: &[u8] = if cost_sampling {
        include_bytes!("../../../testdata/tsdb/cost-sampling.jsonl.zst")
    } else {
        include_bytes!("../../../testdata/tsdb/merged-chunks.jsonl.zst")
    };
    let decoder = ruzstd::decoding::StreamingDecoder::new(fixture).unwrap();
    let mut counts = [0usize; 5];
    let mut unsupported = 0;
    for line in BufReader::new(decoder).lines() {
        let c: Case = serde_json::from_str(&line?)?;
        let directory = Directory::copy(
            &Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb")
                .join(&c.input),
        )?;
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

        let payloads = c
            .chunks
            .iter()
            .map(|c| {
                c.hex
                    .as_bytes()
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        for (qi, q) in c.queries.iter().enumerate() {
            let cost_query = if cost_sampling {
                let result = db.cost_sampling_queryable().querier(q.range[0]..q.range[1]);
                if q.unsupported {
                    assert!(
                        matches!(
                            result.as_ref().map_err(|e| e.kind()),
                            Err(prometheus_tsdb::ErrorKind::CostSamplingUnsupported)
                        ),
                        "{} query {qi}: expected unsupported, got {result:?}",
                        c.input
                    );
                    unsupported += 1;
                    continue;
                }
                Some(result?)
            } else {
                assert!(!q.unsupported);
                None
            };
            let hints = SelectHints {
                range: Some(q.selection[0]..q.selection[1]),
                disable_trimming: q.untrimmed,
                series_only: q.mode == 1 || q.mode == 4,
                limit: if q.mode == 5 {
                    3
                } else {
                    usize::from(q.mode == 1)
                },
                shard: if q.mode == 2 || q.mode == 3 {
                    Some(Shard::new(u64::from((q.mode - 2) * 2), 3)?)
                } else {
                    None
                },
            };
            let ms = if q.mode == 1 {
                vec![Matcher::regex(
                    "__name__",
                    "scalar.*|.*hist.*|float.*|integer.*|mixed.*",
                )?]
            } else {
                vec![]
            };
            enum Selected<'a> {
                Store(StoreSeries<'a>),
                Tsdb(TsdbSeries<'a>),
            }
            let mut selected: Box<dyn Iterator<Item = Result<Selected<'_>>>> = if c.layer == "store"
            {
                Box::new(
                    db.store()
                        .querier(q.range[0]..q.range[1])?
                        .select_with_hints(&ms, hints)?
                        .map(|s| s.map(Selected::Store)),
                )
            } else {
                let query = match cost_query {
                    Some(query) => query,
                    None => db.querier(q.range[0]..q.range[1])?,
                };
                Box::new(
                    query
                        .select_with_hints(&ms, hints)?
                        .map(|s| s.map(Selected::Tsdb)),
                )
            };
            for expected in &q.series {
                let found = selected.next().expect("selected Go series")?;
                assert_eq!(
                    match &found {
                        Selected::Store(s) => s.labels(),
                        Selected::Tsdb(s) => s.labels(),
                    }
                    .iter()
                    .map(|l| (l.name, l.value))
                    .collect::<Vec<_>>(),
                    expected
                        .labels
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.as_str()))
                        .collect::<Vec<_>>()
                );
                let mut chunks = match &found {
                    Selected::Store(s) => s.chunks_with_float_encoding(if c.encoding == 1 {
                        FloatChunkEncoding::Xor
                    } else {
                        FloatChunkEncoding::Xor2
                    })?,
                    Selected::Tsdb(s) => s.chunks()?,
                };
                drop(found);
                for &id in &expected.chunks {
                    let actual = chunks.next().expect("Go chunk")?;
                    let e = &c.chunks[id];
                    assert_eq!(
                        (
                            actual.min_time,
                            actual.max_time,
                            actual.chunk.encoding(),
                            actual.chunk.num_samples()
                        ),
                        (e.min, e.max, e.encoding, e.count),
                        "{} query {qi} labels {:?} chunk {id}",
                        c.input,
                        expected.labels
                    );
                    assert_eq!(
                        actual.chunk.bytes(),
                        payloads[id],
                        "{} query {qi} labels {:?} chunk {id}",
                        c.input,
                        expected.labels
                    );
                    counts[3] += 1;
                    counts[4] += e.count;
                }
                if expected.error {
                    assert!(chunks.next().unwrap().is_err());
                    counts[2] += 1;
                }
                assert!(
                    chunks.next().is_none(),
                    "{} query {qi} extra chunk",
                    c.input
                );
                assert!(chunks.next().is_none());
                counts[1] += 1;
            }
            assert!(
                selected.next().is_none(),
                "{} query {qi} extra series",
                c.input
            );
            assert!(selected.next().is_none());
            counts[0] += 1;
        }
    }

    if cost_sampling {
        assert_eq!(counts, [23_940, 33_004, 192, 851_967, 4_585_545]);
        assert_eq!(unsupported, 17_136);
    } else {
        assert_eq!(counts, [18_396, 90_076, 320, 1_337_883, 7_016_659]);
        assert_eq!(unsupported, 0);
    }
    Ok(())
}
#[test]
fn buffered_merged_chunk_queries_match_go() -> Result<()> {
    compare(false, false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_merged_chunk_queries_match_go() -> Result<()> {
    compare(true, false)
}

#[test]
fn buffered_cost_sampling_matches_go() -> Result<()> {
    compare(false, true)
}

#[cfg(feature = "mmap")]
#[test]
fn mapped_cost_sampling_matches_go() -> Result<()> {
    compare(true, true)
}

#[test]
fn merged_chunk_controls_share_limits_and_ignore_series_only() -> Result<()> {
    use prometheus_tsdb::QueryOptions;
    let directory = Directory::copy(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/source-merge/input"),
    )?;
    let db = Tsdb::open(&directory.0)?;
    let mut total = 0;
    for series in db.querier(-100..300)?.select(&[])? {
        for chunk in series?.chunks()? {
            total += chunk?.chunk.num_samples();
        }
    }
    assert!(total > 0);
    let query = db.querier(-100..300)?.with_options(QueryOptions {
        max_samples: Some(total),
        ..Default::default()
    });
    let clone = query.clone();
    let mut returned = 0;
    for series in query.select_with_hints(
        &[],
        SelectHints {
            series_only: true,
            ..Default::default()
        },
    )? {
        let series = series?;
        assert!(series.samples()?.next().is_none());
        let chunks = series.chunks()?;
        drop(series);
        for chunk in chunks {
            returned += chunk?.chunk.num_samples();
        }
    }
    assert_eq!(returned, total);
    let series = clone
        .select(&[Matcher::equal("__name__", "scalar_none")])?
        .next()
        .unwrap()?;
    let mut chunks = series.chunks()?;
    assert!(matches!(
        chunks
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "samples",
            ..
        }))
    ));
    assert!(chunks.next().is_none());

    let query = db.store().querier(-100..300)?.with_options(QueryOptions {
        max_series: Some(1),
        ..Default::default()
    });
    let mut selected = query.select(&[])?;
    assert!(selected.next().unwrap().is_ok());
    assert!(matches!(
        selected
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::LimitExceeded {
            resource: "series",
            ..
        }))
    ));
    assert!(selected.next().is_none());

    let options = QueryOptions::default();
    let cancellation = options.cancellation.clone();
    let query = db.querier(-100..300)?.with_options(options);
    let series = query.select(&[])?.next().unwrap()?;
    let mut chunks = series.chunks()?;
    cancellation.cancel();
    assert!(matches!(
        chunks
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::Cancelled))
    ));
    assert!(chunks.next().is_none());
    assert!(query.select(&[]).is_err());
    assert!(
        db.querier(i64::MAX..i64::MAX)?
            .select(&[])?
            .next()
            .is_none()
    );
    // Reversed ranges are accepted, as in Go; see the empty-range oracle.
    db.querier(std::ops::Range { start: 2, end: 1 })?;
    Ok(())
}
