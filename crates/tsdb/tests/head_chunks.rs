//! Real Go encoded head query selection, bytes, bounds and error positions.
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    FloatChunkEncoding, Matcher, ReplayOptions, Result, SelectHints, Shard, Tsdb,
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
    range: [i64; 2],
    selection: [i64; 2],
    untrimmed: bool,
    mode: u8,
    series: Vec<Series>,
}
#[derive(Deserialize)]
struct Series {
    r#ref: u64,
    labels: Vec<(String, String)>,
    chunks: Vec<usize>,
    error: bool,
}
struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-head-chunks-{}-{}",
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
fn compare(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/head-chunk-query.jsonl.zst")[..],
    )
    .unwrap();
    let mut counts = [0usize; 5];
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
            let qr = db.head_reader().chunk_querier(q.range[0]..q.range[1])?;
            let hints = SelectHints {
                range: Some(q.selection[0]..q.selection[1]),
                disable_trimming: q.untrimmed,
                series_only: q.mode == 1,
                limit: usize::from(q.mode == 1),
                shard: if q.mode >= 2 {
                    Some(Shard::new(u64::from((q.mode - 2) * 2), 3)?)
                } else {
                    None
                },
            };
            let ms = if q.mode == 1 {
                vec![Matcher::regex("__name__", "scalar.*|.*hist.*")?]
            } else {
                vec![]
            };
            let mut selected = qr.select_with_hints(&ms, hints)?;
            for expected in &q.series {
                let found = selected.next().expect("selected Go series")?;
                assert_eq!(
                    found.reference().get(),
                    expected.r#ref,
                    "{} query {qi}",
                    c.input
                );
                assert_eq!(
                    found
                        .labels()
                        .map(|l| (l.name, l.value))
                        .collect::<Vec<_>>(),
                    expected
                        .labels
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.as_str()))
                        .collect::<Vec<_>>()
                );
                let mut chunks = found.chunks()?;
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
                        "{} query {qi} ref {} chunk {id}",
                        c.input,
                        expected.r#ref
                    );
                    assert_eq!(
                        actual.chunk.bytes(),
                        payloads[id],
                        "{} query {qi} ref {} chunk {id}",
                        c.input,
                        expected.r#ref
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
    assert_eq!(counts, [9_912, 31_028, 160, 558_979, 3_146_588]);
    eprintln!("queries/series/errors/chunks/samples {counts:?}");
    Ok(())
}
#[test]
fn buffered_head_chunk_queries_match_go() -> Result<()> {
    compare(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_head_chunk_queries_match_go() -> Result<()> {
    compare(true)
}

#[test]
fn head_chunk_selection_controls_share_budgets_and_fuse() -> Result<()> {
    use prometheus_tsdb::{CancellationToken, QueryOptions};
    let directory = Directory::copy(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/mixed-head/input"),
    )?;
    let db = Tsdb::open(&directory.0)?;
    let head = db.head_reader();
    // Reversed ranges are accepted, as Go's mint > maxt; see the empty-range oracle.
    head.chunk_querier(std::ops::Range { start: 2, end: 1 })?;
    assert!(
        head.chunk_querier(i64::MAX..i64::MAX)?
            .select(&[])?
            .next()
            .is_none()
    );
    let query = head.chunk_querier(-100..300)?.with_options(QueryOptions {
        max_series: Some(1),
        ..Default::default()
    });
    query.select_with_hints(
        &[],
        SelectHints {
            range: Some(std::ops::Range { start: 2, end: 1 }),
            ..Default::default()
        },
    )?;
    assert!(
        query
            .select_with_hints(
                &[],
                SelectHints {
                    // Go's Start = MinInt64 + 1 > End = MinInt64 straddles no chunk.
                    range: Some(i64::MIN + 1..i64::MIN + 1),
                    ..Default::default()
                }
            )?
            .next()
            .is_none()
    );
    let mut selected = query.select(&[])?;
    selected.next().unwrap()?;
    let mut shared = query.clone().select(&[])?;
    assert!(matches!(
        (shared.next().unwrap()).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::LimitExceeded {
            resource: "series",
            limit: 1
        })
    ));
    assert!(shared.next().is_none());
    assert!(selected.next().unwrap().is_err());
    assert!(selected.next().is_none());

    let token = CancellationToken::new();
    let query = query.with_options(QueryOptions {
        cancellation: token.clone(),
        ..Default::default()
    });
    let mut selected = query.select(&[])?;
    let series = selected.next().unwrap()?;
    let mut chunks = series.chunks()?;
    token.cancel();
    assert!(query.select(&[]).is_err());
    assert!(series.chunks().is_err());
    assert!(matches!(
        (selected.next().unwrap()).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::Cancelled)
    ));
    assert!(selected.next().is_none());
    assert!(matches!(
        (chunks.next().unwrap()).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::Cancelled)
    ));
    assert!(chunks.next().is_none());
    Ok(())
}

#[test]
fn ooo_outside_query_window_gates_ooo_in_tsdb_and_matches_head_chunk_querier() -> Result<()> {
    use prometheus_tsdb::{Db, DbOptions};

    let path = std::env::temp_dir().join(format!("tsdb-head-chunks-ooo-{}", std::process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir(&path)?;
    let dir = Directory(path);

    {
        let db = Db::open_with_options(
            &dir.0,
            DbOptions {
                auto_compaction: false,
                out_of_order_time_window_ms: 10_000,
                ..Default::default()
            },
        )?;
        // In-order samples at 1000..=1020.
        for t in [1000, 1010, 1020] {
            let mut app = db.appender();
            app.append(None, &[("__name__", "m"), ("s", "both")], t, t as f64)?;
            app.commit()?;
        }
        // OOO samples at 100..=110 (well before the in-order window 1000..2000).
        for t in [100, 110] {
            let mut app = db.appender();
            app.append(None, &[("__name__", "m"), ("s", "both")], t, t as f64)?;
            app.append(None, &[("__name__", "m"), ("s", "ooo_only")], t, t as f64)?;
            app.commit()?;
        }
    }

    let tsdb = Tsdb::open(&dir.0)?;
    assert!(tsdb.store().blocks().is_empty());
    assert!(tsdb.replay_stats().wbl_records > 0);

    type ChunkSummary = (Vec<(String, String)>, Vec<(i64, i64, u8, usize, Vec<u8>)>);
    let collect_tsdb =
        |range: std::ops::Range<i64>, hints: SelectHints| -> Result<Vec<ChunkSummary>> {
            let mut out = Vec::new();
            for series in tsdb.querier(range)?.select_with_hints(&[], hints)? {
                let series = series?;
                let labels = series
                    .labels()
                    .iter()
                    .map(|l| (l.name.to_owned(), l.value.to_owned()))
                    .collect();
                let chunks = series
                    .chunks()?
                    .map(|c| {
                        let c = c?;
                        Ok((
                            c.min_time,
                            c.max_time,
                            c.chunk.encoding(),
                            c.chunk.num_samples(),
                            c.chunk.bytes().to_vec(),
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?;
                out.push((labels, chunks));
            }
            Ok(out)
        };
    let collect_head_querier =
        |range: std::ops::Range<i64>, hints: SelectHints| -> Result<Vec<ChunkSummary>> {
            let mut out = Vec::new();
            for series in tsdb
                .head_reader()
                .querier(range)?
                .select_with_hints(&[], hints)?
            {
                let series = series?;
                let labels = series
                    .labels()
                    .iter()
                    .map(|l| (l.name.to_owned(), l.value.to_owned()))
                    .collect();
                let chunks = series
                    .chunks()?
                    .map(|c| {
                        let c = c?;
                        Ok((
                            c.min_time,
                            c.max_time,
                            c.chunk.encoding(),
                            c.chunk.num_samples(),
                            c.chunk.bytes().to_vec(),
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?;
                out.push((labels, chunks));
            }
            Ok(out)
        };
    let collect_head_chunks =
        |range: std::ops::Range<i64>, hints: SelectHints| -> Result<Vec<ChunkSummary>> {
            let mut out = Vec::new();
            for series in tsdb
                .head_reader()
                .chunk_querier(range)?
                .select_with_hints(&[], hints)?
            {
                let series = series?;
                let labels = series
                    .labels()
                    .map(|l| (l.name.to_owned(), l.value.to_owned()))
                    .collect();
                let chunks = series
                    .chunks()?
                    .map(|c| {
                        let c = c?;
                        Ok((
                            c.min_time,
                            c.max_time,
                            c.chunk.encoding(),
                            c.chunk.num_samples(),
                            c.chunk.bytes().to_vec(),
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?;
                out.push((labels, chunks));
            }
            Ok(out)
        };

    // OOO data (100..=110) is outside 1000..2000: Tsdb gates OOO via
    // includes_out_of_order_head() (confirmed by cost_sampling_queryable),
    // even when SelectHints widens the selection range.
    assert!(tsdb.cost_sampling_queryable().querier(1000..2000).is_ok());
    assert!(matches!(
        tsdb.cost_sampling_queryable()
            .querier(100..2000)
            .as_ref()
            .map_err(|e| e.kind()),
        Err(ErrorKind::CostSamplingUnsupported)
    ));

    for hints in [
        SelectHints::default(),
        SelectHints {
            range: Some(0..2000),
            ..Default::default()
        },
    ] {
        let tsdb_out = collect_tsdb(1000..2000, hints.clone())?;
        let head_out = collect_head_querier(1000..2000, hints.clone())?;
        let chunk_out = collect_head_chunks(1000..2000, hints)?;
        assert_eq!(tsdb_out.len(), 1);
        assert_eq!(
            tsdb_out[0].0,
            vec![
                ("__name__".to_owned(), "m".to_owned()),
                ("s".to_owned(), "both".to_owned())
            ]
        );
        assert_eq!(tsdb_out[0].1.len(), 1);
        assert_eq!((tsdb_out[0].1[0].0, tsdb_out[0].1[0].1), (1000, 1020));
        assert_eq!(head_out, tsdb_out);
        assert_eq!(chunk_out, tsdb_out);
    }

    // When the query window overlaps OOO (100..2000), both series and OOO chunks appear.
    let tsdb_both = collect_tsdb(100..2000, SelectHints::default())?;
    let chunk_both = collect_head_chunks(100..2000, SelectHints::default())?;
    assert_eq!(tsdb_both.len(), 2);
    assert_eq!(tsdb_both[0].1.len(), 2);
    assert_eq!((tsdb_both[0].1[0].0, tsdb_both[0].1[0].1), (100, 110));
    assert_eq!((tsdb_both[0].1[1].0, tsdb_both[0].1[1].1), (1000, 1020));
    assert_eq!(tsdb_both[1].1.len(), 1);
    assert_eq!((tsdb_both[1].1[0].0, tsdb_both[1].1[0].1), (100, 110));
    assert_eq!(chunk_both, tsdb_both);
    Ok(())
}
