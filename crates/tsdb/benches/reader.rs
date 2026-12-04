//! Warm-cache reader benchmarks using bwplotka's benchfmt.rs harness.

use std::{
    env, fs,
    hint::black_box,
    io,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use benchfmt::{CountingAlloc, Suite};
use prometheus_tsdb::{
    Block, BlockMeta, EncodedChunk, FloatChunkEncoding, FloatHistogram, Histogram, Index, Matcher,
    ReplayOptions, Result, Sample, SampleChunks, SampleValue, SearchHints, SearchOrder,
    SelectHints, SeriesChunks, SeriesRef, Shard, Span, Store, Tsdb, WalReader, decode_record,
    stable_hash,
};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

macro_rules! register_series_only {
    ($suite:ident, $reader:expr, $method:ident, $name:expr) => {
        for iterate in [false, true] {
            $suite = register(
                $suite,
                format!("SeriesOnly/{}/iterate={iterate}", $name),
                "series/op",
                move || {
                    let query = $reader.querier(i64::MIN..i64::MAX)?;
                    let hints = SelectHints {
                        series_only: true,
                        ..Default::default()
                    };
                    let mut count = 0;
                    for series in query.$method(&[], hints)? {
                        let series = black_box(series?);
                        if iterate {
                            assert!(series.samples()?.next().is_none());
                            assert!(series.float_histogram_samples()?.next().is_none());
                        }
                        count += 1;
                    }
                    Ok(count)
                },
            );
        }
    };
}

macro_rules! register_selection_ranges {
    ($suite:ident, $reader:expr, $method:ident, $name:expr) => {
        for selection in ["default", "full", "narrow"] {
            for iterate in [false, true] {
                $suite = register(
                    $suite,
                    format!(
                        "SelectionRange/{}/range={selection}/iterate={iterate}",
                        $name
                    ),
                    if iterate { "samples/op" } else { "series/op" },
                    move || {
                        let query = $reader.querier(i64::MIN..i64::MAX)?;
                        let hints = SelectHints {
                            range: match selection {
                                "full" => Some(i64::MIN..i64::MAX),
                                "narrow" => Some(0..21),
                                _ => None,
                            },
                            ..Default::default()
                        };
                        let mut count = 0;
                        for series in query.$method(&[], hints)? {
                            let series = black_box(series?);
                            if iterate {
                                for sample in series.samples()? {
                                    black_box(sample?);
                                    count += 1;
                                }
                            } else {
                                count += 1;
                            }
                        }
                        Ok(count)
                    },
                );
            }
        }
    };
}

fn register<'a>(
    suite: Suite<'a>,
    name: String,
    unit: &'static str,
    mut operation: impl FnMut() -> Result<u64> + 'a,
) -> Suite<'a> {
    suite.bench(name, move |b| {
        b.report_allocs();
        let mut items = 0u64;
        while b.keep_running() {
            items += black_box(operation().expect("benchmark operation failed"));
        }
        b.report_metric(items as f64 / b.iterations() as f64, unit);
    })
}

fn main() -> Result<()> {
    let block_path = env::var_os("TSDB_BENCH_BLOCK").map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/encodings"),
        PathBuf::from,
    );
    let index = fs::read(block_path.join("index"))?;
    let block = Block::open(&block_path)?;
    let single_store = Store::from_blocks(vec![Block::open(&block_path)?])?;
    let multiple_store = env::var_os("TSDB_BENCH_STORE")
        .map(Store::open)
        .transpose()?;
    let tsdb_copies = env::var_os("TSDB_BENCH_TSDB")
        .map(|source| -> io::Result<_> {
            let source = PathBuf::from(source);
            Ok((
                BenchmarkDirectory::copy(&source)?,
                BenchmarkDirectory::copy(&source)?,
            ))
        })
        .transpose()?;
    let tsdb = tsdb_copies
        .as_ref()
        .map(|(query, _)| Tsdb::open(&query.path))
        .transpose()?;
    let wal_records = wal_record_fixtures()?;
    let exemplar_input =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/exemplars/mixed");
    let exemplar_query_dir = BenchmarkDirectory::copy(&exemplar_input)?;
    let exemplar_open_dir = BenchmarkDirectory::copy(&exemplar_input)?;
    let exemplar_options = ReplayOptions {
        max_exemplars: 512,
        exemplar_out_of_order_window_ms: 100,
        ..Default::default()
    };
    let exemplars = Tsdb::open_with_options(&exemplar_query_dir.path, exemplar_options.clone())?;
    let exemplar_querier = exemplars.exemplar_querier(-1000..1001)?;
    let exemplar_matcher = [Matcher::equal("__name__", "metric_01")];
    #[cfg(feature = "mmap")]
    let mapped = open_mapped(&block_path)?;
    let mut suite = Suite::from_env("prometheus-tsdb")
        .with_alloc(&ALLOC)
        .with_tag("cache", "warm")
        .with_tag("series", block.index().len().to_string())
        .with_tag("samples", block.meta().stats.num_samples.to_string());
    for (name, bytes) in [
        ("basic", &include_bytes!("../../../testdata/tsdb/query/meta.json")[..]),
        ("rich", &include_bytes!("../../../testdata/tsdb/block-reader/rich/meta.json")[..]),
        ("repeated", &br#"{"version":1,"ulid":"01arz3ndektsv4rrffq69g5fav","compaction":{"parents":[{"minTime":1},{"minTime":2}],"parents":[{}],"parents":[{},{}]}}"#[..]),
        ("unicode", &br#"{"version":1,"compaction":{"hints":["\ud800","\udc00","\ud800\udc00"]}}"#[..]),
    ] {
        suite = register(suite, format!("MetadataDecode/{name}"), "metadata/op", move || {
            black_box(BlockMeta::from_json(black_box(bytes))?);
            Ok(1)
        });
    }
    suite = register(suite, "IndexOpen/backend=owned".into(), "series/op", || {
        Ok(black_box(Index::from_bytes(black_box(index.clone()))?).len() as u64)
    });
    suite = register(
        suite,
        "BlockOpen/backend=buffered".into(),
        "blocks/op",
        || {
            black_box(Block::open(black_box(&block_path))?);
            Ok(1)
        },
    );
    suite = register_block(suite, "buffered", &block)?;
    #[cfg(feature = "mmap")]
    {
        suite = register(suite, "BlockOpen/backend=mmap".into(), "blocks/op", || {
            black_box(open_mapped(black_box(&block_path))?);
            Ok(1)
        });
        suite = register_block(suite, "mmap", &mapped)?;
    }
    suite = register_store(suite, &single_store, "single")?;
    if let Some(store) = &multiple_store {
        suite = register_store(suite, store, "multiple")?;
    }
    suite = register_wal(suite, &wal_records);
    suite = register_scalar_encoding(suite);
    suite = register_histogram_encoding(suite);
    suite = register_sample_chunks(suite);
    for (name, groups) in [("all", vec![&[][..]]), ("one", vec![&exemplar_matcher[..]])] {
        let exemplar_querier = &exemplar_querier;
        suite = register(
            suite,
            format!("ExemplarSelect/match={name}"),
            "exemplars/op",
            move || {
                let mut count = 0;
                for result in exemplar_querier.select(&groups)? {
                    count += black_box(result?).exemplars().len() as u64;
                }
                Ok(count)
            },
        );
    }
    suite = register(
        suite,
        "ExemplarOpen/capacity=512".into(),
        "exemplars/op",
        || {
            let db = Tsdb::open_with_options(&exemplar_open_dir.path, exemplar_options.clone())?;
            db.exemplar_querier(-1000..1001)?
                .select(&[&[]])?
                .try_fold(0, |n, r| Ok(n + r?.exemplars().len() as u64))
        },
    );
    if let (Some((_, opening)), Some(tsdb)) = (&tsdb_copies, &tsdb) {
        suite = register_tsdb(suite, &opening.path, tsdb);
    }
    suite.run();
    Ok(())
}

/// Separate directories keep repeated opens independent of the held query lock.
struct BenchmarkDirectory {
    path: PathBuf,
}

impl BenchmarkDirectory {
    fn copy(source: &Path) -> io::Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let directory = loop {
            let path = env::temp_dir().join(format!(
                "tsdb-rs-bench-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::create_dir(&path) {
                Ok(()) => break Self { path },
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        };
        copy_directory(source, &directory.path, true)?;
        Ok(directory)
    }
}

impl Drop for BenchmarkDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn copy_directory(source: &Path, destination: &Path, root: bool) -> io::Result<()> {
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        if root && entry.file_name() == "lock" {
            continue;
        }
        let target = destination.join(entry.file_name());
        let kind = entry.file_type()?;
        if kind.is_dir() {
            fs::create_dir(&target)?;
            copy_directory(&entry.path(), &target, false)?;
        } else if kind.is_file() {
            fs::copy(entry.path(), target)?;
        } else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "benchmark copies require regular files and directories: {}",
                    entry.path().display()
                ),
            ));
        }
    }
    Ok(())
}

fn register_block<'a>(mut suite: Suite<'a>, backend: &str, block: &'a Block) -> Result<Suite<'a>> {
    register_series_only!(
        suite,
        block,
        select_series_with_hints,
        format!("source=block/backend={backend}")
    );
    register_selection_ranges!(
        suite,
        block,
        select_series_with_hints,
        format!("source=block/backend={backend}")
    );
    for trimmed in [false, true] {
        suite = suite.bench(
            format!("BlockChunkQuery/backend={backend}/trimmed={trimmed}"),
            move |b| {
                b.report_allocs();
                let mut chunks = 0_u64;
                let mut samples = 0_u64;
                let mut bytes = 0_u64;
                while b.keep_running() {
                    let query = block
                        .querier(if trimmed { 0..127 } else { i64::MIN..i64::MAX })
                        .expect("query");
                    for series in query.select_series(&[]).expect("select") {
                        for chunk in series.expect("series").chunks().expect("chunks") {
                            let chunk = black_box(chunk.expect("chunk"));
                            chunks += 1;
                            samples += chunk.chunk.num_samples() as u64;
                            bytes += chunk.chunk.bytes().len() as u64;
                        }
                    }
                }
                b.report_metric(chunks as f64 / b.iterations() as f64, "chunks/op");
                b.report_metric(samples as f64 / b.iterations() as f64, "samples/op");
                b.report_metric(bytes as f64 / b.iterations() as f64, "encoded-bytes/op");
            },
        );
    }
    let recode_ranges: Vec<_> = block
        .index()
        .series()
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .flat_map(|series| {
            series.chunks.into_iter().filter_map(move |chunk| {
                (chunk.min_time.saturating_add(1) < chunk.max_time)
                    .then_some((series.reference, chunk.min_time + 1..chunk.max_time))
            })
        })
        .collect();
    suite = suite.bench(format!("BlockChunkRecode/backend={backend}"), move |b| {
        b.report_allocs();
        let mut chunks = 0_u64;
        let mut samples = 0_u64;
        let mut bytes = 0_u64;
        while b.keep_running() {
            for (reference, range) in &recode_ranges {
                for chunk in block
                    .querier(range.clone())
                    .expect("query")
                    .chunks(*reference)
                    .expect("chunks")
                {
                    let chunk = black_box(chunk.expect("chunk"));
                    chunks += 1;
                    samples += chunk.chunk.num_samples() as u64;
                    bytes += chunk.chunk.bytes().len() as u64;
                }
            }
        }
        b.report_metric(chunks as f64 / b.iterations() as f64, "chunks/op");
        b.report_metric(samples as f64 / b.iterations() as f64, "samples/op");
        b.report_metric(bytes as f64 / b.iterations() as f64, "encoded-bytes/op");
    });
    let chunks: Vec<_> = block
        .index()
        .series()
        .map(|s| s.map(|s| s.chunks))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .map(|c| c.reference)
        .collect();
    let read_chunks = chunks.clone();
    suite = register(
        suite,
        format!("EncodedChunkRead/backend={backend}"),
        "chunks/op",
        move || {
            for &reference in &read_chunks {
                black_box(block.chunk(reference)?);
            }
            Ok(read_chunks.len() as u64)
        },
    );
    for copy in [false, true] {
        let chunks = chunks.clone();
        suite = register(
            suite,
            format!("EncodedChunkDecode/backend={backend}/copy={copy}"),
            "samples/op",
            move || {
                let mut count = 0;
                for &reference in &chunks {
                    let chunk = block.chunk(reference)?;
                    let decoder = if copy {
                        chunk.samples()?.into_owned()
                    } else {
                        chunk.into_samples()?
                    };
                    for sample in decoder {
                        black_box(sample?);
                        count += 1;
                    }
                }
                Ok(count)
            },
        );
    }
    suite = register(
        suite,
        format!("BlockReaderSize/backend={backend}"),
        "disk-bytes/op",
        move || Ok(black_box(block).size()),
    );
    suite = register(
        suite,
        format!("BlockReaderTombstones/backend={backend}"),
        "intervals/op",
        move || {
            let mut count = 0;
            for (reference, intervals) in block.tombstones().iter() {
                black_box((reference, intervals));
                count += intervals.len() as u64;
            }
            Ok(count)
        },
    );
    let range = block.meta().min_time..block.meta().max_time;
    let first = block
        .index()
        .series()
        .next()
        .transpose()?
        .expect("benchmark block must contain a series");
    let exact_label = *first
        .labels
        .iter()
        .find(|label| label.name == "instance")
        .unwrap_or(&first.labels[0]);
    let exact = [Matcher::equal(exact_label.name, exact_label.value)];
    let narrow_start = first.chunks[0].min_time;
    for disable_trimming in [false, true] {
        let matchers = exact.clone();
        suite = register(
            suite,
            format!("QuerySamplesNarrow/backend={backend}/untrimmed={disable_trimming}"),
            "samples/op",
            move || {
                let query = block.querier(narrow_start..narrow_start.saturating_add(1))?;
                let hints = SelectHints {
                    disable_trimming,
                    ..Default::default()
                };
                let mut count = 0;
                for series in query.select_series_with_hints(&matchers, hints)? {
                    for sample in series?.samples()? {
                        black_box(sample?);
                        count += 1;
                    }
                }
                Ok(count)
            },
        );
    }
    let regex = [Matcher::regex(
        exact_label.name,
        if exact_label.name == "instance" {
            "host-00[0-9]{3}"
        } else {
            ".*"
        },
    )?];
    let broad = [Matcher::not_equal("job", "nonexistent")];
    let shard = Shard::new(0, 8)?;
    suite = register(
        suite,
        format!("ShardHash/backend={backend}"),
        "series/op",
        move || {
            black_box(stable_hash(black_box(&first.labels)));
            Ok(1)
        },
    );
    suite = register(
        suite,
        format!("ShardPostings/backend={backend}"),
        "series/op",
        move || {
            let mut count = 0;
            for reference in block
                .index()
                .sharded_postings(block.index().all_postings(), shard)
            {
                black_box(reference?);
                count += 1;
            }
            Ok(count)
        },
    );
    let shard_range = range.clone();
    suite = register(
        suite,
        format!("ShardSelect/backend={backend}"),
        "series/op",
        move || {
            let mut count = 0;
            for series in block.querier(shard_range.clone())?.select_with_hints(
                &[],
                SelectHints {
                    shard: Some(shard),
                    ..Default::default()
                },
            )? {
                black_box(series?);
                count += 1;
            }
            Ok(count)
        },
    );
    suite = register(
        suite,
        format!("PostingsExact/backend={backend}"),
        "series/op",
        move || {
            let mut count = 0;
            for reference in block
                .index()
                .postings(black_box(exact_label.name), black_box(exact_label.value))?
            {
                black_box(reference);
                count += 1;
            }
            Ok(count)
        },
    );
    let last = block.index().all_postings().last().unwrap();
    for label in ["job", "instance"] {
        for materialize in [false, true] {
            for seek in [false, true] {
                let values = block.index().label_values(label);
                let algorithm = if materialize { "collect" } else { "heap" };
                let operation = if seek { "Seek" } else { "Iterate" };
                suite = register(
                    suite,
                    format!(
                        "PostingsUnion{operation}/backend={backend}/label={label}/algorithm={algorithm}"
                    ),
                    "series/op",
                    move || {
                        let mut count = 0;
                        if materialize {
                            let mut refs = Vec::new();
                            for value in &values {
                                refs.extend(block.index().postings(label, value)?);
                            }
                            refs.sort_unstable();
                            refs.dedup();
                            let start = if seek {
                                refs.partition_point(|reference| *reference < last)
                            } else {
                                0
                            };
                            for reference in &refs[start..] {
                                black_box(reference);
                                count += 1;
                            }
                        } else {
                            let mut refs = block.index().postings_for_values(label, &values)?;
                            if seek {
                                if let Some(reference) = refs.seek(last) {
                                    black_box(reference);
                                    count += 1;
                                }
                            } else {
                                for reference in refs {
                                    black_box(reference);
                                    count += 1;
                                }
                            }
                        }
                        Ok(count)
                    },
                );
            }
        }
    }
    for (name, matchers) in [
        ("SelectExact", exact.clone()),
        ("SelectRegex", regex.clone()),
        ("SelectBroad", broad),
    ] {
        let range = range.clone();
        suite = register(
            suite,
            format!("{name}/backend={backend}"),
            "series/op",
            move || {
                let query = block.querier(range.clone())?;
                let mut count = 0;
                for series in query.select(black_box(&matchers))? {
                    black_box(series?);
                    count += 1;
                }
                Ok(count)
            },
        );
    }
    let label_range = range.clone();
    suite = register(
        suite,
        format!("LabelValuesRegex/backend={backend}"),
        "values/op",
        move || {
            let query = block.querier(label_range.clone())?;
            Ok(black_box(query.label_values(exact_label.name, black_box(&regex))?).len() as u64)
        },
    );
    for limit_smallest in [true, false] {
        let range = range.clone();
        let matchers = [Matcher::regex("__name__", ".*").expect("valid matcher")];
        suite = register(
            suite,
            format!("LabelHints/backend={backend}/smallest={limit_smallest}"),
            "values/op",
            move || {
                let query = block.querier(range.clone())?;
                Ok(black_box(query.label_values_with_hints(
                    exact_label.name,
                    &matchers,
                    prometheus_tsdb::LabelHints {
                        limit: 10,
                        limit_smallest,
                    },
                )?)
                .len() as u64)
            },
        );
    }
    let sample_range = range.clone();
    for (name, order) in [
        ("SearchValuesAscTop10", SearchOrder::ValueAsc),
        ("SearchValuesDescTop10", SearchOrder::ValueDesc),
        ("SearchValuesScoreTop10", SearchOrder::ScoreDesc),
    ] {
        let range = range.clone();
        suite = register(
            suite,
            format!("{name}/backend={backend}"),
            "values/op",
            move || {
                let score = |value: &str| {
                    Some(
                        f64::from(
                            value
                                .bytes()
                                .fold(0u16, |sum, byte| (sum + u16::from(byte)) % 256),
                        ) / 255.0,
                    )
                };
                let hints = SearchHints {
                    filter: (order == SearchOrder::ScoreDesc).then_some(&score as _),
                    order,
                    limit: 10,
                };
                let mut count = 0;
                for result in block.querier(range.clone())?.search_label_values(
                    exact_label.name,
                    &[],
                    hints,
                )? {
                    black_box(result?);
                    count += 1;
                }
                Ok(count)
            },
        );
    }
    suite = register(
        suite,
        format!("QuerySamplesExact/backend={backend}"),
        "samples/op",
        move || {
            let query = block.querier(sample_range.clone())?;
            let mut count = 0;
            for series in query.select_series(black_box(&exact))? {
                for sample in series?.samples()? {
                    black_box(sample?);
                    count += 1;
                }
            }
            Ok(count)
        },
    );
    let mut scalar = Vec::new();
    let mut histogram = Vec::new();
    let mut float_histogram = Vec::new();
    for series in block.index().series() {
        let series = series?;
        let destination = match series
            .labels
            .iter()
            .find(|label| label.name == "sample_type")
            .map(|label| label.value)
        {
            Some("scalar") => &mut scalar,
            Some("histogram") => &mut histogram,
            Some("float_histogram") => &mut float_histogram,
            _ => match block
                .samples(series.reference, range.clone())?
                .next()
                .transpose()?
                .map(|sample| sample.value)
            {
                Some(SampleValue::Float(_)) => &mut scalar,
                Some(SampleValue::Histogram(_)) => &mut histogram,
                Some(SampleValue::FloatHistogram(_)) => &mut float_histogram,
                None => continue,
            },
        };
        if destination.len() < 32 {
            destination.push(series.reference);
        }
        if scalar.len() == 32 && histogram.len() == 32 && float_histogram.len() == 32 {
            break;
        }
    }
    for (name, references) in [
        ("ScalarSamples", scalar),
        ("HistogramSamples", histogram),
        ("FloatHistogramSamples", float_histogram),
    ] {
        if references.is_empty() {
            continue;
        }
        let range = range.clone();
        suite = register(
            suite,
            format!("{name}/backend={backend}"),
            "samples/op",
            move || consume_samples(block, &references, range.clone()),
        );
    }
    Ok(suite)
}

fn consume_samples(
    block: &Block,
    references: &[SeriesRef],
    range: std::ops::Range<i64>,
) -> Result<u64> {
    let mut count = 0;
    for &reference in references {
        for sample in block.samples(black_box(reference), range.clone())? {
            black_box(sample?);
            count += 1;
        }
    }
    Ok(count)
}

#[cfg(feature = "mmap")]
#[allow(unsafe_code)]
fn open_mapped(path: &std::path::Path) -> Result<Block> {
    // SAFETY: The harness requires an immutable benchmark corpus for its run.
    unsafe { Block::open_mmap(path) }
}

fn register_store<'a>(mut suite: Suite<'a>, store: &'a Store, layout: &str) -> Result<Suite<'a>> {
    register_series_only!(
        suite,
        store,
        select_with_hints,
        format!("source=store/layout={layout}")
    );
    register_selection_ranges!(
        suite,
        store,
        select_with_hints,
        format!("source=store/layout={layout}")
    );
    suite = register(
        suite,
        format!("StoreSelectAll/layout={layout}"),
        "series/op",
        move || {
            let query = store.querier(i64::MIN..i64::MAX)?;
            let mut count = 0;
            for series in query.select(&[])? {
                black_box(series?);
                count += 1;
            }
            Ok(count)
        },
    );
    suite = register(
        suite,
        format!("StoreSelectLimit10/layout={layout}"),
        "series/op",
        move || {
            let query = store.querier(i64::MIN..i64::MAX)?;
            let mut count = 0;
            for series in query.select_with_hints(
                &[],
                SelectHints {
                    limit: 10,
                    ..Default::default()
                },
            )? {
                black_box(series?);
                count += 1;
            }
            Ok(count)
        },
    );
    let has_instances = store
        .blocks()
        .iter()
        .any(|block| !block.index().label_values("instance").is_empty());
    let matchers = if has_instances {
        vec![Matcher::regex("instance", "host-000[0-9]{2}")?]
    } else {
        Vec::new()
    };
    suite = register(
        suite,
        format!("StoreSamples/layout={layout}"),
        "samples/op",
        move || {
            let query = store.querier(i64::MIN..i64::MAX)?;
            let mut count = 0;
            for series in query.select(black_box(&matchers))? {
                for sample in series?.samples()? {
                    black_box(sample?);
                    count += 1;
                }
            }
            Ok(count)
        },
    );
    Ok(suite)
}

fn wal_record_fixtures() -> Result<Vec<Vec<u8>>> {
    #[derive(serde::Deserialize)]
    struct Fixture {
        hex: String,
    }
    let fixtures: Vec<Fixture> =
        serde_json::from_str(include_str!("../../../testdata/tsdb/wal-records.json"))?;
    Ok(fixtures
        .into_iter()
        .map(|fixture| {
            assert!(fixture.hex.len().is_multiple_of(2));
            fixture
                .hex
                .as_bytes()
                .as_chunks::<2>()
                .0
                .iter()
                .map(|pair| {
                    u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16)
                        .expect("checked-in WAL fixture must contain hexadecimal bytes")
                })
                .collect()
        })
        .collect())
}

fn register_wal<'a>(mut suite: Suite<'a>, records: &'a [Vec<u8>]) -> Suite<'a> {
    for (compression, bytes) in [
        (
            "none",
            include_bytes!("../../../testdata/tsdb/wal-framing/none.wal").as_slice(),
        ),
        (
            "snappy",
            include_bytes!("../../../testdata/tsdb/wal-framing/snappy.wal").as_slice(),
        ),
        (
            "zstd",
            include_bytes!("../../../testdata/tsdb/wal-framing/zstd.wal").as_slice(),
        ),
    ] {
        suite = register(
            suite,
            format!("WalFraming/compression={compression}/corpus=interop"),
            "decoded-bytes/op",
            move || {
                let mut count = 0;
                for record in WalReader::new(black_box(bytes)) {
                    let record = record?;
                    count += record.len() as u64;
                    black_box(record);
                }
                Ok(count)
            },
        );
    }
    register(
        suite,
        "WalRecordDecode/corpus=interop".into(),
        "records/op",
        move || {
            for record in records {
                black_box(decode_record(black_box(record))?);
            }
            Ok(records.len() as u64)
        },
    )
}

fn register_tsdb<'a>(mut suite: Suite<'a>, path: &'a std::path::Path, tsdb: &'a Tsdb) -> Suite<'a> {
    for (start, end) in [(0, 1), (100, 101), (150, 201), (-100, 300), (205, 206)] {
        for read_first in [false, true] {
            suite = suite.bench(
                format!("CostSampling/start={start}/end={end}/first={read_first}"),
                move |b| {
                    b.report_allocs();
                    let mut supported = 0u64;
                    let mut chunks = 0u64;
                    while b.keep_running() {
                        match (tsdb.cost_sampling_queryable().querier(start..end))
                            .as_ref()
                            .map_err(|e| e.kind())
                        {
                            Ok(query) => {
                                supported += 1;
                                if read_first {
                                    for series in query.select(&[]).unwrap() {
                                        if let Some(chunk) =
                                            series.unwrap().chunks().unwrap().next()
                                        {
                                            black_box(chunk.unwrap());
                                            chunks += 1;
                                            break;
                                        }
                                    }
                                }
                                black_box(query);
                            }
                            Err(prometheus_tsdb::ErrorKind::CostSamplingUnsupported) => {}
                            Err(error) => panic!("cost sampling failed: {error}"),
                        }
                    }
                    b.report_metric(supported as f64 / b.iterations() as f64, "supported/op");
                    b.report_metric(chunks as f64 / b.iterations() as f64, "chunks/op");
                },
            );
        }
    }
    for store_only in [false, true] {
        for (start, end, disable_trimming) in
            [(-100, 300, false), (50, 151, false), (50, 151, true)]
        {
            suite = suite.bench(
                format!("MergedChunkQuery/store={store_only}/start={start}/end={end}/untrimmed={disable_trimming}"),
                move |b| {
                    b.report_allocs();
                    let mut chunks = 0u64;
                    let mut samples = 0u64;
                    let mut bytes = 0u64;
                    while b.keep_running() {
                        let hints = SelectHints {disable_trimming,..Default::default()};
                        let mut consume = |merged: prometheus_tsdb::MergedChunks<'_>| {
                            for chunk in merged {
                                let chunk = chunk.unwrap();
                                chunks += 1;
                                samples += chunk.chunk.num_samples() as u64;
                                bytes += chunk.chunk.bytes().len() as u64;
                                black_box(chunk);
                            }
                        };
                        if store_only {
                            for series in tsdb.store().querier(start..end).unwrap().select_with_hints(&[],hints).unwrap() {
                                consume(series.unwrap().chunks().unwrap());
                            }
                        } else {
                            for series in tsdb.querier(start..end).unwrap().select_with_hints(&[],hints).unwrap() {
                                consume(series.unwrap().chunks().unwrap());
                            }
                        }
                    }
                    b.report_metric(chunks as f64 / b.iterations() as f64, "chunks/op");
                    b.report_metric(samples as f64 / b.iterations() as f64, "samples/op");
                    b.report_metric(bytes as f64 / b.iterations() as f64, "encoded-bytes/op");
                },
            );
        }
    }
    let index = tsdb.head_reader().index();
    for (start, end, disable_trimming) in [(-100, 300, false), (50, 151, false), (50, 151, true)] {
        suite = suite.bench(
            format!("HeadChunkQuery/start={start}/end={end}/untrimmed={disable_trimming}"),
            move |b| {
                b.report_allocs();
                let mut chunks = 0u64;
                let mut samples = 0u64;
                let mut bytes = 0u64;
                while b.keep_running() {
                    let query = tsdb.head_reader().chunk_querier(start..end).unwrap();
                    let hints = SelectHints {
                        disable_trimming,
                        ..Default::default()
                    };
                    for series in query.select_with_hints(&[], hints).unwrap() {
                        for chunk in series.unwrap().chunks().unwrap() {
                            let chunk = chunk.unwrap();
                            chunks += 1;
                            samples += chunk.chunk.num_samples() as u64;
                            bytes += chunk.chunk.bytes().len() as u64;
                            black_box(chunk);
                        }
                    }
                }
                b.report_metric(chunks as f64 / b.iterations() as f64, "chunks/op");
                b.report_metric(samples as f64 / b.iterations() as f64, "samples/op");
                b.report_metric(bytes as f64 / b.iterations() as f64, "bytes/op");
            },
        );
    }
    suite = register(suite, "HeadCombinedBuild".into(), "groups/op", move || {
        let mut count = 0;
        for reference in index.all_postings() {
            let groups = tsdb
                .head_reader()
                .combined_chunks(reference, i64::MIN..i64::MAX)?
                .expect("indexed series");
            count += black_box(groups).iter().count() as u64;
        }
        Ok(count)
    });
    let combined: Vec<_> = index
        .all_postings()
        .map(|reference| {
            tsdb.head_reader()
                .combined_chunks(reference, i64::MIN..i64::MAX)
                .map(|groups| groups.expect("indexed series"))
        })
        .collect::<Result<_>>()
        .expect("combined metadata");
    let combined = std::sync::Arc::new(combined);
    for samples in [false, true] {
        let combined = std::sync::Arc::clone(&combined);
        suite = register(
            suite,
            format!("HeadCombined/samples={samples}"),
            if samples { "samples/op" } else { "groups/op" },
            move || {
                let mut count = 0;
                for groups in combined.iter() {
                    for group in groups.iter() {
                        if samples {
                            for sample in group.samples()? {
                                black_box(sample?);
                                count += 1;
                            }
                        } else {
                            black_box(group.time_range());
                            black_box(group.reference()?);
                            black_box(group.is_composite());
                            count += 1;
                        }
                    }
                }
                Ok(count)
            },
        );
    }
    let chunk_reader = tsdb.head_reader().chunks();
    let references: Vec<_> = index
        .all_postings()
        .flat_map(|reference| {
            index
                .series(reference)
                .expect("indexed series")
                .chunks()
                .map(|meta| meta.expect("valid head metadata").reference)
        })
        .collect();
    suite = register(
        suite,
        "HeadChunkLookup/in-order".into(),
        "chunks/op",
        move || {
            for &reference in &references {
                black_box(
                    chunk_reader
                        .chunk(black_box(reference))
                        .expect("indexed chunk"),
                );
            }
            Ok(references.len() as u64)
        },
    );
    suite = register(suite, "HeadIndex/symbols".into(), "symbols/op", move || {
        Ok(index.symbols().map(black_box).count() as u64)
    });
    suite = register(
        suite,
        "HeadIndex/all-postings".into(),
        "series/op",
        move || Ok(index.all_postings().map(black_box).count() as u64),
    );
    suite = register(
        suite,
        "HeadIndex/series-chunks".into(),
        "chunks/op",
        move || {
            let mut count = 0;
            for reference in index.all_postings() {
                let series = index.series(black_box(reference)).expect("indexed series");
                for chunk in series.chunks() {
                    black_box(chunk?);
                    count += 1;
                }
            }
            Ok(count)
        },
    );
    for combined in [false, true] {
        suite = register(
            suite,
            format!("HeadDiscovery/combined={combined}"),
            "values/op",
            move || {
                let values = if combined {
                    index.combined_label_values(black_box("__name__"))
                } else {
                    index.label_values(black_box("__name__"))
                };
                Ok(black_box(values).len() as u64)
            },
        );
    }
    let values = index.label_values("__name__");
    let value = values.first().copied().unwrap_or("");
    suite = register(
        suite,
        "HeadIndex/exact-postings".into(),
        "series/op",
        move || {
            Ok(index
                .postings("__name__", black_box(value))
                .map(black_box)
                .count() as u64)
        },
    );
    suite = register(
        suite,
        "HeadIndex/union-postings".into(),
        "series/op",
        move || {
            Ok(index
                .postings_for_values("__name__", values.iter().copied())?
                .map(black_box)
                .count() as u64)
        },
    );
    for encode in [false, true] {
        suite = suite.bench(format!("HeadReader/encode={encode}"), move |b| {
            b.report_allocs();
            let mut chunks = 0u64;
            let mut samples = 0u64;
            let mut bytes = 0u64;
            while b.keep_running() {
                for series in tsdb.head_reader().series() {
                    for label in series.labels() {
                        black_box(label);
                    }
                    for view in series.chunks() {
                        black_box(view.time_range());
                        black_box(view.encoding());
                        if encode {
                            let payload = black_box(view.encoded().expect("head chunk encoding"));
                            samples += payload.num_samples() as u64;
                            bytes += payload.bytes().len() as u64;
                        }
                        chunks += 1;
                    }
                }
            }
            let iterations = b.iterations() as f64;
            b.report_metric(chunks as f64 / iterations, "chunks/op");
            if encode {
                b.report_metric(samples as f64 / iterations, "samples/op");
                b.report_metric(bytes as f64 / iterations, "encoded-B/op");
            }
        });
    }
    register_series_only!(
        suite,
        tsdb,
        select_with_hints,
        "source=tsdb/backend=buffered"
    );
    register_selection_ranges!(
        suite,
        tsdb,
        select_with_hints,
        "source=tsdb/backend=buffered"
    );
    suite = register(
        suite,
        "TsdbOpen/backend=buffered".into(),
        "databases/op",
        move || {
            black_box(Tsdb::open(black_box(path))?);
            Ok(1)
        },
    );
    suite = register(
        suite,
        "TsdbSelectAll/backend=buffered".into(),
        "series/op",
        move || {
            let query = tsdb.querier(i64::MIN..i64::MAX)?;
            let mut count = 0;
            for series in query.select(&[])? {
                black_box(series?);
                count += 1;
            }
            Ok(count)
        },
    );
    suite = register(
        suite,
        "TsdbSelectLimit10/backend=buffered".into(),
        "series/op",
        move || {
            let query = tsdb.querier(i64::MIN..i64::MAX)?;
            let mut count = 0;
            for series in query.select_with_hints(
                &[],
                SelectHints {
                    limit: 10,
                    ..Default::default()
                },
            )? {
                black_box(series?);
                count += 1;
            }
            Ok(count)
        },
    );
    suite = register(
        suite,
        "TsdbLabelNames/backend=buffered".into(),
        "names/op",
        move || {
            let query = tsdb.querier(i64::MIN..i64::MAX)?;
            Ok(black_box(query.label_names(&[])?).len() as u64)
        },
    );
    suite = register(
        suite,
        "TsdbSamplesAll/backend=buffered".into(),
        "samples/op",
        move || {
            let query = tsdb.querier(i64::MIN..i64::MAX)?;
            let mut count = 0;
            for series in query.select(&[])? {
                for sample in series?.samples()? {
                    black_box(sample?);
                    count += 1;
                }
            }
            Ok(count)
        },
    );
    register(
        suite,
        "TsdbFloatHistogramSamplesAll/backend=buffered".into(),
        "samples/op",
        move || {
            let query = tsdb.querier(i64::MIN..i64::MAX)?;
            let mut count = 0;
            for series in query.select(&[])? {
                for sample in series?.float_histogram_samples()? {
                    black_box(sample?);
                    count += 1;
                }
            }
            Ok(count)
        },
    )
}

fn register_scalar_encoding(mut suite: Suite<'_>) -> Suite<'_> {
    for encoding in [FloatChunkEncoding::Xor, FloatChunkEncoding::Xor2] {
        for workload in ["constant", "jitter", "random-st"] {
            let mut state = 0x12345678_u64;
            let mut timestamp = -1000_i64;
            let samples: Vec<_> = (0..1024)
                .map(|index| {
                    state = state
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    timestamp += if workload == "jitter" {
                        [1, 10, 500][index % 3]
                    } else {
                        10
                    };
                    Sample {
                        timestamp,
                        start_timestamp: (workload == "random-st")
                            .then_some(timestamp - ((state >> 32) % 100000) as i64),
                        value: match workload {
                            "constant" => 1.0,
                            "jitter" => (index % 17) as f64,
                            _ => f64::from_bits(state),
                        },
                    }
                })
                .collect();
            suite = suite.bench(
                format!("ScalarEncode/encoding={encoding:?}/workload={workload}"),
                move |b| {
                    b.report_allocs();
                    let mut bytes = 0_u64;
                    while b.keep_running() {
                        let chunk = EncodedChunk::from_float_samples(
                            encoding,
                            black_box(samples.iter().copied()),
                        )
                        .expect("encode fixture");
                        bytes += black_box(chunk.bytes()).len() as u64;
                    }
                    b.report_metric(samples.len() as f64, "samples/op");
                    b.report_metric(bytes as f64 / b.iterations() as f64, "encoded-bytes/op");
                },
            );
        }
    }
    suite
}

fn register_histogram_encoding(mut suite: Suite<'_>) -> Suite<'_> {
    for bucket_count in [4, 256] {
        for store_st in [false, true] {
            let integers: Vec<_> = (0..128)
                .map(|index| {
                    let mut buckets = vec![0; bucket_count];
                    buckets[0] = index + 1;
                    Sample {
                        timestamp: index * 10,
                        start_timestamp: Some(if index < 64 { -5 } else { index * 10 - 5 }),
                        value: Histogram {
                            schema: 1,
                            count: bucket_count as u64 * (index as u64 + 1),
                            sum: index as f64,
                            positive_spans: vec![Span {
                                offset: -2,
                                length: bucket_count as u32,
                            }],
                            positive_buckets: buckets,
                            ..Default::default()
                        },
                    }
                })
                .collect();
            let floats: Vec<_> = integers
                .iter()
                .map(|s| Sample {
                    timestamp: s.timestamp,
                    start_timestamp: s.start_timestamp,
                    value: FloatHistogram {
                        schema: 1,
                        count: s.value.count as f64,
                        sum: s.value.sum,
                        positive_spans: s.value.positive_spans.clone(),
                        positive_buckets: vec![s.value.positive_buckets[0] as f64; bucket_count],
                        ..Default::default()
                    },
                })
                .collect();
            for floating in [false, true] {
                let integers = integers.clone();
                let floats = floats.clone();
                suite = suite.bench(
                    format!(
                        "HistogramEncode/float={floating}/st={store_st}/buckets={bucket_count}"
                    ),
                    move |b| {
                        b.report_allocs();
                        let mut bytes = 0_u64;
                        while b.keep_running() {
                            let chunk = if floating {
                                EncodedChunk::from_float_histogram_samples(
                                    black_box(&floats),
                                    store_st,
                                )
                            } else {
                                EncodedChunk::from_histogram_samples(black_box(&integers), store_st)
                            }
                            .expect("encode histogram fixture");
                            bytes += black_box(chunk.bytes()).len() as u64;
                        }
                        b.report_metric(128.0, "samples/op");
                        b.report_metric(bytes as f64 / b.iterations() as f64, "encoded-bytes/op");
                    },
                );
            }
        }
    }
    suite
}

fn register_sample_chunks(mut suite: Suite<'_>) -> Suite<'_> {
    for workload in [
        "scalar",
        "integer",
        "float-histogram",
        "integer-growth",
        "float-growth",
    ] {
        let samples: Vec<_> = (0..1024)
            .map(|index| {
                let width = if workload.ends_with("growth") {
                    2 + ((index / 3) % 7) as usize
                } else {
                    4
                };
                let spans = vec![Span {
                    offset: -3,
                    length: width as u32,
                }];
                let hint = if workload.ends_with("growth") {
                    prometheus_tsdb::CounterResetHint::Gauge
                } else {
                    prometheus_tsdb::CounterResetHint::Unknown
                };
                let value = if workload == "scalar" {
                    SampleValue::Float(1.)
                } else if workload.starts_with("float") {
                    SampleValue::FloatHistogram(Box::new(FloatHistogram {
                        counter_reset_hint: hint,
                        schema: 1,
                        count: (index + 1) as f64,
                        sum: index as f64,
                        positive_spans: spans,
                        positive_buckets: vec![(index + 1) as f64; width],
                        ..Default::default()
                    }))
                } else {
                    let mut buckets = vec![0; width];
                    buckets[0] = index + 1;
                    SampleValue::Histogram(Box::new(Histogram {
                        counter_reset_hint: hint,
                        schema: 1,
                        count: (index + 1) as u64,
                        sum: index as f64,
                        positive_spans: spans,
                        positive_buckets: buckets,
                        ..Default::default()
                    }))
                };
                Sample {
                    timestamp: index * 10,
                    start_timestamp: Some(-5),
                    value,
                }
            })
            .collect();
        let series_samples = samples.clone();
        suite = suite.bench(format!("SeriesChunks/workload={workload}"), move |b| {
            b.report_allocs();
            let mut chunks = 0_u64;
            let mut bytes = 0_u64;
            while b.keep_running() {
                for chunk in SeriesChunks::new(series_samples.iter().cloned().map(Ok))
                    .expect("encode complete series")
                {
                    let chunk = black_box(chunk);
                    chunks += 1;
                    bytes += chunk.chunk.bytes().len() as u64;
                }
            }
            b.report_metric(series_samples.len() as f64, "samples/op");
            b.report_metric(chunks as f64 / b.iterations() as f64, "chunks/op");
            b.report_metric(bytes as f64 / b.iterations() as f64, "encoded-bytes/op");
        });
        suite = suite.bench(format!("SampleChunks/workload={workload}"), move |b| {
            b.report_allocs();
            let mut chunks = 0_u64;
            let mut bytes = 0_u64;
            while b.keep_running() {
                for chunk in SampleChunks::new(samples.iter().cloned().map(Ok)) {
                    let chunk = black_box(chunk.expect("encode samples"));
                    chunks += 1;
                    bytes += chunk.chunk.bytes().len() as u64;
                }
            }
            b.report_metric(samples.len() as f64, "samples/op");
            b.report_metric(chunks as f64 / b.iterations() as f64, "chunks/op");
            b.report_metric(bytes as f64 / b.iterations() as f64, "encoded-bytes/op");
        });
    }
    suite
}
