//! Empty and reversed query ranges compared with direct Go queriers.
//!
//! Rust ranges are half-open: Go receives `mint = start` and `maxt = end - 1`.
//! `start >= end` is Go's `mint > maxt`, which selects straddling chunks.
use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{
    Block, CounterResetHint, FloatChunkEncoding, LabelHints, Matcher, QueryChunk, ReadOnlyDb,
    ReplayOptions, Result, Sample, SampleValue, SearchHints, SelectHints, Span, Store, Tsdb,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

#[derive(Debug, Deserialize, PartialEq)]
struct Chunk {
    min: i64,
    max: i64,
    encoding: u8,
    count: usize,
    hex: String,
}

#[derive(Debug, Default, Deserialize, PartialEq)]
#[serde(default)]
struct Series {
    labels: Vec<[String; 2]>,
    points: Vec<Value>,
    seek: Vec<Option<Value>>,
    chunks: Vec<Chunk>,
    in_order: Vec<[i64; 2]>,
    combined: Vec<[i64; 2]>,
    readable: Vec<bool>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Record {
    kind: String,
    source: String,
    start: i64,
    end: i64,
    select_start: Option<i64>,
    select_end: Option<i64>,
    untrimmed: bool,
    matcher: Option<[String; 2]>,
    limit: usize,
    unsupported: bool,
    error: bool,
    series: Vec<Series>,
    names: Vec<String>,
    values: BTreeMap<String, Vec<String>>,
    search_names: Vec<String>,
    search_values: BTreeMap<String, Vec<String>>,
    combined: BTreeMap<String, Vec<String>>,
    tombstones: String,
}

impl Record {
    fn range(&self) -> std::ops::Range<i64> {
        self.start..self.end
    }
    fn hints(&self) -> SelectHints {
        SelectHints {
            range: self.select_start.zip(self.select_end).map(|(s, e)| s..e),
            disable_trimming: self.untrimmed,
            ..Default::default()
        }
    }
    fn matchers(&self) -> Result<Vec<Matcher>> {
        self.matcher
            .iter()
            .map(|[name, pattern]| Matcher::regex(name, pattern))
            .collect()
    }
    fn label_hints(&self) -> LabelHints {
        LabelHints {
            limit: self.limit,
            limit_smallest: true,
        }
    }
    fn search_hints(&self) -> SearchHints<'static> {
        SearchHints {
            limit: self.limit,
            ..Default::default()
        }
    }
    fn context(&self) -> String {
        format!(
            "{} {} {}..{} selection={:?}..{:?} untrimmed={} matcher={:?} limit={}",
            self.kind,
            self.source,
            self.start,
            self.end,
            self.select_start,
            self.select_end,
            self.untrimmed,
            self.matcher,
            self.limit
        )
    }
}

fn bits(v: f64) -> String {
    format!("{:016x}", v.to_bits())
}
fn floats(v: &[f64]) -> Vec<String> {
    v.iter().copied().map(bits).collect()
}
fn spans(v: &[Span]) -> Vec<Value> {
    v.iter()
        .map(|s| json!({"Offset":s.offset,"Length":s.length}))
        .collect()
}
fn hint(h: CounterResetHint) -> u8 {
    match h {
        CounterResetHint::Unknown => 0,
        CounterResetHint::Reset => 1,
        CounterResetHint::NotReset => 2,
        CounterResetHint::Gauge => 3,
    }
}
fn point(sample: Sample<SampleValue>) -> Value {
    let mut p = json!({"time":sample.timestamp,"start":sample.start_timestamp.unwrap_or(0)});
    macro_rules! common {
        ($h:ident) => {{
            p["hint"] = json!(hint($h.counter_reset_hint));
            p["schema"] = json!($h.schema);
            p["threshold"] = json!(bits($h.zero_threshold));
            p["sum"] = json!(bits($h.sum));
            p["positive"] = json!(spans(&$h.positive_spans));
            p["negative"] = json!(spans(&$h.negative_spans));
            p["custom"] = json!(floats(&$h.custom_values));
        }};
    }
    match sample.value {
        SampleValue::Histogram(h) => {
            common!(h);
            p["kind"] = json!("integer");
            p["count"] = json!(h.count);
            p["zero"] = json!(h.zero_count);
            p["pb"] = json!(h.positive_buckets);
            p["nb"] = json!(h.negative_buckets);
        }
        SampleValue::FloatHistogram(h) => {
            common!(h);
            p["kind"] = json!("float");
            p["count"] = json!(bits(h.count));
            p["zero"] = json!(bits(h.zero_count));
            p["pb"] = json!(floats(&h.positive_buckets));
            p["nb"] = json!(floats(&h.negative_buckets));
        }
        SampleValue::Float(value) => {
            p = json!({"time":sample.timestamp,"start":sample.start_timestamp.unwrap_or(0),
            "kind":"scalar","hint":0,"schema":0,"threshold":"","sum":"","count":null,
            "zero":null,"positive":[],"negative":[],"pb":[],"nb":[],"custom":[],"value":bits(value)});
        }
    }
    p
}
fn normalize(point: &mut Value) {
    for field in ["positive", "negative", "pb", "nb", "custom"] {
        if point[field].is_null() {
            point[field] = json!([]);
        }
    }
}
fn chunk(c: QueryChunk<'_>) -> Chunk {
    let hex = c.chunk.bytes().iter().map(|b| format!("{b:02x}")).collect();
    Chunk {
        min: c.min_time,
        max: c.max_time,
        encoding: c.chunk.encoding(),
        count: c.chunk.num_samples(),
        hex,
    }
}
fn labels<'a>(labels: impl IntoIterator<Item = prometheus_tsdb::Label<'a>>) -> Vec<[String; 2]> {
    labels
        .into_iter()
        .map(|l| [l.name.to_owned(), l.value.to_owned()])
        .collect()
}
fn owned(values: Vec<&str>) -> Vec<String> {
    values.into_iter().map(str::to_owned).collect()
}
fn search(results: prometheus_tsdb::SearchResults<'_>) -> Result<Vec<String>> {
    results
        .map(|r| {
            let r = r?;
            assert_eq!(r.score, 1.0);
            Ok(r.value.to_owned())
        })
        .collect()
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../testdata/tsdb")
        .join(name)
}

struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-empty-range-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fn copy(source: &Path, target: &Path) {
            fs::create_dir(target).unwrap();
            for entry in fs::read_dir(source).unwrap() {
                let entry = entry.unwrap();
                let target = target.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy(&entry.path(), &target);
                } else {
                    fs::copy(entry.path(), target).unwrap();
                }
            }
        }
        copy(source, &path);
        Self(path)
    }
    // Mirror the generator: tsdb/block nests the query block in a database.
    fn database(name: &str) -> Self {
        if name != "block" {
            return Self::copy(&fixture(&format!("tsdb/{name}")));
        }
        let dir = Self::copy(&fixture("query"));
        let meta: Value =
            serde_json::from_slice(&fs::read(dir.0.join("meta.json")).unwrap()).unwrap();
        let block = dir.0.join(meta["ulid"].as_str().unwrap());
        fs::create_dir(&block).unwrap();
        for name in ["index", "meta.json", "chunks", "tombstones"] {
            let from = dir.0.join(name);
            if from.exists() {
                fs::rename(from, block.join(name)).unwrap();
            }
        }
        dir
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn records() -> Result<Vec<Record>> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/empty-range/expected.jsonl.zst")[..],
    )
    .unwrap();
    let mut out = Vec::new();
    for record in serde_json::Deserializer::from_reader(std::io::BufReader::new(decoder))
        .into_iter::<Record>()
    {
        let mut record = record?;
        for series in &mut record.series {
            series.points.iter_mut().for_each(normalize);
            series.seek.iter_mut().flatten().for_each(normalize);
        }
        out.push(record);
    }
    Ok(out)
}

#[derive(Default)]
struct Counts {
    records: usize,
    series: usize,
    points: usize,
    chunks: usize,
}

// Compare one selection or chunk record for Block, Store and Tsdb queriers.
macro_rules! check {
    ($reader:expr, $select:ident, $record:expr, $counts:expr, $encoding:expr) => {{
        let r: &Record = $record;
        let context = r.context();
        let query = match $reader.querier(r.range()) {
            Ok(query) => {
                assert!(!r.error, "{context}: Go failed to open the querier");
                query
            }
            Err(error) => {
                assert!(r.error, "{context}: {error}");
                $counts.records += 1;
                continue;
            }
        };
        match r.kind.as_str() {
            "select" | "chunks" => {
                let (start, end) = r.select_start.zip(r.select_end).unwrap_or((r.start, r.end));
                let mut actual = Vec::new();
                for s in query.$select(&r.matchers()?, r.hints())? {
                    let s = s?;
                    let mut series = Series {
                        labels: labels(s.labels().iter().copied()),
                        ..Default::default()
                    };
                    if r.kind == "select" {
                        series.points =
                            s.samples()?.map(|v| v.map(point)).collect::<Result<_>>()?;
                        let mut iterator = s.samples()?;
                        series.seek = [i64::MIN, start, end - 1, end, i64::MAX, r.start]
                            .into_iter()
                            .map(|t| iterator.seek(t).transpose().map(|v| v.map(point)))
                            .collect::<Result<_>>()?;
                    } else {
                        series.chunks = $encoding(&s)?
                            .map(|c| c.map(chunk))
                            .collect::<Result<_>>()?;
                    }
                    $counts.points += series.points.len();
                    $counts.chunks += series.chunks.len();
                    actual.push(series);
                }
                $counts.series += actual.len();
                assert_eq!(actual, r.series, "{context}");
            }
            "labels" => {
                let matchers = r.matchers()?;
                assert_eq!(
                    query.label_names_with_hints(&matchers, r.label_hints())?,
                    r.names,
                    "{context} names"
                );
                assert_eq!(
                    search(query.search_label_names(&matchers, r.search_hints())?)?,
                    r.search_names,
                    "{context} search names"
                );
                for (name, values) in &r.values {
                    assert_eq!(
                        owned(query.label_values_with_hints(name, &matchers, r.label_hints())?),
                        *values,
                        "{context} values {name}"
                    );
                    assert_eq!(
                        search(query.search_label_values(name, &matchers, r.search_hints())?)?,
                        r.search_values[name],
                        "{context} search values {name}"
                    );
                }
                $counts.series += r.values.len();
            }
            kind => panic!("unexpected record kind {kind}"),
        }
        $counts.records += 1;
    }};
}

fn block_chunks<'a>(s: &prometheus_tsdb::SeriesHandle<'a>) -> Result<prometheus_tsdb::Chunks<'a>> {
    s.chunks()
}
fn store_chunks<'a>(
    s: &prometheus_tsdb::StoreSeries<'a>,
) -> Result<prometheus_tsdb::MergedChunks<'a>> {
    s.chunks_with_float_encoding(FloatChunkEncoding::Xor2)
}
fn tsdb_chunks<'a>(
    s: &prometheus_tsdb::TsdbSeries<'a>,
) -> Result<prometheus_tsdb::MergedChunks<'a>> {
    s.chunks()
}

#[allow(unsafe_code)]
fn open_block(path: &Path, mapped: bool) -> Result<Block> {
    #[cfg(feature = "mmap")]
    if mapped {
        // SAFETY: test fixtures are not modified while mapped.
        return unsafe { Block::open_mmap(path) };
    }
    let _ = mapped;
    Block::open(path)
}

#[allow(unsafe_code)]
fn open_tsdb(path: &Path, options: ReplayOptions, mapped: bool) -> Result<Tsdb> {
    #[cfg(feature = "mmap")]
    if mapped {
        // SAFETY: private copies are not modified while mapped.
        return unsafe { Tsdb::open_mmap_with_options(path, options) };
    }
    let _ = mapped;
    Tsdb::open_with_options(path, options)
}

#[allow(unsafe_code)]
fn open_read_only(path: &Path, mapped: bool) -> Result<ReadOnlyDb> {
    #[cfg(feature = "mmap")]
    if mapped {
        // SAFETY: private copies are not modified while mapped.
        return unsafe { ReadOnlyDb::open_mmap(path) };
    }
    let _ = mapped;
    ReadOnlyDb::open(path)
}

fn options() -> ReplayOptions {
    ReplayOptions {
        // The Go oracle reopens with EncXOR2.
        float_chunk_encoding: FloatChunkEncoding::Xor2,
        // The Go oracle sets EnableSharding, SamplesPerChunk = 4 and OutOfOrderCapMax = 2.
        enable_head_sharding: true,
        samples_per_chunk: 4,
        out_of_order_cap_max: 2,
        ..Default::default()
    }
}

fn check_tsdb_extras(db: &Tsdb, r: &Record, counts: &mut Counts) -> Result<()> {
    let context = r.context();
    match r.kind.as_str() {
        "cost" => {
            let query = match db.cost_sampling_queryable().querier(r.range()) {
                Err(e) if matches!(e.kind(), ErrorKind::CostSamplingUnsupported) => {
                    assert!(r.unsupported, "{context}");
                    counts.records += 1;
                    return Ok(());
                }
                result => result?,
            };
            assert!(!r.unsupported, "{context}");
            let mut actual = Vec::new();
            for s in query.select(&[])? {
                let s = s?;
                actual.push(Series {
                    labels: labels(s.labels().iter().copied()),
                    points: s.samples()?.map(|v| v.map(point)).collect::<Result<_>>()?,
                    ..Default::default()
                });
            }
            assert_eq!(actual, r.series, "{context}");
        }
        "head" => {
            let reader = db.head_reader();
            let index = reader.index().with_range(r.range())?;
            assert_eq!(owned(index.label_names()), r.names, "{context} names");
            for (name, values) in &r.values {
                assert_eq!(owned(index.label_values(name)), *values, "{context} {name}");
                assert_eq!(
                    owned(index.combined_label_values(name)),
                    r.combined[name],
                    "{context} combined {name}"
                );
            }
            let mut actual = Vec::new();
            for reference in index.all_postings() {
                let series = index.series(reference).unwrap();
                let in_order = series
                    .chunks()
                    .map(|c| c.map(|c| [c.min_time, c.max_time]))
                    .collect::<Result<_>>()?;
                let combined = reader
                    .combined_chunks(reference, r.range())?
                    .unwrap()
                    .iter()
                    .map(|g| {
                        let bounds = g.time_range();
                        [*bounds.start(), *bounds.end()]
                    })
                    .collect();
                // Go resolves full-index chunk references through the windowed reader.
                let chunk_reader = reader.chunks().with_range(r.range())?;
                let readable = reader
                    .index()
                    .series(reference)
                    .unwrap()
                    .chunks()
                    .map(|c| c.map(|c| chunk_reader.chunk(c.reference).is_some()))
                    .collect::<Result<_>>()?;
                actual.push(Series {
                    labels: labels(series.labels()),
                    in_order,
                    combined,
                    readable,
                    ..Default::default()
                });
            }
            actual.sort_by(|a, b| a.labels.cmp(&b.labels));
            let mut expected: Vec<&Series> = r.series.iter().collect();
            expected.sort_by(|a, b| a.labels.cmp(&b.labels));
            assert_eq!(actual.iter().collect::<Vec<_>>(), expected, "{context}");
            counts.chunks += actual
                .iter()
                .map(|s| s.in_order.len() + s.combined.len())
                .sum::<usize>();
        }
        "exemplar" => {
            let groups: &[&[Matcher]] = &[&[]];
            let mut actual = Vec::new();
            for result in db.exemplar_querier(r.range())?.select(groups)? {
                let result = result?;
                actual.push(Series {
                    labels: labels(result.labels()),
                    points: result
                        .exemplars()
                        .iter()
                        .map(|e| json!({"time": e.timestamp, "kind": "exemplar", "value": bits(e.value)}))
                        .collect(),
                    ..Default::default()
                });
            }
            let expected: Vec<Series> = r
                .series
                .iter()
                .map(|s| Series {
                    labels: s.labels.clone(),
                    points: s
                        .points
                        .iter()
                        .map(
                            |p| json!({"time": p["time"], "kind": "exemplar", "value": p["value"]}),
                        )
                        .collect(),
                    ..Default::default()
                })
                .collect();
            counts.points += actual.iter().map(|s| s.points.len()).sum::<usize>();
            assert_eq!(actual, expected, "{context}");
        }
        kind => panic!("unexpected record kind {kind}"),
    }
    counts.records += 1;
    Ok(())
}

fn run(mapped: bool) -> Result<Counts> {
    let records = records()?;
    let total = records.len();
    let mut counts = Counts::default();
    let mut by_source: BTreeMap<&str, Vec<&Record>> = BTreeMap::new();
    for r in &records {
        by_source.entry(r.source.as_str()).or_default().push(r);
    }
    for (source, records) in by_source {
        let (kind, name) = source.split_once('/').unwrap();
        match kind {
            "block" => {
                // The Go setup record supplies noncanonical tombstones in encoded order.
                let directory;
                let path = if name == "tombstones" {
                    directory = Directory::copy(&fixture("tombstone-order/input"));
                    let setup = &records[0];
                    assert_eq!(setup.kind, "setup");
                    let bytes = (0..setup.tombstones.len())
                        .step_by(2)
                        .map(|i| u8::from_str_radix(&setup.tombstones[i..i + 2], 16).unwrap())
                        .collect::<Vec<_>>();
                    fs::write(directory.0.join("tombstones"), bytes).unwrap();
                    counts.records += 1;
                    directory.0.clone()
                } else {
                    fixture("query")
                };
                let block = open_block(&path, mapped)?;
                for r in records.iter().filter(|r| r.kind != "setup") {
                    check!(block, select_series_with_hints, r, counts, block_chunks);
                }
            }
            "store" => {
                let paths: Vec<PathBuf> = match name {
                    "query" => vec![fixture("query")],
                    "mixed" => vec![fixture("query"), fixture("index-versions/v1")],
                    "merge" => ["1", "2", "3"]
                        .iter()
                        .map(|id| fixture(&format!("store-merge/0000000000000000000000000{id}")))
                        .collect(),
                    _ => panic!("unknown store {name}"),
                };
                let store = Store::from_blocks(
                    paths
                        .iter()
                        .map(|p| open_block(p, mapped))
                        .collect::<Result<_>>()?,
                )?;
                for r in records {
                    check!(store, select_with_hints, r, counts, store_chunks);
                }
            }
            "tsdb" => {
                let dir = Directory::database(name);
                let db = open_tsdb(&dir.0, options(), mapped)?;
                for r in records {
                    if matches!(r.kind.as_str(), "cost" | "head") {
                        check_tsdb_extras(&db, r, &mut counts)?;
                        continue;
                    }
                    check!(db, select_with_hints, r, counts, tsdb_chunks);
                }
            }
            "read-only" => {
                let dir = Directory::database(name);
                let db = open_read_only(&dir.0, mapped)?;
                for r in records {
                    check!(db, select_with_hints, r, counts, tsdb_chunks);
                }
            }
            "exemplars" => {
                let dir = Directory::copy(&fixture("exemplars/mixed"));
                let options = ReplayOptions {
                    max_exemplars: 512,
                    exemplar_out_of_order_window_ms: 100,
                    ..Default::default()
                };
                let db = open_tsdb(&dir.0, options, mapped)?;
                for r in records {
                    check_tsdb_extras(&db, r, &mut counts)?;
                }
            }
            _ => panic!("unknown source {source}"),
        }
    }
    assert_eq!(counts.records, total);
    Ok(counts)
}

#[test]
fn empty_and_reversed_ranges_match_go() -> Result<()> {
    let counts = run(false)?;
    assert_eq!(
        (counts.records, counts.series, counts.points, counts.chunks),
        (10225, 26438, 39281, 4704)
    );
    Ok(())
}

#[cfg(feature = "mmap")]
#[test]
fn mapped_empty_and_reversed_ranges_match_go() -> Result<()> {
    let counts = run(true)?;
    assert_eq!(
        (counts.records, counts.series, counts.points, counts.chunks),
        (10225, 26438, 39281, 4704)
    );
    Ok(())
}
