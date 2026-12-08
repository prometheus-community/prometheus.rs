//! Combined head label discovery from direct Go index calls.
use prometheus_tsdb::{FloatChunkEncoding, LabelHints, Matcher, ReplayOptions, Result, Tsdb};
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
    input: String,
    st: bool,
    range: i64,
    target: u16,
    encoding: u8,
    cap: u8,
    windows: Vec<Window>,
}
#[derive(Deserialize)]
struct Window {
    range: [i64; 2],
    discovery: Vec<Discovery>,
}
#[derive(Deserialize)]
struct Discovery {
    matchers: Vec<[String; 3]>,
    limit: usize,
    names: Vec<String>,
    values: BTreeMap<String, Vec<String>>,
    sorted: BTreeMap<String, Vec<String>>,
}
struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-head-discovery-{}-{}",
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
fn run(mapped: bool) -> Result<()> {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/head-discovery/expected.jsonl.zst")[..],
    )
    .unwrap();
    let mut counts = [0usize; 4];
    let mut differences = 0;
    for line in BufReader::new(decoder).lines() {
        let c: Case = serde_json::from_str(&line?)?;
        let directory = Directory::copy(
            &Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testdata/tsdb")
                .join(&c.input),
        )?;
        let options = ReplayOptions {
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

        let base = db.head_reader().index();
        // Reversed windows are accepted, as in Go; see the empty-range oracle.
        base.with_range(std::ops::Range { start: 2, end: 1 })?;
        for window in &c.windows {
            let r = base.with_range(window.range[0]..window.range[1])?;
            for d in &window.discovery {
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
                    "{} {:?} names {:?}",
                    c.input,
                    window.range,
                    d.matchers
                );
                for (name, values) in &d.values {
                    let hints = LabelHints {
                        limit: d.limit,
                        ..Default::default()
                    };
                    assert_eq!(
                        r.combined_label_values_with_matchers(name, &matchers, hints)?,
                        *values,
                        "{} {:?} combined {name} {:?} limit {}",
                        c.input,
                        window.range,
                        d.matchers,
                        d.limit
                    );
                    assert_eq!(
                        r.label_values_with_matchers(name, &matchers, hints)?,
                        d.sorted[name],
                        "{} {:?} sorted {name}",
                        c.input,
                        window.range
                    );
                    differences += usize::from(*values != d.sorted[name]);
                    if d.matchers.is_empty() && d.limit == 0 {
                        assert_eq!(r.combined_label_values(name), *values);
                        assert_eq!(r.label_values(name), d.sorted[name]);
                        assert_eq!(r.label_names(), d.names);
                    }
                    counts[3] += 1;
                }
                counts[2] += 1;
            }
            counts[1] += 1;
        }
        for name in ["__name__", "", "absent"] {
            // Go's mint = MaxInt64 is after every head, so the gate is closed.
            let empty = base.with_range(i64::MAX..i64::MAX)?;
            assert!(empty.combined_label_values(name).is_empty());
            assert!(
                empty
                    .combined_label_values_with_matchers(name, &[], LabelHints::default())?
                    .is_empty()
            );
            assert_eq!(
                base.combined_label_values(name),
                base.with_range(i64::MIN..i64::MAX)?
                    .combined_label_values(name)
            );
        }
        counts[0] += 1;
    }
    assert_eq!(counts, [62, 934, 50_436, 358_344]);
    assert_eq!(differences, 2_790);
    eprintln!(
        "configurations/windows/discovery/value comparisons {counts:?}; combined/sorted differences {differences}"
    );
    Ok(())
}
#[test]
fn buffered_combined_head_discovery_matches_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_combined_head_discovery_matches_go() -> Result<()> {
    run(true)
}

#[test]
fn matched_head_discovery_reads_postings_or_selected_series() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "tsdb-rs-head-matched-discovery-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    let db = prometheus_tsdb::Db::open_with_options(
        &path,
        prometheus_tsdb::DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let mut app = db.appender();
    let mut instances = Vec::new();
    for i in 0..300 {
        let instance = format!("i{i}");
        let job = if i == 7 { "rare" } else { "common" };
        app.append(
            None,
            &[
                ("__name__", "m"),
                ("instance", instance.as_str()),
                ("job", job),
            ],
            1,
            1.0,
        )?;
        if i != 7 {
            instances.push(instance);
        }
    }
    app.commit()?;
    instances.sort();
    let view = db.view()?;
    let index = view.head_reader().index();
    let rare = [Matcher::equal("job", "rare")];
    let common = [Matcher::equal("job", "common")];
    // One matched series among 300 values reads that series' value.
    assert_eq!(
        index.label_values_with_matchers("instance", &rare, LabelHints::default())?,
        ["i7"]
    );
    // Many matched series intersect each value's postings, in value order.
    let all = index.label_values_with_matchers("instance", &common, LabelHints::default())?;
    assert_eq!(all, instances);
    let limited = LabelHints {
        limit: 5,
        limit_smallest: true,
    };
    assert_eq!(
        index.label_values_with_matchers("instance", &common, limited)?,
        instances[..5]
    );
    let any = LabelHints {
        limit: 2,
        limit_smallest: false,
    };
    let some = index.label_values_with_matchers("instance", &common, any)?;
    assert_eq!(some.len(), 2);
    assert!(
        some.iter()
            .all(|value| instances.iter().any(|i| i == value))
    );
    assert!(
        index
            .label_values_with_matchers("instance", &[Matcher::equal("job", "none")], any)?
            .is_empty()
    );
    assert_eq!(
        index.label_names_with_matchers(&rare)?,
        ["__name__", "instance", "job"]
    );
    assert!(
        index
            .label_names_with_matchers(&[Matcher::equal("job", "none")])?
            .is_empty()
    );
    assert_eq!(
        index.label_names_with_matchers(&[])?,
        ["__name__", "instance", "job"]
    );
    drop(view);
    drop(db);
    let _ = fs::remove_dir_all(&path);
    Ok(())
}
