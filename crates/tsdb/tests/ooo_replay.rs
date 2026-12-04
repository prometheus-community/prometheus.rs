//! Direct Go oracle for capped out-of-order replay and scalar chunk presence.
use prometheus_tsdb::{ReplayOptions, Result, SampleValue, Tsdb};
use serde::Deserialize;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

#[derive(Debug, Deserialize, PartialEq)]
struct Series {
    name: String,
    times: Vec<i64>,
    values: Vec<String>,
}
#[derive(Debug, Deserialize)]
struct Case {
    #[serde(default)]
    seeks: Vec<i64>,
    cap: u8,
    start: i64,
    end: i64,
    series: Vec<Series>,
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
            "tsdb-ooo-{}-{}",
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
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn check(open: impl Fn(&Path, ReplayOptions) -> Result<Tsdb>) -> Result<()> {
    let cases: Vec<Case> = serde_json::from_str(include_str!(
        "../../../testdata/tsdb/ooo-replay/expected.json"
    ))?;
    assert_eq!(cases.len(), 819);
    for cap in [1, 2, 3, 4, 5, 32, 255] {
        let dir = Directory::copy(&fixture("ooo-replay/database"));
        let db = open(
            &dir.0,
            ReplayOptions {
                out_of_order_cap_max: cap,
                ..Default::default()
            },
        )?;
        for case in cases.iter().filter(|c| c.cap == cap) {
            let mut actual = Vec::new();
            for selected in db.querier(case.start..case.end)?.select(&[])? {
                let selected = selected?;
                let name = selected
                    .labels()
                    .iter()
                    .find(|label| label.name == "__name__")
                    .unwrap()
                    .value
                    .to_owned();
                let mut series = Series {
                    name,
                    times: Vec::new(),
                    values: Vec::new(),
                };
                let mut samples = selected.samples()?;
                let mut add = |sample: prometheus_tsdb::Sample<SampleValue>| {
                    series.times.push(sample.timestamp);
                    series.values.push(match sample.value {
                        SampleValue::Float(value) => value.to_string(),
                        _ => "histogram".to_owned(),
                    });
                };
                for &target in &case.seeks {
                    let Some(sample) = samples.seek(target) else {
                        break;
                    };
                    add(sample?);
                }
                for sample in samples {
                    add(sample?);
                }

                actual.push(series);
            }
            assert_eq!(
                actual, case.series,
                "cap={cap} range={}..{} seeks={:?}",
                case.start, case.end, case.seeks
            );
        }
    }
    Ok(())
}
#[test]
fn buffered_ooo_queries_match_go() -> Result<()> {
    check(|path, options| Tsdb::open_with_options(path, options))
}
#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn mapped_ooo_queries_match_go() -> Result<()> {
    // Private fixture copies remain immutable throughout each database lifetime.
    check(|path, options| unsafe { Tsdb::open_mmap_with_options(path, options) })
}
#[test]
fn zero_chunk_cap_is_rejected() {
    let dir = Directory::copy(&fixture("ooo-replay/database"));
    let error = Tsdb::open_with_options(
        &dir.0,
        ReplayOptions {
            out_of_order_cap_max: 0,
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(matches!(
        error.kind(),
        prometheus_tsdb::ErrorKind::InvalidData("out-of-order chunk cap must be nonzero")
    ));
}
