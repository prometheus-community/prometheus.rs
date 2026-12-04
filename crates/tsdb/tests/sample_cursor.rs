//! The reusing sample cursor yields exactly what sample iteration yields.

use prometheus_tsdb::{
    FloatHistogram, Histogram, Result, Sample, SampleValue, Tsdb, TsdbSamples, ValueType,
};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

struct Directory(PathBuf);
impl Directory {
    fn copy(source: &Path) -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tsdb-sample-cursor-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        let result = Self(path);
        fn copy(a: &Path, b: &Path) -> Result<()> {
            for entry in fs::read_dir(a)? {
                let entry = entry?;
                let target = b.join(entry.file_name());
                if entry.file_type()?.is_dir() {
                    fs::create_dir(&target)?;
                    copy(&entry.path(), &target)?;
                } else {
                    fs::copy(entry.path(), target)?;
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

// Rebuild owned samples from the cursor, reusing one buffer of each kind.
fn through_cursor(
    mut samples: TsdbSamples<'_>,
    histogram: &mut Histogram,
    float_histogram: &mut FloatHistogram,
) -> Vec<Result<Sample<SampleValue>>> {
    let mut out = Vec::new();
    while let Some(kind) = samples.advance() {
        let kind = match kind {
            Ok(kind) => kind,
            Err(error) => {
                out.push(Err(error));
                break;
            }
        };
        let value = match kind {
            ValueType::Float => {
                assert!(samples.read_histogram(histogram).is_err());
                SampleValue::Float(samples.float().expect("float value"))
            }
            ValueType::Histogram => {
                assert_eq!(samples.float(), None);
                if let Err(error) = samples.read_histogram(histogram) {
                    out.push(Err(error));
                    break;
                }
                SampleValue::Histogram(Box::new(histogram.clone()))
            }
            ValueType::FloatHistogram => {
                if let Err(error) = samples.read_float_histogram(float_histogram) {
                    out.push(Err(error));
                    break;
                }
                SampleValue::FloatHistogram(Box::new(float_histogram.clone()))
            }
        };
        out.push(Ok(Sample {
            timestamp: samples.timestamp().expect("positioned"),
            start_timestamp: samples.start_timestamp(),
            value,
        }));
    }
    assert!(samples.advance().is_none(), "cursor stays exhausted");
    out
}

fn same(a: &[Result<Sample<SampleValue>>], b: &[Result<Sample<SampleValue>>]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|pair| match pair {
            (Ok(x), Ok(y)) => {
                x.timestamp == y.timestamp
                    && x.start_timestamp == y.start_timestamp
                    && match (&x.value, &y.value) {
                        // Stale markers are NaN; compare floats by bits.
                        (SampleValue::Float(p), SampleValue::Float(q)) => {
                            p.to_bits() == q.to_bits()
                        }
                        (p, q) => format!("{p:?}") == format!("{q:?}"),
                    }
            }
            (Err(x), Err(y)) => x.to_string() == y.to_string(),
            _ => false,
        })
}

#[test]
fn cursor_reads_match_sample_iteration() -> Result<()> {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb");
    let mut histogram = Histogram::default();
    let mut float_histogram = FloatHistogram::default();
    let mut checked = 0;
    for root in [
        "source-merge/input",
        "histogram-projection/persisted",
        "histogram-projection/wal",
        "histogram-projection/ooo",
        "tsdb/st",
        "tsdb/semantic",
        "tsdb/counter-hints",
        "tsdb/discovery",
    ] {
        let directory = Directory::copy(&fixtures.join(root))?;
        let db = Tsdb::open(&directory.0)?;
        let querier = db.querier(i64::MIN..i64::MAX)?;
        for series in querier.select(&[])? {
            let series = series?;
            for float in [false, true] {
                let open = || {
                    if float {
                        series.float_histogram_samples()
                    } else {
                        series.samples()
                    }
                };
                let expected: Vec<_> = open()?.collect();
                let actual = through_cursor(open()?, &mut histogram, &mut float_histogram);
                assert!(
                    same(&expected, &actual),
                    "{root} {:?} float={float}",
                    series.labels()
                );
                checked += expected.len();
            }
        }
    }
    assert!(checked > 0);
    Ok(())
}
