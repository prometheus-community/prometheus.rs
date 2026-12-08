//! Public block metadata, size and tombstone APIs compared with Go.
#[path = "support/zst.rs"]
mod zst;
use prometheus_tsdb::{Block, BlockMeta, Result, Sample, SampleValue, Tombstones};
use serde::Deserialize;
use std::path::Path;

#[derive(Deserialize)]
struct Expected {
    name: String,
    meta: BlockMeta,
    size: u64,
    index_size: u64,
    total: u64,
    stones: Option<Vec<Stone>>,
    flags: [bool; 3],
    series: Vec<Series>,
}
#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Stone {
    reference: u64,
    intervals: Vec<Interval>,
}
#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Interval {
    #[serde(rename = "Mint")]
    start: i64,
    #[serde(rename = "Maxt")]
    end: i64,
}
#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Series {
    name: String,
    points: Option<Vec<Vec<String>>>,
}
fn bits(v: f64) -> String {
    format!("{:016x}", v.to_bits())
}
fn point(sample: Sample<SampleValue>) -> Vec<String> {
    let mut p = vec![
        sample.timestamp.to_string(),
        sample.start_timestamp.unwrap_or(0).to_string(),
    ];
    match sample.value {
        SampleValue::Float(v) => p.extend(["1".into(), bits(v)]),
        SampleValue::Histogram(h) => p.extend([
            "2".into(),
            h.count.to_string(),
            bits(h.sum),
            h.schema.to_string(),
        ]),
        SampleValue::FloatHistogram(h) => {
            p.extend(["3".into(), bits(h.count), bits(h.sum), h.schema.to_string()])
        }
    }
    p
}
fn stones(t: &Tombstones) -> Vec<Stone> {
    t.iter()
        .map(|(reference, intervals)| {
            assert!(std::ptr::eq(intervals, t.get(reference)));
            Stone {
                reference: reference.get(),
                intervals: intervals
                    .iter()
                    .map(|i| Interval {
                        start: *i.start(),
                        end: *i.end(),
                    })
                    .collect(),
            }
        })
        .collect()
}
#[allow(unsafe_code)]
fn run(mapped: bool) -> Result<()> {
    let fixture: Vec<Expected> = serde_json::from_str(&zst::text(include_bytes!(
        "../../../testdata/tsdb/block-reader/expected.json.zst"
    )))?;
    assert_eq!(fixture.len(), 6);
    for expected in fixture {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../testdata/tsdb/block-reader")
            .join(&expected.name);
        #[cfg(feature = "mmap")]
        let block = if mapped {
            // SAFETY: Checked-in fixture files remain immutable throughout these reads.
            unsafe { Block::open_mmap(&path)? }
        } else {
            Block::open(&path)?
        };
        #[cfg(not(feature = "mmap"))]
        let block = {
            assert!(!mapped);
            Block::open(&path)?
        };
        assert_eq!(block.meta(), &expected.meta, "{} metadata", expected.name);
        assert_eq!(block.size(), expected.size, "{} size", expected.name);
        assert_eq!(block.index().size(), expected.index_size);
        let c = &block.meta().compaction;
        assert_eq!(
            [
                c.from_out_of_order(),
                c.from_stale_series(),
                c.from_selected_series()
            ],
            expected.flags
        );
        assert_eq!(block.tombstones().total(), expected.total);
        assert_eq!(
            stones(block.tombstones()),
            expected.stones.unwrap_or_default()
        );
        if path.join("tombstones").exists() {
            let bytes = std::fs::read(path.join("tombstones"))?;
            let standalone = Tombstones::from_bytes(&bytes)?;
            assert_eq!(stones(&standalone), stones(block.tombstones()));
        }
        let query = block.querier(i64::MIN..i64::MAX)?;
        let mut actual = Vec::new();
        for handle in query.select_series(&[])? {
            let handle = handle?;
            let name = handle
                .labels()
                .iter()
                .find(|l| l.name == "__name__")
                .unwrap()
                .value
                .to_owned();
            let values = handle
                .samples()?
                .map(|s| s.map(point))
                .collect::<Result<Vec<_>>>()?;
            actual.push(Series {
                name,
                points: if values.is_empty() {
                    None
                } else {
                    Some(values)
                },
            });
        }
        assert_eq!(actual, expected.series, "{} samples", expected.name);
        let missing = block.index().series().nth(1).unwrap()?.reference;
        assert!(block.tombstones().get(missing).is_empty());
    }
    Ok(())
}
#[test]
fn buffered_block_reader_matches_go() -> Result<()> {
    run(false)
}
#[cfg(feature = "mmap")]
#[test]
fn mapped_block_reader_matches_go() -> Result<()> {
    run(true)
}
