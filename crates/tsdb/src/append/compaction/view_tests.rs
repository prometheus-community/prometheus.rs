//! Lazy views against eager snapshots: for random commits, out-of-order
//! samples, rollbacks, compactions and m-mapping, every view reads exactly
//! what an eager snapshot taken at the same moment reads, whether it reads at
//! once, later, or only after the database closed.

use crate::{Db, DbOptions, Result, SampleValue, Tsdb};

const MINUTE: i64 = 60_000;

type Dump = Vec<(String, Vec<(i64, u64)>)>;

fn dump(db: &Tsdb) -> Result<Dump> {
    let query = db.querier(i64::MIN..i64::MAX)?;
    let mut out = Vec::new();
    for series in query.select(&[])? {
        let series = series?;
        let mut samples = Vec::new();
        for sample in series.samples()? {
            let sample = sample?;
            let SampleValue::Float(value) = sample.value else {
                panic!("float samples only");
            };
            samples.push((sample.timestamp, value.to_bits()));
        }
        out.push((format!("{:?}", series.labels()), samples));
    }
    Ok(out)
}

// The eager snapshot of the same moment, as a read-only view.
fn eager(db: &Db) -> Result<Dump> {
    let _gate = db.inner.epoch_gate_write()?;
    let head = db.inner.head.snapshot()?;
    let (store, float_encoding) = db.inner.store_and_encoding();
    let view = Tsdb {
        store,
        head,
        float_encoding,
        head_sharding: false,
        _graveyard: None,
        _lock: None,
    };
    drop(_gate);
    dump(&view)
}

// A small deterministic generator, so failures reproduce.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % bound
    }
}

#[test]
fn lazy_views_read_what_eager_snapshots_read() -> Result<()> {
    for seed in 1..=6u64 {
        let path =
            std::env::temp_dir().join(format!("tsdb-rs-lazy-views-{seed}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        let db = Db::open_with_options(
            &path,
            DbOptions {
                auto_compaction: false,
                out_of_order_time_window_ms: 90 * MINUTE,
                head_chunks_mmap_interval: None,
                ..Default::default()
            },
        )?;
        let mut random = Random(seed);
        let mut now = 0i64;
        // Views with the eager dump of their moment; some are read at once.
        let mut views: Vec<(Tsdb, Dump)> = Vec::new();
        for step in 0..400 {
            match random.below(20) {
                // Mostly scrapes of a changing set of series.
                0..=12 => {
                    let mut app = db.appender();
                    let series = 5 + random.below(20);
                    for i in 0..series {
                        let name = format!("s{i}");
                        app.append(
                            None,
                            &[("__name__", "m"), ("s", name.as_str())],
                            now,
                            (step * 31 + i) as f64,
                        )?;
                    }
                    if random.below(8) == 0 {
                        app.rollback()?;
                    } else {
                        app.commit()?;
                    }
                    now += MINUTE;
                }
                // Out-of-order samples inside the window.
                13..=14 => {
                    let mut app = db.appender();
                    for _ in 0..5 {
                        let i = random.below(25);
                        let name = format!("s{i}");
                        let t = now - 1 - random.below(60) as i64 * MINUTE;
                        let _ = app.append(
                            None,
                            &[("__name__", "m"), ("s", name.as_str())],
                            t,
                            -(step as f64),
                        );
                    }
                    app.commit()?;
                }
                // A view, read now or later.
                15..=16 => {
                    let expected = eager(&db)?;
                    let view = db.view()?;
                    if random.below(2) == 0 {
                        assert_eq!(
                            dump(&view)?,
                            expected,
                            "seed {seed} step {step}: fresh view"
                        );
                    }
                    views.push((view, expected));
                }
                // Drop a view.
                17 => {
                    if !views.is_empty() {
                        let at = random.below(views.len() as u64) as usize;
                        let (view, expected) = views.swap_remove(at);
                        assert_eq!(
                            dump(&view)?,
                            expected,
                            "seed {seed} step {step}: dropped view"
                        );
                    }
                }
                // Compaction truncates the head and m-maps out-of-order chunks.
                18 => db.compact()?,
                _ => {
                    db.mmap_head_chunks()?;
                }
            }
        }
        // Half the views are read only after the database closed.
        let late = views.split_off(views.len() / 2);
        for (view, expected) in &views {
            assert_eq!(&dump(view)?, expected, "seed {seed}: held view");
        }
        drop(db);
        for (view, expected) in &late {
            assert_eq!(&dump(view)?, expected, "seed {seed}: view after close");
        }
        drop((views, late));
        let _ = std::fs::remove_dir_all(&path);
    }
    Ok(())
}
