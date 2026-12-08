//! Matchers on the empty label name follow Go `PostingsForMatchers` in every
//! querier.
//!
//! Go indexes every series under the all-postings key `("", "")`. A lone
//! matcher with an empty name and value selects all postings, whatever its
//! type; combined with other matchers it fails with "unexpected all postings"
//! unless an earlier matcher already selected nothing. Other matchers on the
//! empty name see every series with the empty value.
//!
//! The expectations were produced by Go `tsdb.DB` on the same data (two series
//! scraped every minute over 0-4h, the first 2h compacted into one block):
//! `NewBlockQuerier` on the block and on `RangeHead`, `DB.Querier`,
//! `DB.ChunkQuerier`, `LabelNames` and `LabelValues("s")`. That run used
//! Prometheus v0.314.0, whose `PostingsForMatchers`, `postingsForMatcher`
//! and `inversePostingsForMatcher` are identical to commit
//! bd517f6636ce1b6263dada9dfecb3fe92c84d96f.

use prometheus_tsdb::{
    Db, DbOptions, HeadChunkQuerier, LabelHints, Matcher, Querier, Result, Tsdb, TsdbSelect,
};
use std::path::PathBuf;

const HOUR: i64 = 3_600_000;
const RANGE: std::ops::Range<i64> = 0..4 * HOUR;

/// Go's result for one matcher list.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Want {
    /// Both series.
    All,
    /// Only `s="a"`.
    A,
    /// No series.
    Nothing,
    /// "unexpected all postings".
    Fail,
}
use Want::*;

/// Outcome of one query, comparable with [`Want`].
#[derive(Debug, PartialEq)]
enum Got<T> {
    Ok(T),
    Fail,
}

fn got<T>(result: Result<T>) -> Got<T> {
    match result {
        Ok(value) => Got::Ok(value),
        Err(error) => {
            assert!(
                error.to_string().contains("unexpected all postings"),
                "unexpected error: {error}"
            );
            Got::Fail
        }
    }
}

fn eq(name: &str, value: &str) -> Matcher {
    Matcher::equal(name, value)
}
fn ne(name: &str, value: &str) -> Matcher {
    Matcher::not_equal(name, value)
}
fn re(name: &str, pattern: &str) -> Matcher {
    Matcher::regex(name, pattern).unwrap()
}
fn nre(name: &str, pattern: &str) -> Matcher {
    Matcher::not_regex(name, pattern).unwrap()
}

fn cases() -> Vec<(Vec<Matcher>, Want)> {
    vec![
        (vec![eq("", "")], All),
        (vec![ne("", "")], All),
        (vec![re("", "")], All),
        (vec![nre("", "")], All),
        (vec![re("", ".+")], All),
        (vec![nre("", ".+")], Nothing),
        (vec![re("", ".*")], All),
        (vec![nre("", ".*")], Nothing),
        (vec![eq("", "x")], Nothing),
        (vec![ne("", "x")], All),
        (vec![re("", "x|")], All),
        (vec![re("", "x")], Nothing),
        (vec![nre("", "x")], All),
        (vec![eq("s", "a"), eq("", "")], Fail),
        (vec![eq("s", "a"), ne("", "")], Fail),
        (vec![ne("s", "a"), eq("", "")], Fail),
        // An earlier intersecting matcher selecting nothing returns first.
        (vec![eq("s", "zzz"), eq("", "")], Nothing),
        (vec![eq("", ""), eq("s", "zzz")], Nothing),
        (vec![eq("", "x"), eq("", "")], Nothing),
        (vec![eq("s", "a"), eq("", "x")], Nothing),
        (vec![eq("s", "a"), ne("", "x")], A),
        (vec![eq("s", "a"), re("", ".+")], A),
        (vec![eq("s", "a"), nre("", ".+")], Nothing),
        (vec![eq("s", "a"), re("", "x|")], A),
    ]
}

/// Selected series and samples per source, from a per-series sample count.
fn counts(want: Want, samples_per_series: usize) -> Got<(usize, usize)> {
    match want {
        All => Got::Ok((2, 2 * samples_per_series)),
        A => Got::Ok((1, samples_per_series)),
        Nothing => Got::Ok((0, 0)),
        Fail => Got::Fail,
    }
}

fn names(want: Want) -> Got<Vec<&'static str>> {
    match want {
        All | A => Got::Ok(vec!["__name__", "s"]),
        Nothing => Got::Ok(vec![]),
        Fail => Got::Fail,
    }
}

fn values(want: Want) -> Got<Vec<&'static str>> {
    match want {
        All => Got::Ok(vec!["a", "b"]),
        A => Got::Ok(vec!["a"]),
        Nothing => Got::Ok(vec![]),
        Fail => Got::Fail,
    }
}

struct Fixture {
    path: PathBuf,
    tsdb: Tsdb,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Two series scraped every minute over 0-4h; 0-2h is compacted into a block.
fn fixture(name: &str) -> Result<Fixture> {
    fixture_with(name, &["a", "b"])
}

/// One series per value of `s`, scraped every minute over 0-4h; 0-2h is
/// compacted into a block.
fn fixture_with(name: &str, series: &[&str]) -> Result<Fixture> {
    let path =
        std::env::temp_dir().join(format!("tsdb-rs-empty-name-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let db = Db::open_with_options(
        &path,
        DbOptions {
            auto_compaction: false,
            ..Default::default()
        },
    )?;
    let mut t = 0;
    while t < 4 * HOUR {
        let mut app = db.appender();
        for &s in series {
            app.append(None, &[("__name__", "m"), ("s", s)], t, t as f64)?;
        }
        app.commit()?;
        t += 60_000;
    }
    db.compact()?;
    drop(db);
    let tsdb = Tsdb::open(&path)?;
    assert_eq!(tsdb.store().blocks().len(), 1);
    Ok(Fixture { path, tsdb })
}

fn block_counts(query: &Querier<'_>, matchers: &[Matcher]) -> Result<(usize, usize)> {
    let (mut series, mut samples) = (0, 0);
    for selected in query.select(matchers)? {
        let selected = selected?;
        series += 1;
        for sample in query.samples(selected.reference)? {
            sample?;
            samples += 1;
        }
    }
    Ok((series, samples))
}

fn tsdb_counts(select: Result<TsdbSelect<'_>>) -> Result<(usize, usize)> {
    let (mut series, mut samples) = (0, 0);
    for selected in select? {
        let selected = selected?;
        series += 1;
        for sample in selected.samples()? {
            sample?;
            samples += 1;
        }
    }
    Ok((series, samples))
}

fn head_chunk_series(
    query: &HeadChunkQuerier<'_>,
    matchers: &[Matcher],
) -> Result<Vec<Vec<(String, String)>>> {
    let mut series = Vec::new();
    for selected in query.select(matchers)? {
        let selected = selected?;
        series.push(
            selected
                .labels()
                .map(|l| (l.name.to_owned(), l.value.to_owned()))
                .collect(),
        );
    }
    Ok(series)
}

fn tsdb_series_labels(select: Result<TsdbSelect<'_>>) -> Result<Vec<Vec<(String, String)>>> {
    let mut series = Vec::new();
    for selected in select? {
        let selected = selected?;
        series.push(
            selected
                .labels()
                .iter()
                .map(|l| (l.name.to_owned(), l.value.to_owned()))
                .collect(),
        );
    }
    Ok(series)
}

#[test]
fn block_querier_follows_go() -> Result<()> {
    let fixture = fixture("block")?;
    let block = &fixture.tsdb.store().blocks()[0];
    let query = block.querier(RANGE)?;
    for (matchers, want) in cases() {
        assert_eq!(
            got(block_counts(&query, &matchers)),
            counts(want, 120),
            "{matchers:?}"
        );
        assert_eq!(
            got(query.label_names(&matchers)),
            names(want),
            "{matchers:?}"
        );
        assert_eq!(
            got(query.label_values("s", &matchers)),
            values(want),
            "{matchers:?}"
        );
        let postings = block
            .index()
            .postings_for_matchers(&matchers)
            .and_then(|postings| postings.collect::<Result<Vec<_>>>())
            .map(|postings| postings.len());
        assert_eq!(
            got(postings),
            counts(want, 0).map(|(n, _)| n),
            "{matchers:?}"
        );
    }
    Ok(())
}

#[test]
fn store_querier_follows_go() -> Result<()> {
    let fixture = fixture("store")?;
    let query = fixture.tsdb.store().querier(RANGE)?;
    for (matchers, want) in cases() {
        let selected = query.select(&matchers).and_then(|select| {
            let mut counts = (0, 0);
            for series in select {
                counts.0 += 1;
                counts.1 += series?.samples()?.count();
            }
            Ok(counts)
        });
        assert_eq!(got(selected), counts(want, 120), "{matchers:?}");
        assert_eq!(
            got(query.label_names(&matchers)),
            names(want),
            "{matchers:?}"
        );
        assert_eq!(
            got(query.label_values("s", &matchers)),
            values(want),
            "{matchers:?}"
        );
    }
    Ok(())
}

#[test]
fn head_querier_follows_go() -> Result<()> {
    let fixture = fixture("head")?;
    let query = fixture.tsdb.head_reader().querier(RANGE)?;
    for (matchers, want) in cases() {
        assert_eq!(
            got(tsdb_counts(query.select(&matchers))),
            counts(want, 120),
            "{matchers:?}"
        );
        assert_eq!(
            got(query.label_names(&matchers)),
            names(want),
            "{matchers:?}"
        );
        assert_eq!(
            got(query.label_values("s", &matchers)),
            values(want),
            "{matchers:?}"
        );
    }
    Ok(())
}

#[test]
fn head_chunk_querier_follows_go() -> Result<()> {
    let fixture = fixture("head-chunks")?;
    let chunk_query = fixture.tsdb.head_reader().chunk_querier(RANGE)?;
    let head_query = fixture.tsdb.head_reader().querier(RANGE)?;
    let tsdb_query = fixture.tsdb.querier(RANGE)?;
    for (matchers, want) in cases() {
        let chunk_got = got(head_chunk_series(&chunk_query, &matchers));
        let head_got = got(tsdb_series_labels(head_query.select(&matchers)));
        let tsdb_got = got(tsdb_series_labels(tsdb_query.select(&matchers)));
        assert_eq!(chunk_got, head_got, "{matchers:?}");
        assert_eq!(chunk_got, tsdb_got, "{matchers:?}");
        assert_eq!(
            chunk_got.map(|series| series.len()),
            counts(want, 0).map(|(n, _)| n),
            "{matchers:?}"
        );
    }
    Ok(())
}

#[test]
fn head_index_follows_go() -> Result<()> {
    let fixture = fixture("head-index")?;
    let index = fixture.tsdb.head_reader().index();
    for (matchers, want) in cases() {
        let postings = index
            .postings_for_matchers(&matchers)
            .and_then(|postings| postings.collect::<Result<Vec<_>>>())
            .map(|postings| postings.len());
        assert_eq!(
            got(postings),
            counts(want, 0).map(|(n, _)| n),
            "{matchers:?}"
        );
        assert_eq!(
            got(index.label_names_with_matchers(&matchers)),
            names(want),
            "{matchers:?}"
        );
        // Limit 2 without smallest values takes the early-stop scan; it
        // still sees both values.
        for (limit, limit_smallest) in [(0, true), (1, true), (2, false)] {
            let hints = LabelHints {
                limit,
                limit_smallest,
            };
            let mut expected = values(want);
            if let Got::Ok(values) = &mut expected {
                values.truncate(if limit == 0 { usize::MAX } else { limit });
            }
            assert_eq!(
                got(index.label_values_with_matchers("s", &matchers, hints)),
                expected,
                "{matchers:?} limit {limit}"
            );
        }
    }
    Ok(())
}

#[test]
fn tsdb_querier_follows_go() -> Result<()> {
    let fixture = fixture("tsdb")?;
    let query = fixture.tsdb.querier(RANGE)?;
    for (matchers, want) in cases() {
        assert_eq!(
            got(tsdb_counts(query.select(&matchers))),
            counts(want, 240),
            "{matchers:?}"
        );
        assert_eq!(
            got(query.label_names(&matchers)),
            names(want),
            "{matchers:?}"
        );
        assert_eq!(
            got(query.label_values("s", &matchers)),
            values(want),
            "{matchers:?}"
        );
    }
    Ok(())
}

/// Go `labelValuesWithMatchers` filters the requested label's values first
/// and resolves postings only when values remain and another label is
/// matched, so none of these lists reaches the all-postings error.
///
/// Expectations follow that function in v0.314.0 (identical in bd517f66) on a
/// single series `s="a"`: the block index and the head both hold the value ""
/// for the name "".
fn values_before_postings() -> Vec<(&'static str, Vec<Matcher>, Vec<&'static str>)> {
    vec![
        // No value of `s` remains after `s!="a"`.
        ("s", vec![ne("s", "a"), eq("", "")], vec![]),
        // The requested label is missing: no candidate values.
        ("missing", vec![eq("s", "a"), eq("", "")], vec![]),
        // Every matcher targets the requested name "".
        ("", vec![eq("", ""), re("", "x|")], vec![""]),
    ]
}

#[test]
fn label_values_filter_before_postings() -> Result<()> {
    let fixture = fixture_with("values", &["a"])?;
    let tsdb = &fixture.tsdb;
    let block = tsdb.store().blocks()[0].querier(RANGE)?;
    let store = tsdb.store().querier(RANGE)?;
    let head = tsdb.head_reader().querier(RANGE)?;
    let index = tsdb.head_reader().index();
    let querier = tsdb.querier(RANGE)?;
    let mut mismatches = Vec::new();
    for (name, matchers, want) in values_before_postings() {
        let want = Got::Ok(want);
        for (source, result) in [
            ("block", block.label_values(name, &matchers)),
            ("store", store.label_values(name, &matchers)),
            ("head", head.label_values(name, &matchers)),
            (
                "head index",
                index.label_values_with_matchers(name, &matchers, LabelHints::default()),
            ),
            ("tsdb", querier.label_values(name, &matchers)),
        ] {
            let result = got(result);
            if result != want {
                mismatches.push(format!("{source} {name:?} {matchers:?}: {result:?}"));
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

impl<T> Got<T> {
    fn map<U>(self, f: impl FnOnce(T) -> U) -> Got<U> {
        match self {
            Got::Ok(value) => Got::Ok(f(value)),
            Got::Fail => Got::Fail,
        }
    }
}
