//! Public postings combinators and matcher postings against direct Go results.

use prometheus_tsdb::ErrorKind;
use std::path::{Path, PathBuf};

use prometheus_tsdb::{
    Block, EmptyPostings, ErrorPostings, HeadSeriesRef, ListPostings, Matcher, Result,
    SeekPostings, SeriesRef, Tsdb, expand_postings, intersect, merge, without,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct Fixture {
    combinators: Vec<CombinatorCase>,
    sources: Vec<Source>,
}

#[derive(Debug, Deserialize)]
struct Expr {
    k: String,
    #[serde(default)]
    refs: Vec<u64>,
    #[serde(default)]
    args: Vec<Expr>,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Op {
    seek: bool,
    t: u64,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Outcome {
    values: Vec<u64>,
    err: bool,
}

#[derive(Debug, Deserialize)]
struct CombinatorCase {
    expr: Expr,
    ops: Vec<Op>,
    run: Outcome,
    expand: Outcome,
    fused: Outcome,
    fused_expand: Outcome,
}

#[derive(Debug, Deserialize)]
struct MatcherCase {
    matchers: Vec<[String; 3]>,
    ops: Option<Vec<Op>>,
    run: Option<Outcome>,
    expand: Option<Outcome>,
    error: String,
}

#[derive(Deserialize)]
struct Source {
    kind: String,
    path: String,
    cases: Vec<MatcherCase>,
}

fn fixture() -> Fixture {
    let decoder = ruzstd::decoding::StreamingDecoder::new(
        &include_bytes!("../../../testdata/tsdb/postings-api/expected.json.zst")[..],
    )
    .unwrap();
    serde_json::from_reader(decoder).unwrap()
}

fn path(relative: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../testdata/tsdb")
        .join(relative)
}

/// Fails on the advance after its list, like the generator's `lazyErr`.
struct LazyError {
    refs: Vec<u64>,
    position: usize,
    failed: bool,
}

impl SeekPostings for LazyError {
    type Ref = u64;
    fn next_ref(&mut self) -> Option<Result<u64>> {
        if self.failed {
            return None;
        }
        if let Some(&reference) = self.refs.get(self.position) {
            self.position += 1;
            return Some(Ok(reference));
        }
        self.failed = true;
        Some(Err(ErrorKind::InvalidData("lazy failure").into()))
    }
    fn seek_ref(&mut self, target: u64) -> Option<Result<u64>> {
        while self.refs.get(self.position).is_some_and(|&r| r < target) {
            self.position += 1;
        }
        self.next_ref()
    }
}

type Dynamic = Box<dyn SeekPostings<Ref = u64>>;

fn build(expr: &Expr) -> Dynamic {
    let args = || expr.args.iter().map(build).collect::<Vec<_>>();
    match expr.k.as_str() {
        "list" => Box::new(ListPostings::new(expr.refs.clone())),
        "empty" => Box::new(EmptyPostings::new()),
        "err" => Box::new(ErrorPostings::new(
            ErrorKind::InvalidData("eager failure").into(),
        )),
        "lazy" => Box::new(LazyError {
            refs: expr.refs.clone(),
            position: 0,
            failed: false,
        }),
        "intersect" => Box::new(intersect(args()).unwrap()),
        "merge" => Box::new(merge(args()).unwrap()),
        "without" => {
            let mut args = args().into_iter();
            Box::new(without(args.next().unwrap(), args.next().unwrap()))
        }
        other => panic!("unknown expression {other}"),
    }
}

/// Replays Go `Next`/`Seek` calls: Go's `Seek` keeps a satisfying current item.
fn run<P: SeekPostings>(
    mut postings: P,
    ops: &[Op],
    raw: impl Fn(P::Ref) -> u64,
    from: impl Fn(u64) -> P::Ref,
) -> Outcome {
    let mut current = None;
    let mut values = Vec::new();
    for op in ops {
        let item = if op.seek {
            match current {
                Some(current) if raw(current) >= op.t => Some(Ok(current)),
                _ => postings.seek_ref(from(op.t)),
            }
        } else {
            postings.next_ref()
        };
        match item {
            Some(Ok(reference)) => {
                current = Some(reference);
                values.push(raw(reference));
            }
            Some(Err(_)) => return Outcome { values, err: true },
            None => break,
        }
    }
    let err = postings.take_error().is_some();
    Outcome { values, err }
}

fn expand<P: SeekPostings>(mut postings: P, raw: impl Fn(P::Ref) -> u64) -> Outcome {
    let mut values = Vec::new();
    let err = loop {
        match postings.next_ref() {
            Some(Ok(reference)) => values.push(raw(reference)),
            Some(Err(_)) => break true,
            None => break postings.take_error().is_some(),
        }
    };
    Outcome { values, err }
}

#[test]
fn combinators_match_go_next_seek_and_error_semantics() {
    let fixture = fixture();
    assert_eq!(fixture.combinators.len(), 4013);
    let mut stale = 0;
    for (i, case) in fixture.combinators.iter().enumerate() {
        let actual = run(build(&case.expr), &case.ops, |r| r, |r| r);
        assert_eq!(actual, case.fused, "case {i}: {case:?}");
        if case.run != case.fused {
            // Go's Without.Seek re-seeks ended inputs, which answer from stale state.
            assert_eq!(case.run.values, case.fused.values, "case {i}");
            assert!(case.run.err && !case.fused.err, "case {i}");
            stale += 1;
        }
        let actual = expand(build(&case.expr), |r| r);
        assert_eq!(actual, case.fused_expand, "case {i} expand: {case:?}");
        if case.expand != case.fused_expand {
            assert_eq!(case.expand.values, case.fused_expand.values, "case {i}");
            assert!(case.expand.err && !case.fused_expand.err, "case {i}");
            stale += 1;
        }
        match expand_postings(build(&case.expr)) {
            Ok(values) => assert!(!actual.err && values == actual.values, "case {i}"),
            Err(_) => assert!(actual.err, "case {i}"),
        }
    }
    assert_eq!(stale, 5);
}

fn matchers(case: &MatcherCase) -> Vec<Matcher> {
    case.matchers
        .iter()
        .map(|[kind, name, value]| match kind.as_str() {
            "eq" => Matcher::equal(name, value),
            "ne" => Matcher::not_equal(name, value),
            "re" => Matcher::regex(name, value).unwrap(),
            "nre" => Matcher::not_regex(name, value).unwrap(),
            other => panic!("unknown matcher {other}"),
        })
        .collect()
}

fn check_matcher_cases<'a, R, P>(
    label: &str,
    cases: &[MatcherCase],
    select: impl Fn(&[Matcher]) -> Result<P>,
    raw: impl Fn(R) -> u64 + Copy,
    from: impl Fn(u64) -> R + Copy,
) -> usize
where
    R: Copy + Ord + 'a,
    P: SeekPostings<Ref = R> + Iterator<Item = Result<R>>,
{
    for case in cases {
        let matchers = matchers(case);
        match select(&matchers) {
            Err(error) => {
                assert!(!case.error.is_empty(), "{label} {case:?}: {error}");
                assert!(
                    error.to_string().contains(&case.error),
                    "{label} {case:?}: {error}"
                );
            }
            Ok(postings) => {
                assert!(case.error.is_empty(), "{label} {case:?}");
                let actual = expand(postings, raw);
                assert_eq!(&actual, case.expand.as_ref().unwrap(), "{label} {case:?}");
                let postings = select(&matchers).unwrap();
                let ops = case.ops.as_ref().unwrap();
                let actual = run(postings, ops, raw, from);
                assert_eq!(&actual, case.run.as_ref().unwrap(), "{label} {case:?}");
                let collected: Vec<_> = select(&matchers)
                    .unwrap()
                    .map(|r| r.map(raw))
                    .collect::<Result<_>>()
                    .unwrap();
                assert_eq!(collected, case.expand.as_ref().unwrap().values);
            }
        }
    }
    cases.len()
}

fn check_block(block: &Block, source: &Source) -> usize {
    check_matcher_cases(
        &source.path,
        &source.cases,
        |matchers| block.index().postings_for_matchers(matchers),
        SeriesRef::get,
        SeriesRef::from_raw,
    )
}

struct TempCopy(PathBuf);

impl TempCopy {
    fn new(source: &Path) -> Self {
        let target = std::env::temp_dir().join(format!(
            "postings-api-{}-{}",
            std::process::id(),
            source.file_name().unwrap().to_string_lossy()
        ));
        let _ = std::fs::remove_dir_all(&target);
        copy(source, &target);
        Self(target)
    }
}

impl Drop for TempCopy {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[test]
fn postings_for_matchers_match_go_for_blocks_and_head() {
    let fixture = fixture();
    let mut counts = (0, 0);
    for source in &fixture.sources {
        match source.kind.as_str() {
            "block" => {
                let block = Block::open(path(&source.path)).unwrap();
                counts.0 += check_block(&block, source);
            }
            "head" => {
                let copy = TempCopy::new(&path(&source.path));
                let db = Tsdb::open(&copy.0).unwrap();
                let reader = db.head_reader().index();
                counts.1 += check_matcher_cases(
                    &source.path,
                    &source.cases,
                    |matchers| reader.postings_for_matchers(matchers),
                    HeadSeriesRef::get,
                    HeadSeriesRef::from_raw,
                );
            }
            other => panic!("unknown source {other}"),
        }
    }
    assert_eq!(counts, (3912, 1020));
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn postings_for_matchers_match_go_for_mapped_blocks() {
    let fixture = fixture();
    let mut count = 0;
    for source in fixture
        .sources
        .iter()
        .filter(|source| source.kind == "block")
    {
        // SAFETY: Test fixtures are immutable while mapped.
        let block = unsafe { Block::open_mmap(path(&source.path)) }.unwrap();
        count += check_block(&block, source);
    }
    assert_eq!(count, 3912);
}

/// Runs `f` on a stack too small for nesting proportional to the input, so
/// unbounded recursion aborts the test binary.
fn on_small_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(f)
        .unwrap()
        .join()
        .unwrap()
}

#[test]
fn many_negative_matchers_do_not_nest() {
    on_small_stack(|| {
        let block = Block::open(path("xor")).unwrap();
        let index = block.index();
        let all = expand_postings(index.all_postings()).unwrap();
        assert!(!all.is_empty());
        // Every matcher subtracts from all postings; none removes a series.
        let matchers: Vec<_> = (0..5_000)
            .map(|i| Matcher::not_equal("__name__", format!("missing{i}")))
            .collect();
        let selected = expand_postings(index.postings_for_matchers(&matchers).unwrap()).unwrap();
        assert_eq!(selected, all);
        // One matcher in the middle removes existing series.
        let mut matchers = matchers;
        let name = index.label_values("__name__")[0].to_string();
        let removed = expand_postings(index.postings("__name__", &name).unwrap()).unwrap();
        assert!(!removed.is_empty() && removed.len() < all.len());
        matchers.insert(2_500, Matcher::not_equal("__name__", name));
        let selected = expand_postings(index.postings_for_matchers(&matchers).unwrap()).unwrap();
        let expected: Vec<_> = all.into_iter().filter(|r| !removed.contains(r)).collect();
        assert_eq!(selected, expected);
    });
}
