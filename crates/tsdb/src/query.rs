use crate::ErrorKind;
use std::{iter::FusedIterator, ops::Range};

use crate::control::{MemoryReservation, QueryContext};
use crate::postings::AllPostingsKey;
use crate::{
    Block, Label, QueryOptions, Result, Samples, SelectHints, Selector, Series, SeriesRef,
};

/// A label predicate with Prometheus postings semantics for series selection.
///
/// Direct value matching treats missing labels as empty strings. Query selection
/// also follows Go's indexed-empty and missing-label postings shortcuts.
///
/// As in Go, every series holds the empty label name with the empty value.
/// A matcher whose name and value are both empty, whatever its type, selects
/// all series when alone; combined with other matchers, resolving postings
/// fails with "unexpected all postings" unless an earlier matcher selects
/// nothing. Series selection and label-name discovery always resolve
/// postings. Label-value discovery first filters the requested label's values
/// with the matchers on that label, as Go does, and resolves postings only
/// when values remain and another label is matched.
///
/// Regex predicates match the entire value, including newlines. Patterns use
/// Rust's `regex` syntax, not Go's `regexp`. Notably `\w`, `\d` and `\s` are
/// Unicode-aware here but ASCII-only in Go, nested and set-operation classes
/// are Rust extensions, and Go's `\Q...\E` quoting is rejected. See
/// `docs/reviews/regex-differences.md` for the observed differences.
#[derive(Clone, Debug)]
pub struct Matcher {
    name: String,
    predicate: Predicate,
    regex_pattern: Option<Box<str>>,
    // Bytes every regex match starts with; empty when unknown or not a regex.
    prefix: Box<[u8]>,
    // Sorted values a regex matches, when they form a small finite set, like
    // Go's `FastRegexMatcher.SetMatches`. None when unknown or not a regex.
    set: Option<Box<[Box<str>]>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MatchKind {
    Equal,
    NotEqual,
    Regex,
    NotRegex,
}

#[derive(Clone, Debug)]
enum Predicate {
    Equal(String),
    NotEqual(String),
    Regex(regex::Regex),
    NotRegex(regex::Regex),
}

impl Matcher {
    /// Match a label equal to the supplied value.
    pub fn equal(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            predicate: Predicate::Equal(value.into()),
            regex_pattern: None,
            prefix: Box::default(),
            set: None,
        }
    }

    /// Match a label different from the supplied value.
    pub fn not_equal(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            predicate: Predicate::NotEqual(value.into()),
            regex_pattern: None,
            prefix: Box::default(),
            set: None,
        }
    }

    /// Compile a regex that must match the entire label value.
    pub fn regex(name: impl Into<String>, pattern: &str) -> Result<Self> {
        let (regex, prefix, set) = compile(pattern)?;
        Ok(Self {
            name: name.into(),
            predicate: Predicate::Regex(regex),
            regex_pattern: Some(pattern.into()),
            prefix,
            set,
        })
    }

    /// Compile a regex that must not match the entire label value.
    pub fn not_regex(name: impl Into<String>, pattern: &str) -> Result<Self> {
        let (regex, prefix, set) = compile(pattern)?;
        Ok(Self {
            name: name.into(),
            predicate: Predicate::NotRegex(regex),
            regex_pattern: Some(pattern.into()),
            prefix,
            set,
        })
    }

    /// Return the label name tested by this matcher.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Evaluate a value; pass an empty string for a missing label.
    pub fn matches(&self, value: &str) -> bool {
        match &self.predicate {
            Predicate::Equal(expected) => value == expected,
            Predicate::NotEqual(expected) => value != expected,
            Predicate::Regex(regex) => self.regex_matches(regex, value),
            Predicate::NotRegex(regex) => !self.regex_matches(regex, value),
        }
    }

    fn regex_matches(&self, regex: &regex::Regex, value: &str) -> bool {
        match &self.set {
            Some(set) => set.binary_search_by(|item| (**item).cmp(value)).is_ok(),
            None => regex.is_match(value),
        }
    }

    pub(crate) fn kind(&self) -> MatchKind {
        match self.predicate {
            Predicate::Equal(_) => MatchKind::Equal,
            Predicate::NotEqual(_) => MatchKind::NotEqual,
            Predicate::Regex(_) => MatchKind::Regex,
            Predicate::NotRegex(_) => MatchKind::NotRegex,
        }
    }

    /// Bytes that every value matched by a regex starts with; empty when
    /// unknown or for other matcher kinds.
    pub(crate) fn literal_prefix(&self) -> &[u8] {
        &self.prefix
    }

    /// Go `Matcher.SetMatches`: the sorted, unique values a regex matches,
    /// when they form a small finite set; None otherwise and for other
    /// matcher kinds. A `NotRegex` matcher matches every other value.
    pub(crate) fn set_matches(&self) -> Option<&[Box<str>]> {
        self.set.as_deref()
    }

    /// Go `Matcher.Value`: the compared value or the original regex pattern.
    pub(crate) fn value_text(&self) -> &str {
        match &self.predicate {
            Predicate::Equal(value) | Predicate::NotEqual(value) => value,
            Predicate::Regex(_) | Predicate::NotRegex(_) => {
                self.regex_pattern.as_deref().unwrap_or_default()
            }
        }
    }

    /// Go `Matcher.Inverse`, reusing the compiled regex.
    pub(crate) fn inverse(&self) -> Self {
        let predicate = match &self.predicate {
            Predicate::Equal(value) => Predicate::NotEqual(value.clone()),
            Predicate::NotEqual(value) => Predicate::Equal(value.clone()),
            Predicate::Regex(regex) => Predicate::NotRegex(regex.clone()),
            Predicate::NotRegex(regex) => Predicate::Regex(regex.clone()),
        };
        Self {
            name: self.name.clone(),
            predicate,
            regex_pattern: self.regex_pattern.clone(),
            prefix: self.prefix.clone(),
            set: self.set.clone(),
        }
    }

    pub(crate) fn matches_indexed(&self, value: Option<&str>, must_be_set: bool) -> bool {
        // Go's postings shortcuts distinguish indexed empty values from absence.
        // Direct label-value filtering still uses Matches, as in Go.
        // Go indexes every series under the all-postings key ("", ""), so the
        // empty name is always set to the empty value. Lists holding the key
        // itself are resolved by `postings::all_postings` before this.
        let value = if self.name.is_empty() {
            Some("")
        } else {
            value
        };
        match (&self.predicate, self.regex_pattern.as_deref()) {
            (Predicate::Equal(expected), _) if expected.is_empty() => {
                if must_be_set {
                    value == Some("")
                } else {
                    value.is_none()
                }
            }
            (Predicate::Regex(_), Some("")) => {
                if must_be_set {
                    value == Some("")
                } else {
                    value.is_none()
                }
            }
            (Predicate::NotEqual(expected), _) if expected.is_empty() => value.is_some(),
            (Predicate::NotRegex(_), Some("")) | (Predicate::Regex(_), Some(".+")) => {
                value.is_some()
            }
            (Predicate::NotRegex(_), Some(".+")) => value.is_none(),
            _ => self.matches(value.unwrap_or("")),
        }
    }

    // Returns the raw postings of a nonempty equality matcher, which
    // selection intersects before copying any references.
    fn exact_postings<'b>(&self, block: &'b Block) -> Result<Option<&'b [[u8; 4]]>> {
        match &self.predicate {
            Predicate::Equal(value) if !value.is_empty() => {
                Ok(Some(block.index().postings(&self.name, value)?.as_bytes()))
            }
            _ => Ok(None),
        }
    }

    fn postings(
        &self,
        block: &Block,
        context: &QueryContext,
        must_be_set: bool,
        selected: Option<&mut References>,
    ) -> Result<MatcherReferences> {
        if let Predicate::Equal(value) = &self.predicate
            && !value.is_empty()
        {
            let mut refs = References::new(context)?;
            refs.extend(block.index().postings(&self.name, value)?)?;
            return Ok(MatcherReferences::Included(refs));
        }
        let include_missing = self.matches_indexed(None, must_be_set);
        if let Some(selected) = selected {
            self.filter_selected(block, context, must_be_set, include_missing, selected)?;
            return Ok(MatcherReferences::Applied);
        }
        let mut refs = References::new(context)?;
        self.for_each_entry(block, context, must_be_set, include_missing, |entry| {
            refs.extend(block.index().postings_at(entry)?)
        })?;
        refs.values.sort_unstable();
        refs.values.dedup();
        Ok(if include_missing {
            MatcherReferences::Excluded(refs)
        } else {
            MatcherReferences::Included(refs)
        })
    }

    // Mark the selected references found in each matching list rather than
    // sorting the union of all lists, like Go's lazy intersection. Kept out
    // of line so the union path of `postings` compiles as before.
    #[inline(never)]
    fn filter_selected(
        &self,
        block: &Block,
        context: &QueryContext,
        must_be_set: bool,
        include_missing: bool,
        selected: &mut References,
    ) -> Result<()> {
        let _marks_reservation = context.reserve(selected.values.len())?;
        let mut marks = Vec::new();
        marks
            .try_reserve_exact(selected.values.len())
            .map_err(|_| ErrorKind::AllocationFailed)?;
        marks.resize(selected.values.len(), false);
        self.for_each_entry(block, context, must_be_set, include_missing, |entry| {
            let postings = block.index().postings_at(entry)?;
            mark_present(&selected.values, postings.as_bytes(), &mut marks);
            Ok(())
        })?;
        let mut marks = marks.into_iter();
        selected
            .values
            .retain(|_| marks.next().is_some_and(|marked| marked != include_missing));
        Ok(())
    }

    // Calls `visit` with the postings table position of each indexed value
    // whose indexed match differs from `include_missing`, in any order.
    //
    // When the regex set holds no empty value, those values are exactly the
    // indexed values of the set, for both regex kinds: a `Regex` matcher then
    // rejects missing labels and selects the set, and a `NotRegex` matcher
    // selects missing labels and rejects the set. The set is looked up
    // instead of matching every value of the label, as Go does.
    fn for_each_entry(
        &self,
        block: &Block,
        context: &QueryContext,
        must_be_set: bool,
        include_missing: bool,
        mut visit: impl FnMut(crate::index::PostingsOffset) -> Result<()>,
    ) -> Result<()> {
        let index = block.index();
        // The reserved empty name always reads as the empty value, whatever
        // its physical entries hold, so it keeps the scan.
        if let Some(set) = self.set_matches()
            && !self.name.is_empty()
            && !set.iter().any(|value| value.is_empty())
        {
            for value in set.iter() {
                context.check()?;
                if let Some(entry) = index.entry(&self.name, value) {
                    visit(entry)?;
                }
            }
            return Ok(());
        }
        for (entry, value) in index.label_value_entries(&self.name, &self.prefix) {
            context.check()?;
            if self.matches_indexed(Some(value), must_be_set) != include_missing {
                visit(entry)?;
            }
        }
        Ok(())
    }

    // The slow path of `for_each_entry`, for tests comparing both.
    #[cfg(test)]
    fn scanned_entries(
        &self,
        block: &Block,
        must_be_set: bool,
        include_missing: bool,
    ) -> Vec<crate::index::PostingsOffset> {
        let mut entries: Vec<crate::index::PostingsOffset> = block
            .index()
            .label_value_entries(&self.name, b"")
            .filter(|&(_, value)| self.matches_indexed(Some(value), must_be_set) != include_missing)
            .map(|(entry, _)| entry)
            .collect();
        entries.sort_unstable();
        entries
    }
}

/// One matcher's sorted block references.
///
/// Matchers that also select series missing the label return the references
/// they reject, so their complement is never materialized.
enum MatcherReferences {
    Included(References),
    Excluded(References),
    /// The matcher already filtered the references selected so far.
    Applied,
}

// Mark the sorted `values` that occur in the sorted big-endian `list`. Both
// sides gallop forward, so sparse overlaps skip most of either list.
fn mark_present(values: &[SeriesRef], list: &[[u8; 4]], marks: &mut [bool]) {
    let reference = |bytes: &[u8; 4]| SeriesRef(u64::from(u32::from_be_bytes(*bytes)));
    let (mut value, mut item) = (0, 0);
    while value < values.len() && item < list.len() {
        let current = reference(&list[item]);
        match values[value].cmp(&current) {
            std::cmp::Ordering::Equal => {
                marks[value] = true;
                value += 1;
                item += 1;
            }
            std::cmp::Ordering::Less => {
                value += gallop(&values[value..], |v| *v < current);
            }
            std::cmp::Ordering::Greater => {
                let target = values[value];
                item += gallop(&list[item..], |bytes| reference(bytes) < target);
            }
        }
    }
}

// Returns the first position of `items` whose `before` is false, for a
// predicate that holds for a prefix only. Galloping from the start keeps
// short forward moves cheap and cache-friendly, unlike a binary search of
// the whole slice.
pub(crate) fn gallop<T>(items: &[T], before: impl Fn(&T) -> bool) -> usize {
    let mut step = 1;
    while step < items.len() && before(&items[step]) {
        step *= 2;
    }
    let end = items.len().min(step + 1);
    step / 2 + items[step / 2..end].partition_point(before)
}

// An anchored regex, its literal prefix and, when finite, the set it matches.
type Compiled = (regex::Regex, Box<[u8]>, Option<Box<[Box<str>]>>);

// Compiles an anchored regex and the literal prefix of all its matches. Values
// outside that prefix cannot match, and with a nonempty prefix the empty value
// does not match either, so postings lookups skip them for both regex kinds.
fn compile(pattern: &str) -> Result<Compiled> {
    // Parse before anchoring so unmatched groups and verbose comments cannot
    // alter the surrounding expression.
    let expression = regex_syntax::ParserBuilder::new()
        .dot_matches_new_line(true)
        .build()
        .parse(pattern)
        .map_err(|error| ErrorKind::Regex(regex::Error::Syntax(error.to_string())))?;
    let regex = regex::Regex::new(&format!(r"\A(?:{expression})\z"))?;
    let prefixes = regex_syntax::hir::literal::Extractor::new().extract(&expression);
    // Every match starts with one of the literals, so with their common prefix.
    let prefix = match prefixes.literals() {
        Some([first, rest @ ..]) => {
            let mut prefix = first.as_bytes();
            for literal in rest {
                let common = prefix
                    .iter()
                    .zip(literal.as_bytes())
                    .take_while(|(a, b)| a == b)
                    .count();
                prefix = &prefix[..common];
            }
            prefix.into()
        }
        _ => Box::default(),
    };
    let set = set_matches(&regex, &prefixes);
    Ok((regex, prefix, set))
}

// Go `findSetMatches`: the values a regex matches when it is a finite
// alternation of literals, such as `a|b`, `(?:a|b)c` or `ab?`.
//
// The extractor's literals are exact when each one is a whole match of the
// expression, so every value the regex matches is one of them. Look-arounds
// extract as exact empty literals, so a literal may still be rejected: each
// one is checked against the regex. The extractor's limits keep the set
// small, like Go's `maxSetMatches`.
fn set_matches(
    regex: &regex::Regex,
    prefixes: &regex_syntax::hir::literal::Seq,
) -> Option<Box<[Box<str>]>> {
    if !prefixes.is_exact() {
        return None;
    }
    let mut set = Vec::new();
    for literal in prefixes.literals()? {
        let value = std::str::from_utf8(literal.as_bytes()).ok()?;
        if regex.is_match(value) {
            set.push(Box::<str>::from(value));
        }
    }
    // Like Go, an empty set means no set: the slow path handles it.
    if set.is_empty() {
        return None;
    }
    set.sort_unstable();
    set.dedup();
    Some(set.into_boxed_slice())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn galloping_retain_matches_binary_search() {
        // Deterministic pseudo-random sorted sets of varied density.
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for round in 0..200 {
            let sizes = [0, 1, 2, 7, 64, 300];
            let set = |len: usize, modulo: u64, next: &mut dyn FnMut() -> u64| {
                let mut v: Vec<SeriesRef> = (0..len).map(|_| SeriesRef(next() % modulo)).collect();
                v.sort_unstable();
                v.dedup();
                v
            };
            let modulo = [10, 100, 10_000][round % 3];
            let values = set(sizes[round % sizes.len()], modulo, &mut next);
            let other = set(sizes[(round / 6) % sizes.len()], modulo, &mut next);
            for present in [true, false] {
                let mut fast = values.clone();
                super::retain_sorted(&mut fast, &other, present);
                let mut slow = values.clone();
                slow.retain(|v| other.binary_search(v).is_ok() == present);
                assert_eq!(fast, slow, "round {round} present {present}");
            }
            let list: Vec<[u8; 4]> = other
                .iter()
                .map(|r| u32::try_from(r.0).expect("small reference").to_be_bytes())
                .collect();
            let mut marks = vec![false; values.len()];
            super::mark_present(&values, &list, &mut marks);
            let slow: Vec<bool> = values
                .iter()
                .map(|v| other.binary_search(v).is_ok())
                .collect();
            assert_eq!(marks, slow, "round {round} marks");
        }
    }

    #[test]
    fn regex_prefix_is_shared_by_every_match() {
        for (pattern, prefix) in [
            ("host-000.*", &b"host-000"[..]),
            ("abc", b"abc"),
            ("ab(c|d)e", b"ab"),
            ("metric_00[0-4]", b"metric_00"),
            ("a|b", b""),
            ("a|", b""),
            ("(?i)host.*", b""),
            (".*7", b""),
            ("", b""),
            (".+", b""),
        ] {
            let matcher = Matcher::regex("l", pattern).expect("valid regex");
            assert_eq!(&*matcher.prefix, prefix, "{pattern}");
            assert_eq!(&*matcher.inverse().prefix, prefix, "{pattern}");
        }
    }

    #[test]
    fn regex_set_matches_are_exact_and_checked() {
        for (pattern, set) in [
            ("a|b", Some(&["a", "b"][..])),
            ("b|a|a", Some(&["a", "b"][..])),
            ("metric_(a|b)", Some(&["metric_a", "metric_b"][..])),
            ("ab?", Some(&["a", "ab"][..])),
            ("abc", Some(&["abc"][..])),
            ("|foo", Some(&["", "foo"][..])),
            ("", Some(&[""][..])),
            ("(?i)a", Some(&["A", "a"][..])),
            ("a.*", None),
            (".*", None),
            (".+", None),
            ("a|b.*", None),
            // The extractor reads the boundary as empty; the regex rejects "ab".
            (r"a\bb", None),
        ] {
            for matcher in [
                Matcher::regex("l", pattern).unwrap(),
                Matcher::not_regex("l", pattern).unwrap(),
            ] {
                let actual = matcher
                    .set_matches()
                    .map(|set| set.iter().map(|value| &**value).collect::<Vec<_>>());
                assert_eq!(actual.as_deref(), set, "{pattern:?}");
                assert_eq!(
                    matcher.inverse().set_matches().map(<[_]>::len),
                    set.map(<[_]>::len),
                    "{pattern:?}"
                );
            }
        }
        assert!(Matcher::equal("l", "a").set_matches().is_none());
        assert!(Matcher::not_equal("l", "a").set_matches().is_none());
    }

    // The matcher without its set and literal prefix, which takes the slow
    // paths: every value of the label is matched with the regex.
    fn slow(matcher: &Matcher) -> Matcher {
        let mut slow = matcher.clone();
        slow.set = None;
        slow.prefix = Box::default();
        slow
    }

    #[test]
    fn regex_set_and_prefix_fast_paths_select_like_the_slow_paths() {
        let block = Block::open(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/query"),
        )
        .unwrap();
        let index = block.index();
        let mut names: Vec<&str> = index.label_names();
        names.push("absent");
        let mut values: Vec<&str> = vec!["", "a", "b", "zzz", "missing", "\n"];
        let mut patterns: Vec<String> = ["a|b", "|zzz", "pro.*", "line.*", "東.*", "query_.*"]
            .into_iter()
            .map(String::from)
            .collect();
        for name in index.label_names() {
            let label_values = index.label_values(name);
            values.extend(label_values.iter().copied());
            let escaped: Vec<String> = label_values
                .iter()
                .map(|value| regex_syntax::escape(value))
                .collect();
            let Some(first) = escaped.first() else {
                continue;
            };
            patterns.push(escaped.join("|"));
            patterns.push(format!("{first}|missing"));
            patterns.push(format!("|{first}"));
            patterns.push(format!("{}|{}", first, escaped[escaped.len() - 1]));
        }
        let others = [
            Vec::new(),
            vec![Matcher::equal("__name__", "query_metric")],
            vec![Matcher::not_equal("id", "value")],
            vec![Matcher::regex("opt", ".+").unwrap()],
            vec![Matcher::not_regex("id", "missing|value").unwrap()],
        ];
        let context = QueryContext::new(QueryOptions::default());
        for name in &names {
            for pattern in &patterns {
                for fast in [
                    Matcher::regex(*name, pattern).unwrap(),
                    Matcher::not_regex(*name, pattern).unwrap(),
                ] {
                    let slow = slow(&fast);
                    for value in &values {
                        assert_eq!(
                            fast.matches(value),
                            slow.matches(value),
                            "{fast:?} {value:?}"
                        );
                    }
                    for must_be_set in [false, true] {
                        let include_missing = fast.matches_indexed(None, must_be_set);
                        let mut entries = Vec::new();
                        fast.for_each_entry(&block, &context, must_be_set, include_missing, |e| {
                            entries.push(e);
                            Ok(())
                        })
                        .unwrap();
                        entries.sort_unstable();
                        assert_eq!(
                            entries,
                            fast.scanned_entries(&block, must_be_set, include_missing),
                            "{fast:?} {must_be_set}"
                        );
                    }
                    for other in &others {
                        for first in [false, true] {
                            let list = |matcher: &Matcher| {
                                let mut list = other.clone();
                                if first {
                                    list.insert(0, matcher.clone());
                                } else {
                                    list.push(matcher.clone());
                                }
                                list
                            };
                            let (fast_list, slow_list) = (list(&fast), list(&slow));
                            assert_eq!(
                                matching_references(&block, &fast_list, &context)
                                    .unwrap()
                                    .values,
                                matching_references(&block, &slow_list, &context)
                                    .unwrap()
                                    .values,
                                "{fast_list:?}"
                            );
                            let go = |list: &[Matcher]| {
                                index
                                    .postings_for_matchers(list)
                                    .unwrap()
                                    .collect::<Result<Vec<_>>>()
                                    .unwrap()
                            };
                            assert_eq!(go(&fast_list[..]), go(&slow_list[..]), "{fast_list:?}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn must_be_set_follows_every_matcher_on_the_label() {
        let matchers = [
            Matcher::regex("a", ".*").unwrap(),
            Matcher::equal("b", ""),
            Matcher::not_equal("a", ""),
            Matcher::regex("c", "x|y").unwrap(),
            Matcher::not_regex("b", "x").unwrap(),
        ];
        assert_eq!(
            crate::postings::must_be_set(&matchers),
            [true, false, true, true, false]
        );
    }

    #[test]
    fn postings_match_go_for_empty_values_and_matcher_conjunctions() {
        #[derive(serde::Deserialize)]
        struct Predicate {
            kind: String,
            name: String,
            value: String,
        }
        #[derive(serde::Deserialize)]
        struct Case {
            source: String,
            matchers: Vec<Predicate>,
            postings: Option<Vec<u64>>,
        }
        let cases: Vec<Case> = serde_json::from_str(&crate::test_zst::text(include_bytes!(
            "../../../testdata/tsdb/matchers.json.zst"
        )))
        .unwrap();
        let block = Block::open(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../testdata/tsdb/query"),
        )
        .unwrap();
        for case in cases
            .into_iter()
            .filter(|c| c.source == "block/query" && c.postings.is_some())
        {
            let matchers: Vec<_> = case
                .matchers
                .iter()
                .map(|p| match p.kind.as_str() {
                    "=" => Matcher::equal(&p.name, &p.value),
                    "!=" => Matcher::not_equal(&p.name, &p.value),
                    "=~" => Matcher::regex(&p.name, &p.value).unwrap(),
                    "!~" => Matcher::not_regex(&p.name, &p.value).unwrap(),
                    _ => panic!("unknown matcher"),
                })
                .collect();
            let context = QueryContext::new(QueryOptions::default());
            let actual = matching_references(&block, &matchers, &context).unwrap();
            assert_eq!(
                actual.values.iter().map(|r| r.0).collect::<Vec<_>>(),
                case.postings.unwrap(),
                "{matchers:?}"
            );
        }
    }

    #[test]
    fn optional_character_regex_cases_match_upstream_newline_behavior() {
        // Cases follow model/labels/regexp_test.go's
        // TestStringMatcherFromRegexp_Quest in Prometheus.
        for (pattern, accepted, rejected) in [
            (
                "test.?",
                &["test\n", "test", "test!"][..],
                &["tes", "test!!"][..],
            ),
            (
                ".?test",
                &["\ntest", "test", "!test"][..],
                &["tes", "test!"][..],
            ),
            (
                "(aaa.?|bbb.?)",
                &["aaa", "aaaX", "bbb", "bbbX", "aaa\n", "bbb\n"][..],
                &["aa", "aaaXX", "bb", "bbbXX"][..],
            ),
            (
                ".*aaa.?",
                &["aaa", "Xaaa", "aaaX", "XXXaaa", "XXXaaaX", "XXXaaa\n"][..],
                &["aa", "aaaXX", "XXXaaaXXX"][..],
            ),
            (
                "(?s)test.?",
                &["test", "test!", "test\n"][..],
                &["tes", "test!!", "test\n\n"][..],
            ),
            (
                "(aaa.?|((?s).?bbb.+))",
                &["aaa", "aaaX", "bbbX", "XbbbX", "bbbXXX", "\nbbbX", "aaa\n"][..],
                &["aa", "Xbbb", "\nbbb"][..],
            ),
        ] {
            let matcher = Matcher::regex("x", pattern).unwrap();
            for value in accepted {
                assert!(matcher.matches(value), "{pattern:?}: {value:?}");
            }
            for value in rejected {
                assert!(!matcher.matches(value), "{pattern:?}: {value:?}");
            }
        }
    }

    #[test]
    fn regex_case_folding_respects_unicode_simple_folding_and_anchors() {
        let matcher = Matcher::regex("x", "(?i:k|s|σ)").unwrap();
        for value in ["k", "K", "K", "s", "S", "ſ", "σ", "Σ", "ς"] {
            assert!(matcher.matches(value), "{value}");
        }
        for value in ["", "kk", "ß", "ss", "σ\n"] {
            assert!(!matcher.matches(value), "{value}");
        }
        assert!(!Matcher::regex("x", "(?i:ß)").unwrap().matches("SS"));
    }

    #[test]
    fn empty_alternatives_keep_their_missing_label_semantics() {
        for pattern in [
            "foo||bar",
            "(foo||bar)",
            "(?:foo|bar)?",
            "foo|bar|",
            "|foo|bar",
        ] {
            let matcher = Matcher::regex("x", pattern).unwrap();
            for value in ["", "foo", "bar"] {
                assert!(matcher.matches(value), "{pattern:?}: {value:?}");
            }
            for value in ["foobar", "fo", "ar", "foo\n", "\n"] {
                assert!(!matcher.matches(value), "{pattern:?}: {value:?}");
            }
        }
    }

    #[test]
    fn regex_groups_cannot_escape_anchors() {
        assert!(Matcher::regex("x", "a)|(?:b").is_err());
        let matcher = Matcher::regex("x", "a|b").unwrap();
        assert!(matcher.matches("a"));
        assert!(matcher.matches("b"));
        assert!(!matcher.matches("ax"));
        assert!(!matcher.matches("xb"));
    }

    #[test]
    fn regex_verbose_comments_and_flags_are_preserved() {
        let matcher = Matcher::regex("x", "(?x)a # comment").unwrap();
        assert!(matcher.matches("a"));
        assert!(!matcher.matches("ax"));
        assert!(Matcher::regex("x", ".*").unwrap().matches("a\nb"));
        assert!(!Matcher::regex("x", "(?-s:.*)").unwrap().matches("a\nb"));
    }

    #[test]
    fn regex_normalization_preserves_unicode_classes_and_scoped_flags() {
        for (pattern, accepted, rejected) in [
            (r"\p{Greek}+", "λΩ", "λa"),
            ("(?i:é)x", "Éx", "ÉX"),
            ("(?m)^a$", "a", "a\na"),
            (r"(?x)[\ \#]+", " # ", "#x"),
            ("(?s:a.b)(?-s:c.d)", "a\nbc d", "a\nbc\nd"),
        ] {
            let matcher = Matcher::regex("x", pattern).unwrap();
            assert!(matcher.matches(accepted), "{pattern:?}: {accepted:?}");
            assert!(!matcher.matches(rejected), "{pattern:?}: {rejected:?}");
        }
    }

    #[test]
    fn negated_regex_is_the_complement_including_empty_values() {
        for pattern in ["", "a*", "a+", "a|bc", "(?m)^$", "[[:alpha:]]+", "(?i:λ)"] {
            let positive = Matcher::regex("x", pattern).unwrap();
            let negative = Matcher::not_regex("x", pattern).unwrap();
            for value in ["", "a", "bc", "ab", "\n", "λ", "Λ", "東京"] {
                assert_ne!(
                    positive.matches(value),
                    negative.matches(value),
                    "{pattern:?}, {value:?}"
                );
            }
        }
        for pattern in [r"(a)\1", "(?=a)", "(?<=a)b", "[z-a]"] {
            assert!(matches!(
                (Matcher::regex("x", pattern))
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::Regex(_))
            ));
            assert!(matches!(
                (Matcher::not_regex("x", pattern))
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::Regex(_))
            ));
        }
    }

    #[test]
    fn reference_growth_preserves_extremes_order_and_releases_failed_workspace() {
        let limit = 4 * std::mem::size_of::<SeriesRef>();
        let context = QueryContext::new(QueryOptions {
            max_memory_bytes: Some(limit),
            ..Default::default()
        });
        let mut references = References::new(&context).unwrap();
        references.extend(std::iter::empty()).unwrap();
        let expected = [
            SeriesRef(0),
            SeriesRef(u64::MAX),
            SeriesRef(1),
            SeriesRef(u64::MAX - 1),
        ];
        references.extend(expected.into_iter()).unwrap();
        assert!(matches!(
            (references.push(SeriesRef(2)))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded { .. })
        ));
        assert_eq!(references.values, expected);
        assert!(context.reserve(1).is_err());
        drop(references);
        assert!(context.reserve(limit).is_ok());
    }

    #[test]
    fn cancellation_precedes_spare_capacity_push() {
        let options = QueryOptions::default();
        let cancellation = options.cancellation.clone();
        let context = QueryContext::new(options);
        let mut references = References::new(&context).unwrap();
        references.push(SeriesRef(0)).unwrap();
        cancellation.cancel();
        assert!(matches!(
            (references.push(SeriesRef(1)))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        assert_eq!(references.values, [SeriesRef(0)]);
    }
}

/// Queries one block over a half-open observation-time range in milliseconds.
///
/// Selection uses overlapping chunk metadata and excludes wholly deleted chunks.
/// A selected series can have an empty sample iterator. Chunk I/O is deferred
/// until sample iteration. Label discovery ignores per-series time and tombstones.
#[derive(Clone, Debug)]
pub struct Querier<'a> {
    block: &'a Block,
    range: Range<i64>,
    context: QueryContext,
}

impl Block {
    /// Create a querier for the half-open millisecond interval `start..end`.
    ///
    /// Like Go's `NewBlockQuerier(mint, end - 1)`, empty and reversed ranges are
    /// accepted: chunks straddling the bounds are still selected.
    pub fn querier(&self, range: Range<i64>) -> Result<Querier<'_>> {
        Ok(Querier::with_context(
            self,
            range,
            QueryContext::new(QueryOptions::default()),
        ))
    }
}

impl<'a> Querier<'a> {
    pub(crate) fn with_context(block: &'a Block, range: Range<i64>, context: QueryContext) -> Self {
        Self {
            block,
            range,
            context,
        }
    }

    /// Set resource limits, starting a fresh accounting scope for this querier.
    ///
    /// Previously created handles retain their original accounting scope.
    pub fn with_options(mut self, options: QueryOptions) -> Self {
        self.context = QueryContext::new(options);
        self
    }

    /// Select series satisfying every matcher, in index label order.
    ///
    /// An empty matcher list selects all surviving series; Go selects none.
    /// Postings are read during construction; series-metadata errors are
    /// yielded by the iterator. The iterator borrows the block, not the
    /// matcher slice.
    pub fn select(&self, matchers: &[Matcher]) -> Result<Select<'a>> {
        self.select_with_hints(matchers, SelectHints::default())
    }

    /// Select series with optional stable-hash sharding before reading samples.
    /// Resource limits count only the selected shard's output.
    /// A single block ignores `SelectHints::limit`, matching Go's block querier.
    pub fn select_with_hints(
        &self,
        matchers: &[Matcher],
        hints: SelectHints,
    ) -> Result<Select<'a>> {
        self.select_internal(matchers, true, hints)
    }

    pub(crate) fn select_internal(
        &self,
        matchers: &[Matcher],
        count_series: bool,
        hints: SelectHints,
    ) -> Result<Select<'a>> {
        self.context.check()?;
        let range = hints.query_range(&self.range);
        let references = matching_references(self.block, matchers, &self.context)?;
        Ok(Select {
            block: self.block,
            range,
            references: references.values.into_iter(),
            workspace: Some(references.reservation),
            context: self.context.clone(),
            count_series,
            hints,
            failed: false,
        })
    }

    /// Return sorted, unique indexed labels from this block.
    /// Tombstones and per-series sample presence do not filter discovery.
    pub fn label_names(&self, matchers: &[Matcher]) -> Result<Vec<&'a str>> {
        self.label_names_with_hints(matchers, crate::LabelHints::default())
    }

    /// Return label names with an optional lexicographically smallest-result limit.
    pub fn label_names_with_hints(
        &self,
        matchers: &[Matcher],
        hints: crate::LabelHints,
    ) -> Result<Vec<&'a str>> {
        self.discover_labels(None, matchers, hints)
    }

    /// Return sorted, unique indexed values of a label without reading samples.
    /// Missing labels contribute no value; explicit empty values are retained.
    pub fn label_values(&self, name: &str, matchers: &[Matcher]) -> Result<Vec<&'a str>> {
        self.label_values_with_hints(name, matchers, crate::LabelHints::default())
    }

    /// Return sorted label values with an optional smallest-value or arbitrary-subset limit.
    pub fn label_values_with_hints(
        &self,
        name: &str,
        matchers: &[Matcher],
        hints: crate::LabelHints,
    ) -> Result<Vec<&'a str>> {
        self.discover_labels(Some(name), matchers, hints)
    }

    /// Search indexed label names with filtering, relevance scores and ordering.
    /// No sample chunks are read; dropping the result iterator releases its workspace.
    pub fn search_label_names(
        &self,
        matchers: &[Matcher],
        hints: crate::SearchHints<'_>,
    ) -> Result<crate::SearchResults<'a>> {
        self.search_labels(None, matchers, hints)
    }

    /// Search indexed values of a label, including explicit empty values.
    /// Limits apply after filtering, ranking and cross-source deduplication.
    pub fn search_label_values(
        &self,
        name: &str,
        matchers: &[Matcher],
        hints: crate::SearchHints<'_>,
    ) -> Result<crate::SearchResults<'a>> {
        self.search_labels(Some(name), matchers, hints)
    }

    fn search_labels(
        &self,
        name: Option<&str>,
        matchers: &[Matcher],
        hints: crate::SearchHints<'_>,
    ) -> Result<crate::SearchResults<'a>> {
        use crate::discovery::LabelCollector;
        let mut output = crate::search::SearchCollector::new(&self.context, hints)?;
        output.source(|output| {
            crate::discovery::block_labels(self.block, name, matchers, &self.context, output)
        })?;
        output.finish()
    }

    fn discover_labels(
        &self,
        name: Option<&str>,
        matchers: &[Matcher],
        hints: crate::LabelHints,
    ) -> Result<Vec<&'a str>> {
        let mut output = crate::discovery::LabelSet::new(&self.context, hints.for_label(name))?;
        crate::discovery::block_labels(self.block, name, matchers, &self.context, &mut output)?;
        Ok(output.finish())
    }
    /// Iterate a series' surviving samples in this querier's time range.
    pub fn samples(&self, reference: SeriesRef) -> Result<Samples<'a>> {
        self.block
            .samples_with_context(reference, self.range.clone(), self.context.clone(), true)
    }

    /// Iterate encoded chunks with tombstones, range trimming and shared limits.
    /// Sample quotas charge each returned chunk's header count atomically.
    pub fn chunks(&self, reference: SeriesRef) -> Result<crate::Chunks<'a>> {
        self.block.chunks_with_context(
            reference,
            self.range.clone(),
            false,
            Some(self.context.clone()),
        )
    }

    /// Iterate samples with integer histograms converted to floating counts.
    /// Scalars and native float histograms retain their types and query controls.
    pub fn float_histogram_samples(&self, reference: SeriesRef) -> Result<Samples<'a>> {
        Ok(self.samples(reference)?.project_float_histograms(true))
    }

    /// Select handles that expose both borrowed labels and sample iteration.
    pub fn select_series(&self, matchers: &[Matcher]) -> Result<SeriesHandles<'a>> {
        self.select_series_with_hints(matchers, SelectHints::default())
    }

    /// Select handles with sharding, trimming and optional series-only iteration.
    pub fn select_series_with_hints(
        &self,
        matchers: &[Matcher],
        hints: SelectHints,
    ) -> Result<SeriesHandles<'a>> {
        let range = hints.query_range(&self.range);
        Ok(SeriesHandles {
            selected: self.select_with_hints(matchers, hints)?,
            block: self.block,
            range,
            context: self.context.clone(),
        })
    }

    /// Parse a metric selector and select series handles, without evaluating PromQL.
    pub fn select_selector(&self, expression: &str) -> Result<SeriesHandles<'a>> {
        self.context.check()?;
        let selector = Selector::parse(expression)?;
        self.select_series(selector.matchers())
    }
}

fn grow_vector<T>(
    context: &QueryContext,
    reservation: &mut MemoryReservation,
    values: &mut Vec<T>,
) -> Result<()> {
    if values.len() == values.capacity() {
        let capacity = values.capacity().saturating_mul(2).max(4);
        let additional = capacity - values.len();
        reservation.grow(
            context,
            additional
                .checked_mul(std::mem::size_of::<T>())
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?,
        )?;
        values
            .try_reserve_exact(additional)
            .map_err(|_| ErrorKind::AllocationFailed)?;
    }
    Ok(())
}

pub(crate) fn matching_references(
    block: &Block,
    matchers: &[Matcher],
    context: &QueryContext,
) -> Result<References> {
    context.check()?;
    match crate::postings::all_postings_key(matchers) {
        AllPostingsKey::Absent => {}
        AllPostingsKey::Lone => {
            let mut references = References::new(context)?;
            references.extend(block.index().all_postings())?;
            return Ok(references);
        }
        AllPostingsKey::Mixed => {
            // Go fails unless an earlier matcher selects nothing; use its
            // algorithm rather than the per-series shortcuts below.
            let mut references = References::new(context)?;
            for reference in block.index().postings_for_matchers(matchers)? {
                references.push(reference?)?;
            }
            return Ok(references);
        }
    }
    let must_be_set = crate::postings::must_be_set(matchers);
    let mut selected: Option<References> = None;
    // An equality list not yet copied, so a second one copies only their
    // intersection, like Go's lazy intersection of postings.
    let mut exact: Option<&[[u8; 4]]> = None;
    // Rejections seen before any including matcher wait for a base selection.
    let mut pending = Vec::new();
    // Postings are still read in matcher order, preserving error order, until
    // the selection is empty: later matchers cannot add to it.
    for (matcher, &must_be_set) in matchers.iter().zip(&must_be_set) {
        if selected
            .as_ref()
            .is_some_and(|references| references.values.is_empty())
            || exact.is_some_and(|list| list.is_empty())
        {
            return References::new(context);
        }
        // Like Go, `=~".*"` selects every series and `!~".*"` none. Lists
        // of earlier matchers were read, so their errors come first.
        match (matcher.kind(), matcher.value_text()) {
            (MatchKind::Regex, ".*") => continue,
            (MatchKind::NotRegex, ".*") => return References::new(context),
            _ => {}
        }
        if let Some(list) = matcher.exact_postings(block)? {
            match (&mut selected, exact.take()) {
                (Some(previous), _) => retain_listed(&mut previous.values, list),
                (None, None) => exact = Some(list),
                (None, Some(first)) => selected = Some(intersect_lists(context, first, list)?),
            }
            continue;
        }
        if let Some(list) = exact.take() {
            selected = Some(References::from_list(context, list)?);
        }
        match matcher.postings(block, context, must_be_set, selected.as_mut())? {
            MatcherReferences::Applied => {}
            MatcherReferences::Included(matching) => {
                if let Some(previous) = &mut selected {
                    retain_sorted(&mut previous.values, &matching.values, true);
                } else {
                    selected = Some(matching);
                }
            }
            MatcherReferences::Excluded(rejected) => {
                if let Some(previous) = &mut selected {
                    retain_sorted(&mut previous.values, &rejected.values, false);
                } else {
                    pending
                        .try_reserve(1)
                        .map_err(|_| ErrorKind::AllocationFailed)?;
                    pending.push(rejected);
                }
            }
        }
    }
    if let Some(list) = exact {
        selected = Some(References::from_list(context, list)?);
    }
    let mut selected = match selected {
        Some(references) => references,
        None => {
            let mut references = References::new(context)?;
            references.extend(block.index().all_postings())?;
            references
        }
    };
    for rejected in pending {
        context.check()?;
        retain_sorted(&mut selected.values, &rejected.values, false);
    }
    Ok(selected)
}

// Keep the sorted `values` present in (or, with `present` false, absent from)
// the sorted `other`. One forward pass gallops through `other`, instead of a
// binary search of all of it per value.
fn retain_sorted(values: &mut Vec<SeriesRef>, other: &[SeriesRef], present: bool) {
    let mut rest = other;
    values.retain(|value| {
        if rest.first().is_some_and(|first| first < value) {
            let mut step = 1;
            while step < rest.len() && rest[step] < *value {
                step *= 2;
            }
            let window = &rest[step / 2..rest.len().min(step + 1)];
            rest = &rest[step / 2 + window.partition_point(|r| r < value)..];
        }
        (rest.first() == Some(value)) == present
    });
}

// Keep the sorted `values` present in a sorted big-endian postings list.
fn retain_listed(values: &mut Vec<SeriesRef>, list: &[[u8; 4]]) {
    let mut rest = list;
    values.retain(|value| {
        rest = &rest[gallop(rest, |bytes| list_reference(bytes) < *value)..];
        rest.first().map(list_reference) == Some(*value)
    });
}

fn list_reference(bytes: &[u8; 4]) -> SeriesRef {
    SeriesRef(u64::from(u32::from_be_bytes(*bytes)))
}

// Copies the references in both sorted lists, walking the shorter one and
// galloping through the longer one.
fn intersect_lists(
    context: &QueryContext,
    first: &[[u8; 4]],
    second: &[[u8; 4]],
) -> Result<References> {
    let (short, mut long) = if first.len() <= second.len() {
        (first, second)
    } else {
        (second, first)
    };
    let mut references = References::new(context)?;
    for bytes in short {
        let target = list_reference(bytes);
        long = &long[gallop(long, |other| list_reference(other) < target)..];
        match long.first() {
            None => break,
            Some(other) if list_reference(other) == target => references.push(target)?,
            Some(_) => {}
        }
    }
    Ok(references)
}

pub(crate) struct References {
    pub(crate) values: Vec<SeriesRef>,
    reservation: MemoryReservation,
    context: QueryContext,
}

impl References {
    fn new(context: &QueryContext) -> Result<Self> {
        Ok(Self {
            values: Vec::new(),
            reservation: context.reserve(0)?,
            context: context.clone(),
        })
    }
    // Copies one sorted postings list, reserving exactly its length.
    fn from_list(context: &QueryContext, list: &[[u8; 4]]) -> Result<Self> {
        let mut references = Self::new(context)?;
        references.reservation.grow(
            context,
            list.len()
                .checked_mul(std::mem::size_of::<SeriesRef>())
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?,
        )?;
        references
            .values
            .try_reserve_exact(list.len())
            .map_err(|_| ErrorKind::AllocationFailed)?;
        references.values.extend(list.iter().map(list_reference));
        Ok(references)
    }
    fn push(&mut self, reference: SeriesRef) -> Result<()> {
        self.context.check()?;
        grow_vector(&self.context, &mut self.reservation, &mut self.values)?;
        self.values.push(reference);
        Ok(())
    }
    fn extend(&mut self, references: impl Iterator<Item = SeriesRef>) -> Result<()> {
        for reference in references {
            self.push(reference)?;
        }
        Ok(())
    }
}

/// Selected series borrowing their block; ends permanently after an error.
pub struct Select<'a> {
    block: &'a Block,
    range: Range<i64>,
    references: std::vec::IntoIter<SeriesRef>,
    failed: bool,
    context: QueryContext,
    workspace: Option<MemoryReservation>,
    count_series: bool,
    hints: SelectHints,
}

impl<'a> Iterator for Select<'a> {
    type Item = Result<Series<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        for reference in self.references.by_ref() {
            let result = (|| {
                self.context.check()?;
                let index = self.block.index();
                let reserve = || -> Result<MemoryReservation> {
                    self.context.reserve(index.series_memory_bound(reference)?)
                };
                // Sharded selection verifies each record once: it hashes the
                // labels, then reserves and decodes only series in the shard.
                let (series, _metadata) = match self.hints.shard {
                    Some(shard) => {
                        let in_shard = |hash| {
                            if shard.contains_hash(hash) {
                                reserve().map(Some)
                            } else {
                                Ok(None)
                            }
                        };
                        match index.series_by_ref_if_hash(reference, in_shard)? {
                            Some(found) => found,
                            None => return Ok(None),
                        }
                    }
                    None => {
                        let metadata = reserve()?;
                        (index.series_by_ref(reference)?, metadata)
                    }
                };
                let present = series
                    .chunks
                    .iter()
                    .any(|chunk| self.block.chunk_overlaps(reference, chunk, &self.range));
                if present && self.count_series {
                    self.context.series()?;
                }
                Ok(present.then_some(series))
            })();
            match result {
                Ok(Some(series)) => return Some(Ok(series)),
                Ok(None) => continue,
                Err(error) => {
                    self.failed = true;
                    self.references = Vec::new().into_iter();
                    self.workspace = None;
                    return Some(Err(error));
                }
            }
        }
        self.failed = true;
        self.references = Vec::new().into_iter();
        self.workspace = None;
        None
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (
            0,
            Some(if self.failed {
                0
            } else {
                self.references.len()
            }),
        )
    }
}

impl FusedIterator for Select<'_> {}

/// A selected single-block series with labels and lazy samples together.
pub struct SeriesHandle<'a> {
    block: &'a Block,
    series: Series<'a>,
    range: Range<i64>,
    disable_trimming: bool,
    series_only: bool,
    context: QueryContext,
}

impl<'a> SeriesHandle<'a> {
    /// Borrow this series' sorted labels.
    pub fn labels(&self) -> &[Label<'a>] {
        &self.series.labels
    }
    /// Inspect the underlying block-local reference and chunk metadata.
    pub fn metadata(&self) -> &Series<'a> {
        &self.series
    }
    /// Create an iterator that converts integer histograms to floating counts.
    /// The handle's trimming, tombstones and shared query limits still apply.
    pub fn float_histogram_samples(&self) -> Result<Samples<'a>> {
        Ok(self.samples()?.project_float_histograms(true))
    }

    /// Create an encoded chunk iterator sharing this handle's query limits.
    /// Respects sharding, range overrides, trimming and tombstones. As in Go's
    /// chunk querier, the series-only hint does not suppress chunk payloads.
    pub fn chunks(&self) -> Result<crate::Chunks<'a>> {
        self.context.check()?;
        let chunks = crate::block::ChunkIter::cloned(&self.series.chunks, &self.context)?;
        self.block.chunks_for_selected(
            self.series.reference,
            chunks,
            self.range.clone(),
            self.disable_trimming,
            Some(self.context.clone()),
        )
    }

    /// Create a sample iterator sharing this handle's query limits.
    /// Series-only selections return an empty iterator without reading payloads.
    pub fn samples(&self) -> Result<Samples<'a>> {
        if self.series_only {
            self.context.check()?;
            return Ok(Samples::empty(self.block, self.context.clone()));
        }
        // Selection decoded and verified this series already.
        self.context.check()?;
        let chunks = crate::block::ChunkIter::cloned(&self.series.chunks, &self.context)?;
        self.block.samples_for_chunks(
            self.series.reference,
            chunks,
            self.range.clone(),
            Some(self.context.clone()),
            true,
            self.disable_trimming,
        )
    }
}

/// Fallible series handles borrowing the block rather than the querier.
pub struct SeriesHandles<'a> {
    selected: Select<'a>,
    block: &'a Block,
    range: Range<i64>,
    context: QueryContext,
}

impl<'a> Iterator for SeriesHandles<'a> {
    type Item = Result<SeriesHandle<'a>>;
    fn next(&mut self) -> Option<Self::Item> {
        let disable_trimming = self.selected.hints.disable_trimming;
        let series_only = self.selected.hints.series_only;
        self.selected.next().map(|series| {
            series.map(|series| SeriesHandle {
                block: self.block,
                series,
                range: self.range.clone(),
                disable_trimming,
                series_only,
                context: self.context.clone(),
            })
        })
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.selected.size_hint()
    }
}
impl FusedIterator for SeriesHandles<'_> {}

impl<'a> SeriesHandle<'a> {
    pub(crate) fn into_merge_parts(
        self,
    ) -> Result<(Vec<Label<'a>>, crate::merge_querier::MergeSource<'a>)> {
        let bytes = self
            .series
            .chunks
            .capacity()
            .checked_mul(size_of::<crate::ChunkMeta>())
            .ok_or_else(crate::error::allocation_failed)?;
        let memory = std::sync::Arc::new(self.context.reserve(bytes)?);
        let source = crate::merge_querier::MergeSource::Block {
            block: self.block,
            reference: self.series.reference,
            chunks: std::sync::Arc::new(self.series.chunks),
            memory,
            params: crate::merge_querier::LeafParams {
                range: self.range,
                disable_trimming: self.disable_trimming,
                series_only: self.series_only,
                context: self.context,
            },
        };
        Ok((self.series.labels, source))
    }
}
