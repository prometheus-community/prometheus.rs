//! YAML loading and decoding.
//!
//! `saphyr` parses the document into a tree that keeps, for every node, its
//! source span and the raw text the file wrote. Decoding into the rule types
//! happens here, by hand, following `go.yaml.in/yaml/v3`:
//!
//! * A string field takes the scalar's raw text, whatever tag it resolves to,
//!   so `expr: .inf` stays `.inf` and `expr: 0x10` stays `0x10`. That is
//!   `decoder.scalar`'s `out.SetString(n.Value)`.
//! * A null node leaves the field at its zero value and reports nothing.
//!   `decoder.prepare` returns before it reaches a field's `UnmarshalYAML`
//!   when the node resolves to `!!null`, so `interval:` is `0s` and `limit:`
//!   is unset rather than a decode failure. A null mapping key, and a null
//!   item in a sequence of structs, are skipped the same way.
//! * A node of the wrong shape is a type error. They are collected and
//!   printed together, as `yaml.v3` collects `d.terrors`. A duration that
//!   does not parse is not one of those: `model.Duration.UnmarshalYAML`
//!   returns it through `fail`, which ends the decode.
//! * A key that appears twice in one mapping is a type error too, and stops
//!   `d.mapping` from decoding that mapping at all. Keys are compared by
//!   their text, so `name` and `"name"` are the same key.
//! * `<<` merge keys are applied while the mapping is decoded, not while the
//!   document is loaded: `yaml.v3` never looks inside a field it skips, so
//!   neither does this.
//!
//! Positions come from the tree, so they are `yaml.v3`'s positions for block
//! scalars, flow mappings, and anchors alike.
//!
//! Two limits have no counterpart in Go, which parses on a goroutine stack
//! that grows: [`MAX_NESTING`] caps how deep a document may nest, and
//! [`ALIAS_BUDGET`] caps how many nodes `*anchor` expansion may produce. A
//! self-referential anchor is rejected rather than expanded, because the
//! tree here holds a copy of what an alias points at and cannot hold a cycle.

use std::collections::BTreeMap;
use std::num::NonZero;

use promql_common::model::Duration;
use saphyr::{AnnotatedMapping, MarkedYaml, ScalarStyle, ScanError, Tag, YamlData, YamlLoader};
use saphyr_parser::{Event, Span, SpannedEventReceiver};

use crate::error::{YamlError, YamlProblem};
use crate::metric::{MetricType, MetricTypeName};
use crate::{Metadata, Position, Rule, RuleGroup, RuleGroups};

/// One node of the parsed document, with its span.
type Node<'a> = MarkedYaml<'a>;
/// The mapping type `Node` uses. Insertion ordered, like a YAML mapping.
type Mapping<'a> = AnnotatedMapping<'a, Node<'a>>;
/// A mapping's pairs after `<<` merges have been applied.
type Pairs<'n, 'a> = Vec<(&'n Node<'a>, &'n Node<'a>)>;

/// Go type names, as `reflect.Type.String()` prints them in a type error.
const GROUPS_TYPE: &str = "rulefmt.RuleGroups";
const GROUP_TYPE: &str = "rulefmt.RuleGroup";
const GROUP_LIST_TYPE: &str = "[]rulefmt.RuleGroup";
const RULE_TYPE: &str = "rulefmt.Rule";
const RULE_LIST_TYPE: &str = "[]rulefmt.Rule";
const METADATA_TYPE: &str = "metadata.Metadata";
const STRING_TYPE: &str = "string";
const INT_TYPE: &str = "int";
const STRING_MAP_TYPE: &str = "map[string]string";

const NULL_TAG: &str = "!!null";
const BOOL_TAG: &str = "!!bool";
const STR_TAG: &str = "!!str";
const INT_TAG: &str = "!!int";
const FLOAT_TAG: &str = "!!float";
const SEQ_TAG: &str = "!!seq";
const MAP_TAG: &str = "!!map";
const MERGE_TAG: &str = "!!merge";
const TIMESTAMP_TAG: &str = "!!timestamp";
/// The non-specific tag, `!`. `yaml.v3` resolves such a node as if untagged.
const LOCAL_TAG: &str = "!";
const CORE_SCHEMA_HANDLE: &str = "tag:yaml.org,2002:";

/// How deep a document may nest before this crate gives up.
///
/// `saphyr-parser` already stops at 255 nested *flow* collections, and
/// nothing caps block collections, yet both end up in one tree that is
/// built, walked, and dropped recursively. The same ceiling therefore
/// applies to both here: Go has no limit, but Go is not running on a fixed
/// 2 MiB thread stack.
const MAX_NESTING: usize = 255;

/// How many nodes `*anchor` expansion may produce across one document.
///
/// This is `saphyr`'s own default, counted here as well because `saphyr`
/// skips mapping keys when it measures an anchor, which leaves a document
/// built out of complex keys able to expand past the budget.
const ALIAS_BUDGET: usize = 100_000;

pub(crate) struct Outcome {
    pub loaded: Loaded,
    pub extra_document: bool,
}

pub(crate) struct Loaded {
    pub groups: RuleGroups,
    pub spans: Vec<GroupSpans>,
}

pub(crate) struct GroupSpans {
    pub rules: Vec<RuleSpans>,
}

/// Where the `yaml.Node` fields of Go's `RuleNode` point.
///
/// A field the file left out keeps [`Position::ZERO`], which is the zero
/// `yaml.Node` Go prints as `0:0`.
#[derive(Clone, Copy)]
pub(crate) struct RuleSpans {
    pub record: Position,
    pub alert: Position,
    pub expr: Position,
    pub metadata: Position,
    pub meta_type: Position,
}

impl RuleSpans {
    pub(crate) const EMPTY: Self = Self {
        record: Position::ZERO,
        alert: Position::ZERO,
        expr: Position::ZERO,
        metadata: Position::ZERO,
        meta_type: Position::ZERO,
    };
}

pub(crate) fn load(text: &str, ignore_unknown: bool) -> Result<Outcome, YamlError> {
    let mut loader = YamlLoader::<Node<'_>>::default();
    // Keep every scalar as the text the file wrote. Resolving it to a number
    // first would turn `expr: 0x10` into `16` and `expr: .inf` into `inf`.
    loader.early_parse(false);
    // A duplicate key is a `yaml.v3` decode error, not a scan error, and it
    // compares keys by text where `saphyr` compares whole nodes. [`Guard`]
    // runs that check instead.
    loader.allow_duplicate_keys(true);

    let mut parser = saphyr_parser::Parser::new_from_str(text);
    let mut guard = Guard::new();
    // Events are fed one at a time rather than through `Parser::load`, which
    // descends into every nested collection on the call stack. The loop ends
    // with the first document: Go decodes that one, then asks for a second
    // only to warn about it, so a failure after the first must not reject
    // the file.
    while let Some(event) = parser.next_event() {
        let (event, span) = event.map_err(syntax)?;
        guard.event(&event, span)?;
        let last = event == Event::DocumentEnd;
        loader.on_event(event, span);
        if let Some(error) = loader.error() {
            return Err(syntax(error.clone()));
        }
        if last {
            break;
        }
    }
    let extra_document = !matches!(
        parser.next_event(),
        None | Some(Ok((Event::StreamEnd, _))) | Some(Ok((Event::Nothing, _)))
    );

    let Some(document) = loader.into_documents().into_iter().next() else {
        return Ok(empty_outcome(extra_document));
    };

    let mut decoder = Decoder {
        ignore_unknown,
        duplicates: guard.duplicates,
        problems: Vec::new(),
    };
    let loaded = decoder.root(&document)?;
    if !decoder.problems.is_empty() {
        return Err(YamlError::Problems(decoder.problems));
    }
    Ok(Outcome {
        loaded,
        extra_document,
    })
}

fn syntax(error: ScanError) -> YamlError {
    YamlError::Syntax(error.to_string())
}

fn empty_outcome(extra_document: bool) -> Outcome {
    Outcome {
        loaded: Loaded {
            groups: RuleGroups::default(),
            spans: Vec::new(),
        },
        extra_document,
    }
}

pub(crate) fn zero_duration() -> Duration {
    Duration::parse("0").expect("0 is a valid duration")
}

// -- loading ----------------------------------------------------------------

/// One open collection, while the event stream is being fed to the loader.
struct Frame {
    /// Anchor this collection was given, or `0` for none.
    anchor: usize,
    /// Node count when the collection opened, counting the collection.
    base: usize,
    /// Index of the opening event, which is also the loaded node's span
    /// start, so the decoder can find what was recorded about it.
    start: usize,
    /// Mapping keys seen so far, and their lines. Empty for a sequence.
    keys: Vec<(String, u32)>,
    /// Child nodes finished so far. In a mapping, an even count means the
    /// next child is a key.
    children: usize,
    /// Whether this is a mapping.
    mapping: bool,
}

/// What the event stream is checked for on the way to the loader.
///
/// `saphyr` cannot see any of this: it caps alias expansion without counting
/// mapping keys, compares duplicate keys by whole node rather than by text,
/// and has no notion of how deep a document is allowed to nest.
struct Guard {
    open: Vec<Frame>,
    /// Nodes built so far, counting an alias as what it expands to.
    nodes: usize,
    /// Node count of every anchor that has finished.
    anchors: BTreeMap<usize, usize>,
    /// What is left of [`ALIAS_BUDGET`].
    budget: usize,
    /// Duplicate-key errors, by the span start of the mapping holding them.
    duplicates: BTreeMap<usize, Vec<YamlProblem>>,
}

impl Guard {
    fn new() -> Self {
        Self {
            open: Vec::new(),
            nodes: 0,
            anchors: BTreeMap::new(),
            budget: ALIAS_BUDGET,
            duplicates: BTreeMap::new(),
        }
    }

    fn event(&mut self, event: &Event<'_>, span: Span) -> Result<(), YamlError> {
        match event {
            Event::SequenceStart(anchor, _) | Event::MappingStart(anchor, _) => {
                if self.open.len() >= MAX_NESTING {
                    return Err(fail(span, "recursion limit exceeded"));
                }
                self.nodes += 1;
                self.open.push(Frame {
                    anchor: *anchor,
                    base: self.nodes,
                    start: span.start.index(),
                    keys: Vec::new(),
                    children: 0,
                    mapping: matches!(event, Event::MappingStart(..)),
                });
            }
            Event::SequenceEnd | Event::MappingEnd => {
                if let Some(frame) = self.open.pop() {
                    if frame.anchor > 0 {
                        self.anchors
                            .insert(frame.anchor, self.nodes - frame.base + 1);
                    }
                    self.child(None);
                }
            }
            Event::Scalar(text, _, anchor, _) => {
                self.nodes += 1;
                if *anchor > 0 {
                    self.anchors.insert(*anchor, 1);
                }
                let line = u32::try_from(span.start.line()).unwrap_or(u32::MAX);
                self.child(Some((text.as_ref(), line)));
            }
            Event::Alias(id) => {
                // The tree holds a copy of what an alias points at, so an
                // anchor that refers to itself has no shape here. `saphyr`
                // turns it into a `BadValue` with no error, which would read
                // as an empty node.
                if self.open.iter().any(|frame| frame.anchor == *id) {
                    return Err(fail(span, "anchor value contains itself"));
                }
                let cost = self.anchors.get(id).copied().unwrap_or(1);
                self.budget = self.budget.checked_sub(cost).ok_or_else(|| {
                    fail(
                        span,
                        "alias expansion exceeded the maximum node budget (possible billion-laughs attack)",
                    )
                })?;
                self.nodes += cost;
                self.child(None);
            }
            _ => {}
        }
        Ok(())
    }

    /// Record that one child node of the innermost open collection is done.
    ///
    /// `key` is the scalar text and line when that child was a scalar.
    /// `yaml.v3` compares duplicate keys by `Value`, so only scalars can
    /// collide: a collection key has no `Value` to compare.
    fn child(&mut self, key: Option<(&str, u32)>) {
        let Some(frame) = self.open.last_mut() else {
            return;
        };
        if !frame.mapping {
            return;
        }
        // In a mapping, every other child is a key.
        let is_key = frame.children % 2 == 0;
        frame.children += 1;
        let (Some((text, line)), true) = (key, is_key) else {
            return;
        };
        // Go reports one message per earlier key of the same text, in the
        // order those keys were written.
        let problems: Vec<YamlProblem> = frame
            .keys
            .iter()
            .filter(|(seen, _)| seen == text)
            .map(|(_, first)| YamlProblem::DuplicateKey {
                line,
                name: text.to_owned(),
                first_line: *first,
            })
            .collect();
        frame.keys.push((text.to_owned(), line));
        if !problems.is_empty() {
            let start = frame.start;
            self.duplicates.entry(start).or_default().extend(problems);
        }
    }
}

fn fail(span: Span, message: &'static str) -> YamlError {
    syntax(ScanError::new_str(span.start, message))
}

// -- decoding ---------------------------------------------------------------

struct Decoder {
    ignore_unknown: bool,
    duplicates: BTreeMap<usize, Vec<YamlProblem>>,
    problems: Vec<YamlProblem>,
}

impl Decoder {
    /// `d.mapping`: report any duplicate key, and otherwise hand back the
    /// pairs with `<<` merges applied.
    ///
    /// A mapping with a duplicate key is not decoded at all upstream, which
    /// is why that case comes back empty.
    fn pairs<'n, 'a>(
        &mut self,
        node: &'n Node<'a>,
        map: &'n Mapping<'a>,
    ) -> Result<Pairs<'n, 'a>, YamlError> {
        if let Some(problems) = self.duplicates.remove(&node.span.start.index()) {
            self.problems.extend(problems);
            return Ok(Vec::new());
        }
        if !map.keys().any(is_merge_key) {
            return Ok(map.iter().collect());
        }
        // `d.merge` registers every key the mapping writes itself before it
        // expands anything, so the mapping always wins over what it merges
        // in, wherever the `<<` sits. Within a sequence of maps, the first
        // one to define a key wins.
        let mut seen: Vec<&str> = map
            .keys()
            .filter(|key| !is_merge_key(key))
            .filter_map(|key| scalar_text(key))
            .collect();
        let mut out = Pairs::with_capacity(map.len());
        for (key, value) in map {
            if is_merge_key(key) {
                self.merge(&mut out, &mut seen, value)?;
            } else {
                out.push((key, value));
            }
        }
        Ok(out)
    }

    /// `yaml.v3` `decoder.merge`: a mapping, or a sequence of mappings.
    /// Anything else, including a null and a nested sequence, is
    /// `failWantMap`.
    fn merge<'n, 'a>(
        &mut self,
        out: &mut Pairs<'n, 'a>,
        seen: &mut Vec<&'n str>,
        value: &'n Node<'a>,
    ) -> Result<(), YamlError> {
        match &untagged(value).data {
            YamlData::Mapping(map) => self.merge_one(out, seen, untagged(value), map),
            YamlData::Sequence(items) => {
                for item in items {
                    let YamlData::Mapping(map) = &untagged(item).data else {
                        return Err(YamlError::BadMerge);
                    };
                    self.merge_one(out, seen, untagged(item), map)?;
                }
                Ok(())
            }
            _ => Err(YamlError::BadMerge),
        }
    }

    fn merge_one<'n, 'a>(
        &mut self,
        out: &mut Pairs<'n, 'a>,
        seen: &mut Vec<&'n str>,
        node: &'n Node<'a>,
        map: &'n Mapping<'a>,
    ) -> Result<(), YamlError> {
        // Upstream decodes the merged mapping through `d.unmarshal`, so its
        // own duplicate keys are reported and the mapping is dropped.
        if let Some(problems) = self.duplicates.remove(&node.span.start.index()) {
            self.problems.extend(problems);
            return Ok(());
        }
        for (key, value) in map {
            if is_merge_key(key) {
                self.merge(out, seen, value)?;
                continue;
            }
            let Some(text) = scalar_text(key) else {
                continue;
            };
            if seen.contains(&text) {
                continue;
            }
            seen.push(text);
            out.push((key, value));
        }
        Ok(())
    }

    fn root(&mut self, node: &Node<'_>) -> Result<Loaded, YamlError> {
        let mut groups = Vec::new();
        let mut spans = Vec::new();
        let empty = |groups, spans| Loaded {
            groups: RuleGroups { groups },
            spans,
        };
        if is_null(node) {
            return Ok(empty(groups, spans));
        }
        let Some(map) = as_mapping(node) else {
            self.type_error(node, GROUPS_TYPE);
            return Ok(empty(groups, spans));
        };
        for (key, value) in self.pairs(node, map)? {
            let Some(name) = self.key_text(key) else {
                continue;
            };
            match name {
                "groups" => {
                    let (decoded, decoded_spans) = self.group_list(value)?;
                    groups = decoded;
                    spans = decoded_spans;
                }
                other => self.unknown_field(key, other, GROUPS_TYPE),
            }
        }
        Ok(empty(groups, spans))
    }

    fn group_list(
        &mut self,
        node: &Node<'_>,
    ) -> Result<(Vec<RuleGroup>, Vec<GroupSpans>), YamlError> {
        let mut groups = Vec::new();
        let mut spans = Vec::new();
        if is_null(node) {
            return Ok((groups, spans));
        }
        let Some(items) = as_sequence(node) else {
            self.type_error(node, GROUP_LIST_TYPE);
            return Ok((groups, spans));
        };
        for item in items {
            // `d.null` cannot fill a struct, so `d.sequence` drops the item
            // without reporting anything.
            if is_null(item) {
                continue;
            }
            let Some(map) = as_mapping(item) else {
                self.type_error(item, GROUP_TYPE);
                continue;
            };
            let (group, group_spans) = self.group(item, map)?;
            groups.push(group);
            spans.push(group_spans);
        }
        Ok((groups, spans))
    }

    fn group(
        &mut self,
        node: &Node<'_>,
        map: &Mapping<'_>,
    ) -> Result<(RuleGroup, GroupSpans), YamlError> {
        let mut group = RuleGroup::default();
        let mut spans = GroupSpans { rules: Vec::new() };
        for (key, value) in self.pairs(node, map)? {
            let Some(name) = self.key_text(key) else {
                continue;
            };
            match name {
                "name" => group.name = self.string(value),
                "interval" => {
                    group.interval = self.duration(value)?.unwrap_or_else(zero_duration);
                }
                "query_offset" => group.query_offset = self.duration(value)?,
                "limit" => group.limit = self.limit(value),
                "rules" => {
                    let (rules, rule_spans) = self.rule_list(value)?;
                    group.rules = rules;
                    spans.rules = rule_spans;
                }
                "labels" => group.labels = self.string_map(value),
                other => self.unknown_field(key, other, GROUP_TYPE),
            }
        }
        Ok((group, spans))
    }

    fn rule_list(&mut self, node: &Node<'_>) -> Result<(Vec<Rule>, Vec<RuleSpans>), YamlError> {
        let mut rules = Vec::new();
        let mut spans = Vec::new();
        if is_null(node) {
            return Ok((rules, spans));
        }
        let Some(items) = as_sequence(node) else {
            self.type_error(node, RULE_LIST_TYPE);
            return Ok((rules, spans));
        };
        for item in items {
            if is_null(item) {
                continue;
            }
            let Some(map) = as_mapping(item) else {
                self.type_error(item, RULE_TYPE);
                continue;
            };
            let (rule, rule_spans) = self.rule(item, map)?;
            rules.push(rule);
            spans.push(rule_spans);
        }
        Ok((rules, spans))
    }

    fn rule(&mut self, node: &Node<'_>, map: &Mapping<'_>) -> Result<(Rule, RuleSpans), YamlError> {
        let mut rule = Rule::default();
        let mut spans = RuleSpans::EMPTY;
        for (key, value) in self.pairs(node, map)? {
            let Some(name) = self.key_text(key) else {
                continue;
            };
            match name {
                "record" => {
                    rule.record = self.string(value);
                    spans.record = position(value);
                }
                "alert" => {
                    rule.alert = self.string(value);
                    spans.alert = position(value);
                }
                "expr" => {
                    rule.expr = self.string(value);
                    spans.expr = position(value);
                }
                "for" => rule.for_duration = self.unset_duration(value)?,
                "keep_firing_for" => rule.keep_firing_for = self.unset_duration(value)?,
                "labels" => rule.labels = self.string_map(value),
                "annotations" => rule.annotations = self.string_map(value),
                "metadata" => {
                    spans.metadata = position(value);
                    let (metadata, type_span) = self.metadata(value)?;
                    rule.metadata = metadata;
                    spans.meta_type = type_span;
                }
                other => self.unknown_field(key, other, RULE_TYPE),
            }
        }
        Ok((rule, spans))
    }

    /// `*metadata.Metadata`, plus where `type` sits for the error message.
    ///
    /// Go allocates the pointer before it decodes, so a `metadata:` that is
    /// not a mapping still leaves a non-nil `Metadata` behind and still
    /// trips the "invalid field 'metadata' in alerting rule" check.
    fn metadata(&mut self, node: &Node<'_>) -> Result<(Option<Metadata>, Position), YamlError> {
        if is_null(node) {
            return Ok((None, Position::ZERO));
        }
        let Some(map) = as_mapping(node) else {
            self.type_error(node, METADATA_TYPE);
            return Ok((Some(Metadata::default()), Position::ZERO));
        };
        let mut metadata = Metadata::default();
        let mut type_span = Position::ZERO;
        for (key, value) in self.pairs(node, map)? {
            let Some(name) = self.key_text(key) else {
                continue;
            };
            match name {
                "help" => metadata.help = self.string(value),
                "unit" => metadata.unit = self.string(value),
                "type" => {
                    type_span = position(value);
                    metadata.metric_type = match self.string(value) {
                        text if text.is_empty() => None,
                        text => Some(match MetricType::parse(&text) {
                            Some(known) => MetricTypeName::Known(known),
                            None => MetricTypeName::Unrecognized(text),
                        }),
                    };
                }
                other => self.unknown_field(key, other, METADATA_TYPE),
            }
        }
        Ok((Some(metadata), type_span))
    }

    /// A mapping key decoded into a Go `string`.
    ///
    /// A null key is skipped without a word: `d.unmarshal` returns false for
    /// a null into a string and every mapping loop upstream does `continue`.
    /// Anything else that is not a scalar is a type error.
    fn key_text<'n>(&mut self, key: &'n Node<'_>) -> Option<&'n str> {
        if is_null(key) {
            return None;
        }
        match scalar_text(key) {
            Some(text) => Some(text),
            None => {
                self.type_error(key, STRING_TYPE);
                None
            }
        }
    }

    /// A Go `string` field. The raw scalar text, whatever the tag.
    fn string(&mut self, node: &Node<'_>) -> String {
        if is_null(node) {
            return String::new();
        }
        match scalar_text(node) {
            Some(text) => text.to_owned(),
            None => {
                self.type_error(node, STRING_TYPE);
                String::new()
            }
        }
    }

    /// A `model.Duration` or `*model.Duration` field.
    fn duration(&mut self, node: &Node<'_>) -> Result<Option<Duration>, YamlError> {
        if is_null(node) {
            return Ok(None);
        }
        let Some(text) = scalar_text(node) else {
            // `UnmarshalYAML` asks for a string and gets a type error, which
            // yaml.v3 collects and leaves the field unset.
            self.type_error(node, STRING_TYPE);
            return Ok(None);
        };
        Ok(Some(Duration::parse(text)?))
    }

    /// `for` and `keep_firing_for`. Go stores a plain `model.Duration` and
    /// tests it against zero, so a zero duration is indistinguishable from an
    /// absent one.
    fn unset_duration(&mut self, node: &Node<'_>) -> Result<Option<Duration>, YamlError> {
        Ok(self
            .duration(node)?
            .filter(|duration| duration.as_nanos_i64() != 0))
    }

    /// A Go `int` field. Zero is the same as absent, as `omitempty` implies.
    fn limit(&mut self, node: &Node<'_>) -> Option<NonZero<i64>> {
        if is_null(node) {
            return None;
        }
        let value = match (scalar_text(node), resolved_tag(node)) {
            // `resolve` strips `_` before it parses, and hands `d.scalar` an
            // `int64` or a `uint64`. A `uint64` past `i64::MAX` does not fit
            // the field, which is a type error rather than a saturation.
            (Some(text), INT_TAG) => parse_int(&text.replace('_', "")),
            // `d.scalar` truncates a resolved float into an int field.
            (Some(text), FLOAT_TAG) => parse_float(text).and_then(|float| {
                (float >= -(2f64.powi(63)) && float < 2f64.powi(63)).then_some(float as i64)
            }),
            // A sequence, a mapping, or a scalar that is not a number.
            _ => None,
        };
        match value {
            Some(value) => NonZero::new(value),
            None => {
                self.type_error(node, INT_TYPE);
                None
            }
        }
    }

    /// A Go `map[string]string` field.
    fn string_map(&mut self, node: &Node<'_>) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        if is_null(node) {
            return out;
        }
        let Some(map) = as_mapping(node) else {
            self.type_error(node, STRING_MAP_TYPE);
            return out;
        };
        // A merge into a label map is as legal as one into a rule, and a
        // duplicate key is reported here the same way.
        let pairs = match self.pairs(node, map) {
            Ok(pairs) => pairs,
            Err(_) => return out,
        };
        for (key, value) in pairs {
            let Some(name) = self.key_text(key) else {
                continue;
            };
            if is_null(value) {
                // `d.mapping` stores the zero value for a null, rather than
                // dropping the key: `d.unmarshal(...) || ShortTag() == null`.
                out.insert(name.to_owned(), String::new());
                continue;
            }
            match scalar_text(value) {
                Some(text) => {
                    out.insert(name.to_owned(), text.to_owned());
                }
                None => self.type_error(value, STRING_TYPE),
            }
        }
        out
    }

    fn unknown_field(&mut self, key: &Node<'_>, name: &str, type_name: &str) {
        if self.ignore_unknown {
            return;
        }
        self.problems.push(YamlProblem::UnknownField {
            line: line_of(key),
            name: name.to_owned(),
            type_name: type_name.to_owned(),
        });
    }

    fn type_error(&mut self, node: &Node<'_>, type_name: &str) {
        self.problems.push(YamlProblem::TypeMismatch {
            line: line_of(node),
            tag: short_tag(node),
            // `d.terror` prints `n.Value`, which is empty for a collection.
            value: scalar_text(node).map(ToOwned::to_owned),
            type_name: type_name.to_owned(),
        });
    }
}

// -- node inspection --------------------------------------------------------

/// The node under any user tag. `yaml.v3` keeps the tag on the node and still
/// decodes what is underneath, so a `!custom` rule is still a rule.
///
/// Only collections are wrapped: with scalar pre-parsing off, a tagged
/// scalar keeps its tag inside [`YamlData::Representation`].
fn untagged<'n, 'a>(node: &'n Node<'a>) -> &'n Node<'a> {
    match &node.data {
        YamlData::Tagged(_, inner) => untagged(inner),
        _ => node,
    }
}

fn as_mapping<'n, 'a>(node: &'n Node<'a>) -> Option<&'n Mapping<'a>> {
    match &untagged(node).data {
        YamlData::Mapping(map) => Some(map),
        _ => None,
    }
}

fn as_sequence<'n, 'a>(node: &'n Node<'a>) -> Option<&'n [Node<'a>]> {
    match &untagged(node).data {
        YamlData::Sequence(items) => Some(items),
        _ => None,
    }
}

/// The raw text of a scalar node, tagged or not.
fn scalar_text<'n>(node: &'n Node<'_>) -> Option<&'n str> {
    match &untagged(node).data {
        YamlData::Representation(text, _, _) => Some(text),
        _ => None,
    }
}

fn position(node: &Node<'_>) -> Position {
    let start = node.span.start;
    Position::new(
        u32::try_from(start.line()).unwrap_or(u32::MAX),
        u32::try_from(start.col().saturating_add(1)).unwrap_or(u32::MAX),
    )
}

fn line_of(node: &Node<'_>) -> u32 {
    u32::try_from(node.span.start.line()).unwrap_or(u32::MAX)
}

/// `yaml.v3` `Node.ShortTag`.
fn short_tag(node: &Node<'_>) -> String {
    match &node.data {
        YamlData::Mapping(_) => MAP_TAG.to_owned(),
        YamlData::Sequence(_) => SEQ_TAG.to_owned(),
        // Only a collection is ever wrapped, and only by a tag the core
        // schema does not own.
        YamlData::Tagged(tag, _) => short_tag_text(tag),
        YamlData::Representation(text, style, tag) => {
            let explicit = tag.as_ref().map(|tag| short_tag_text(tag));
            if indicated_string(*style, explicit.as_deref()) {
                return STR_TAG.to_owned();
            }
            match explicit {
                // `!` is the non-specific tag, which resolves as if absent.
                None => resolve_plain(text).to_owned(),
                Some(explicit) if explicit == LOCAL_TAG => resolve_plain(text).to_owned(),
                Some(explicit) => explicit,
            }
        }
        // The loader leaves `BadValue` behind for a document with no node in
        // it, which Go reads as a null.
        _ => NULL_TAG.to_owned(),
    }
}

fn short_tag_text(tag: &Tag) -> String {
    if tag.handle == CORE_SCHEMA_HANDLE {
        format!("!!{}", tag.suffix)
    } else {
        format!("{}{}", tag.handle, tag.suffix)
    }
}

/// `yaml.v3` `Node.indicatedString`: a quoted or block scalar is a string
/// unless a tag says otherwise, and an explicit `!!str` always is.
fn indicated_string(style: ScalarStyle, explicit: Option<&str>) -> bool {
    if explicit == Some(STR_TAG) {
        return true;
    }
    matches!(explicit, None | Some(LOCAL_TAG)) && style != ScalarStyle::Plain
}

/// `yaml.v3` `resolvableTag`: which tags let `resolve` look at the text.
fn resolvable(tag: &str) -> bool {
    matches!(
        tag,
        STR_TAG | BOOL_TAG | INT_TAG | FLOAT_TAG | NULL_TAG | TIMESTAMP_TAG
    )
}

/// The tag `decoder.scalar` resolves a scalar to, which is what decides the
/// Go type it stores. [`short_tag`] keeps an explicit tag as written; this
/// one looks through a resolvable tag at the text underneath, so
/// `limit: !!int 10` is an integer.
///
/// A tag the core schema does not know leaves the raw string behind, which
/// no numeric field accepts, so it comes back as `!!str` here.
fn resolved_tag(node: &Node<'_>) -> &'static str {
    let YamlData::Representation(text, style, tag) = &untagged(node).data else {
        return STR_TAG;
    };
    let explicit = tag.as_ref().map(|tag| short_tag_text(tag));
    if indicated_string(*style, explicit.as_deref()) {
        return STR_TAG;
    }
    match explicit.as_deref() {
        None | Some(LOCAL_TAG) => resolve_plain(text),
        Some(explicit) if resolvable(explicit) => resolve_plain(text),
        Some(_) => STR_TAG,
    }
}

fn is_null(node: &Node<'_>) -> bool {
    // `d.unmarshal` asks this of every node, so the common case — a scalar
    // with no tag of its own — answers without building a tag string.
    if let YamlData::Representation(text, style, None) = &node.data {
        return *style == ScalarStyle::Plain && resolve_plain(text) == NULL_TAG;
    }
    short_tag(node) == NULL_TAG
}

/// `yaml.v3` `resolve` for a node with no tag of its own.
///
/// The table of first characters is `resolveTable`: anything that does not
/// start with a sign, a digit, a `.`, or one of the letters the map holds is
/// a string without ever being parsed. That is why `limit: 1_000` is an
/// integer and `limit: _1.5` is not.
///
/// Timestamps are not resolved: this crate never decodes one, and the tag
/// only ever shows up in a type error's text.
fn resolve_plain(text: &str) -> &'static str {
    if let Some(tag) = resolve_map(text) {
        return tag;
    }
    match hint(text.as_bytes().first().copied()) {
        // Already looked up in the map above, so there is nothing else it
        // can be.
        Hint::None | Hint::InMap => STR_TAG,
        // `strconv.ParseFloat(in, 64)`, on the text as written.
        Hint::Float => {
            if text.parse::<f64>().is_ok() {
                FLOAT_TAG
            } else {
                STR_TAG
            }
        }
        Hint::Number => {
            let plain = text.replace('_', "");
            if parse_int(&plain).is_some() || parse_uint(&plain).is_some() {
                INT_TAG
            } else if is_yaml_float(&plain) && plain.parse::<f64>().is_ok() {
                FLOAT_TAG
            } else {
                STR_TAG
            }
        }
    }
}

/// `yaml.v3` `resolveMap`, the texts that resolve without being parsed.
fn resolve_map(text: &str) -> Option<&'static str> {
    Some(match text {
        "" | "~" | "null" | "Null" | "NULL" => NULL_TAG,
        "true" | "True" | "TRUE" | "false" | "False" | "FALSE" => BOOL_TAG,
        ".nan" | ".NaN" | ".NAN" | ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF"
        | "-.inf" | "-.Inf" | "-.INF" => FLOAT_TAG,
        "<<" => MERGE_TAG,
        _ => return None,
    })
}

/// What `yaml.v3`'s `resolveTable` says about a scalar's first character.
enum Hint {
    /// Not a character any resolver looks at. The scalar is a string.
    None,
    /// Only ever resolved through `resolveMap`.
    InMap,
    /// A leading `.`: a float, or nothing.
    Float,
    /// A sign or a digit: an int, a float, or a timestamp.
    Number,
}

fn hint(first: Option<u8>) -> Hint {
    match first {
        Some(b'+' | b'-') | Some(b'0'..=b'9') => Hint::Number,
        Some(b'.') => Hint::Float,
        Some(b'y' | b'Y' | b'n' | b'N' | b't' | b'T' | b'f' | b'F' | b'o' | b'O' | b'~') => {
            Hint::InMap
        }
        _ => Hint::None,
    }
}

/// The base a prefix asks for, and the digits after it. Go's base-0 parse
/// reads `0x`, `0o`, `0b`, and a bare leading zero as octal.
fn split_base(digits: &str) -> (u32, &str) {
    if let Some(rest) = strip_prefix_either(digits, "0x", "0X") {
        (16, rest)
    } else if let Some(rest) = strip_prefix_either(digits, "0o", "0O") {
        (8, rest)
    } else if let Some(rest) = strip_prefix_either(digits, "0b", "0B") {
        (2, rest)
    } else if digits.len() > 1 && digits.starts_with('0') {
        (8, &digits[1..])
    } else {
        (10, digits)
    }
}

fn strip_prefix_either<'a>(text: &'a str, a: &str, b: &str) -> Option<&'a str> {
    text.strip_prefix(a).or_else(|| text.strip_prefix(b))
}

/// Digits only: `from_str_radix` accepts a sign, so `0x+10` and `++10` have
/// to be turned away here.
fn digits_only(body: &str, radix: u32) -> bool {
    !body.is_empty()
        && body
            .chars()
            .all(|digit| digit.is_ascii() && digit.is_digit(radix))
}

/// `strconv.ParseInt(plain, 0, 64)`. Underscores are stripped by the caller,
/// as `resolve` strips them before it parses.
fn parse_int(plain: &str) -> Option<i64> {
    let (negative, digits) = match plain.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, plain.strip_prefix('+').unwrap_or(plain)),
    };
    let (radix, body) = split_base(digits);
    if !digits_only(body, radix) {
        return None;
    }
    let magnitude = u64::from_str_radix(body, radix).ok()?;
    if negative {
        // `i64::MIN` has no positive counterpart, so compare magnitudes.
        (magnitude <= 1 << 63).then(|| (magnitude as i64).wrapping_neg())
    } else {
        i64::try_from(magnitude).ok()
    }
}

/// `strconv.ParseUint(plain, 0, 64)`, which `resolve` tries next and which
/// takes no sign. It is what makes `18446744073709551615` an `!!int`.
fn parse_uint(plain: &str) -> Option<u64> {
    let (radix, body) = split_base(plain);
    if !digits_only(body, radix) {
        return None;
    }
    u64::from_str_radix(body, radix).ok()
}

/// yaml.v3's `yamlStyleFloat`: `^[-+]?(\.[0-9]+|[0-9]+(\.[0-9]*)?)([eE][-+]?[0-9]+)?$`.
fn is_yaml_float(plain: &str) -> bool {
    let rest = plain.strip_prefix(['-', '+']).unwrap_or(plain);
    let (mantissa, exponent) = match rest.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, Some(exponent)),
        None => (rest, None),
    };
    let mantissa_ok = match mantissa.strip_prefix('.') {
        Some(fraction) => !fraction.is_empty() && fraction.bytes().all(|b| b.is_ascii_digit()),
        None => match mantissa.split_once('.') {
            Some((whole, fraction)) => {
                !whole.is_empty()
                    && whole.bytes().all(|b| b.is_ascii_digit())
                    && fraction.bytes().all(|b| b.is_ascii_digit())
            }
            None => !mantissa.is_empty() && mantissa.bytes().all(|b| b.is_ascii_digit()),
        },
    };
    let exponent_ok = match exponent {
        None => true,
        Some(exponent) => {
            let digits = exponent.strip_prefix(['-', '+']).unwrap_or(exponent);
            !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
        }
    };
    mantissa_ok && exponent_ok
}

fn parse_float(plain: &str) -> Option<f64> {
    plain.replace('_', "").parse::<f64>().ok()
}

/// `yaml.v3` `isMerge`: a `<<` that is untagged, or tagged `!` or `!!merge`.
/// A quoted `"<<"` resolves to `!!str` and stays an ordinary key.
fn is_merge_key(node: &Node<'_>) -> bool {
    let YamlData::Representation(text, style, tag) = &node.data else {
        return false;
    };
    if text != "<<" {
        return false;
    }
    match tag.as_ref().map(|tag| short_tag_text(tag)) {
        None => *style == ScalarStyle::Plain,
        Some(explicit) => explicit == LOCAL_TAG || explicit == MERGE_TAG,
    }
}

#[cfg(test)]
mod tests {
    use super::{is_yaml_float, parse_int, parse_uint, resolve_plain};

    #[test]
    fn ints_resolve_the_way_gos_base_zero_parse_does() {
        assert_eq!(parse_int("10"), Some(10));
        assert_eq!(parse_int("0x10"), Some(16));
        assert_eq!(parse_int("0o17"), Some(15));
        assert_eq!(parse_int("017"), Some(15));
        assert_eq!(parse_int("0b101"), Some(5));
        assert_eq!(parse_int("-12"), Some(-12));
        assert_eq!(parse_int("+12"), Some(12));
        assert_eq!(parse_int("12a"), None);
        assert_eq!(parse_int("0x"), None);
        assert_eq!(parse_int(""), None);
        // A sign may only lead, and `i64::MIN` has no positive counterpart.
        assert_eq!(parse_int("++10"), None);
        assert_eq!(parse_int("0x+10"), None);
        assert_eq!(parse_int("-0x8000000000000000"), Some(i64::MIN));
        assert_eq!(parse_int("0x8000000000000000"), None);
        assert_eq!(parse_uint("0x8000000000000000"), Some(1 << 63));
        assert_eq!(parse_uint("18446744073709551615"), Some(u64::MAX));
        assert_eq!(parse_uint("-1"), None);
    }

    #[test]
    fn floats_match_the_yaml_style_float_regex() {
        assert!(is_yaml_float("1.5"));
        assert!(is_yaml_float(".5"));
        assert!(is_yaml_float("1."));
        assert!(is_yaml_float("-1.5e-3"));
        assert!(is_yaml_float("10"));
        assert!(!is_yaml_float("1.5.5"));
        assert!(!is_yaml_float(".e3"));
        assert!(!is_yaml_float("1e"));
        assert!(!is_yaml_float(""));
    }

    /// `resolveTable` is indexed by the first character of the text as
    /// written, before underscores are stripped.
    #[test]
    fn a_leading_underscore_keeps_a_scalar_a_string() {
        assert_eq!(resolve_plain("1_000"), "!!int");
        assert_eq!(resolve_plain("_1.5"), "!!str");
        assert_eq!(resolve_plain("_1"), "!!str");
        assert_eq!(resolve_plain("1.5"), "!!float");
        assert_eq!(resolve_plain(".5"), "!!float");
        assert_eq!(resolve_plain(".e3"), "!!str");
        assert_eq!(resolve_plain("18446744073709551615"), "!!int");
        assert_eq!(resolve_plain("yes"), "!!str");
        assert_eq!(resolve_plain("<<"), "!!merge");
        assert_eq!(resolve_plain(""), "!!null");
    }
}
