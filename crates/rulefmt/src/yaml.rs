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
//!   is unset rather than a decode failure.
//! * A node of the wrong shape is a type error. They are collected and
//!   printed together, as `yaml.v3` collects `d.terrors`. A duration that
//!   does not parse is not one of those: `model.Duration.UnmarshalYAML`
//!   returns it through `fail`, which ends the decode.
//! * `<<` merge keys are applied here. The loader leaves them in the mapping,
//!   and whether the key was quoted decides whether it merges at all.
//!
//! Positions come from the tree, so they are `yaml.v3`'s positions for block
//! scalars, flow mappings, and anchors alike.

use std::num::NonZero;

use promql_common::model::Duration;
use saphyr::{AnnotatedMapping, MarkedYaml, ScalarStyle, Tag, YamlData, YamlLoader};
use saphyr_parser::Event;

use crate::error::{YamlError, YamlProblem};
use crate::metric::{MetricType, MetricTypeName};
use crate::{Metadata, Position, Rule, RuleGroup, RuleGroups};

/// One node of the parsed document, with its span.
type Node<'a> = MarkedYaml<'a>;
/// The mapping type `Node` uses. Insertion ordered, like a YAML mapping.
type Mapping<'a> = AnnotatedMapping<'a, Node<'a>>;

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
const CORE_SCHEMA_HANDLE: &str = "tag:yaml.org,2002:";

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
    let mut parser = saphyr_parser::Parser::new_from_str(text);
    // One document at a time. Go decodes the first document, then asks for a
    // second one only to warn about it, so a failure after the first document
    // must not reject the file.
    parser.load(&mut loader, false).map_err(syntax)?;
    if let Some(error) = loader.error() {
        return Err(syntax(error.clone()));
    }
    let extra_document = !matches!(
        parser.next_event(),
        None | Some(Ok((Event::StreamEnd, _))) | Some(Ok((Event::Nothing, _)))
    );

    let Some(mut document) = loader.into_documents().into_iter().next() else {
        return Ok(empty_outcome(extra_document));
    };
    resolve_merges(&mut document)?;

    let mut decoder = Decoder {
        ignore_unknown,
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

fn syntax(error: saphyr::ScanError) -> YamlError {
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

// -- decoding ---------------------------------------------------------------

struct Decoder {
    ignore_unknown: bool,
    problems: Vec<YamlProblem>,
}

impl Decoder {
    fn root(&mut self, node: &Node<'_>) -> Result<Loaded, YamlError> {
        let mut groups = Vec::new();
        let mut spans = Vec::new();
        if is_null(node) {
            return Ok(Loaded {
                groups: RuleGroups { groups },
                spans,
            });
        }
        let Some(map) = as_mapping(node) else {
            self.type_error(node, GROUPS_TYPE);
            return Ok(Loaded {
                groups: RuleGroups { groups },
                spans,
            });
        };
        for (key, value) in map {
            let Some(name) = key_text(key) else {
                self.type_error(key, STRING_TYPE);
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
        Ok(Loaded {
            groups: RuleGroups { groups },
            spans,
        })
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
            let Some(map) = as_mapping(item) else {
                self.type_error(item, GROUP_TYPE);
                continue;
            };
            let (group, group_spans) = self.group(map)?;
            groups.push(group);
            spans.push(group_spans);
        }
        Ok((groups, spans))
    }

    fn group(&mut self, map: &Mapping<'_>) -> Result<(RuleGroup, GroupSpans), YamlError> {
        let mut group = RuleGroup::default();
        let mut spans = GroupSpans { rules: Vec::new() };
        for (key, value) in map {
            let Some(name) = key_text(key) else {
                self.type_error(key, STRING_TYPE);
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
            let Some(map) = as_mapping(item) else {
                self.type_error(item, RULE_TYPE);
                continue;
            };
            let (rule, rule_spans) = self.rule(map)?;
            rules.push(rule);
            spans.push(rule_spans);
        }
        Ok((rules, spans))
    }

    fn rule(&mut self, map: &Mapping<'_>) -> Result<(Rule, RuleSpans), YamlError> {
        let mut rule = Rule::default();
        let mut spans = RuleSpans::EMPTY;
        for (key, value) in map {
            let Some(name) = key_text(key) else {
                self.type_error(key, STRING_TYPE);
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
                    let (metadata, type_span) = self.metadata(value);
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
    fn metadata(&mut self, node: &Node<'_>) -> (Option<Metadata>, Position) {
        if is_null(node) {
            return (None, Position::ZERO);
        }
        let Some(map) = as_mapping(node) else {
            self.type_error(node, METADATA_TYPE);
            return (Some(Metadata::default()), Position::ZERO);
        };
        let mut metadata = Metadata::default();
        let mut type_span = Position::ZERO;
        for (key, value) in map {
            let Some(name) = key_text(key) else {
                self.type_error(key, STRING_TYPE);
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
        (Some(metadata), type_span)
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
        let value = match (scalar_text(node), resolve_plain(node)) {
            (Some(text), INT_TAG) => parse_int(text),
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
    fn string_map(&mut self, node: &Node<'_>) -> std::collections::BTreeMap<String, String> {
        let mut out = std::collections::BTreeMap::new();
        if is_null(node) {
            return out;
        }
        let Some(map) = as_mapping(node) else {
            self.type_error(node, STRING_MAP_TYPE);
            return out;
        };
        for (key, value) in map {
            let Some(name) = key_text(key) else {
                self.type_error(key, STRING_TYPE);
                continue;
            };
            if is_null(value) {
                // `d.unmarshal` fails for a null into a string, and
                // `d.mappingType` only inserts when it succeeds.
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
        let tag = node_tag(node);
        let value =
            (tag != SEQ_TAG && tag != MAP_TAG).then(|| scalar_text(node).unwrap_or("").to_owned());
        self.problems.push(YamlProblem::TypeMismatch {
            line: line_of(node),
            tag,
            value,
            type_name: type_name.to_owned(),
        });
    }
}

// -- node inspection --------------------------------------------------------

/// The node under any user tag. `yaml.v3` keeps the tag on the node and still
/// decodes what is underneath, so a `!custom` rule is still a rule.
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

/// A mapping key decoded into a Go `string`, which every scalar can be.
fn key_text<'n>(node: &'n Node<'_>) -> Option<&'n str> {
    if is_null(node) {
        // A null key fails to decode into a string, and `d.mappingStruct`
        // skips the pair.
        return None;
    }
    scalar_text(node)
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
fn node_tag(node: &Node<'_>) -> String {
    match &node.data {
        YamlData::Mapping(_) => MAP_TAG.to_owned(),
        YamlData::Sequence(_) => SEQ_TAG.to_owned(),
        YamlData::Tagged(tag, _) => short_tag(tag),
        YamlData::Representation(..) => resolve_plain(node).to_owned(),
        _ => STR_TAG.to_owned(),
    }
}

fn short_tag(tag: &Tag) -> String {
    if tag.handle == CORE_SCHEMA_HANDLE {
        format!("!!{}", tag.suffix)
    } else {
        format!("{}{}", tag.handle, tag.suffix)
    }
}

/// `yaml.v3` `resolve`, enough of it to name a plain scalar's tag.
///
/// Quoted and block scalars are `!!str` whatever they hold, which is
/// `Node.indicatedString`. Timestamps are not resolved: this crate never
/// decodes one, and the tag only ever shows up in a type error's text.
fn resolve_plain(node: &Node<'_>) -> &'static str {
    let YamlData::Representation(text, style, tag) = &untagged(node).data else {
        return STR_TAG;
    };
    if tag.is_some() || *style != ScalarStyle::Plain {
        return STR_TAG;
    }
    match text.as_ref() {
        "" | "~" | "null" | "Null" | "NULL" => NULL_TAG,
        "true" | "True" | "TRUE" | "false" | "False" | "FALSE" => BOOL_TAG,
        ".nan" | ".NaN" | ".NAN" | ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF"
        | "-.inf" | "-.Inf" | "-.INF" => FLOAT_TAG,
        "<<" => MERGE_TAG,
        other => {
            let plain = other.replace('_', "");
            if parse_int(&plain).is_some() {
                INT_TAG
            } else if is_yaml_float(&plain) {
                FLOAT_TAG
            } else {
                STR_TAG
            }
        }
    }
}

fn is_null(node: &Node<'_>) -> bool {
    match &node.data {
        // A tag makes the node that tag, so `!custom ~` is not null.
        YamlData::Tagged(..) => false,
        YamlData::BadValue => true,
        _ => resolve_plain(node) == NULL_TAG,
    }
}

/// `strconv.ParseInt(plain, 0, 64)`, then `ParseUint`, then the `0b` form
/// yaml.v3 adds on top. Underscores are already stripped by the caller.
fn parse_int(plain: &str) -> Option<i64> {
    let (negative, digits) = match plain.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, plain.strip_prefix('+').unwrap_or(plain)),
    };
    let (radix, body) = if let Some(rest) = strip_prefix_either(digits, "0x", "0X") {
        (16, rest)
    } else if let Some(rest) = strip_prefix_either(digits, "0o", "0O") {
        (8, rest)
    } else if let Some(rest) = strip_prefix_either(digits, "0b", "0B") {
        (2, rest)
    } else if digits.len() > 1 && digits.starts_with('0') {
        // Go's base-0 parse reads a leading zero as octal.
        (8, &digits[1..])
    } else {
        (10, digits)
    };
    if body.is_empty() {
        return None;
    }
    let magnitude = u64::from_str_radix(body, radix).ok()?;
    if negative {
        i64::try_from(magnitude).ok().map(i64::wrapping_neg)
    } else {
        i64::try_from(magnitude).ok()
    }
}

fn strip_prefix_either<'a>(text: &'a str, a: &str, b: &str) -> Option<&'a str> {
    text.strip_prefix(a).or_else(|| text.strip_prefix(b))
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

// -- merge keys -------------------------------------------------------------

fn resolve_merges(node: &mut Node<'_>) -> Result<(), YamlError> {
    match &mut node.data {
        YamlData::Sequence(items) => {
            for item in items {
                resolve_merges(item)?;
            }
        }
        YamlData::Tagged(_, inner) => resolve_merges(inner)?,
        YamlData::Mapping(map) => {
            let mut merge = None;
            let mut kept = Mapping::new();
            for (key, mut value) in std::mem::take(map) {
                if merge.is_none() && is_merge_key(&key) {
                    merge = Some(value);
                    continue;
                }
                resolve_merges(&mut value)?;
                kept.insert(key, value);
            }
            let Some(mut merge) = merge else {
                *map = kept;
                return Ok(());
            };
            resolve_merges(&mut merge)?;
            // The mapping's own keys win over everything merged into it, and
            // within a sequence of maps the first one to define a key wins.
            let mut merged = Mapping::new();
            apply_merge(&mut merged, &merge)?;
            for (key, value) in kept {
                merged.insert(key, value);
            }
            *map = merged;
        }
        _ => {}
    }
    Ok(())
}

/// `yaml.v3` `isMerge`: a plain `<<`, untagged or tagged `!` or `!!merge`.
/// A quoted `"<<"` resolves to `!!str` and stays an ordinary key.
fn is_merge_key(node: &Node<'_>) -> bool {
    let YamlData::Representation(text, style, tag) = &node.data else {
        return false;
    };
    if text != "<<" || *style != ScalarStyle::Plain {
        return false;
    }
    match tag {
        None => true,
        Some(tag) => {
            (tag.handle == "!" && tag.suffix.is_empty())
                || (tag.handle == CORE_SCHEMA_HANDLE && tag.suffix == "merge")
        }
    }
}

/// `yaml.v3` `decoder.merge`: a mapping, or a sequence of mappings. Anything
/// else, including a null and a nested sequence, is `failWantMap`.
fn apply_merge<'a>(out: &mut Mapping<'a>, value: &Node<'a>) -> Result<(), YamlError> {
    match &untagged(value).data {
        YamlData::Mapping(map) => {
            merge_into(out, map);
            Ok(())
        }
        YamlData::Sequence(items) => {
            for item in items {
                let YamlData::Mapping(map) = &untagged(item).data else {
                    return Err(YamlError::BadMerge);
                };
                merge_into(out, map);
            }
            Ok(())
        }
        _ => Err(YamlError::BadMerge),
    }
}

fn merge_into<'a>(out: &mut Mapping<'a>, map: &Mapping<'a>) {
    for (key, value) in map {
        if !out.contains_key(key) {
            out.insert(key.clone(), value.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{is_yaml_float, parse_int};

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
}
