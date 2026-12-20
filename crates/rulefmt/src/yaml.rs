//! YAML loading and decoding.
//!
//! `saphyr-parser` turns the document into events. They are kept here as a
//! flat list of nodes shaped like `yaml.v3`'s: each has the raw text the file
//! wrote, its tag, and its position, and an alias points at its target. A
//! string field can then take the text as written, so `expr: 0x10` stays
//! `0x10`, and an error can say where it is.
//!
//! [`Decoder`] follows `go.yaml.in/yaml/v3`'s `decoder`:
//!
//! * A null leaves its field at the zero value. A null mapping key and a null
//!   item in a sequence of structs are skipped.
//! * A node of the wrong shape is a type error. They are collected and
//!   reported together. A bad duration is not one: it ends the decode.
//! * A mapping that repeats a key is reported and not decoded at all.
//! * `<<` is applied as its mapping is decoded, so one inside an ignored
//!   field does no harm.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::num::NonZero;

use promql_common::model::Duration;
use saphyr_parser::{Event, Parser, ScalarStyle, ScanError, Span, StrInput, Tag};

use crate::error::{ParseError, YamlProblem};
use crate::number::{is_decimal_float, parse_int, underscores_ok};
use crate::{Metadata, Position, Rule, RuleFile, RuleGroup};

type Result<T> = std::result::Result<T, ParseError>;

const NULL: &str = "!!null";
const STR: &str = "!!str";
const BOOL: &str = "!!bool";
const INT: &str = "!!int";
const FLOAT: &str = "!!float";
const SEQ: &str = "!!seq";
const MAP: &str = "!!map";
const MERGE: &str = "!!merge";

/// How many nodes may be decoded on top of the ones the document holds, which
/// takes aliases. Go's limit is a ratio that works out to about this many.
const ALIAS_BUDGET: usize = 400_000;

/// How deeply `<<` may nest. An anchor that merges itself never stops.
const MAX_MERGE_DEPTH: usize = 255;

pub(crate) struct Outcome {
    pub file: RuleFile,
    /// One list per group, one entry per rule.
    pub spans: Vec<Vec<RuleSpans>>,
    pub extra_document: bool,
}

/// Where the `yaml.Node` fields of Go's `RuleNode` point.
///
/// A field the file left out keeps [`Position::ZERO`], which is the zero
/// `yaml.Node` Go prints as `0:0`.
#[derive(Clone, Copy, Default)]
pub(crate) struct RuleSpans {
    pub record: Position,
    pub alert: Position,
    pub expr: Position,
    pub metadata: Position,
    pub meta_type: Position,
}

/// Decode the first document of `text`. A second one, broken or not, only
/// sets [`Outcome::extra_document`].
pub(crate) fn load(text: &str, ignore_unknown: bool) -> Result<Outcome> {
    let mut parser = Parser::new_from_str(text);
    let nodes = load_document(&mut parser)?;
    let extra_document = !matches!(
        parser.next_event(),
        None | Some(Ok((Event::StreamEnd | Event::Nothing, _)))
    );
    let mut decoder = Decoder {
        nodes: &nodes,
        ignore_unknown,
        budget: nodes.len() + ALIAS_BUDGET,
        problems: Vec::new(),
    };
    let (groups, spans) = if nodes.is_empty() {
        Default::default()
    } else {
        decoder.root()?
    };
    if !decoder.problems.is_empty() {
        return Err(ParseError::Problems(decoder.problems));
    }
    Ok(Outcome {
        file: RuleFile { groups },
        spans,
        extra_document,
    })
}

// -- nodes ------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Scalar,
    Sequence,
    Mapping,
    /// An alias, and the node it stands for.
    Alias(usize),
}

struct Node<'a> {
    kind: Kind,
    /// `yaml.v3` `Node.ShortTag`.
    tag: Cow<'static, str>,
    /// Raw text of a scalar, empty for anything else.
    value: Cow<'a, str>,
    /// Items, or keys and values in turn.
    children: Vec<usize>,
    position: Position,
}

impl Node<'_> {
    fn is_null(&self) -> bool {
        self.kind == Kind::Scalar && self.tag == NULL
    }

    /// A quoted `"<<"` is an ordinary key.
    fn is_merge(&self) -> bool {
        self.tag == MERGE && self.value == "<<"
    }
}

/// The nodes of the next document, root first. Empty when there is none.
fn load_document<'a>(parser: &mut Parser<'a, StrInput<'a>>) -> Result<Vec<Node<'a>>> {
    let mut nodes: Vec<Node<'a>> = Vec::new();
    let mut open: Vec<usize> = Vec::new();
    let mut anchors = HashMap::new();
    while let Some(event) = parser.next_event() {
        let (event, span) =
            event.map_err(|error: ScanError| ParseError::Syntax(error.to_string()))?;
        let id = nodes.len();
        let mut value = Cow::Borrowed("");
        let (kind, tag, anchor) = match event {
            Event::Scalar(text, style, anchor, tag) => {
                let implied = if style == ScalarStyle::Plain {
                    resolve(&text)
                } else {
                    STR
                };
                value = text;
                (Kind::Scalar, short_tag(tag.as_deref(), implied), anchor)
            }
            Event::SequenceStart(anchor, tag) => {
                (Kind::Sequence, short_tag(tag.as_deref(), SEQ), anchor)
            }
            Event::MappingStart(anchor, tag) => {
                (Kind::Mapping, short_tag(tag.as_deref(), MAP), anchor)
            }
            Event::Alias(anchor) => (Kind::Alias(anchors[&anchor]), Cow::Borrowed(""), 0),
            Event::SequenceEnd | Event::MappingEnd => {
                open.pop();
                continue;
            }
            Event::DocumentEnd => break,
            _ => continue,
        };
        if let Some(parent) = open.last() {
            nodes[*parent].children.push(id);
        }
        if matches!(kind, Kind::Sequence | Kind::Mapping) {
            open.push(id);
        }
        if anchor > 0 {
            anchors.insert(anchor, id);
        }
        nodes.push(Node {
            kind,
            tag,
            value,
            children: Vec::new(),
            position: position(span),
        });
    }
    Ok(nodes)
}

fn position(span: Span) -> Position {
    let clamp = |at| u32::try_from(at).unwrap_or(u32::MAX);
    Position::new(clamp(span.start.line()), clamp(span.start.col() + 1))
}

/// The tag a node was given, or `implied` when it has none or only a `!`.
fn short_tag(tag: Option<&Tag>, implied: &'static str) -> Cow<'static, str> {
    match tag.map(|tag| format!("{}{}", tag.handle, tag.suffix)) {
        Some(tag) if tag != "!" => match tag.strip_prefix("tag:yaml.org,2002:") {
            Some(core) => format!("!!{core}").into(),
            None => tag.into(),
        },
        _ => implied.into(),
    }
}

/// `yaml.v3` `resolve`: the tag of a plain scalar. Timestamps count as
/// strings, since no field here can tell the difference.
fn resolve(text: &str) -> &'static str {
    match text {
        "" | "~" | "null" | "Null" | "NULL" => return NULL,
        "true" | "True" | "TRUE" | "false" | "False" | "FALSE" => return BOOL,
        ".nan" | ".NaN" | ".NAN" | ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF"
        | "-.inf" | "-.Inf" | "-.INF" => return FLOAT,
        "<<" => return MERGE,
        _ => {}
    }
    // The first character decides what the rest may be, so `1_000` is a
    // number and `_1000` is not.
    match text.as_bytes()[0] {
        b'.' if underscores_ok(text) && is_decimal_float(&text.replace('_', "")) => FLOAT,
        b'+' | b'-' | b'0'..=b'9' => {
            let plain = text.replace('_', "");
            if parse_int(&plain).is_some() {
                INT
            } else if is_decimal_float(&plain) {
                FLOAT
            } else {
                STR
            }
        }
        _ => STR,
    }
}

// -- decoding ---------------------------------------------------------------

struct Decoder<'n> {
    nodes: &'n [Node<'n>],
    ignore_unknown: bool,
    /// How many more nodes may be decoded.
    budget: usize,
    problems: Vec<YamlProblem>,
}

/// Decodes one field from its name and value. False when there is no such
/// field.
type Field<'f, 'n> = dyn FnMut(&mut Decoder<'n>, &'n str, usize) -> Result<bool> + 'f;

impl<'n> Decoder<'n> {
    /// The node to decode for `id`, looking through an alias.
    fn get(&mut self, id: usize) -> Result<&'n Node<'n>> {
        self.budget = self
            .budget
            .checked_sub(1)
            .ok_or_else(|| ParseError::Syntax("document contains excessive aliasing".to_owned()))?;
        let mut node = &self.nodes[id];
        if let Kind::Alias(target) = node.kind {
            node = &self.nodes[target];
        }
        // `resolve` takes a tag such as `!!int` only on text that fits it.
        if node.kind == Kind::Scalar && matches!(&*node.tag, NULL | BOOL | INT | FLOAT) {
            let actual = resolve(&node.value);
            if actual != node.tag && (actual != INT || node.tag != FLOAT) {
                return Err(ParseError::Syntax(format!(
                    "cannot decode {actual} `{}` as a {}",
                    node.value, node.tag
                )));
            }
        }
        Ok(node)
    }

    /// Where `id` is written, which for an alias is the alias.
    fn position(&self, id: usize) -> Position {
        self.nodes[id].position
    }

    fn type_error(&mut self, node: &Node<'_>, type_name: &'static str) {
        // A mapping has its keys checked before anything asks for its type.
        if node.kind == Kind::Mapping && self.repeats_a_key(node) {
            return;
        }
        self.problems.push(YamlProblem::TypeMismatch {
            line: node.position.line,
            tag: node.tag.to_string(),
            value: (node.tag != SEQ && node.tag != MAP).then(|| node.value.to_string()),
            type_name,
        });
    }

    /// `decoder.mapping`: hand every pair of `node` to `field`.
    fn mapping(
        &mut self,
        node: &'n Node<'n>,
        type_name: &'static str,
        field: &mut Field<'_, 'n>,
    ) -> Result<()> {
        if node.kind != Kind::Mapping {
            self.type_error(node, type_name);
            return Ok(());
        }
        self.pairs(node, type_name, &mut None, 0, field)
    }

    /// The pairs `node` writes itself, then the ones it merges in. `seen` is
    /// set once inside a merge, where the first to define a key wins.
    fn pairs(
        &mut self,
        node: &'n Node<'n>,
        type_name: &'static str,
        seen: &mut Option<HashSet<&'n str>>,
        depth: usize,
        field: &mut Field<'_, 'n>,
    ) -> Result<()> {
        if self.repeats_a_key(node) {
            return Ok(());
        }
        let mut merge = None;
        for &[key, value] in node.children.as_chunks().0 {
            if self.nodes[key].is_merge() {
                merge = Some(value);
                continue;
            }
            let Some(name) = self.text(key)? else {
                continue;
            };
            if seen.as_mut().is_some_and(|seen| !seen.insert(name)) {
                continue;
            }
            if !field(self, name, value)? && !self.ignore_unknown {
                self.problems.push(YamlProblem::UnknownField {
                    line: self.position(key).line,
                    name: name.to_owned(),
                    type_name,
                });
            }
        }
        let Some(merge) = merge else {
            return Ok(());
        };
        if depth == MAX_MERGE_DEPTH {
            return Err(ParseError::Syntax("merge keys nest too deeply".to_owned()));
        }
        if seen.is_none() {
            let mut own = HashSet::new();
            for key in node.children.iter().step_by(2) {
                let key = self.get(*key)?;
                // Go compares resolved keys here, so a number does not hide
                // the same digits merged in as text.
                if !matches!(&*key.tag, NULL | INT | FLOAT | BOOL) {
                    own.insert(&*key.value);
                }
            }
            *seen = Some(own);
        }
        let sources = match &self.nodes[merge] {
            node if node.kind == Kind::Sequence => &node.children[..],
            _ => &[merge],
        };
        for source in sources {
            let source = self.get(*source)?;
            if source.kind != Kind::Mapping {
                return Err(ParseError::BadMerge);
            }
            if !source.is_null() {
                self.pairs(source, type_name, seen, depth + 1, field)?;
            }
        }
        Ok(())
    }

    /// Report each pair of equal keys. They are compared as text, so `name`
    /// and `"name"` are equal.
    fn repeats_a_key(&mut self, node: &Node<'_>) -> bool {
        let before = self.problems.len();
        let mut keys = node
            .children
            .iter()
            .step_by(2)
            .map(|key| &self.nodes[*key])
            .filter(|key| !matches!(key.kind, Kind::Alias(_)));
        while let Some(first) = keys.next() {
            for key in keys.clone() {
                if key.kind == first.kind && key.value == first.value {
                    self.problems.push(YamlProblem::DuplicateKey {
                        line: key.position.line,
                        name: key.value.to_string(),
                        first_line: first.position.line,
                    });
                }
            }
        }
        self.problems.len() > before
    }

    /// A sequence of structs.
    fn list<T>(
        &mut self,
        id: usize,
        type_name: &'static str,
        mut item: impl FnMut(&mut Self, &'n Node<'n>) -> Result<T>,
    ) -> Result<Vec<T>> {
        let node = self.get(id)?;
        let mut out = Vec::new();
        if node.is_null() {
            return Ok(out);
        }
        if node.kind != Kind::Sequence {
            self.type_error(node, type_name);
            return Ok(out);
        }
        out.reserve(node.children.len());
        for child in &node.children {
            let child = self.get(*child)?;
            if !child.is_null() {
                out.push(item(self, child)?);
            }
        }
        Ok(out)
    }

    /// A Go `string`: the text as written, whatever it resolves to.
    fn text(&mut self, id: usize) -> Result<Option<&'n str>> {
        self.text_as(id, "string")
    }

    /// Text for a Go type that is a `string` underneath.
    fn text_as(&mut self, id: usize, type_name: &'static str) -> Result<Option<&'n str>> {
        let node = self.get(id)?;
        if node.is_null() {
            return Ok(None);
        }
        if node.kind != Kind::Scalar {
            self.type_error(node, type_name);
            return Ok(None);
        }
        Ok(Some(&node.value))
    }

    fn string(&mut self, id: usize) -> Result<String> {
        Ok(self.text(id)?.unwrap_or_default().to_owned())
    }

    fn duration(&mut self, id: usize) -> Result<Option<Duration>> {
        Ok(self.text(id)?.map(Duration::parse).transpose()?)
    }

    /// A duration that is zero when the file leaves it out.
    fn duration_or_zero(&mut self, id: usize) -> Result<Duration> {
        Ok(self.duration(id)?.unwrap_or_else(crate::zero_duration))
    }

    /// A Go `int`, where zero is the same as absent. A float is truncated.
    fn limit(&mut self, id: usize) -> Result<Option<NonZero<i64>>> {
        let node = self.get(id)?;
        if node.is_null() {
            return Ok(None);
        }
        let plain = node.value.replace('_', "");
        let value = match &*node.tag {
            INT => parse_int(&plain),
            FLOAT => parse_int(&plain).or_else(|| {
                let float = plain.parse::<f64>().ok()?;
                // Saturates, which leaves anything too large out of range.
                (!float.is_nan()).then_some(float as i128)
            }),
            _ => None,
        };
        let Some(value) = value.and_then(|value| i64::try_from(value).ok()) else {
            self.type_error(node, "int");
            return Ok(None);
        };
        Ok(NonZero::new(value))
    }

    /// A Go `map[string]string`. A null value is an empty string.
    fn string_map(&mut self, id: usize) -> Result<BTreeMap<String, String>> {
        let node = self.get(id)?;
        let mut out = BTreeMap::new();
        if !node.is_null() {
            self.mapping(node, "map[string]string", &mut |decoder, name, value| {
                out.insert(name.to_owned(), decoder.string(value)?);
                Ok(true)
            })?;
        }
        Ok(out)
    }

    fn root(&mut self) -> Result<(Vec<RuleGroup>, Vec<Vec<RuleSpans>>)> {
        let mut groups = Vec::new();
        let node = self.get(0)?;
        if !node.is_null() {
            self.mapping(node, "rulefmt.RuleGroups", &mut |decoder, name, value| {
                if name != "groups" {
                    return Ok(false);
                }
                groups = decoder.list(value, "[]rulefmt.RuleGroup", Self::group)?;
                Ok(true)
            })?;
        }
        Ok(groups.into_iter().unzip())
    }

    fn group(&mut self, node: &'n Node<'n>) -> Result<(RuleGroup, Vec<RuleSpans>)> {
        let mut group = RuleGroup::default();
        let mut spans = Vec::new();
        self.mapping(node, "rulefmt.RuleGroup", &mut |decoder, name, value| {
            match name {
                "name" => group.name = decoder.string(value)?,
                "interval" => group.interval = decoder.duration_or_zero(value)?,
                "query_offset" => group.query_offset = decoder.duration(value)?,
                "limit" => group.limit = decoder.limit(value)?,
                "rules" => {
                    let rules = decoder.list(value, "[]rulefmt.Rule", Self::rule)?;
                    (group.rules, spans) = rules.into_iter().unzip();
                }
                "labels" => group.labels = decoder.string_map(value)?,
                _ => return Ok(false),
            }
            Ok(true)
        })?;
        Ok((group, spans))
    }

    fn rule(&mut self, node: &'n Node<'n>) -> Result<(Rule, RuleSpans)> {
        let mut rule = Rule::default();
        let mut spans = RuleSpans::default();
        self.mapping(node, "rulefmt.Rule", &mut |decoder, name, value| {
            match name {
                "record" => {
                    rule.record = decoder.string(value)?;
                    spans.record = decoder.position(value);
                }
                "alert" => {
                    rule.alert = decoder.string(value)?;
                    spans.alert = decoder.position(value);
                }
                "expr" => {
                    rule.expr = decoder.string(value)?;
                    spans.expr = decoder.position(value);
                }
                "for" => rule.for_duration = decoder.duration_or_zero(value)?,
                "keep_firing_for" => rule.keep_firing_for = decoder.duration_or_zero(value)?,
                "labels" => rule.labels = decoder.string_map(value)?,
                "annotations" => rule.annotations = decoder.string_map(value)?,
                "metadata" => {
                    spans.metadata = decoder.position(value);
                    (rule.metadata, spans.meta_type) = decoder.metadata(value)?;
                }
                _ => return Ok(false),
            }
            Ok(true)
        })?;
        Ok((rule, spans))
    }

    /// `metadata`, and where its `type` is.
    fn metadata(&mut self, id: usize) -> Result<(Option<Metadata>, Position)> {
        let node = self.get(id)?;
        if node.is_null() {
            return Ok((None, Position::ZERO));
        }
        let mut metadata = Metadata::default();
        let mut type_position = Position::ZERO;
        self.mapping(node, "metadata.Metadata", &mut |decoder, name, value| {
            match name {
                "help" => metadata.help = decoder.string(value)?,
                "unit" => metadata.unit = decoder.string(value)?,
                "type" => {
                    type_position = decoder.position(value);
                    metadata.metric_type = decoder
                        .text_as(value, "model.MetricType")?
                        .unwrap_or_default()
                        .to_owned();
                }
                _ => return Ok(false),
            }
            Ok(true)
        })?;
        Ok((Some(metadata), type_position))
    }
}

#[cfg(test)]
mod tests {
    use super::resolve;

    #[test]
    fn plain_scalars_resolve_like_yaml_v3() {
        for (text, tag) in [
            ("1_000", "!!int"),
            ("18446744073709551615", "!!int"),
            ("1.5", "!!float"),
            (".5", "!!float"),
            ("", "!!null"),
            ("<<", "!!merge"),
            ("True", "!!bool"),
            // The first character is looked at before underscores go.
            ("_1", "!!str"),
            ("_1.5", "!!str"),
            (".e3", "!!str"),
            ("0x1p4", "!!str"),
            ("yes", "!!str"),
        ] {
            assert_eq!(resolve(text), tag, "{text}");
        }
    }
}
