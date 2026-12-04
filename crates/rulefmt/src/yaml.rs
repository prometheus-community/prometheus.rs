//! YAML loading, in the shape scrape.rs uses for Prometheus config.
//!
//! The text is parsed to a [`serde_yaml::Value`]. Unknown fields are rejected
//! from that value, then it is deserialized into the rule types. Aliases are
//! resolved by serde_yaml. `<<` merge keys are applied here, because
//! serde_yaml leaves them in the mapping.
//!
//! serde_yaml values do not carry token positions. Spans for rule errors are
//! recovered from the original text, which is what `yaml.v3` prints.

use std::collections::BTreeMap;
use std::fmt;
use std::num::NonZero;

use promql_common::model::Duration;
use serde::de::{self, Deserializer, Visitor};
use serde::{Deserialize, Serializer};
use serde_yaml::{Mapping, Value};

use crate::error::{YamlError, YamlProblem};
use crate::metric::{MetricType, MetricTypeName};
use crate::{Position, RuleGroup, RuleGroups};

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

pub(crate) struct RuleSpans {
    pub record: Position,
    pub alert: Position,
    pub expr: Position,
    pub metadata: Position,
    pub meta_type: Position,
    pub meta_help: Position,
    pub meta_unit: Position,
}

impl RuleSpans {
    pub(crate) fn empty() -> Self {
        Self {
            record: Position::ZERO,
            alert: Position::ZERO,
            expr: Position::ZERO,
            metadata: Position::ZERO,
            meta_type: Position::ZERO,
            meta_help: Position::ZERO,
            meta_unit: Position::ZERO,
        }
    }
}

const GROUP_FIELDS: &[&str] = &[
    "name",
    "interval",
    "query_offset",
    "limit",
    "rules",
    "labels",
];
const RULE_FIELDS: &[&str] = &[
    "record",
    "alert",
    "expr",
    "for",
    "keep_firing_for",
    "labels",
    "annotations",
    "metadata",
];
const META_FIELDS: &[&str] = &["help", "type", "unit"];

pub(crate) fn load(text: &str, ignore_unknown: bool) -> Result<Outcome, YamlError> {
    let mut extra_document = false;
    let mut parsed = None;
    for document in serde_yaml::Deserializer::from_str(text) {
        if parsed.is_some() {
            extra_document = true;
            break;
        }
        parsed = Some(Value::deserialize(document).map_err(yaml_decode)?);
    }
    let Some(mut value) = parsed else {
        return Ok(empty_outcome(false));
    };
    resolve_merges(&mut value)?;
    if value.is_null() {
        return Ok(empty_outcome(extra_document));
    }
    if !ignore_unknown {
        check_unknown(text, &value)?;
    }
    let groups: RuleGroups = serde_yaml::from_value(value).map_err(yaml_decode)?;
    let spans = align_spans(&groups.groups, collect_spans(text));
    Ok(Outcome {
        loaded: Loaded { groups, spans },
        extra_document,
    })
}

fn empty_outcome(extra_document: bool) -> Outcome {
    Outcome {
        loaded: Loaded {
            groups: RuleGroups { groups: Vec::new() },
            spans: Vec::new(),
        },
        extra_document,
    }
}

fn yaml_decode(err: serde_yaml::Error) -> YamlError {
    YamlError::Decode(err.to_string())
}

pub(crate) fn zero_duration() -> Duration {
    Duration::parse("0").expect("0 is a valid duration")
}

pub(crate) fn deserialize_duration<'de, D>(deserializer: D) -> Result<Duration, D::Error>
where
    D: Deserializer<'de>,
{
    let text = deserialize_string_or_scalar(deserializer)?;
    Duration::parse(&text).map_err(de::Error::custom)
}

/// `for` and `keep_firing_for`. Zero is unset, so it is [`None`].
pub(crate) fn deserialize_unset_duration<'de, D>(
    deserializer: D,
) -> Result<Option<Duration>, D::Error>
where
    D: Deserializer<'de>,
{
    let duration = deserialize_duration(deserializer)?;
    Ok((duration.as_nanos_i64() != 0).then_some(duration))
}

/// Alert `limit`. Zero is omitted, so it is [`None`].
pub(crate) fn deserialize_limit<'de, D>(deserializer: D) -> Result<Option<NonZero<i64>>, D::Error>
where
    D: Deserializer<'de>,
{
    struct Limit;

    impl Visitor<'_> for Limit {
        type Value = Option<NonZero<i64>>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("an integer limit")
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
            Ok(NonZero::new(value))
        }

        fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
            let value = i64::try_from(value).map_err(E::custom)?;
            Ok(NonZero::new(value))
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
            if value.is_empty() {
                return Ok(None);
            }
            let value = value.parse::<i64>().map_err(E::custom)?;
            Ok(NonZero::new(value))
        }
    }

    deserializer.deserialize_any(Limit)
}

pub(crate) fn deserialize_metric_type<'de, D>(
    deserializer: D,
) -> Result<Option<MetricTypeName>, D::Error>
where
    D: Deserializer<'de>,
{
    let text = deserialize_string_or_scalar(deserializer)?;
    if text.is_empty() {
        return Ok(None);
    }
    Ok(Some(match MetricType::parse(&text) {
        Some(metric_type) => MetricTypeName::Known(metric_type),
        None => MetricTypeName::Unrecognized(text),
    }))
}

pub(crate) fn serialize_metric_type<S>(
    metric_type: &Option<MetricTypeName>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    match metric_type {
        Some(metric_type) => serializer.serialize_str(metric_type.as_str()),
        None => serializer.serialize_none(),
    }
}

pub(crate) fn deserialize_opt_duration<'de, D>(
    deserializer: D,
) -> Result<Option<Duration>, D::Error>
where
    D: Deserializer<'de>,
{
    struct OptDuration;

    impl Visitor<'_> for OptDuration {
        type Value = Option<Duration>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a duration or null")
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
            Duration::parse(value).map(Some).map_err(E::custom)
        }

        fn visit_string<E: de::Error>(self, value: String) -> Result<Self::Value, E> {
            self.visit_str(&value)
        }

        fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
            Duration::parse(&value.to_string())
                .map(Some)
                .map_err(E::custom)
        }

        fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
            Duration::parse(&value.to_string())
                .map(Some)
                .map_err(E::custom)
        }
    }

    deserializer.deserialize_any(OptDuration)
}

pub(crate) fn serialize_duration<S>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    serializer.serialize_str(&duration.to_string())
}

pub(crate) fn serialize_opt_duration<S>(
    duration: &Option<Duration>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    match duration {
        Some(duration) => serialize_duration(duration, serializer),
        None => serializer.serialize_none(),
    }
}

/// Accepts a string or a YAML scalar, matching scrape.rs `deserialize_string_or_scalar`.
pub(crate) fn deserialize_string_or_scalar<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    struct StringOrScalar;

    impl Visitor<'_> for StringOrScalar {
        type Value = String;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a string or scalar value")
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
            Ok(value.to_owned())
        }

        fn visit_string<E: de::Error>(self, value: String) -> Result<Self::Value, E> {
            Ok(value)
        }

        fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
            Ok(value.to_string())
        }

        fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
            Ok(value.to_string())
        }

        fn visit_f64<E: de::Error>(self, value: f64) -> Result<Self::Value, E> {
            Ok(value.to_string())
        }

        fn visit_bool<E: de::Error>(self, value: bool) -> Result<Self::Value, E> {
            Ok(value.to_string())
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(String::new())
        }
    }

    deserializer.deserialize_any(StringOrScalar)
}

pub(crate) fn deserialize_string_map<'de, D>(
    deserializer: D,
) -> Result<BTreeMap<String, String>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    match value {
        Value::Null => Ok(BTreeMap::new()),
        Value::Mapping(map) => {
            let mut out = BTreeMap::new();
            for (key, child) in map {
                let name = key
                    .as_str()
                    .ok_or_else(|| de::Error::custom("mapping key must be a string"))?;
                let text = scalar_string(&child)
                    .ok_or_else(|| de::Error::custom("cannot unmarshal value into a string"))?;
                out.insert(name.to_owned(), text);
            }
            Ok(out)
        }
        _ => Err(de::Error::custom(
            "cannot unmarshal value into a string map",
        )),
    }
}

fn scalar_string(value: &Value) -> Option<String> {
    match value {
        Value::Null => Some(String::new()),
        Value::Bool(flag) => Some(flag.to_string()),
        Value::Number(number) => Some(number.to_string()),
        Value::String(text) => Some(text.clone()),
        Value::Sequence(_) | Value::Mapping(_) | Value::Tagged(_) => None,
    }
}

fn check_unknown(text: &str, value: &Value) -> Result<(), YamlError> {
    let mut problems = Vec::new();
    if let Value::Mapping(map) = value {
        unknown_keys(text, map, &["groups"], "rulefmt.RuleGroups", &mut problems);
        if let Some(Value::Sequence(groups)) = mapping_get(map, "groups") {
            for group in groups {
                check_group(text, group, &mut problems);
            }
        }
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(YamlError::Problems(problems))
    }
}

fn check_group(text: &str, value: &Value, problems: &mut Vec<YamlProblem>) {
    let Value::Mapping(map) = value else {
        return;
    };
    unknown_keys(text, map, GROUP_FIELDS, "rulefmt.RuleGroup", problems);
    if let Some(Value::Sequence(rules)) = mapping_get(map, "rules") {
        for rule in rules {
            check_rule(text, rule, problems);
        }
    }
}

fn check_rule(text: &str, value: &Value, problems: &mut Vec<YamlProblem>) {
    let Value::Mapping(map) = value else {
        return;
    };
    unknown_keys(text, map, RULE_FIELDS, "rulefmt.Rule", problems);
    if let Some(Value::Mapping(meta)) = mapping_get(map, "metadata") {
        unknown_keys(text, meta, META_FIELDS, "metadata.Metadata", problems);
    }
}

fn unknown_keys(
    text: &str,
    map: &Mapping,
    allowed: &[&str],
    type_name: &str,
    problems: &mut Vec<YamlProblem>,
) {
    for key in map.keys() {
        let Some(name) = key.as_str() else {
            problems.push(YamlProblem::NonStringKey);
            continue;
        };
        if !allowed.contains(&name) {
            problems.push(YamlProblem::UnknownField {
                line: key_line(text, name),
                name: name.to_owned(),
                type_name: type_name.to_owned(),
            });
        }
    }
}

fn mapping_get<'a>(map: &'a Mapping, key: &str) -> Option<&'a Value> {
    map.get(Value::String(key.to_owned()))
}

fn key_line(text: &str, key: &str) -> u32 {
    for (index, line) in text.lines().enumerate() {
        if yaml_key(line) == Some(key) {
            return (index + 1) as u32;
        }
    }
    0
}

fn resolve_merges(value: &mut Value) -> Result<(), YamlError> {
    match value {
        Value::Sequence(items) => {
            for item in items {
                resolve_merges(item)?;
            }
        }
        Value::Tagged(tagged) => resolve_merges(&mut tagged.value)?,
        Value::Mapping(map) => {
            let mut merge = map.shift_remove(Value::String("<<".to_owned()));
            for child in map.values_mut() {
                resolve_merges(child)?;
            }
            if let Some(merge) = merge.as_mut() {
                resolve_merges(merge)?;
                let mut base = Mapping::new();
                apply_merge(&mut base, merge)?;
                for (key, child) in map.iter() {
                    base.insert(key.clone(), child.clone());
                }
                *map = base;
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
    Ok(())
}

fn apply_merge(out: &mut Mapping, value: &Value) -> Result<(), YamlError> {
    match value {
        Value::Mapping(map) => {
            for (key, child) in map {
                if !out.contains_key(key) {
                    out.insert(key.clone(), child.clone());
                }
            }
            Ok(())
        }
        Value::Sequence(items) => {
            for item in items {
                apply_merge(out, item)?;
            }
            Ok(())
        }
        Value::Null => Ok(()),
        Value::Tagged(tagged) => apply_merge(out, &tagged.value),
        Value::Bool(_) | Value::Number(_) | Value::String(_) => Err(YamlError::BadMerge),
    }
}

fn align_spans(groups: &[RuleGroup], spans: Vec<GroupSpans>) -> Vec<GroupSpans> {
    let mut spans = spans.into_iter();
    groups
        .iter()
        .map(|group| {
            let mut span = spans.next().unwrap_or(GroupSpans { rules: Vec::new() });
            if span.rules.len() < group.rules.len() {
                span.rules.resize_with(group.rules.len(), RuleSpans::empty);
            } else {
                span.rules.truncate(group.rules.len());
            }
            span
        })
        .collect()
}

fn collect_spans(text: &str) -> Vec<GroupSpans> {
    let mut groups = Vec::new();
    let mut current: Option<RuleScan> = None;
    for (index, line) in text.lines().enumerate() {
        let line_no = (index + 1) as u32;
        if is_rule_start(line) {
            push_rule(&mut groups, &mut current);
            if groups.is_empty() {
                groups.push(GroupSpans { rules: Vec::new() });
            }
            current = Some(RuleScan {
                span: RuleSpans::empty(),
                meta_indent: None,
            });
        } else if is_group_item(line) {
            push_rule(&mut groups, &mut current);
            groups.push(GroupSpans { rules: Vec::new() });
            continue;
        }
        if let Some(scan) = current.as_mut() {
            fill_span(scan, line_no, line);
        }
    }
    push_rule(&mut groups, &mut current);
    groups
}

struct RuleScan {
    span: RuleSpans,
    meta_indent: Option<usize>,
}

fn push_rule(groups: &mut [GroupSpans], current: &mut Option<RuleScan>) {
    if let Some(scan) = current.take()
        && let Some(group) = groups.last_mut()
    {
        group.rules.push(scan.span);
    }
}

fn fill_span(scan: &mut RuleScan, line_no: u32, line: &str) {
    let Some(key) = yaml_key(line) else {
        return;
    };
    let indent = line.len() - line.trim_start().len();
    match key {
        "record" => {
            if let Some(pos) = value_pos(line, line_no, key) {
                scan.span.record = pos;
            }
        }
        "alert" => {
            if let Some(pos) = value_pos(line, line_no, key) {
                scan.span.alert = pos;
            }
        }
        "expr" => {
            if let Some(pos) = value_pos(line, line_no, key) {
                scan.span.expr = pos;
            }
        }
        "metadata" => {
            scan.meta_indent = Some(indent);
            if value_text(line, key).is_some_and(|value| value.starts_with('{'))
                && let Some(pos) = value_pos(line, line_no, key)
            {
                scan.span.metadata = pos;
            }
        }
        "help" | "type" | "unit" if scan.meta_indent.is_some_and(|meta| indent > meta) => {
            if scan.span.metadata == Position::ZERO
                && let Some(pos) = key_pos(line, line_no, key)
            {
                scan.span.metadata = pos;
            }
            if let Some(pos) = value_pos(line, line_no, key) {
                match key {
                    "help" => scan.span.meta_help = pos,
                    "type" => scan.span.meta_type = pos,
                    "unit" => scan.span.meta_unit = pos,
                    _ => {}
                }
            }
        }
        _ => {}
    }
}

fn is_rule_start(line: &str) -> bool {
    let Some(rest) = line.trim_start().strip_prefix('-') else {
        return false;
    };
    let rest = rest.trim_start();
    rest.starts_with('&')
        || rest.starts_with('*')
        || rest.starts_with("<<")
        || matches!(
            yaml_key(line),
            Some(
                "record"
                    | "alert"
                    | "expr"
                    | "for"
                    | "keep_firing_for"
                    | "labels"
                    | "annotations"
                    | "metadata"
            )
        )
}

fn is_group_item(line: &str) -> bool {
    line.trim_start().starts_with("- ") && !is_rule_start(line)
}

fn yaml_key(line: &str) -> Option<&str> {
    let trimmed = line.trim_start();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return None;
    }
    let body = trimmed.strip_prefix("- ").unwrap_or(trimmed).trim_start();
    let len = body
        .bytes()
        .take_while(|byte| *byte != b':' && !byte.is_ascii_whitespace())
        .count();
    if len == 0 || body.as_bytes().get(len) != Some(&b':') {
        return None;
    }
    Some(&body[..len])
}

fn value_text<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let body = line_body(line)?;
    let rest = body.strip_prefix(key)?;
    let rest = rest.strip_prefix(':')?;
    let rest = rest.trim_start();
    if rest.is_empty() || rest.starts_with('#') {
        None
    } else {
        Some(rest)
    }
}

fn value_pos(line: &str, line_no: u32, key: &str) -> Option<Position> {
    let body = line_body(line)?;
    if !body.starts_with(key) || body.as_bytes().get(key.len()) != Some(&b':') {
        return None;
    }
    let prefix = line.len() - body.len();
    let after = &body[key.len() + 1..];
    let spaces = after
        .chars()
        .take_while(|c| *c == ' ' || *c == '\t')
        .count();
    let value = &after[spaces..];
    if value.is_empty()
        || value.starts_with('#')
        || value.starts_with('|')
        || value.starts_with('>')
    {
        return None;
    }
    Some(Position::new(
        line_no,
        (prefix + key.len() + 1 + spaces) as u32 + 1,
    ))
}

fn key_pos(line: &str, line_no: u32, key: &str) -> Option<Position> {
    let body = line_body(line)?;
    if !body.starts_with(key) || body.as_bytes().get(key.len()) != Some(&b':') {
        return None;
    }
    let prefix = line.len() - body.len();
    Some(Position::new(line_no, prefix as u32 + 1))
}

fn line_body(line: &str) -> Option<&str> {
    let trimmed = line.trim_start();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return None;
    }
    Some(trimmed.strip_prefix("- ").unwrap_or(trimmed).trim_start())
}
