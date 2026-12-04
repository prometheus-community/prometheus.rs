//! Parse and validate Prometheus recording and alerting rule files.
//!
//! [`parse`] reads one YAML document, checks names, PromQL, and alert
//! templates, and returns the groups together with every problem it found.
//! A validation failure keeps the groups. A YAML failure does not.
//!
//! The messages match `github.com/prometheus/prometheus/model/rulefmt` so a
//! file that Prometheus rejects is rejected here for the same reason. A few
//! differences are deliberate and called out on the types they affect.

mod check;
mod error;
mod metric;
mod names;
mod template;
mod validate;
mod yaml;

use std::collections::BTreeMap;
use std::num::NonZero;
use std::path::Path;

use serde::{Deserialize, Serialize};

pub use error::{
    ErrorLocation, Position, RuleError, RuleFailure, RulefmtError, TemplateKind, Warning,
    YamlError, YamlProblem,
};
pub use metric::{MetricType, MetricTypeName};
pub use promql_common::model::Duration;
pub use promql_parser::Parser;

/// How [`parse`] treats unknown YAML fields.
///
/// `ignore_unknown_fields` corresponds to the boolean Prometheus passes
/// through from `rulefmt.Parse`. It defaults to false, which rejects a key
/// the struct does not have. Names are checked as UTF-8: any non-empty name
/// is accepted, `__name__` is rejected as a label, and `{` or `}` in a
/// recording-rule name is rejected.
#[derive(Debug, Clone, Copy)]
pub struct ParseOptions<'a> {
    /// Keep keys this crate does not know. False rejects them.
    pub ignore_unknown_fields: bool,
    /// PromQL parser. Experimental gates stay at whatever this parser was
    /// built with. [`Parser::default`] matches stock Prometheus.
    pub parser: &'a Parser,
}

impl<'a> ParseOptions<'a> {
    /// Reject unknown fields.
    #[must_use]
    pub fn new(parser: &'a Parser) -> Self {
        Self {
            ignore_unknown_fields: false,
            parser,
        }
    }
}

/// A rule file. One YAML document of groups.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuleGroups {
    /// Groups in file order.
    #[serde(default)]
    pub groups: Vec<RuleGroup>,
}

/// One group of recording and alerting rules.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuleGroup {
    /// Group name. Empty is kept and reported.
    #[serde(
        default,
        deserialize_with = "crate::yaml::deserialize_string_or_scalar"
    )]
    pub name: String,
    /// Evaluation interval. Omitted and `0` are both a zero duration, which
    /// displays as `0s`.
    #[serde(
        default = "crate::yaml::zero_duration",
        deserialize_with = "crate::yaml::deserialize_duration",
        serialize_with = "crate::yaml::serialize_duration"
    )]
    pub interval: Duration,
    /// Query offset. Absent is [`None`]. An explicit `0s` is
    /// [`Some`](Option::Some) of a zero duration.
    #[serde(
        default,
        deserialize_with = "crate::yaml::deserialize_opt_duration",
        serialize_with = "crate::yaml::serialize_opt_duration",
        skip_serializing_if = "Option::is_none"
    )]
    pub query_offset: Option<Duration>,
    /// Alert series limit. Omitted and `0` are both [`None`].
    #[serde(
        default,
        deserialize_with = "crate::yaml::deserialize_limit",
        skip_serializing_if = "Option::is_none"
    )]
    pub limit: Option<NonZero<i64>>,
    /// Rules in file order.
    #[serde(default)]
    pub rules: Vec<Rule>,
    /// Labels added to every alert and recording series in the group.
    ///
    /// Sorted by name. Upstream walks a Go map, so when several labels are
    /// invalid the message order here is alphabetical.
    #[serde(default, deserialize_with = "crate::yaml::deserialize_string_map")]
    pub labels: BTreeMap<String, String>,
}

/// One recording rule or one alerting rule.
///
/// Both `record` and `alert` are kept when a file sets both. The file is
/// invalid, and the values are still what was written.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rule {
    /// Recording-rule name. Empty when this is an alerting rule.
    #[serde(
        default,
        deserialize_with = "crate::yaml::deserialize_string_or_scalar"
    )]
    pub record: String,
    /// Alert name. Empty when this is a recording rule.
    #[serde(
        default,
        deserialize_with = "crate::yaml::deserialize_string_or_scalar"
    )]
    pub alert: String,
    /// PromQL text, unchanged. A block scalar keeps the trailing newline
    /// YAML's clip chomping leaves.
    #[serde(
        default,
        deserialize_with = "crate::yaml::deserialize_string_or_scalar"
    )]
    pub expr: String,
    /// `for`. Omitted and zero, including an explicit `0s`, are both [`None`].
    #[serde(
        rename = "for",
        default,
        deserialize_with = "crate::yaml::deserialize_unset_duration",
        serialize_with = "crate::yaml::serialize_opt_duration",
        skip_serializing_if = "Option::is_none"
    )]
    pub for_duration: Option<Duration>,
    /// `keep_firing_for`. Omitted and zero are both [`None`].
    #[serde(
        default,
        deserialize_with = "crate::yaml::deserialize_unset_duration",
        serialize_with = "crate::yaml::serialize_opt_duration",
        skip_serializing_if = "Option::is_none"
    )]
    pub keep_firing_for: Option<Duration>,
    /// Alert and recording labels. Sorted by name, same as [`RuleGroup::labels`].
    #[serde(default, deserialize_with = "crate::yaml::deserialize_string_map")]
    pub labels: BTreeMap<String, String>,
    /// Alert annotations. Sorted by name. Rejected on a recording rule.
    #[serde(default, deserialize_with = "crate::yaml::deserialize_string_map")]
    pub annotations: BTreeMap<String, String>,
    /// Recording-rule metadata. Absent and YAML `null` are both [`None`].
    /// An empty mapping is [`Some`](Option::Some) with empty fields.
    #[serde(default)]
    pub metadata: Option<Metadata>,
}

/// `metadata` on a recording rule.
///
/// `metric_type` is absent when the file omits it or leaves it empty.
/// [`MetricTypeName::Unrecognized`] keeps text that is not an OpenMetrics
/// name, and validation reports it. Help and unit are the decoded strings.
/// YAML decode already rejected bytes that are not UTF-8, which is the check
/// `model.LabelValue.IsValid` performs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Metadata {
    /// Help text. YAML key `help`.
    #[serde(
        default,
        deserialize_with = "crate::yaml::deserialize_string_or_scalar"
    )]
    pub help: String,
    /// Metric type. YAML key `type`. Empty and omitted are both [`None`].
    #[serde(
        default,
        rename = "type",
        deserialize_with = "crate::yaml::deserialize_metric_type",
        serialize_with = "crate::yaml::serialize_metric_type",
        skip_serializing_if = "Option::is_none"
    )]
    pub metric_type: Option<MetricTypeName>,
    /// Unit. YAML key `unit`.
    #[serde(
        default,
        deserialize_with = "crate::yaml::deserialize_string_or_scalar"
    )]
    pub unit: String,
}

/// Groups, validation errors, and warnings from one parse.
///
/// `groups` is [`None`] when the YAML itself is invalid. Validation errors
/// leave the groups in place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseResult {
    /// Decoded groups, when the YAML document decoded.
    pub groups: Option<RuleGroups>,
    /// YAML failures and semantic errors, in the order Prometheus reports them.
    pub errors: Vec<RulefmtError>,
    /// Warnings. A second YAML document produces
    /// [`Warning::MultipleDocuments`] and does not discard the first document.
    pub warnings: Vec<Warning>,
}

/// Parse `content` and validate it.
///
/// Empty input and whitespace succeed with an empty group list. Bytes that
/// are not UTF-8 fail before YAML. Only the first document is validated.
/// Further documents, or a syntax error after a finished first document,
/// add one warning and keep the first document. The warning text is
/// `Multiple document yaml rules files are not supported, only the first document is processed`.
///
/// A YAML syntax error is reported once. Prometheus decodes the file twice
/// and emits that error twice. The text of the error is the same.
///
/// ```
/// use prometheus_rulefmt::{ParseOptions, Parser, parse};
///
/// let yaml = br#"
/// groups:
/// - name: example
///   interval: 30s
///   rules:
///   - alert: InstanceDown
///     expr: up == 0
///     for: 5m
///     labels:
///       severity: page
/// "#;
///
/// let parser = Parser::default();
/// let result = parse(yaml, &ParseOptions::new(&parser));
/// assert!(result.errors.is_empty());
/// assert!(result.warnings.is_empty());
///
/// let group = &result.groups.expect("yaml decoded").groups[0];
/// assert_eq!(group.name, "example");
/// assert_eq!(group.interval.to_string(), "30s");
/// let rule = &group.rules[0];
/// assert_eq!(rule.alert, "InstanceDown");
/// assert!(rule.record.is_empty());
/// assert_eq!(rule.expr, "up == 0");
/// assert_eq!(rule.for_duration.unwrap().to_string(), "5m");
/// assert_eq!(rule.labels["severity"], "page");
/// ```
#[must_use]
pub fn parse(content: &[u8], options: &ParseOptions<'_>) -> ParseResult {
    let text = match std::str::from_utf8(content) {
        Ok(text) => text,
        Err(_) => return fail(RulefmtError::InvalidUtf8),
    };
    if text.trim().is_empty() {
        return ParseResult {
            groups: Some(RuleGroups { groups: Vec::new() }),
            errors: Vec::new(),
            warnings: Vec::new(),
        };
    }

    let outcome = match yaml::load(text, options.ignore_unknown_fields) {
        Ok(outcome) => outcome,
        Err(error) => return fail(RulefmtError::Yaml(error)),
    };
    let loaded = outcome.loaded;

    let mut warnings = Vec::new();
    if outcome.extra_document {
        warnings.push(Warning::MultipleDocuments);
    }
    let errors = validate::validate(&loaded, options.parser);
    ParseResult {
        groups: Some(loaded.groups),
        errors,
        warnings,
    }
}

/// Read `path` and [`parse`] it.
///
/// Every error is prefixed with the path. Warnings are not. A read failure
/// is `{path}: {error}` and carries no groups.
#[must_use]
pub fn parse_file(path: impl AsRef<Path>, options: &ParseOptions<'_>) -> ParseResult {
    let path = path.as_ref();
    let path_string = path.display().to_string();
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) => {
            return fail(in_file(
                &path_string,
                RulefmtError::Read {
                    message: err.to_string(),
                },
            ));
        }
    };
    let mut result = parse(&bytes, options);
    result.errors = result
        .errors
        .into_iter()
        .map(|err| in_file(&path_string, err))
        .collect();
    result
}

fn fail(error: RulefmtError) -> ParseResult {
    ParseResult {
        groups: None,
        errors: vec![error],
        warnings: Vec::new(),
    }
}

fn in_file(path: &str, source: RulefmtError) -> RulefmtError {
    RulefmtError::InFile {
        path: path.to_string(),
        source: Box::new(source),
    }
}
