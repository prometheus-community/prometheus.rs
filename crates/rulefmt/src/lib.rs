//! Parse and validate Prometheus recording and alerting rule files.
//!
//! [`parse`] reads one YAML document, checks names, PromQL, and alert
//! templates, and returns the groups together with every problem it found.
//! A validation failure keeps the groups. A YAML failure does not.
//!
//! The messages match `github.com/prometheus/prometheus/model/rulefmt` so a
//! file that Prometheus rejects is rejected here for the same reason. A few
//! differences are deliberate and called out on the types they affect. The
//! one message that is not Prometheus's is the text of a YAML *syntax* error,
//! which is `saphyr`'s wording; see [`YamlError::Syntax`].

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

use serde::Serialize;

pub use error::{
    ErrorLocation, Position, RuleError, RuleFailure, RulefmtError, TemplateKind, Warning,
    YamlError, YamlProblem,
};
pub use metric::{MetricType, MetricTypeName};
// `ParseDurationError` reaches callers through `YamlError::Duration`, and
// `FeatureFlag` is only obtainable from `FEATURE_FLAGS`, so both are
// re-exported: a caller never needs its own git dependency on `promql-common`
// or `promql-parser` at this crate's revision.
pub use promql_common::model::{Duration, ParseDurationError};
pub use promql_parser::{FEATURE_FLAGS, FeatureFlag, Parser, ParserOptions};

/// How [`parse`] treats unknown YAML fields, and which PromQL it accepts.
///
/// `ignore_unknown_fields` corresponds to the boolean Prometheus passes
/// through from `rulefmt.Parse`. It defaults to false, which rejects a key
/// the struct does not have. Names are checked as UTF-8: any non-empty name
/// is accepted, `__name__` is rejected as a label, and `{` or `}` in a
/// recording-rule name is rejected.
///
/// ```
/// use prometheus_rulefmt::{ParseOptions, Parser, ParserOptions};
///
/// // Stock Prometheus.
/// let parser = Parser::default();
/// let options = ParseOptions::new(&parser).ignore_unknown_fields(true);
/// assert!(options.ignore_unknown_fields);
///
/// // `--enable-feature=promql-experimental-functions`.
/// let experimental =
///     Parser::new(ParserOptions::new().with_experimental_functions(true));
/// let options = ParseOptions::new(&experimental);
/// assert!(!options.ignore_unknown_fields);
/// ```
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct ParseOptions<'a> {
    /// Keep keys this crate does not know. False rejects them.
    pub ignore_unknown_fields: bool,
    /// PromQL parser. Experimental gates stay at whatever this parser was
    /// built with. [`Parser::default`] matches stock Prometheus; build one
    /// with [`ParserOptions`] to turn a `--enable-feature` gate on.
    pub parser: &'a Parser,
}

impl<'a> ParseOptions<'a> {
    /// Reject unknown fields.
    #[must_use]
    pub const fn new(parser: &'a Parser) -> Self {
        Self {
            ignore_unknown_fields: false,
            parser,
        }
    }

    /// Keep (`true`) or reject (`false`) keys the rule schema does not have.
    #[must_use]
    pub const fn ignore_unknown_fields(mut self, ignore: bool) -> Self {
        self.ignore_unknown_fields = ignore;
        self
    }

    /// Parse with a different PromQL parser.
    #[must_use]
    pub const fn parser(mut self, parser: &'a Parser) -> Self {
        self.parser = parser;
        self
    }
}

/// A rule file. One YAML document of groups.
///
/// `Serialize` writes what Go's `yaml.Marshal` writes: every field Go tags
/// `omitempty` is skipped when it is empty. There is no `Deserialize`. YAML
/// decoding goes through [`parse`], which follows `yaml.v3`'s rules for raw
/// scalar text, null values, and `<<` merge keys.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct RuleGroups {
    /// Groups in file order.
    pub groups: Vec<RuleGroup>,
}

impl RuleGroups {
    /// Run the semantic checks `RuleGroups.Validate` runs.
    ///
    /// [`parse`] already calls this. Call it directly after building groups
    /// by hand or editing parsed ones. There is no document behind the groups
    /// then, so every error that would carry a `line:col` prefix reports
    /// `0:0`, exactly as Go does when its `ruleGroups` node tree is empty.
    #[must_use]
    pub fn validate(&self, parser: &Parser) -> Vec<RulefmtError> {
        validate::validate(self, &[], parser)
    }
}

/// One group of recording and alerting rules.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct RuleGroup {
    /// Group name. Empty is kept and reported.
    pub name: String,
    /// Evaluation interval. Omitted and `0` are both a zero duration, which
    /// displays as `0s`.
    #[serde(
        serialize_with = "crate::serialize_duration",
        skip_serializing_if = "is_zero_duration"
    )]
    pub interval: Duration,
    /// Query offset. Absent is [`None`]. An explicit `0s` is
    /// [`Some`](Option::Some) of a zero duration.
    #[serde(
        serialize_with = "crate::serialize_opt_duration",
        skip_serializing_if = "Option::is_none"
    )]
    pub query_offset: Option<Duration>,
    /// Alert series limit. Omitted and `0` are both [`None`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<NonZero<i64>>,
    /// Rules in file order.
    pub rules: Vec<Rule>,
    /// Labels added to every alert and recording series in the group.
    ///
    /// Sorted by name. Upstream walks a Go map, so when several labels are
    /// invalid the message order here is alphabetical.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
}

impl Default for RuleGroup {
    fn default() -> Self {
        Self {
            name: String::new(),
            interval: yaml::zero_duration(),
            query_offset: None,
            limit: None,
            rules: Vec::new(),
            labels: BTreeMap::new(),
        }
    }
}

/// One recording rule or one alerting rule.
///
/// Both `record` and `alert` are kept when a file sets both. The file is
/// invalid, and the values are still what was written.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Rule {
    /// Recording-rule name. Empty when this is an alerting rule.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub record: String,
    /// Alert name. Empty when this is a recording rule.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub alert: String,
    /// PromQL text, unchanged. A block scalar keeps the trailing newline
    /// YAML's clip chomping leaves.
    pub expr: String,
    /// `for`. Omitted and zero, including an explicit `0s`, are both [`None`].
    /// A zero [`Some`](Option::Some) set by hand is treated as unset too:
    /// Go stores a plain `model.Duration` that `omitempty` skips at zero.
    #[serde(
        rename = "for",
        serialize_with = "crate::serialize_opt_duration",
        skip_serializing_if = "is_unset_duration"
    )]
    pub for_duration: Option<Duration>,
    /// `keep_firing_for`. Omitted and zero are both [`None`], and a zero
    /// [`Some`](Option::Some) set by hand counts as unset, as for `for`.
    #[serde(
        serialize_with = "crate::serialize_opt_duration",
        skip_serializing_if = "is_unset_duration"
    )]
    pub keep_firing_for: Option<Duration>,
    /// Alert and recording labels. Sorted by name, same as [`RuleGroup::labels`].
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    /// Alert annotations. Sorted by name. Rejected on a recording rule.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: BTreeMap<String, String>,
    /// Recording-rule metadata. Absent and YAML `null` are both [`None`].
    /// An empty mapping is [`Some`](Option::Some) with empty fields.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Metadata>,
}

/// `metadata` on a recording rule.
///
/// `metric_type` is absent when the file omits it or leaves it empty.
/// [`MetricTypeName::Unrecognized`] keeps text that is not an OpenMetrics
/// name, and validation reports it. Help and unit are the decoded strings.
/// YAML decode already rejected bytes that are not UTF-8, which is the check
/// `model.LabelValue.IsValid` performs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Metadata {
    /// Help text. YAML key `help`.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub help: String,
    /// Metric type. YAML key `type`. Empty and omitted are both [`None`],
    /// and an empty [`MetricTypeName::Unrecognized`] set by hand counts as
    /// absent too, since Go stores one `string` that `omitempty` skips.
    #[serde(
        rename = "type",
        serialize_with = "crate::serialize_metric_type",
        skip_serializing_if = "is_absent_metric_type"
    )]
    pub metric_type: Option<MetricTypeName>,
    /// Unit. YAML key `unit`.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub unit: String,
}

/// Groups, validation errors, and warnings from one parse.
///
/// `groups` is [`None`] when the YAML itself is invalid. Validation errors
/// leave the groups in place.
#[derive(Debug)]
#[non_exhaustive]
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
    let Ok(text) = std::str::from_utf8(content) else {
        return fail(RulefmtError::InvalidUtf8);
    };
    // Go's `yaml.v3` only treats the four YAML space characters as blank, so
    // a file holding nothing but `\u{00A0}` or `\x0c` is a document, not an
    // empty file. `str::trim` would strip those and succeed instead.
    if text
        .bytes()
        .all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
    {
        return ParseResult {
            groups: Some(RuleGroups::default()),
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
    let errors = validate::validate(&loaded.groups, &loaded.spans, options.parser);
    ParseResult {
        groups: Some(loaded.groups),
        errors,
        warnings,
    }
}

/// Read `path` and [`parse`] it.
///
/// Every error is prefixed with the path. Warnings are not. A read failure
/// is `{path}: {error}` and carries no groups: it is a
/// [`RulefmtError::InFile`] wrapping a [`RulefmtError::Read`], so the
/// [`std::io::Error`] is two [`std::error::Error::source`] steps away and a
/// caller can match on [`std::io::Error::kind`] rather than on the text.
#[must_use]
pub fn parse_file(path: impl AsRef<Path>, options: &ParseOptions<'_>) -> ParseResult {
    let path = path.as_ref();
    let path_string = path.display().to_string();
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) => return fail(in_file(&path_string, RulefmtError::Read(err))),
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

fn is_zero_duration(duration: &Duration) -> bool {
    duration.as_nanos_i64() == 0
}

/// `for` and `keep_firing_for`: Go holds a plain `model.Duration`, so absent
/// and zero are the same value and `omitempty` skips both.
pub(crate) fn is_unset_duration(duration: &Option<Duration>) -> bool {
    duration.is_none_or(|duration| duration.as_nanos_i64() == 0)
}

/// `metadata.type`: Go holds a plain `string`, so absent and empty are the
/// same value and `omitempty` skips both.
pub(crate) fn is_absent_metric_type(metric_type: &Option<MetricTypeName>) -> bool {
    match metric_type {
        None => true,
        Some(MetricTypeName::Unrecognized(text)) => text.is_empty(),
        Some(MetricTypeName::Known(_)) => false,
    }
}

fn serialize_duration<S: serde::Serializer>(
    duration: &Duration,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&duration.to_string())
}

fn serialize_opt_duration<S: serde::Serializer>(
    duration: &Option<Duration>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match duration {
        Some(duration) => serialize_duration(duration, serializer),
        None => serializer.serialize_none(),
    }
}

fn serialize_metric_type<S: serde::Serializer>(
    metric_type: &Option<MetricTypeName>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match metric_type {
        Some(metric_type) => serializer.serialize_str(metric_type.as_str()),
        None => serializer.serialize_none(),
    }
}
