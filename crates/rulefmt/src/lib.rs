//! Parse and validate Prometheus recording and alerting rule files.
//!
//! [`parse`] decodes one YAML document, and checks its names, PromQL, and
//! alert templates. A file that does not decode is a [`ParseError`]. One that
//! does comes back as a [`Parsed`], with every problem found in it.
//!
//! The messages match `github.com/prometheus/prometheus/model/rulefmt` so a
//! file that Prometheus rejects is rejected here for the same reason. A few
//! differences are deliberate and called out on the types they affect. The
//! one message that is not Prometheus's is the text of a YAML *syntax* error,
//! which is `saphyr-parser`'s wording; see [`ParseError::Syntax`].

mod check;
mod error;
mod number;
mod template;
mod validate;
mod yaml;

use std::collections::BTreeMap;
use std::num::NonZero;

use serde::Serialize;

pub use error::{
    ParseError, Position, RuleError, RuleFailure, TemplateKind, ValidationError, Warning,
    YamlProblem,
};
// `ParseDurationError` reaches callers through `ParseError::Duration`, and
// `FeatureFlag` is only obtainable from `FEATURE_FLAGS`, so both are
// re-exported: a caller never needs its own git dependency on `promql-common`
// or `promql-parser` at this crate's revision.
pub use promql_common::model::{Duration, ParseDurationError};
pub use promql_parser::{FEATURE_FLAGS, FeatureFlag, Parser, ParserOptions};

/// The label that holds the metric name, which no rule may set.
const METRIC_NAME_LABEL: &str = "__name__";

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
}

/// A rule file. One YAML document of groups.
///
/// `Serialize` writes what Go's `yaml.Marshal` writes: every field Go tags
/// `omitempty` is skipped when it is empty. There is no `Deserialize`. YAML
/// decoding goes through [`parse`], which follows `yaml.v3`'s rules for raw
/// scalar text, null values, and `<<` merge keys.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct RuleFile {
    /// Groups in file order.
    pub groups: Vec<RuleGroup>,
}

impl RuleFile {
    /// Run the semantic checks `RuleGroups.Validate` runs.
    ///
    /// [`parse`] already calls this. Call it directly after building groups
    /// by hand or editing parsed ones. There is no document behind the groups
    /// then, so every error that would carry a `line:col` prefix reports
    /// `0:0`, exactly as Go does when its `ruleGroups` node tree is empty.
    #[must_use]
    pub fn validate(&self, parser: &Parser) -> Vec<ValidationError> {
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
    #[serde(serialize_with = "serialize_duration", skip_serializing_if = "is_zero")]
    pub interval: Duration,
    /// Query offset. Absent is [`None`]. An explicit `0s` is
    /// [`Some`](Option::Some) of a zero duration.
    #[serde(
        serialize_with = "serialize_opt_duration",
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
            interval: zero_duration(),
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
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
    /// `for`: how long the alert must hold before it fires. Zero when the
    /// file leaves it out.
    #[serde(
        rename = "for",
        serialize_with = "serialize_duration",
        skip_serializing_if = "is_zero"
    )]
    pub for_duration: Duration,
    /// How long the alert goes on after it clears. Zero when the file leaves
    /// it out.
    #[serde(serialize_with = "serialize_duration", skip_serializing_if = "is_zero")]
    pub keep_firing_for: Duration,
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

impl Rule {
    /// The alert name, or the recorded metric when this is not an alert.
    #[must_use]
    pub fn name(&self) -> &str {
        if self.alert.is_empty() {
            &self.record
        } else {
            &self.alert
        }
    }
}

impl Default for Rule {
    fn default() -> Self {
        Self {
            record: String::new(),
            alert: String::new(),
            expr: String::new(),
            for_duration: zero_duration(),
            keep_firing_for: zero_duration(),
            labels: BTreeMap::new(),
            annotations: BTreeMap::new(),
            metadata: None,
        }
    }
}

/// `metadata` on a recording rule, as the file wrote it. An empty field is the
/// same as an absent one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Metadata {
    /// Help text.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub help: String,
    /// Metric type, YAML key `type`. Validation reports one that is not an
    /// OpenMetrics type.
    #[serde(rename = "type", skip_serializing_if = "String::is_empty")]
    pub metric_type: String,
    /// Unit.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub unit: String,
}

/// A rule file that decoded, and what is wrong with it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Parsed {
    /// The file, also when `errors` is not empty.
    pub file: RuleFile,
    /// What Prometheus would reject the file for, in the order it reports.
    pub errors: Vec<ValidationError>,
    /// Notices that do not reject the file.
    pub warnings: Vec<Warning>,
}

/// Parse `content` and validate it.
///
/// Empty input is a file with no groups. Only the first document is read.
/// Anything after it, even a syntax error, is one
/// [`Warning::MultipleDocuments`].
///
/// # Errors
///
/// When the file does not decode. Prometheus decodes it twice and prints that
/// error twice. It is reported once here.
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
/// let parsed = parse(yaml, &ParseOptions::new(&parser))?;
/// assert!(parsed.errors.is_empty());
///
/// let group = &parsed.file.groups[0];
/// assert_eq!(group.name, "example");
/// assert_eq!(group.interval.to_string(), "30s");
/// let rule = &group.rules[0];
/// assert_eq!(rule.name(), "InstanceDown");
/// assert_eq!(rule.expr, "up == 0");
/// assert_eq!(rule.for_duration.to_string(), "5m");
/// assert_eq!(rule.labels["severity"], "page");
/// # Ok::<(), prometheus_rulefmt::ParseError>(())
/// ```
pub fn parse(content: &[u8], options: &ParseOptions<'_>) -> Result<Parsed, ParseError> {
    let text = std::str::from_utf8(content).map_err(|_| ParseError::InvalidUtf8)?;
    let outcome = yaml::load(text, options.ignore_unknown_fields)?;
    Ok(Parsed {
        errors: validate::validate(&outcome.file, &outcome.spans, options.parser),
        file: outcome.file,
        warnings: outcome
            .extra_document
            .then_some(Warning::MultipleDocuments)
            .into_iter()
            .collect(),
    })
}

fn zero_duration() -> Duration {
    Duration::from_millis(0).expect("zero is in range")
}

fn is_zero(duration: &Duration) -> bool {
    duration.as_nanos_i64() == 0
}

fn serialize_duration<S: serde::Serializer>(
    duration: &Duration,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_str(duration)
}

fn serialize_opt_duration<S: serde::Serializer>(
    duration: &Option<Duration>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match duration {
        Some(duration) => serializer.collect_str(duration),
        None => serializer.serialize_none(),
    }
}
