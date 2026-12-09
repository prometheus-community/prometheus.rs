use std::fmt;

/// 1-based line and column of a YAML value.
///
/// `0:0` is the zero `yaml.Node` upstream prints for a field that was not in
/// the file, and for group-level errors. Upstream's group node embeds
/// `yaml.Node` and that embedded node stays at zero, so those messages are
/// `0:0` even when the group itself has a real position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Position {
    /// 1-based line. Zero when the node is absent.
    pub line: u32,
    /// 1-based column. Zero when the node is absent.
    pub column: u32,
}

impl Position {
    pub(crate) const ZERO: Self = Self { line: 0, column: 0 };

    pub(crate) fn new(line: u32, column: u32) -> Self {
        Self { line, column }
    }
}

/// Where a rule error points.
///
/// One position prints `line:col:`. Two print both, which is how "record and
/// alert are both set" is reported. [`ErrorLocation::None`] is a label,
/// annotation, or template error, which upstream attaches to no YAML node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorLocation {
    /// No `line:col` prefix.
    None,
    /// A single node.
    One(Position),
    /// Two nodes, printed in order.
    Two(Position, Position),
}

impl fmt::Display for ErrorLocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ErrorLocation::None => Ok(()),
            ErrorLocation::One(position) => write!(f, "{}:{}: ", position.line, position.column),
            ErrorLocation::Two(first, second) => write!(
                f,
                "{}:{}: {}:{}: ",
                first.line, first.column, second.line, second.column
            ),
        }
    }
}

/// A notice that does not reject the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Warning {
    /// The file has more than one YAML document. The first document is kept.
    MultipleDocuments,
}

impl Warning {
    /// The Prometheus warning sentence.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Warning::MultipleDocuments => {
                "Multiple document yaml rules files are not supported, only the first document is processed"
            }
        }
    }
}

impl fmt::Display for Warning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why one rule failed validation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RuleFailure {
    /// Both `record` and `alert` are set.
    #[error("only one of 'record' and 'alert' must be set")]
    BothRecordAndAlert,
    /// Neither `record` nor `alert` is set.
    #[error("one of 'record' or 'alert' must be set")]
    NeitherRecordNorAlert,
    /// `expr` is missing.
    #[error("field 'expr' must be set in rule")]
    MissingExpr,
    /// PromQL parse or type-check failed. `detail` is the parser message.
    #[error("could not parse expression: {detail}")]
    BadExpr {
        /// Parser or type-check text, without the "could not parse expression" prefix.
        detail: String,
    },
    /// A recording rule has annotations.
    #[error("invalid field 'annotations' in recording rule")]
    AnnotationsOnRecordingRule,
    /// A recording rule has `for`.
    #[error("invalid field 'for' in recording rule")]
    ForOnRecordingRule,
    /// A recording rule has `keep_firing_for`.
    #[error("invalid field 'keep_firing_for' in recording rule")]
    KeepFiringForOnRecordingRule,
    /// A recording-rule name contains `{` or `}`.
    #[error("braces present in the recording rule name; should it be in expr?: {name}")]
    BracesInRecordingName {
        /// The recording-rule name as written.
        name: String,
    },
    /// `metadata.type` is not an OpenMetrics metric type.
    #[error("invalid metric type {metric_type:?} in recording rule")]
    InvalidMetricType {
        /// The type text from the file.
        metric_type: String,
    },
    /// An alerting rule has `metadata`.
    #[error("invalid field 'metadata' in alerting rule")]
    MetadataOnAlert,
    /// A rule label name is empty or is `__name__`.
    #[error("invalid label name: {name}")]
    InvalidLabel {
        /// The label name.
        name: String,
    },
    /// An annotation name is empty.
    #[error("invalid annotation name: {name}")]
    InvalidAnnotation {
        /// The annotation name.
        name: String,
    },
    /// An alert label or annotation template did not parse.
    #[error("{kind} {key:?}: {detail}")]
    Template {
        /// Whether the template was a label or an annotation.
        kind: TemplateKind,
        /// Map key that held the template.
        key: String,
        /// Template parser message.
        detail: String,
    },
}

/// Label or annotation, for a template error.
///
/// A tag on [`RuleFailure::Template`], not an error of its own, so it
/// implements [`Display`](fmt::Display) and not [`std::error::Error`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TemplateKind {
    /// A label value.
    Label,
    /// An annotation value.
    Annotation,
}

impl TemplateKind {
    /// The word Prometheus prints in front of the template's key.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            TemplateKind::Label => "label",
            TemplateKind::Annotation => "annotation",
        }
    }
}

impl fmt::Display for TemplateKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One semantic error on a rule, in the shape of `rulefmt.Error`.
///
/// Group and rule names are quoted with Rust's string [`Debug`] format.
/// For ordinary ASCII that is the same text as Go `%q`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{location}group {group:?}, rule {rule}, {rule_name:?}: {failure}")]
#[non_exhaustive]
pub struct RuleError {
    /// Group name. May be empty when the group itself has no name.
    pub group: String,
    /// 1-based index of the rule inside its group.
    pub rule: u32,
    /// Alert name when `alert` is set, otherwise the recording-rule name.
    pub rule_name: String,
    /// YAML positions to print in front of the message.
    pub location: ErrorLocation,
    /// What failed on this rule. Also this error's
    /// [`source`](std::error::Error::source).
    #[source]
    pub failure: RuleFailure,
}

/// One type error `yaml.v3` collects while decoding a document.
///
/// Prometheus prints all of them in one `yaml: unmarshal errors:` block,
/// in the order the decoder walked the document.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum YamlProblem {
    /// A key the Go struct does not have. Only reported when
    /// `ignore_unknown_fields` is false, which is `KnownFields(true)`.
    #[error("line {line}: field {name} not found in type {type_name}")]
    UnknownField {
        /// 1-based line of the key.
        line: u32,
        /// The unknown key.
        name: String,
        /// Go type name Prometheus prints, such as `rulefmt.Rule`.
        type_name: String,
    },
    /// The same key twice in one mapping. Keys are compared by their text,
    /// so `name` and `"name"` collide. `yaml.v3` reports every pair it finds
    /// and then leaves the mapping undecoded.
    #[error("line {line}: mapping key {name:?} already defined at line {first_line}")]
    DuplicateKey {
        /// 1-based line of the repeat.
        line: u32,
        /// The key text.
        name: String,
        /// 1-based line the key was first written on.
        first_line: u32,
    },
    /// A node could not be decoded into the Go type of the field it fills.
    #[error("line {line}: cannot unmarshal {tag}{} into {type_name}", quoted(.value))]
    TypeMismatch {
        /// 1-based line of the node.
        line: u32,
        /// Resolved YAML tag of the node, such as `!!seq` or `!!str`.
        tag: String,
        /// Scalar text, when the node was a scalar. Collections print no value.
        value: Option<String>,
        /// Go type name the node was being decoded into.
        type_name: String,
    },
}

/// `yaml.v3` `decoder.terror`: a scalar's text is shown, truncated past ten
/// characters, and a collection shows nothing.
fn quoted(value: &Option<String>) -> String {
    let Some(value) = value else {
        return String::new();
    };
    if value.chars().count() > 10 {
        let head: String = value.chars().take(7).collect();
        format!(" `{head}...`")
    } else {
        format!(" `{value}`")
    }
}

/// A YAML failure. Groups are not returned for any of these.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum YamlError {
    /// The document is not well-formed YAML. The text is the parser's, which
    /// is the one place this crate does not reproduce `yaml.v3` wording.
    #[error("yaml: {0}")]
    Syntax(String),
    /// Type errors collected while decoding, printed as one block.
    #[error("{}", format_problems(.0))]
    Problems(Vec<YamlProblem>),
    /// A duration field did not parse. `model.Duration.UnmarshalYAML` returns
    /// this error straight out of the decoder, so it ends the decode and
    /// prints on its own.
    ///
    /// `#[error("{0}")]` rather than `#[error(transparent)]`: the inner error
    /// has to stay reachable through [`std::error::Error::source`], and
    /// `transparent` would forward `source` to the inner error's own (empty)
    /// source instead.
    #[error("{0}")]
    Duration(#[from] promql_common::model::ParseDurationError),
    /// A `<<` merge value was not a mapping or a sequence of mappings.
    #[error("yaml: map merge requires map or sequence of maps as the value")]
    BadMerge,
}

fn format_problems(problems: &[YamlProblem]) -> String {
    let mut out = String::from("yaml: unmarshal errors:");
    for problem in problems {
        out.push_str("\n  ");
        out.push_str(&problem.to_string());
    }
    out
}

/// A failure from [`crate::parse`] or [`crate::parse_file`].
///
/// Not [`Clone`] or [`PartialEq`]: [`RulefmtError::Read`] holds the
/// [`std::io::Error`] the read failed with, so a caller can match on
/// [`std::io::Error::kind`] instead of on its text.
///
/// Every variant that wraps another error keeps it reachable through
/// [`std::error::Error::source`], so a [`RulefmtError::InFile`] from
/// [`crate::parse_file`] chains down to the [`std::io::Error`] or to the
/// [`YamlError`] underneath it.
///
/// [`Display`](fmt::Display) and [`Error`](std::error::Error) are written
/// out rather than derived. `thiserror` would hand
/// [`source`](std::error::Error::source) the `Box` itself, so a caller would
/// have to downcast to `Box<RulefmtError>` to walk the chain.
#[derive(Debug)]
#[non_exhaustive]
pub enum RulefmtError {
    /// The file bytes are not UTF-8.
    InvalidUtf8,
    /// The YAML document did not decode.
    Yaml(YamlError),
    /// A group has an empty name.
    EmptyGroupName,
    /// The same group name appears twice. The name is placed inside quotes
    /// without further escaping, which is how Prometheus prints it.
    DuplicateGroup {
        /// The repeated group name.
        name: String,
    },
    /// A group label name is empty or is `__name__`.
    InvalidGroupLabel {
        /// The label name.
        name: String,
    },
    /// A semantic error attached to one rule.
    Rule(RuleError),
    /// [`crate::parse_file`] could not read the path. Wrapped in
    /// [`RulefmtError::InFile`] by the time a caller sees it.
    Read(std::io::Error),
    /// [`crate::parse_file`] prefixes every error with the path.
    InFile {
        /// Path passed to [`crate::parse_file`].
        path: String,
        /// The error from reading or parsing that file.
        source: Box<RulefmtError>,
    },
}

impl fmt::Display for RulefmtError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RulefmtError::InvalidUtf8 => f.write_str("yaml: input is not valid UTF-8"),
            RulefmtError::Yaml(error) => write!(f, "{error}"),
            RulefmtError::EmptyGroupName => f.write_str("0:0: Groupname must not be empty"),
            RulefmtError::DuplicateGroup { name } => {
                write!(f, "0:0: groupname: \"{name}\" is repeated in the same file")
            }
            RulefmtError::InvalidGroupLabel { name } => write!(f, "invalid label name: {name}"),
            RulefmtError::Rule(error) => write!(f, "{error}"),
            RulefmtError::Read(error) => write!(f, "{error}"),
            RulefmtError::InFile { path, source } => write!(f, "{path}: {source}"),
        }
    }
}

impl std::error::Error for RulefmtError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            RulefmtError::Yaml(error) => Some(error),
            RulefmtError::Rule(error) => Some(error),
            RulefmtError::Read(error) => Some(error),
            RulefmtError::InFile { source, .. } => Some(&**source),
            RulefmtError::InvalidUtf8
            | RulefmtError::EmptyGroupName
            | RulefmtError::DuplicateGroup { .. }
            | RulefmtError::InvalidGroupLabel { .. } => None,
        }
    }
}

impl From<YamlError> for RulefmtError {
    fn from(error: YamlError) -> Self {
        RulefmtError::Yaml(error)
    }
}

impl From<RuleError> for RulefmtError {
    fn from(error: RuleError) -> Self {
        RulefmtError::Rule(error)
    }
}

impl From<std::io::Error> for RulefmtError {
    fn from(error: std::io::Error) -> Self {
        RulefmtError::Read(error)
    }
}
