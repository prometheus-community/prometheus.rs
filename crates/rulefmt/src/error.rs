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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, thiserror::Error)]
pub enum TemplateKind {
    /// A label value.
    #[error("label")]
    Label,
    /// An annotation value.
    #[error("annotation")]
    Annotation,
}

/// One semantic error on a rule, in the shape of `rulefmt.Error`.
///
/// Group and rule names are quoted with Rust's string [`Debug`] format.
/// For ordinary ASCII that is the same text as Go `%q`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{location}group {group:?}, rule {rule}, {rule_name:?}: {failure}")]
pub struct RuleError {
    /// Group name. May be empty when the group itself has no name.
    pub group: String,
    /// 1-based index of the rule inside its group.
    pub rule: u32,
    /// Alert name when `alert` is set, otherwise the recording-rule name.
    pub rule_name: String,
    /// YAML positions to print in front of the message.
    pub location: ErrorLocation,
    /// What failed on this rule.
    pub failure: RuleFailure,
}

/// One YAML problem found while rejecting unknown fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum YamlProblem {
    /// A key the struct does not have.
    UnknownField {
        /// 1-based line of the key. Zero when the line was not found.
        line: u32,
        /// The unknown key.
        name: String,
        /// Go type name Prometheus prints, such as `rulefmt.Rule`.
        type_name: String,
    },
    /// A mapping key was not a string.
    NonStringKey,
}

/// A YAML decode failure. Groups are not returned for these.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum YamlError {
    /// `serde_yaml` rejected the document. `message` is that error's text.
    #[error("{}", decode_text(.0))]
    Decode(String),
    /// One or more keys were not part of the rule schema.
    #[error("{}", format_problems(.0))]
    Problems(Vec<YamlProblem>),
    /// A `<<` merge value was not a mapping or a sequence of mappings.
    #[error("yaml: merge value must be a mapping or a sequence of mappings")]
    BadMerge,
}

fn decode_text(message: &str) -> String {
    if message.starts_with("yaml:") {
        message.to_owned()
    } else {
        format!("yaml: unmarshal errors:\n  {message}")
    }
}

fn format_problems(problems: &[YamlProblem]) -> String {
    let mut out = String::from("yaml: unmarshal errors:");
    for problem in problems {
        match problem {
            YamlProblem::UnknownField {
                line,
                name,
                type_name,
            } => {
                let message = format!("field {name} not found in type {type_name}");
                if *line == 0 {
                    out.push_str(&format!("\n  {message}"));
                } else {
                    out.push_str(&format!("\n  line {line}: {message}"));
                }
            }
            YamlProblem::NonStringKey => out.push_str("\n  mapping key must be a string"),
        }
    }
    out
}

/// A failure from [`crate::parse`] or [`crate::parse_file`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RulefmtError {
    /// The file bytes are not UTF-8.
    #[error("yaml: input is not valid UTF-8")]
    InvalidUtf8,
    /// The YAML document did not decode.
    #[error(transparent)]
    Yaml(YamlError),
    /// A group has an empty name.
    #[error("0:0: Groupname must not be empty")]
    EmptyGroupName,
    /// The same group name appears twice. The name is placed inside quotes
    /// without further escaping, which is how Prometheus prints it.
    #[error("0:0: groupname: \"{name}\" is repeated in the same file")]
    DuplicateGroup {
        /// The repeated group name.
        name: String,
    },
    /// A group label name is empty or is `__name__`.
    #[error("invalid label name: {name}")]
    InvalidGroupLabel {
        /// The label name.
        name: String,
    },
    /// A semantic error attached to one rule.
    #[error(transparent)]
    Rule(RuleError),
    /// [`crate::parse_file`] could not read the path. `message` is the I/O error text.
    #[error("{message}")]
    Read {
        /// [`std::io::Error`] display text.
        message: String,
    },
    /// [`crate::parse_file`] prefixes every error with the path.
    #[error("{path}: {source}")]
    InFile {
        /// Path passed to [`crate::parse_file`].
        path: String,
        /// The error from reading or parsing that file.
        #[source]
        source: Box<RulefmtError>,
    },
}
