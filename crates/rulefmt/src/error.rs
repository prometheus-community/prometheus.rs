use std::fmt;

use promql_common::model::ParseDurationError;

/// 1-based line and column of a YAML value.
///
/// `0:0` is the zero `yaml.Node` upstream prints for a field that was not in
/// the file, and for group-level errors. Upstream's group node embeds
/// `yaml.Node` and that embedded node stays at zero, so those messages are
/// `0:0` even when the group itself has a real position.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Position {
    /// 1-based line. Zero when the node is absent.
    pub line: u32,
    /// 1-based column. Zero when the node is absent.
    pub column: u32,
}

impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.line, self.column)
    }
}

impl Position {
    pub(crate) const ZERO: Self = Self { line: 0, column: 0 };

    pub(crate) fn new(line: u32, column: u32) -> Self {
        Self { line, column }
    }

    /// This position, or `fallback` when it is the zero one.
    pub(crate) fn or(self, fallback: Self) -> Self {
        if self == Self::ZERO { fallback } else { self }
    }
}

/// A notice that does not reject the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Warning {
    /// The file has more than one YAML document. The first document is kept.
    MultipleDocuments,
}

impl fmt::Display for Warning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Warning::MultipleDocuments => f.write_str(
                "Multiple document yaml rules files are not supported, only the first document is processed",
            ),
        }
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

impl fmt::Display for TemplateKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            TemplateKind::Label => "label",
            TemplateKind::Annotation => "annotation",
        })
    }
}

/// One semantic error on a rule, in the shape of `rulefmt.Error`.
///
/// Group and rule names are quoted with Rust's string [`Debug`] format.
/// For ordinary ASCII that is the same text as Go `%q`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{}group {group:?}, rule {rule}, {rule_name:?}: {failure}", prefix(.positions))]
#[non_exhaustive]
pub struct RuleError {
    /// Group name. May be empty when the group itself has no name.
    pub group: String,
    /// 1-based index of the rule inside its group.
    pub rule: usize,
    /// Alert name when `alert` is set, otherwise the recording-rule name.
    pub rule_name: String,
    /// The YAML values at fault, printed in front of the message. Two when
    /// `record` and `alert` contradict each other, and none for a label,
    /// annotation, or template, which Go does not locate.
    pub positions: Vec<Position>,
    /// What failed on this rule. Also this error's
    /// [`source`](std::error::Error::source).
    #[source]
    pub failure: RuleFailure,
}

fn prefix(positions: &[Position]) -> String {
    positions.iter().map(|at| format!("{at}: ")).collect()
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
        type_name: &'static str,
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
        type_name: &'static str,
    },
}

/// `yaml.v3` `decoder.terror`: a scalar's text is shown, truncated past ten
/// bytes, and a collection shows nothing.
fn quoted(value: &Option<String>) -> String {
    let Some(value) = value else {
        return String::new();
    };
    if value.len() > 10 {
        let head = String::from_utf8_lossy(&value.as_bytes()[..7]);
        format!(" `{head}...`")
    } else {
        format!(" `{value}`")
    }
}

/// Why a file did not decode.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ParseError {
    /// The file bytes are not UTF-8.
    #[error("yaml: input is not valid UTF-8")]
    InvalidUtf8,
    /// The document is not well-formed YAML. The text is the parser's, which
    /// is the one place this crate does not reproduce `yaml.v3` wording.
    #[error("yaml: {0}")]
    Syntax(String),
    /// Type errors collected while decoding, printed as one block.
    #[error("{}", format_problems(.0))]
    Problems(Vec<YamlProblem>),
    /// A duration did not parse. This ends the decode, so it is on its own.
    #[error("{0}")]
    Duration(#[from] ParseDurationError),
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

/// Something Prometheus rejects in a file that did decode.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ValidationError {
    /// A group has an empty name.
    #[error("0:0: Groupname must not be empty")]
    EmptyGroupName,
    /// The same group name appears twice. The name is not escaped inside its
    /// quotes, which is how Prometheus prints it.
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
    /// One rule is wrong.
    #[error(transparent)]
    Rule(#[from] RuleError),
}
