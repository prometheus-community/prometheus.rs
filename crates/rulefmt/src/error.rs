use std::fmt;

use crate::quote::go_quote;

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

/// One semantic error on a rule, in the shape of `rulefmt.Error`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "{location}group {}, rule {rule}, {}: {message}",
    go_quote(&self.group),
    go_quote(&self.rule_name)
)]
pub struct RuleError {
    /// Group name. May be empty when the group itself has no name.
    pub group: String,
    /// 1-based index of the rule inside its group.
    pub rule: u32,
    /// Alert name when `alert` is set, otherwise the recording-rule name.
    pub rule_name: String,
    /// YAML positions to print in front of the message.
    pub location: ErrorLocation,
    /// The message after the `group ..., rule ..., ...:` prefix.
    pub message: String,
}

/// A failure from [`crate::parse`] or [`crate::parse_file`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RulefmtError {
    /// A YAML or group-level failure with its own text, already complete.
    #[error("{0}")]
    Message(String),
    /// A semantic error attached to one rule.
    #[error("{0}")]
    Rule(RuleError),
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
