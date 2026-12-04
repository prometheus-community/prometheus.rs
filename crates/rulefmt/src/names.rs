/// Which character set a rule file's names are checked against.
///
/// Upstream still has an unset scheme, meaning "whatever the process default
/// is". Callers here pass the scheme explicitly. [`NameValidation::Utf8`] is
/// the default current Prometheus uses when the scheme is unset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NameValidation {
    /// Classic Prometheus names: `[a-zA-Z_][a-zA-Z0-9_]*` for labels, and the
    /// same plus `:` for metric and recording-rule names.
    Legacy,
    /// Any non-empty Unicode string. Rust strings are Unicode scalar values,
    /// so this is "non-empty" after YAML has decoded.
    #[default]
    Utf8,
}

impl NameValidation {
    pub(crate) fn metric_name(self, name: &str) -> bool {
        if name.is_empty() {
            return false;
        }
        match self {
            NameValidation::Utf8 => true,
            NameValidation::Legacy => name.chars().enumerate().all(|(i, c)| legacy_metric(c, i)),
        }
    }

    pub(crate) fn label_name(self, name: &str) -> bool {
        if name.is_empty() {
            return false;
        }
        match self {
            NameValidation::Utf8 => true,
            NameValidation::Legacy => name.chars().enumerate().all(|(i, c)| legacy_label(c, i)),
        }
    }
}

fn legacy_metric(c: char, index: usize) -> bool {
    c.is_ascii_lowercase()
        || c.is_ascii_uppercase()
        || c == '_'
        || c == ':'
        || (index > 0 && c.is_ascii_digit())
}

fn legacy_label(c: char, index: usize) -> bool {
    c.is_ascii_lowercase()
        || c.is_ascii_uppercase()
        || c == '_'
        || (index > 0 && c.is_ascii_digit())
}

/// Label name Prometheus reserves for the metric name. Rejected as a label
/// under both schemes. Annotation names are not subject to this check.
pub(crate) const METRIC_NAME_LABEL: &str = "__name__";
