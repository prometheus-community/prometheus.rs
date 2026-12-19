/// Label name Prometheus reserves for the metric name.
///
/// Rejected as a label. Annotation names are not subject to this check.
pub(crate) const METRIC_NAME_LABEL: &str = "__name__";
