/// OpenMetrics metric type, the set Prometheus `model.MetricType` names.
///
/// Rule files store the type as the original YAML string, so an unrecognized
/// value such as `untyped` can still be reported. [`MetricType::parse`]
/// accepts only these names. Empty text is omitted, not [`MetricType::Unknown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MetricType {
    /// `counter`.
    Counter,
    /// `gauge`.
    Gauge,
    /// `histogram`.
    Histogram,
    /// `gaugehistogram`.
    GaugeHistogram,
    /// `summary`.
    Summary,
    /// `info`.
    Info,
    /// `stateset`.
    Stateset,
    /// `unknown`. Prometheus text spells this `untyped`, which is not accepted here.
    Unknown,
}

impl MetricType {
    /// The YAML `type` value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram => "histogram",
            Self::GaugeHistogram => "gaugehistogram",
            Self::Summary => "summary",
            Self::Info => "info",
            Self::Stateset => "stateset",
            Self::Unknown => "unknown",
        }
    }

    /// Parses an OpenMetrics type name.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "counter" => Self::Counter,
            "gauge" => Self::Gauge,
            "histogram" => Self::Histogram,
            "gaugehistogram" => Self::GaugeHistogram,
            "summary" => Self::Summary,
            "info" => Self::Info,
            "stateset" => Self::Stateset,
            "unknown" => Self::Unknown,
            _ => return None,
        })
    }
}

/// `metadata.type` as written, once an empty value has been dropped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetricTypeName {
    /// One of the OpenMetrics names.
    Known(MetricType),
    /// Text that is not a known type, such as `untyped`.
    Unrecognized(String),
}

impl MetricTypeName {
    /// The YAML text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Known(metric_type) => metric_type.as_str(),
            Self::Unrecognized(text) => text,
        }
    }
}
