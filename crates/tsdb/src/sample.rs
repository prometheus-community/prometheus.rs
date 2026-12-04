use std::num::NonZeroI64;

/// One sample and its optional start timestamp, in Unix milliseconds.
///
/// The default value type is a scalar float. Chunk iteration uses
/// `Sample<SampleValue>` so one series can hold floats and native histograms.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Sample<T = f64> {
    /// Observation timestamp in milliseconds.
    pub timestamp: i64,
    /// Start timestamp, or `None` when absent or unknown.
    ///
    /// Prometheus encodes unknown start timestamps as zero. Codecs translate
    /// that sentinel to `None`; known negative start timestamps are preserved.
    pub start_timestamp: Option<NonZeroI64>,
    /// Decoded value, including exact scalar floating-point bits.
    pub value: T,
}

impl<T> Sample<T> {
    /// Transform the value while retaining both timestamps.
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Sample<U> {
        Sample {
            timestamp: self.timestamp,
            start_timestamp: self.start_timestamp,
            value: f(self.value),
        }
    }
}

/// The value of a sample decoded from any chunk encoding.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum SampleValue {
    /// Scalar value, including NaNs and the Prometheus stale marker.
    Float(f64),
    /// Native histogram with integer counts and delta-encoded bucket counts.
    ///
    /// Boxed so float samples stay small: an inline histogram would make every
    /// sample, scalars included, as large as the histogram struct.
    Histogram(Box<Histogram>),
    /// Native histogram with floating-point absolute counts, boxed likewise.
    FloatHistogram(Box<FloatHistogram>),
}

impl SampleValue {
    /// Return the scalar value, if this sample is a scalar.
    pub fn as_float(&self) -> Option<f64> {
        match self {
            Self::Float(value) => Some(*value),
            _ => None,
        }
    }

    /// Test for the Prometheus stale NaN, including a histogram's sum.
    pub fn is_stale(&self) -> bool {
        let value = match self {
            Self::Float(value) => *value,
            Self::Histogram(value) => value.sum,
            Self::FloatHistogram(value) => value.sum,
        };
        value.to_bits() == STALE_NAN
    }
}

/// Counter-reset information carried by a native histogram chunk.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum CounterResetHint {
    /// The relationship to the preceding histogram is unknown.
    #[default]
    Unknown,
    /// A counter reset occurred before this sample.
    Reset,
    /// No counter reset occurred before this sample.
    NotReset,
    /// This is a gauge histogram; counter resets do not apply.
    Gauge,
}

/// A contiguous run of native histogram buckets.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Span {
    /// Starting index for the first span, or gap from the previous span.
    pub offset: i32,
    /// Number of buckets in the span.
    pub length: u32,
}

/// A native histogram retaining integer counts without float conversion.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Histogram {
    /// Reset information relative to the preceding sample.
    pub counter_reset_hint: CounterResetHint,
    /// Encoded exponential schema (-9 through 52), or -53 for custom bounds.
    ///
    /// Decoders project reserved resolutions 9 through 52 to schema 8.
    pub schema: i32,
    /// Width of the zero bucket; unused for custom bounds.
    pub zero_threshold: f64,
    /// Observations in the zero bucket.
    pub zero_count: u64,
    /// Total observations.
    pub count: u64,
    /// Sum of observations, or a stale NaN.
    pub sum: f64,
    /// Spans of positive buckets, or custom buckets for schema -53.
    pub positive_spans: Vec<Span>,
    /// Spans of negative buckets.
    pub negative_spans: Vec<Span>,
    /// Bucket counts: first absolute, then deltas from the preceding count.
    pub positive_buckets: Vec<i64>,
    /// Bucket counts: first absolute, then deltas from the preceding count.
    pub negative_buckets: Vec<i64>,
    /// Custom bucket upper bounds for schema -53.
    pub custom_values: Vec<f64>,
}

/// A native histogram with floating-point counts.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FloatHistogram {
    /// Reset information relative to the preceding sample.
    pub counter_reset_hint: CounterResetHint,
    /// Encoded exponential schema (-9 through 52), or -53 for custom bounds.
    ///
    /// Decoders project reserved resolutions 9 through 52 to schema 8.
    pub schema: i32,
    /// Width of the zero bucket; unused for custom bounds.
    pub zero_threshold: f64,
    /// Observations in the zero bucket.
    pub zero_count: f64,
    /// Total observations.
    pub count: f64,
    /// Sum of observations, or a stale NaN.
    pub sum: f64,
    /// Spans of positive buckets, or custom buckets for schema -53.
    pub positive_spans: Vec<Span>,
    /// Spans of negative buckets.
    pub negative_spans: Vec<Span>,
    /// Absolute positive bucket counts.
    pub positive_buckets: Vec<f64>,
    /// Absolute negative bucket counts.
    pub negative_buckets: Vec<f64>,
    /// Custom bucket upper bounds for schema -53.
    pub custom_values: Vec<f64>,
}

/// Bits of the Prometheus stale marker, Go `value.StaleNaN`.
pub(crate) const STALE_NAN: u64 = 0x7ff0_0000_0000_0002;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_stale_matches_only_prometheus_stale_nan() {
        assert!(SampleValue::Float(f64::from_bits(STALE_NAN)).is_stale());

        let non_stale = [
            f64::NAN,
            // Quiet NaN with the same payload (2).
            f64::from_bits(0x7ff8_0000_0000_0002),
            // Negative signaling NaN with payload 2 (negative stale NaN).
            f64::from_bits(0xfff0_0000_0000_0002),
            // Signaling NaN with a different payload.
            f64::from_bits(0x7ff0_0000_0000_0001),
            0.0,
            -0.0,
            1.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ];
        for value in non_stale {
            assert!(
                !SampleValue::Float(value).is_stale(),
                "bits={:#018x} should not be stale",
                value.to_bits()
            );
        }
    }

    #[test]
    fn sample_map_and_as_float_preserve_timestamps_and_bits() {
        assert_eq!(std::mem::size_of::<Sample<f64>>(), 24);
        let sample = Sample {
            timestamp: 42,
            start_timestamp: NonZeroI64::new(-10),
            value: -0.0_f64,
        };
        let mapped = sample.map(SampleValue::Float);
        assert_eq!(mapped.timestamp, 42);
        assert_eq!(mapped.start_timestamp, NonZeroI64::new(-10));
        assert_eq!(
            mapped.value.as_float().unwrap().to_bits(),
            (-0.0_f64).to_bits()
        );
    }
}
