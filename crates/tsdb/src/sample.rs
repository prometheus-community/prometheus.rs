/// One sample and its optional start timestamp, in Unix milliseconds.
///
/// The default value type is a scalar float. Chunk iteration uses
/// `Sample<SampleValue>` so later encodings can carry native histograms.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Sample<T = f64> {
    /// Observation timestamp in milliseconds.
    pub timestamp: i64,
    /// Start timestamp, or `None` when absent or unknown.
    ///
    /// Prometheus encodes unknown start timestamps as zero. Codecs translate
    /// that sentinel to `None`; known negative start timestamps are preserved.
    pub start_timestamp: Option<i64>,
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
///
/// Native histogram variants are added with their encodings.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum SampleValue {
    /// Scalar value, including NaNs and the Prometheus stale marker.
    Float(f64),
}

impl SampleValue {
    /// Return the scalar value, if this sample is a scalar.
    pub fn as_float(&self) -> Option<f64> {
        match self {
            Self::Float(value) => Some(*value),
        }
    }

    /// Test for the Prometheus stale NaN.
    pub fn is_stale(&self) -> bool {
        match self {
            Self::Float(value) => value.to_bits() == STALE_NAN,
        }
    }
}

/// Bits of the Prometheus stale marker, Go `value.StaleNaN`.
pub(crate) const STALE_NAN: u64 = 0x7ff0_0000_0000_0002;
