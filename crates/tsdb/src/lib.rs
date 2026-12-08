//! Prometheus TSDB data in native Rust types and iterators.
//!
//! This version encodes and decodes chunks byte for byte like Prometheus:
//! classic XOR (encoding tag 1), XOR2 (tag 4), which also stores start
//! timestamps, integer native histograms (tags 2 and 5) and float native
//! histograms (tags 3 and 6); tags 5 and 6 store start timestamps.
//! [`EncodedChunk`] holds one chunk payload, [`ChunkSamples`] decodes any
//! supported payload, and [`XorSamples`], [`Xor2Samples`],
//! [`HistogramSamples`] and [`FloatHistogramSamples`] decode one encoding
//! without dispatch. Blocks, the WAL and the head are added separately.
//!
//! ```
//! use prometheus_tsdb::{EncodedChunk, FloatChunkEncoding, Sample};
//!
//! let samples = [1_000, 2_000, 3_000].map(|timestamp| Sample {
//!     timestamp,
//!     start_timestamp: None,
//!     value: 1.0,
//! });
//! let chunk = EncodedChunk::from_float_samples(FloatChunkEncoding::Xor, samples)?;
//! assert_eq!(chunk.num_samples(), 3);
//! for sample in chunk.samples()? {
//!     let sample = sample?;
//!     println!("{} {:?}", sample.timestamp, sample.value);
//! }
//! # Ok::<(), prometheus_tsdb::Error>(())
//! ```

mod bits;
mod chunk;
mod encode;
mod error;
mod float_histogram;
mod histogram;
mod histogram_common;
mod histogram_encode;
mod histogram_projection;
mod sample;
mod scalar_chunk;
mod st;
mod xor;
mod xor2;

pub use chunk::{ChunkEncoding, ChunkSamples, EncodedChunk};
pub use error::{Error, ErrorKind, Result};
pub use float_histogram::FloatHistogramSamples;
pub use histogram::HistogramSamples;
pub use sample::{CounterResetHint, FloatHistogram, Histogram, Sample, SampleValue, Span};
pub use scalar_chunk::FloatChunkEncoding;
pub use xor::XorSamples;
pub use xor2::Xor2Samples;

#[cfg(test)]
#[path = "../tests/support/zst.rs"]
mod test_zst;
