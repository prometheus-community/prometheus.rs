//! Prometheus TSDB data in native Rust types and iterators.
//!
//! This first version encodes and decodes classic XOR float chunks (encoding
//! tag 1) byte for byte like Prometheus. [`EncodedChunk`] holds one chunk
//! payload, [`ChunkSamples`] decodes any supported payload and
//! [`XorSamples`] decodes XOR without dispatch. Other chunk encodings, blocks,
//! the WAL and the head are added separately.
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
mod sample;
mod scalar_chunk;
mod xor;

pub use chunk::{ChunkEncoding, ChunkSamples, EncodedChunk};
pub use error::{Error, ErrorKind, Result};
pub use sample::{Sample, SampleValue};
pub use scalar_chunk::FloatChunkEncoding;
pub use xor::XorSamples;

#[cfg(test)]
#[path = "../tests/support/zst.rs"]
mod test_zst;
