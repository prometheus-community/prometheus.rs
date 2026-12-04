//! Stable Prometheus label hashing and validated query shards.

use crate::ErrorKind;
use std::{hash::Hasher, num::NonZeroU64};

use crate::{Label, Result};

/// A validated partition of series using Prometheus's stable label hash.
///
/// A series belongs to `index` when its stable hash modulo `count` equals it.
/// Labels include the metric name. Identical labels always share a partition,
/// regardless of their source block, head reference, sample type or timestamp.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Shard {
    index: u64,
    count: NonZeroU64,
}

impl Shard {
    /// Creates a shard, rejecting zero counts and indexes at or above the count.
    /// Use `SelectHints::default()` to disable sharding.
    ///
    /// Go accepts both: `ShardCount = 0` disables sharding and an index at or
    /// above the count selects nothing. Its index-level `ShardedPostings`
    /// panics on a zero count.
    pub fn new(index: u64, count: u64) -> Result<Self> {
        let count = NonZeroU64::new(count).ok_or_else(|| {
            crate::Error::from(ErrorKind::InvalidData("shard count must be nonzero"))
        })?;
        if index >= count.get() {
            return Err(ErrorKind::InvalidData("shard index must be less than shard count").into());
        }
        Ok(Self { index, count })
    }

    /// Returns the zero-based shard index.
    pub fn index(self) -> u64 {
        self.index
    }

    /// Returns the nonzero total number of shards.
    pub fn count(self) -> u64 {
        self.count.get()
    }

    /// Tests a hash produced by [`stable_hash`] or [`crate::Index::series_hash`].
    pub fn contains_hash(self, hash: u64) -> bool {
        hash % self.count == self.index
    }
}

/// Optional series-selection behavior, independent of query resource limits.
///
/// Go's `sortSeries` flag has no counterpart: output is always sorted by
/// labels, which Go also permits when `sortSeries` is false. A Go head-only
/// querier then returns series in creation order instead.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SelectHints {
    /// Override selection and sample bounds with a half-open millisecond range.
    /// Source readers still use the querier's original range. `None` preserves it.
    /// Empty and reversed ranges are accepted, as Go's `Start > End`: series
    /// whose chunks straddle the bounds are still selected, with empty samples
    /// unless trimming is disabled.
    ///
    /// Go hints always replace the querier bounds, so zero `Start`/`End` mean
    /// `[0, 0]`; Rust has no such case. Go's inclusive `End = MaxInt64` is not
    /// expressible: `i64::MAX` as `end` is Go `End = MaxInt64 - 1`.
    pub range: Option<std::ops::Range<i64>>,
    /// Select series labels and chunk metadata without reading sample payloads.
    /// Returned handles have empty sample iterators, matching Go's `Func="series"`.
    /// Time bounds, tombstones, sharding and series limits still apply.
    /// Encoded chunk iteration ignores this hint, matching Go's chunk querier.
    pub series_only: bool,
    /// Return complete overlapping chunks instead of trimming samples to the range.
    /// Tombstones, sharding and resource limits still apply.
    pub disable_trimming: bool,
    /// Select only this stable-hash partition; `None` selects every partition.
    pub shard: Option<Shard>,
    /// Maximum merged series output; zero is unlimited.
    /// Like Go, this applies only when multiple source queriers participate.
    /// Single-block and single-source queries ignore this optional hint.
    /// This truncates output and is independent of query resource limits.
    pub limit: usize,
}

impl SelectHints {
    pub(crate) fn query_range(&self, original: &std::ops::Range<i64>) -> std::ops::Range<i64> {
        self.range.as_ref().unwrap_or(original).clone()
    }
}

/// Computes Prometheus's stable XXH64 label hash without heap allocation.
///
/// Labels must be sorted by name with unique names, as returned by this crate.
/// The input is each UTF-8 name and value separated and terminated by `0xff`.
/// Unlike Rust's `Hash` trait, this wire definition is platform-independent.
pub fn stable_hash(labels: &[Label<'_>]) -> u64 {
    hash_pairs(labels.iter().map(|label| (label.name, label.value)))
}

pub(crate) fn hash_pairs<'a>(labels: impl IntoIterator<Item = (&'a str, &'a str)>) -> u64 {
    let mut hash = StableHasher::default();
    for (name, value) in labels {
        hash.label(name, value);
    }
    hash.finish()
}

pub(crate) struct StableHasher {
    bytes: [u8; 256],
    used: usize,
    streaming: Option<twox_hash::XxHash64>,
}

impl Default for StableHasher {
    fn default() -> Self {
        Self {
            bytes: [0; 256],
            used: 0,
            streaming: None,
        }
    }
}

impl StableHasher {
    pub(crate) fn label(&mut self, name: &str, value: &str) {
        // Common label sets fit on the stack and use the faster one-shot hash.
        // Long labels switch to streaming without allocating or copying them.
        let length = name.len().saturating_add(value.len()).saturating_add(2);
        if self.streaming.is_none() && length <= self.bytes.len() - self.used {
            let start = self.used;
            let end_name = start + name.len();
            self.bytes[start..end_name].copy_from_slice(name.as_bytes());
            self.bytes[end_name] = 0xff;
            let end_value = end_name + 1 + value.len();
            self.bytes[end_name + 1..end_value].copy_from_slice(value.as_bytes());
            self.bytes[end_value] = 0xff;
            self.used += length;
            return;
        }
        let hash = self.streaming.get_or_insert_with(|| {
            let mut hash = twox_hash::XxHash64::default();
            hash.write(&self.bytes[..self.used]);
            hash
        });
        hash.write(name.as_bytes());
        hash.write(&[0xff]);
        hash.write(value.as_bytes());
        hash.write(&[0xff]);
    }

    pub(crate) fn finish(&self) -> u64 {
        self.streaming.as_ref().map_or_else(
            || twox_hash::XxHash64::oneshot(0, &self.bytes[..self.used]),
            Hasher::finish,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_upstream_stable_hash_constants() {
        assert_eq!(stable_hash(&[]), 0xef46_db37_51d8_e999);
        assert_eq!(
            stable_hash(&[Label {
                name: "hello",
                value: "world"
            }]),
            0x347c_8ee7_a9e2_9708
        );
        assert_eq!(
            stable_hash(&[
                Label {
                    name: "__name__",
                    value: "metric"
                },
                Label {
                    name: "label",
                    value: "value"
                },
            ]),
            0xcbab_4054_0f26_097d
        );
    }

    #[test]
    fn validates_shards_and_full_width_arithmetic() {
        assert!(Shard::new(0, 0).is_err());
        assert!(Shard::new(2, 2).is_err());
        assert!(Shard::new(u64::MAX, 1).is_err());
        let shard = Shard::new(u64::MAX - 1, u64::MAX).unwrap();
        assert_eq!(shard.index(), u64::MAX - 1);
        assert_eq!(shard.count(), u64::MAX);
        assert!(shard.contains_hash(u64::MAX - 1));
        assert!(!shard.contains_hash(u64::MAX));
        assert!(Shard::new(0, 1).unwrap().contains_hash(u64::MAX));
    }
}
