//! Read Prometheus TSDB data directories using native Rust types and iterators.
//!
//! Read persisted blocks and replay checkpoint/WAL/head data. [`Db`] appends
//! samples through Go-compatible WAL/WBL records and publishes isolated views.
//! Supports index v1/v2/v3, chunk segment v1, XOR/XOR2, integer and float native
//! histograms, optional start timestamps, and tombstones v1.
//! Use [`Tsdb`] for a full data directory or [`Block`] for one immutable block.
//! [`ReadOnlyDb`] provides Go DBReadOnly eligibility and query-dependent replay.
//! [`Querier`] selects series and discovers labels using [`Matcher`] predicates.
//! [`Store`] merges immutable blocks; [`Selector`] parses metric selectors.
//! [`HeadQuerier`] queries the head alone; [`MergeQuerier`] merges caller-chosen queriers.
//! [`QueryOptions`] controls query cancellation and resource allowances.
//! [`ReplayOptions`] bounds head replay; [`WalReader`] and [`decode_record`] expose WAL payloads and decoded records.
//! Enable the `mmap` feature for an optional unsafe immutable-file constructor.
//! Use a stable snapshot: opening a live directory is not an atomic snapshot.

#![cfg_attr(not(feature = "mmap"), forbid(unsafe_code))]

mod append;
mod bits;
mod block;
mod block_chunks;
mod block_meta;
mod block_order;
mod block_writer;
mod checkpoint;
mod chunk;
mod chunk_merge;
mod chunk_snapshot;
mod compact;
mod control;
mod decode;
mod discovery;
mod encode;
mod error;
mod exemplar;
mod float_histogram;
mod head;
mod head_chunks;
mod head_combined;
mod head_index;
mod head_querier;
mod head_query;
mod head_reader;
mod head_stats;
mod histogram;
mod histogram_common;
mod histogram_projection;
mod histogram_replay;
mod index;
mod lock;
mod merge_querier;
mod postings;
mod query;
mod read_only;
mod sample;
mod sample_chunks;
mod sample_merge;
mod scalar_chunk;
mod search;
mod selection;
mod selector;
mod series_chunks;
mod shard;
mod st;
mod storage;
mod store;
#[cfg(test)]
#[path = "../tests/support/zst.rs"]
mod test_zst;
mod tombstones;
mod tsdb;
mod ulid;
mod wal;
mod wal_dir;
mod wal_encode;
mod wal_record;
mod wal_writer;
mod xor;
mod xor2;

pub use append::{
    Appender, BlockCompactionExcludeFn, BlocksToDeleteFn, CommitStats, Db, DbConfig, DbOptions,
    DiscardedSampleStats, DiscardedSeriesSamples, FsSizeFn, Metadata,
};
pub use block::{Block, BlockCompaction, BlockDesc, BlockMeta, BlockStats, Samples};
pub use block_chunks::{Chunks, QueryChunk};
pub use chunk::{ChunkSamples, EncodedChunk};
pub use chunk_merge::MergedChunks;
pub use chunk_snapshot::{ChunkSnapshotStats, ChunkSnapshotStatus};
pub use control::{CancellationToken, QueryOptions};
pub use discovery::LabelHints;
pub use error::{BlockOpenError, Error, ErrorKind, Result};
pub use exemplar::{Exemplar, ExemplarQuerier, ExemplarQueryResult, ExemplarSelect};
pub use float_histogram::FloatHistogramSamples;
pub use head::live::MemoryStats;
pub use head::{ReplayOptions, ReplayStats, WalRepair};
pub use head_chunks::{HeadChunkQuerier, HeadChunkSelect, HeadChunkSeries, HeadQueryChunks};
pub use head_combined::{HeadChunkGroup, HeadChunkGroups, HeadChunkSamples};
pub use head_index::{
    HeadChunkMeta, HeadChunkRef, HeadIndexReader, HeadIndexSeries, HeadPostings, HeadSeriesRef,
};
pub use head_querier::HeadQuerier;
pub use head_reader::{HeadChunkReader, HeadChunkView, HeadReader, HeadSeriesView};
pub use head_stats::{HEAD_ULID, HeadStats, PostingsStat, PostingsStats};
pub use histogram::HistogramSamples;
pub use index::{
    ChunkMeta, ChunkRef, Index, Label, MergedPostings, Postings, Series, SeriesIter, SeriesRef,
    ShardedPostings,
};
pub use merge_querier::{MergeMember, MergeQuerier, MergeSamples, MergeSelect, MergeSeries};
pub use postings::{
    EmptyPostings, ErrorPostings, IntersectPostings, ListPostings, MatcherPostings, MergePostings,
    SeekPostings, WithoutPostings, expand_postings, intersect, merge, without,
};
pub use query::{Matcher, Querier, Select, SeriesHandle, SeriesHandles};
pub use read_only::ReadOnlyDb;
pub use sample::{
    CounterResetHint, FloatHistogram, Histogram, Sample, SampleValue, Span, ValueType,
};
pub use sample_chunks::SampleChunks;
pub use scalar_chunk::FloatChunkEncoding;
pub use search::{SearchFilter, SearchHints, SearchOrder, SearchResult, SearchResults};
pub use selector::Selector;
pub use series_chunks::SeriesChunks;
pub use shard::{SelectHints, Shard, stable_hash};
pub use store::{MergedSamples, Store, StoreQuerier, StoreSelect, StoreSeries};
pub use tombstones::Tombstones;
pub use tsdb::{CostSamplingQueryable, Tsdb, TsdbQuerier, TsdbSamples, TsdbSelect, TsdbSeries};
pub use wal::WalReader;
pub use wal_dir::{
    WalCheckpoint, WalReplayStatus, WalSegment, WalSegmentRange, WalSegmentRef, WalSegmentsReader,
    last_wal_checkpoint, read_min_valid_time, wal_segment_refs, wal_segments,
};
pub use wal_record::{
    WalExemplar, WalMetadata, WalMmapMarker, WalRecord, WalSample, WalSeries, WalTombstone,
    decode_record,
};
pub use wal_writer::{DEFAULT_WAL_SEGMENT_SIZE, WalCompression};
pub use xor::XorSamples;
pub use xor2::Xor2Samples;
#[cfg(test)]
const _: () = {
    const fn sync<T: Send + Sync>() {}
    sync::<Store>();
    sync::<head::HeadSnapshot>();
    sync::<ReadOnlyDb>();
};
