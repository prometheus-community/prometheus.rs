use std::{fmt, io, path::PathBuf};

/// A failure while accessing or decoding a TSDB block.
///
/// The cause is boxed, so `Result`s of small values stay register-sized on
/// hot iteration paths. Match on [`Error::kind`].
pub struct Error(Box<ErrorKind>);

impl Error {
    /// The cause of this error.
    pub fn kind(&self) -> &ErrorKind {
        &self.0
    }

    /// The cause of this error, by value.
    pub fn into_kind(self) -> ErrorKind {
        *self.0
    }
}

impl From<ErrorKind> for Error {
    #[cold]
    fn from(kind: ErrorKind) -> Self {
        Self(Box::new(kind))
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The cause of an [`Error`].
#[derive(Debug)]
#[non_exhaustive]
pub enum ErrorKind {
    /// A filesystem operation failed.
    Io(io::Error),
    /// Another owner holds the Prometheus data-directory lock.
    DatabaseLocked(PathBuf),
    /// Blocks that prevent database opening.
    ///
    /// Entries follow directory order; all unreplaced failures are retained,
    /// one per directory even when several share a metadata ULID. Go keys
    /// these errors by ULID and keeps one. Unreadable legacy repair inputs fail
    /// immediately, before replacement.
    CorruptedBlocks(Vec<BlockOpenError>),
    /// Multiple chunk-source failures, in source order, followed by a compactor failure.
    ChunkSources(Vec<Error>),
    /// Multiple metadata-search source failures, in source order.
    SearchSources(Vec<Error>),
    /// Block metadata is not valid JSON for the expected schema.
    Json(serde_json::Error),
    /// A label matcher contains an invalid regular expression.
    Regex(regex::Error),
    /// A selector could not be parsed at this byte offset.
    InvalidSelector {
        /// Byte offset in the input string.
        offset: usize,
        /// Description of the syntax error.
        message: String,
    },
    /// The query's cancellation token was cancelled.
    Cancelled,
    /// The query's deadline has elapsed.
    DeadlineExceeded,
    /// A configured query resource allowance was exhausted.
    LimitExceeded {
        /// Resource whose allowance was exceeded.
        resource: &'static str,
        /// Configured maximum.
        limit: usize,
    },
    /// A fallible workspace allocation failed.
    AllocationFailed,
    /// The query requires merged or out-of-order readers unsuitable for cost sampling.
    CostSamplingUnsupported,
    /// A binary record ended before its declared content.
    UnexpectedEof,
    /// A record violates the format's invariants.
    InvalidData(&'static str),
    /// A record's CRC32C does not match its payload.
    ChecksumMismatch,
    /// This reader does not support the file format version.
    UnsupportedVersion {
        /// Format being decoded.
        format: &'static str,
        /// Version found in the file.
        version: i64,
    },
    /// This reader does not support the chunk encoding tag.
    UnsupportedEncoding(u8),
    /// A requested reader capability is not implemented for this data source.
    UnsupportedFeature(&'static str),
    /// A sample is older than the newest in-order sample of its series and
    /// out-of-order ingestion does not apply, like Go `ErrOutOfOrderSample`.
    OutOfOrderSample,
    /// A sample is older than the head's appendable minimum time, like Go
    /// `ErrOutOfBounds`.
    OutOfBounds,
    /// A sample is outside the out-of-order time window, like Go `ErrTooOldSample`.
    TooOldSample,
    /// A sample repeats the newest timestamp of its series with a different
    /// value or type, like Go `ErrDuplicateSampleForTimestamp`.
    DuplicateSampleForTimestamp,
    /// A start timestamp is not before its sample, or falls before the series's
    /// newest sample, like Go `ErrOutOfOrderST`.
    OutOfOrderStartTimestamp,
    /// An exemplar is older than its series's newest one, like Go `ErrOutOfOrderExemplar`.
    OutOfOrderExemplar,
    /// An exemplar repeats the newest one of its series, like Go
    /// `ErrDuplicateExemplar`. Appenders accept it as a no-op.
    DuplicateExemplar,
    /// Exemplar labels exceed 128 Unicode characters, like Go
    /// `ErrExemplarLabelLength`.
    ExemplarLabelsTooLong,
    /// An appended series has no labels, like Go `ErrEmptyLabelset`.
    EmptyLabels,
    /// An appended series or exemplar repeats a label name. For exemplars,
    /// like Go's `ErrInvalidExemplar`, an empty name counts as a repeat.
    DuplicateLabelName(String),
    /// An appended histogram fails Go's `Validate`.
    InvalidHistogram(&'static str),
    /// A reference or label set names no head series.
    SeriesNotFound,
    /// An earlier write failed; the database refuses further writes.
    WritesDisabled,
    /// The database has been closed.
    Closed,
    /// A writable opening found a WAL checkpoint and no WAL segment.
    ///
    /// Go creates segment 0, below the checkpoint, and the next opening
    /// skips it because replay starts after the checkpoint, losing every
    /// write. The directory must be fixed by hand first.
    CheckpointWithoutWalSegments {
        /// The WAL directory.
        wal: PathBuf,
        /// Index of the last checkpoint.
        checkpoint: i64,
    },
    /// A writable opening found WAL segments only below the last checkpoint.
    ///
    /// Go writes the segment after the last one, at or below the checkpoint,
    /// and the next opening skips it because replay starts after the
    /// checkpoint, losing every write. The directory must be fixed by hand
    /// first.
    WalSegmentsBelowCheckpoint {
        /// The WAL directory.
        wal: PathBuf,
        /// Index of the last checkpoint.
        checkpoint: i64,
        /// Index of the last WAL segment, below `checkpoint`.
        last_segment: i64,
    },
}

/// Result of a TSDB operation.
pub type Result<T> = std::result::Result<T, Error>;

/// An opening failure associated with a particular block directory.
#[derive(Debug)]
pub struct BlockOpenError {
    /// The block directory that could not be read.
    pub path: PathBuf,
    /// The underlying metadata, index, tombstone or file-access failure.
    pub error: Error,
}

impl fmt::Display for BlockOpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "block {}: {}", self.path.display(), self.error)
    }
}

impl std::error::Error for BlockOpenError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "TSDB I/O: {e}"),
            Self::DatabaseLocked(path) => write!(f, "TSDB directory is locked: {}", path.display()),
            Self::CorruptedBlocks(errors) => {
                f.write_str("corrupted TSDB blocks")?;
                for error in errors {
                    write!(f, "\n{error}")?;
                }
                Ok(())
            }
            Self::ChunkSources(errors) | Self::SearchSources(errors) => {
                for (index, error) in errors.iter().enumerate() {
                    if index > 0 {
                        f.write_str("\n")?;
                    }
                    error.fmt(f)?;
                }
                Ok(())
            }
            Self::Json(e) => write!(f, "TSDB metadata: {e}"),
            Self::Regex(e) => write!(f, "TSDB label matcher: {e}"),
            Self::InvalidSelector { offset, message } => {
                write!(f, "invalid selector at byte {offset}: {message}")
            }
            Self::Cancelled => f.write_str("TSDB query cancelled"),
            Self::DeadlineExceeded => f.write_str("TSDB query deadline exceeded"),
            Self::LimitExceeded { resource, limit } => {
                write!(f, "TSDB query {resource} limit exceeded ({limit})")
            }
            Self::AllocationFailed => f.write_str("TSDB query allocation failed"),
            Self::CostSamplingUnsupported => {
                f.write_str("TSDB query window does not support incremental cost sampling")
            }
            Self::UnexpectedEof => f.write_str("truncated TSDB record"),
            Self::InvalidData(reason) => write!(f, "invalid TSDB data: {reason}"),
            Self::ChecksumMismatch => f.write_str("TSDB CRC32C mismatch"),
            Self::UnsupportedVersion { format, version } => {
                write!(f, "unsupported {format} version {version}")
            }
            Self::UnsupportedEncoding(tag) => write!(f, "unsupported chunk encoding {tag}"),
            Self::UnsupportedFeature(feature) => write!(f, "unsupported TSDB feature: {feature}"),
            Self::OutOfOrderSample => f.write_str("out of order sample"),
            Self::OutOfBounds => f.write_str("out of bounds"),
            Self::TooOldSample => f.write_str("too old sample"),
            Self::DuplicateSampleForTimestamp => f.write_str("duplicate sample for timestamp"),
            Self::OutOfOrderStartTimestamp => f.write_str("start timestamp out of order"),
            Self::OutOfOrderExemplar => f.write_str("out of order exemplar"),
            Self::DuplicateExemplar => f.write_str("duplicate exemplar"),
            Self::ExemplarLabelsTooLong => {
                f.write_str("exemplar label set exceeds 128 UTF-8 characters")
            }
            Self::EmptyLabels => f.write_str("empty labelset"),
            Self::DuplicateLabelName(name) => write!(f, "label name {name:?} is not unique"),
            Self::InvalidHistogram(reason) => write!(f, "invalid histogram: {reason}"),
            Self::SeriesNotFound => f.write_str("unknown head series"),
            Self::CheckpointWithoutWalSegments { wal, checkpoint } => write!(
                f,
                "WAL directory {} holds checkpoint.{checkpoint:08} but no WAL segment: \
                 writing would start at segment 00000000, which the next opening skips \
                 because replay starts after the checkpoint; keep the checkpoint, move \
                 any chunk_snapshot.* directory out of the data directory (an outdated \
                 one would replace the checkpoint at a later opening), then create an \
                 empty segment file {:08} in that directory",
                wal.display(),
                checkpoint.saturating_add(1),
            ),
            Self::WalSegmentsBelowCheckpoint {
                wal,
                checkpoint,
                last_segment,
            } => write!(
                f,
                "WAL directory {} holds checkpoint.{checkpoint:08} but its last WAL segment \
                 is {last_segment:08}: writing would start at segment {:08}, which the next \
                 opening skips because replay starts after the checkpoint; keep the \
                 checkpoint, move any chunk_snapshot.* directory out of the data directory \
                 (an outdated one would replace the checkpoint at a later opening), move \
                 every WAL segment out of that directory (replay skips them all), then \
                 create an empty segment file {:08} in it",
                wal.display(),
                last_segment.saturating_add(1),
                checkpoint.saturating_add(1),
            ),
            Self::WritesDisabled => f.write_str("TSDB writes disabled after an earlier failure"),
            Self::Closed => f.write_str("TSDB database is closed"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

impl std::error::Error for ErrorKind {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Json(e) => Some(e),
            Self::Regex(e) => Some(e),
            Self::CorruptedBlocks(errors) => errors.first().map(|e| e as _),
            Self::ChunkSources(errors) | Self::SearchSources(errors) => {
                errors.first().map(|e| e as _)
            }
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    #[cold]
    fn from(value: io::Error) -> Self {
        ErrorKind::Io(value).into()
    }
}

impl From<serde_json::Error> for Error {
    #[cold]
    fn from(value: serde_json::Error) -> Self {
        ErrorKind::Json(value).into()
    }
}

impl From<regex::Error> for Error {
    #[cold]
    fn from(value: regex::Error) -> Self {
        ErrorKind::Regex(value).into()
    }
}

// Lazy constructors for `ok_or_else` on hot paths: `ok_or` builds the error
// eagerly and runs its drop glue on every success.
pub(crate) fn allocation_failed() -> ErrorKind {
    ErrorKind::AllocationFailed
}

pub(crate) fn orphan_head_posting() -> ErrorKind {
    ErrorKind::InvalidData("head postings reference has no series")
}
