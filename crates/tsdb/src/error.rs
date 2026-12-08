use std::fmt;

/// A failure while encoding or decoding TSDB data.
///
/// The cause is boxed (except [`ErrorKind::AllocationFailed`], which is stored
/// inline as `None` so reporting OOM never allocates), so `Result`s of small
/// values stay register-sized on hot iteration paths. Match on [`Error::kind`].
pub struct Error(Option<Box<ErrorKind>>);

static ALLOCATION_FAILED: ErrorKind = ErrorKind::AllocationFailed;

impl Error {
    /// The cause of this error.
    pub fn kind(&self) -> &ErrorKind {
        self.0.as_deref().unwrap_or(&ALLOCATION_FAILED)
    }

    /// The cause of this error, by value.
    pub fn into_kind(self) -> ErrorKind {
        self.0.map_or(ErrorKind::AllocationFailed, |kind| *kind)
    }
}

impl From<ErrorKind> for Error {
    #[cold]
    fn from(kind: ErrorKind) -> Self {
        match kind {
            ErrorKind::AllocationFailed => Self(None),
            other => Self(Some(Box::new(other))),
        }
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.kind().fmt(f)
    }
}

/// The cause of an [`Error`].
#[derive(Debug)]
#[non_exhaustive]
pub enum ErrorKind {
    /// A fallible allocation failed.
    AllocationFailed,
    /// A binary record ended before its declared content.
    UnexpectedEof,
    /// A record violates the format's invariants.
    InvalidData(&'static str),
    /// This reader does not support the chunk encoding tag.
    UnsupportedEncoding(u8),
    /// A chunk reached its maximum sample capacity (65,535 samples).
    ChunkCapacityExceeded,
    /// A sample timestamp was earlier than the preceding sample in the chunk.
    OutOfOrderTimestamp,
}

/// Result of a TSDB operation.
pub type Result<T> = std::result::Result<T, Error>;

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.kind().fmt(f)
    }
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AllocationFailed => f.write_str("TSDB allocation failed"),
            Self::UnexpectedEof => f.write_str("truncated TSDB record"),
            Self::InvalidData(reason) => write!(f, "invalid TSDB data: {reason}"),
            Self::UnsupportedEncoding(tag) => write!(f, "unsupported chunk encoding {tag}"),
            Self::ChunkCapacityExceeded => f.write_str("chunk capacity exceeded"),
            Self::OutOfOrderTimestamp => f.write_str("chunk timestamps must be nondecreasing"),
        }
    }
}

impl std::error::Error for Error {}

impl std::error::Error for ErrorKind {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_is_pointer_sized_and_allocation_failed_is_unboxed() {
        assert_eq!(std::mem::size_of::<Error>(), std::mem::size_of::<usize>());
        let a = Error::from(ErrorKind::AllocationFailed);
        let b = Error::from(ErrorKind::AllocationFailed);
        assert!(a.0.is_none());
        assert!(std::ptr::eq(a.kind(), b.kind()));
        assert!(matches!(a.kind(), ErrorKind::AllocationFailed));
        assert_eq!(a.to_string(), "TSDB allocation failed");
        assert_eq!(format!("{a:?}"), "AllocationFailed");
        assert!(matches!(a.into_kind(), ErrorKind::AllocationFailed));
    }

    #[test]
    fn boxed_error_kinds_preserve_payload_and_formatting() {
        let eof = Error::from(ErrorKind::UnexpectedEof);
        assert!(matches!(eof.kind(), ErrorKind::UnexpectedEof));
        assert_eq!(eof.to_string(), "truncated TSDB record");
        assert!(matches!(eof.into_kind(), ErrorKind::UnexpectedEof));

        let invalid = Error::from(ErrorKind::InvalidData("bad record"));
        assert!(matches!(
            invalid.kind(),
            ErrorKind::InvalidData("bad record")
        ));
        assert_eq!(invalid.to_string(), "invalid TSDB data: bad record");
        assert!(matches!(
            invalid.into_kind(),
            ErrorKind::InvalidData("bad record")
        ));

        let unsupported = Error::from(ErrorKind::UnsupportedEncoding(99));
        assert!(matches!(
            unsupported.kind(),
            ErrorKind::UnsupportedEncoding(99)
        ));
        assert_eq!(unsupported.to_string(), "unsupported chunk encoding 99");
        assert!(matches!(
            unsupported.into_kind(),
            ErrorKind::UnsupportedEncoding(99)
        ));

        let capacity = Error::from(ErrorKind::ChunkCapacityExceeded);
        assert!(matches!(capacity.kind(), ErrorKind::ChunkCapacityExceeded));
        assert_eq!(capacity.to_string(), "chunk capacity exceeded");
        assert!(matches!(
            capacity.into_kind(),
            ErrorKind::ChunkCapacityExceeded
        ));

        let order = Error::from(ErrorKind::OutOfOrderTimestamp);
        assert!(matches!(order.kind(), ErrorKind::OutOfOrderTimestamp));
        assert_eq!(order.to_string(), "chunk timestamps must be nondecreasing");
        assert!(matches!(order.into_kind(), ErrorKind::OutOfOrderTimestamp));
    }
}
