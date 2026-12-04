use std::fmt;

/// A failure while encoding or decoding TSDB data.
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
    /// A fallible allocation failed.
    AllocationFailed,
    /// A binary record ended before its declared content.
    UnexpectedEof,
    /// A record violates the format's invariants.
    InvalidData(&'static str),
    /// This reader does not support the chunk encoding tag.
    UnsupportedEncoding(u8),
}

/// Result of a TSDB operation.
pub type Result<T> = std::result::Result<T, Error>;

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AllocationFailed => f.write_str("TSDB allocation failed"),
            Self::UnexpectedEof => f.write_str("truncated TSDB record"),
            Self::InvalidData(reason) => write!(f, "invalid TSDB data: {reason}"),
            Self::UnsupportedEncoding(tag) => write!(f, "unsupported chunk encoding {tag}"),
        }
    }
}

impl std::error::Error for Error {}

impl std::error::Error for ErrorKind {}
