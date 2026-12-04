use std::ops::Deref;

/// Owned storage keeps borrowed index fields valid without self references.
#[derive(Debug)]
pub(crate) enum Bytes {
    Owned(Vec<u8>),
    #[cfg(feature = "mmap")]
    Mapped(memmap2::Mmap),
}

impl Deref for Bytes {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Owned(bytes) => bytes,
            #[cfg(feature = "mmap")]
            Self::Mapped(bytes) => bytes,
        }
    }
}

#[cfg(feature = "mmap")]
impl Bytes {
    /// The caller must prevent changes to this file while the map exists.
    #[allow(unsafe_code)]
    pub(crate) unsafe fn map_file(path: &std::path::Path) -> crate::Result<Self> {
        let file = std::fs::File::open(path)?;
        if file.metadata()?.len() == 0 {
            return Ok(Self::Owned(Vec::new()));
        }
        // SAFETY: The caller guarantees that the file remains unchanged.
        Ok(Self::Mapped(unsafe {
            memmap2::MmapOptions::new().map(&file)?
        }))
    }
}
