// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Experimental [`t4`] read-through block cache adapter for `.vortex` reads.
//!
//! [`t4`](https://github.com/spiraldb/t4) caches 1 MiB blocks of remote objects in memory and,
//! on Unix, on local disk files. [`T4ReadAt`] exposes a [`t4::RemoteFile`] as a Vortex
//! [`VortexReadAt`] so [`vortex::file::VortexOpenOptions::open`] and
//! [`crate::VortexFileEntry::from_read_at`] read segments through the cache.
//!
//! `t4` is pulled in with `default-features = false`: no `object_store` wrapper and no Linux
//! `io_uring` disk backend. Callers supply their own [`t4::RemoteStorage`].

use std::future::{Future, ready};
use std::pin::Pin;
use std::sync::Arc;

use vortex::array::buffer::BufferHandle;
use vortex::buffer::{Alignment, ByteBuffer};
use vortex::error::{VortexError, VortexResult};
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::io::{CoalesceConfig, VortexReadAt};
use vortex::session::VortexSession;

pub use t4::{RemoteCache, RemoteFile, RemoteStorage};

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// Default number of concurrent [`VortexReadAt::read_at`] calls Vortex may issue against one
/// [`T4ReadAt`], matching Vortex's local-file reader.
pub const DEFAULT_T4_CONCURRENCY: usize = 32;

/// Vortex [`VortexReadAt`] over a [`t4::RemoteFile`].
///
/// Reads that hit one resident memory block are zero-copy: `t4` returns a slice of its block
/// whose address agrees with the file offset modulo 4 KiB, so Vortex segment alignment holds
/// without a copy. Reads that span blocks, or miss, are assembled by `t4`.
///
/// Coalescing is limited to [`CoalesceConfig::in_memory`] because `t4` already widens misses to
/// 1 MiB blocks and merges queued GETs; larger Vortex coalescing would turn single-block hits into
/// multi-block copies.
#[derive(Debug, Clone)]
pub struct T4ReadAt {
    file: RemoteFile,
    uri: Arc<str>,
    concurrency: usize,
    coalesce: CoalesceConfig,
}

impl T4ReadAt {
    /// Wraps `file` with [`DEFAULT_T4_CONCURRENCY`] and in-memory coalescing.
    pub fn new(file: RemoteFile) -> Self {
        let uri = Arc::from(format!("t4://{}", file.path()));
        Self {
            file,
            uri,
            concurrency: DEFAULT_T4_CONCURRENCY,
            coalesce: CoalesceConfig::in_memory(),
        }
    }

    /// Overrides how many reads Vortex keeps in flight against this file.
    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency.max(1);
        self
    }

    /// Overrides how Vortex merges nearby segment reads before they reach `t4`.
    pub fn with_coalesce_config(mut self, coalesce: CoalesceConfig) -> Self {
        self.coalesce = coalesce;
        self
    }

    /// Returns the wrapped [`RemoteFile`].
    pub fn file(&self) -> &RemoteFile {
        &self.file
    }
}

impl VortexReadAt for T4ReadAt {
    fn uri(&self) -> Option<&Arc<str>> {
        Some(&self.uri)
    }

    fn coalesce_config(&self) -> Option<CoalesceConfig> {
        Some(self.coalesce)
    }

    fn concurrency(&self) -> usize {
        self.concurrency
    }

    fn size(&self) -> BoxFuture<VortexResult<u64>> {
        Box::pin(ready(Ok(self.file.size())))
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<VortexResult<BufferHandle>> {
        let file = self.file.clone();
        Box::pin(async move {
            if length == 0 {
                return Ok(BufferHandle::new_host(ByteBuffer::empty_aligned(alignment)));
            }
            let end = offset
                .checked_add(length as u64)
                .ok_or_else(|| eof_error(format!("read range {offset}+{length} overflows u64")))?;
            if end > file.size() {
                return Err(eof_error(format!(
                    "read range {offset}..{end} exceeds t4 file size {}",
                    file.size()
                )));
            }
            let bytes = file
                .read(offset..end, None)
                .await
                .map_err(|err| VortexError::from(std::io::Error::other(err)))?;
            if bytes.len() != length {
                return Err(eof_error(format!(
                    "t4 returned {} bytes for {offset}..{end}",
                    bytes.len()
                )));
            }
            Ok(BufferHandle::new_host(
                ByteBuffer::from(bytes).aligned(alignment),
            ))
        })
    }
}

fn eof_error(msg: String) -> VortexError {
    std::io::Error::new(std::io::ErrorKind::UnexpectedEof, msg).into()
}

/// Opens a `.vortex` file through a `t4` [`RemoteFile`], loading user metadata segments.
pub async fn open_vortex_t4(
    session: &VortexSession,
    file: RemoteFile,
) -> crate::Result<VortexFile> {
    Ok(session
        .open_options()
        .include_metadata()
        .open(Arc::new(T4ReadAt::new(file)))
        .await?)
}
