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

//! HTTP framing validation and bounded decompression for Remote Write `2.0-rc.7` payloads
//! (`snappy` raw block and `zstd` without dictionaries; optional `gzip` is rejected with 415).

use ruzstd::decoding::{BlockDecodingStrategy, FrameDecoder};

use crate::error::IngestError;

/// Canonical `Content-Type` header value for Prometheus Remote Write 2.0 requests.
pub const RW2_CONTENT_TYPE: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request";
/// `Accept` header value advertised on 415 responses for unsupported `Content-Type`, matching
/// Go `client_golang/exp/api/remote`.
pub const RW2_ACCEPT: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request, application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=none, application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=stateless, application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=stateless-st";
/// `Accept-Encoding` header value advertised on 415 responses for unsupported `Content-Encoding`
/// (unsupported `Content-Type` 415 responses advertise [`RW2_ACCEPT`] instead per RW 2.0).
pub const RW2_ACCEPT_ENCODING: &str = "snappy, zstd";
/// Default upper bound for compressed and decompressed Remote Write 2.0 request bodies (32 MiB),
/// matching Go Prometheus `maxDecodedSize`.
pub const DEFAULT_MAX_BODY_BYTES: usize = 32 * 1024 * 1024;
/// Default upper bound for zstd decoder window allocations (8 MiB), matching Go Prometheus
/// `zstdMaxWindowSize` per RFC 8878 / RFC 9659.
pub const DEFAULT_MAX_ZSTD_WINDOW_BYTES: u64 = 8 * 1024 * 1024;
/// Strict upper bound on raw Snappy block expansion (`Copy-2` emits at most 64 bytes per 3 input
/// bytes, so no valid Snappy stream can exceed 22x its compressed length).
const MAX_SNAPPY_EXPANSION_RATIO: usize = 22;
/// Maximum decompressed scratch buffer capacity kept warm across calls (1 MiB).
const MAX_RETAINED_BUF_BYTES: usize = 1024 * 1024;

/// Supported compression codings for Remote Write 2.0 request bodies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Compression {
    /// Raw Snappy block compression (`Content-Encoding: snappy`).
    Snappy,
    /// Zstandard frame compression without dictionaries (`Content-Encoding: zstd`).
    Zstd,
}

fn trim_ows(s: &str) -> &str {
    s.trim_matches(|c| c == ' ' || c == '\t')
}

/// Validates a Remote Write 2.0 `Content-Type` header.
///
/// Mirrors Go `client_golang/exp/api/remote.ParseContentType`: accepts `application/x-protobuf`
/// (ASCII case-insensitive) with a single `proto=io.prometheus.write.v2.Request` parameter and an
/// optional `mode` parameter (`none`, `stateless`, or `stateless-st`), trimming HTTP OWS
/// (`' '` / `'\t'`) and allowing a trailing semicolon while rejecting unknown, duplicate, or
/// malformed parameters with 415.
pub fn parse_rw2_content_type(header: &str) -> Result<(), IngestError> {
    let mut parts = header.split(';').peekable();
    let media_type = trim_ows(parts.next().unwrap_or(""));
    if !media_type.eq_ignore_ascii_case("application/x-protobuf") {
        return Err(IngestError::UnsupportedContentType(header.to_owned()));
    }

    let mut proto_param: Option<&str> = None;
    let mut mode_param: Option<&str> = None;
    while let Some(raw_param) = parts.next() {
        let param = trim_ows(raw_param);
        // Match Go `mime.ParseMediaType` / RFC 9110 §5.6.6: accept a single trailing `;` with OWS,
        // but reject empty parameters before another segment (such as `;;`).
        if param.is_empty() && parts.peek().is_none() {
            break;
        }
        let Some((raw_key, raw_val)) = param.split_once('=') else {
            return Err(IngestError::UnsupportedContentType(header.to_owned()));
        };
        let key = trim_ows(raw_key);
        let val = unquote_media_param(trim_ows(raw_val))
            .ok_or_else(|| IngestError::UnsupportedContentType(header.to_owned()))?;
        if key.eq_ignore_ascii_case("proto") {
            if proto_param.is_some() {
                return Err(IngestError::UnsupportedContentType(header.to_owned()));
            }
            proto_param = Some(val);
        } else if key.eq_ignore_ascii_case("mode") {
            if mode_param.is_some() || !matches!(val, "none" | "stateless" | "stateless-st") {
                return Err(IngestError::UnsupportedContentType(header.to_owned()));
            }
            mode_param = Some(val);
        } else {
            return Err(IngestError::UnsupportedContentType(header.to_owned()));
        }
    }

    match proto_param {
        Some("io.prometheus.write.v2.Request") => Ok(()),
        _ => Err(IngestError::UnsupportedContentType(header.to_owned())),
    }
}

fn unquote_media_param(val: &str) -> Option<&str> {
    if val.is_empty() {
        return None;
    }
    if val.starts_with('"') || val.ends_with('"') {
        let inner = val.strip_prefix('"')?.strip_suffix('"')?;
        if inner.is_empty() || inner.contains('"') {
            return None;
        }
        return Some(inner);
    }
    Some(val)
}

/// Parses HTTP `Content-Encoding` header values into a single [`Compression`] token.
///
/// Mirrors Prometheus Go `storage/remote/write_handler.go`: defaults to [`Compression::Snappy`]
/// when the header is absent or a single empty string, rejects multiple or non-ASCII tokens, and
/// matches `snappy` or `zstd` case-insensitively.
pub fn parse_content_encoding<'a, I>(values: I) -> Result<Compression, IngestError>
where
    I: IntoIterator<Item = &'a str>,
{
    let mut iter = values.into_iter();
    let Some(first_header) = iter.next() else {
        return Ok(Compression::Snappy);
    };
    let second_header = iter.next();
    if second_header.is_none() && first_header.is_empty() {
        return Ok(Compression::Snappy);
    }

    let mut token: Option<&str> = None;
    for header in std::iter::once(first_header)
        .chain(second_header)
        .chain(iter)
    {
        for part in header.split(',') {
            let enc = trim_ows(part);
            if enc.is_empty() {
                continue;
            }
            if let Some(prev) = token {
                return Err(IngestError::UnsupportedContentEncoding(format!(
                    "{prev}, {enc}"
                )));
            }
            token = Some(enc);
        }
    }

    let Some(enc) = token else {
        return Err(IngestError::UnsupportedContentEncoding("empty".to_owned()));
    };
    if !enc.is_ascii() {
        return Err(IngestError::UnsupportedContentEncoding(enc.to_owned()));
    }

    if enc.eq_ignore_ascii_case("snappy") {
        Ok(Compression::Snappy)
    } else if enc.eq_ignore_ascii_case("zstd") {
        Ok(Compression::Zstd)
    } else {
        Err(IngestError::UnsupportedContentEncoding(enc.to_owned()))
    }
}

/// Returns the decompressed size of `compressed` if its header declares it, without decompressing.
///
/// Raw Snappy blocks start with their exact decompressed length, so this returns it for
/// [`Compression::Snappy`]. Zstandard streams may hold several frames, each with an optional size,
/// so this returns `None` for [`Compression::Zstd`]. It also returns `None` for an empty body, a
/// malformed Snappy header, and one that declares more than any Snappy block of this size can
/// expand to, all of which decoding rejects before it allocates.
///
/// The size can still exceed the decoded limit, which decoding rejects as well, so cap it at that
/// limit before reserving memory for it.
#[must_use]
pub fn decoded_len_hint(encoding: Compression, compressed: &[u8]) -> Option<usize> {
    if compressed.is_empty() {
        return None;
    }
    match encoding {
        Compression::Snappy => snap::raw::decompress_len(compressed)
            .ok()
            .filter(|&len| len <= compressed.len().saturating_mul(MAX_SNAPPY_EXPANSION_RATIO)),
        Compression::Zstd => None,
    }
}

/// Returns the content size the first data frame of a zstd body declares, skipping skippable
/// frames, without decompressing.
///
/// Returns `None` if the frame declares no size, and for every header that decoding rejects
/// before it allocates: a malformed header, a reserved bit, a dictionary, a window over
/// `max_window_bytes`, or a size the bytes after the header cannot decompress to. A caller can
/// then reserve the size at once, instead of growing its reservation as the frame decompresses.
///
/// The size is that of the first frame only, so a body of several frames decompresses to more.
/// It can also exceed the decoded limit, which decoding rejects before it allocates, so cap it at
/// that limit before reserving memory for it.
#[must_use]
pub fn zstd_content_len_hint(compressed: &[u8], max_window_bytes: u64) -> Option<usize> {
    let mut cursor = compressed;
    loop {
        match peek_zstd_frame_header(cursor).ok()? {
            ZstdFrameStart::Skippable { total_len } => cursor = cursor.get(total_len..)?,
            ZstdFrameStart::Data {
                window_size,
                fcs,
                dict_id,
                reserved_bit,
                header_len,
            } => {
                let fcs = fcs?;
                if reserved_bit
                    || dict_id != 0
                    || window_size > max_window_bytes
                    || !zstd_content_fits(fcs, cursor.len() - header_len)
                {
                    return None;
                }
                return usize::try_from(fcs).ok();
            }
        }
    }
}

/// Most bytes one zstd block decompresses to (RFC 8878 §3.1.1.2.4).
const ZSTD_MAX_BLOCK_BYTES: u64 = 128 << 10;

/// Fewest bytes of a zstd block that decompresses to anything: a 3-byte header and at least one
/// byte of content, as in an RLE block.
const ZSTD_MIN_BLOCK_BYTES: u64 = 4;

/// Returns whether a frame can decompress to `content` bytes from the `after_header` bytes that
/// follow its header. Each block takes at least [`ZSTD_MIN_BLOCK_BYTES`] and decompresses to at
/// most [`ZSTD_MAX_BLOCK_BYTES`].
fn zstd_content_fits(content: u64, after_header: usize) -> bool {
    let blocks = u64::try_from(after_header).unwrap_or(u64::MAX) / ZSTD_MIN_BLOCK_BYTES;
    content <= blocks.saturating_mul(ZSTD_MAX_BLOCK_BYTES)
}

/// Parsed Zstandard frame header fields (RFC 8878 §3.1.1.1) used to enforce limits before
/// `ruzstd::FrameDecoder::init()` allocates or reserves a RingBuffer.
#[derive(Clone, Copy, Debug)]
enum ZstdFrameStart {
    Skippable {
        total_len: usize,
    },
    Data {
        window_size: u64,
        fcs: Option<u64>,
        dict_id: u32,
        reserved_bit: bool,
        /// Bytes of the frame header, from the magic number to the end of the content size.
        header_len: usize,
    },
}

const ZSTD_MAGIC: u32 = 0xFD2F_B528;
const ZSTD_SKIPPABLE_MAGIC_MASK: u32 = 0xFFFF_FFF0;
const ZSTD_SKIPPABLE_MAGIC_BASE: u32 = 0x184D_2A50;

fn peek_zstd_frame_header(input: &[u8]) -> Result<ZstdFrameStart, IngestError> {
    let Some((magic_bytes, rest)) = input.split_first_chunk::<4>() else {
        return Err(IngestError::Decompress(
            "zstd header: truncated frame magic".to_owned(),
        ));
    };
    let magic = u32::from_le_bytes(*magic_bytes);
    if (magic & ZSTD_SKIPPABLE_MAGIC_MASK) == ZSTD_SKIPPABLE_MAGIC_BASE {
        let Some((len_bytes, payload)) = rest.split_first_chunk::<4>() else {
            return Err(IngestError::Decompress(
                "truncated zstd skippable frame".to_owned(),
            ));
        };
        let skip = usize::try_from(u32::from_le_bytes(*len_bytes))
            .map_err(|_| IngestError::Decompress("truncated zstd skippable frame".to_owned()))?;
        if payload.len() < skip {
            return Err(IngestError::Decompress(
                "truncated zstd skippable frame".to_owned(),
            ));
        }
        return Ok(ZstdFrameStart::Skippable {
            total_len: 8 + skip,
        });
    }
    if magic != ZSTD_MAGIC {
        return Err(IngestError::Decompress(format!(
            "zstd header: invalid magic 0x{magic:08x}"
        )));
    }

    let Some((&fhd, mut tail)) = rest.split_first() else {
        return Err(IngestError::Decompress(
            "zstd header: missing frame header descriptor".to_owned(),
        ));
    };
    let fcs_flag = fhd >> 6;
    let single_segment = (fhd & 0x20) != 0;
    let reserved_bit = (fhd & 0x08) != 0;
    let dict_id_flag = fhd & 0x03;

    let mut window_size = if single_segment {
        0u64
    } else {
        let Some((&wd, next)) = tail.split_first() else {
            return Err(IngestError::Decompress(
                "zstd header: missing window descriptor".to_owned(),
            ));
        };
        tail = next;
        let window_log = 10 + u32::from(wd >> 3);
        let window_base = 1u64 << window_log;
        window_base + (window_base / 8) * u64::from(wd & 0x07)
    };

    let dict_id = match dict_id_flag {
        0 => 0u32,
        1 => {
            let Some((&b, next)) = tail.split_first() else {
                return Err(IngestError::Decompress(
                    "zstd header: truncated dictionary id".to_owned(),
                ));
            };
            tail = next;
            u32::from(b)
        }
        2 => {
            let Some((chunk, next)) = tail.split_first_chunk::<2>() else {
                return Err(IngestError::Decompress(
                    "zstd header: truncated dictionary id".to_owned(),
                ));
            };
            tail = next;
            u32::from(u16::from_le_bytes(*chunk))
        }
        _ => {
            let Some((chunk, next)) = tail.split_first_chunk::<4>() else {
                return Err(IngestError::Decompress(
                    "zstd header: truncated dictionary id".to_owned(),
                ));
            };
            tail = next;
            u32::from_le_bytes(*chunk)
        }
    };

    let fcs = match (fcs_flag, single_segment) {
        (0, false) => None,
        (0, true) => {
            let Some((&b, _)) = tail.split_first() else {
                return Err(IngestError::Decompress(
                    "zstd header: truncated frame content size".to_owned(),
                ));
            };
            Some(u64::from(b))
        }
        (1, _) => {
            let Some((chunk, _)) = tail.split_first_chunk::<2>() else {
                return Err(IngestError::Decompress(
                    "zstd header: truncated frame content size".to_owned(),
                ));
            };
            Some(u64::from(u16::from_le_bytes(*chunk)) + 256)
        }
        (2, _) => {
            let Some((chunk, _)) = tail.split_first_chunk::<4>() else {
                return Err(IngestError::Decompress(
                    "zstd header: truncated frame content size".to_owned(),
                ));
            };
            Some(u64::from(u32::from_le_bytes(*chunk)))
        }
        _ => {
            let Some((chunk, _)) = tail.split_first_chunk::<8>() else {
                return Err(IngestError::Decompress(
                    "zstd header: truncated frame content size".to_owned(),
                ));
            };
            Some(u64::from_le_bytes(*chunk))
        }
    };

    if single_segment {
        window_size = fcs.unwrap_or(0);
    }
    let fcs_len = match (fcs_flag, single_segment) {
        (0, false) => 0,
        (0, true) => 1,
        (1, _) => 2,
        (2, _) => 4,
        _ => 8,
    };

    Ok(ZstdFrameStart::Data {
        window_size,
        fcs,
        dict_id,
        reserved_bit,
        header_len: input.len() - tail.len() + fcs_len,
    })
}

/// Reusable bounded decompressor for Snappy and Zstandard Remote Write payloads.
///
/// Retains the output scratch buffer and `ruzstd` frame state across calls so steady-state
/// request decoding avoids repeated large buffer allocations.
pub(crate) struct Decompressor {
    snap: snap::raw::Decoder,
    zstd: FrameDecoder,
    /// Tracks whether the active `FrameDecoder` decoded a frame with a window larger than
    /// `MAX_RETAINED_BUF_BYTES` so `trim_buffers` releases its RingBuffer even on small outputs.
    zstd_oversized: bool,
    buf: Vec<u8>,
}

impl Default for Decompressor {
    fn default() -> Self {
        Self::new()
    }
}

impl Decompressor {
    /// Creates a new decompressor with empty reusable buffers.
    pub(crate) fn new() -> Self {
        Self {
            snap: snap::raw::Decoder::new(),
            zstd: FrameDecoder::new(),
            zstd_oversized: false,
            buf: Vec::new(),
        }
    }

    /// Clears the output scratch buffer and trims oversized capacities after spikes or errors.
    pub(crate) fn trim_buffers(&mut self) {
        let oversized = self.buf.capacity() > MAX_RETAINED_BUF_BYTES;
        self.buf.clear();
        if oversized {
            self.buf.shrink_to(MAX_RETAINED_BUF_BYTES);
        }
        if oversized || self.zstd_oversized {
            // Release any multi-MiB RingBuffer retained by ruzstd after an oversized frame.
            self.zstd = FrameDecoder::new();
            self.zstd_oversized = false;
        }
    }

    /// Decompresses `compressed` into the internal reusable buffer, enforcing compressed,
    /// decompressed, and zstd window size limits before allocating.
    pub(crate) fn decompress(
        &mut self,
        encoding: Compression,
        compressed: &[u8],
        max_compressed_bytes: usize,
        max_decoded_bytes: usize,
        max_zstd_window_bytes: u64,
    ) -> Result<&[u8], IngestError> {
        let res = self.decompress_inner(
            encoding,
            compressed,
            max_compressed_bytes,
            max_decoded_bytes,
            max_zstd_window_bytes,
        );
        if res.is_err() {
            if encoding == Compression::Zstd {
                self.zstd_oversized = true;
            }
            self.trim_buffers();
        }
        res.map(|()| self.buf.as_slice())
    }

    fn decompress_inner(
        &mut self,
        encoding: Compression,
        compressed: &[u8],
        max_compressed_bytes: usize,
        max_decoded_bytes: usize,
        max_zstd_window_bytes: u64,
    ) -> Result<(), IngestError> {
        if compressed.len() > max_compressed_bytes {
            return Err(IngestError::PayloadTooLarge {
                limit: max_compressed_bytes,
            });
        }

        self.buf.clear();
        match encoding {
            Compression::Snappy => self.decompress_snappy(compressed, max_decoded_bytes),
            Compression::Zstd => {
                self.decompress_zstd(compressed, max_decoded_bytes, max_zstd_window_bytes)
            }
        }
    }

    /// Decodes a Snappy block into `self.buf`, checking its declared length before allocating.
    fn decompress_snappy(
        &mut self,
        compressed: &[u8],
        max_decoded_bytes: usize,
    ) -> Result<(), IngestError> {
        if compressed.is_empty() {
            return Err(IngestError::Decompress("empty snappy payload".to_owned()));
        }
        let decoded_len = snap::raw::decompress_len(compressed)
            .map_err(|e| IngestError::Decompress(format!("invalid snappy header: {e}")))?;
        // Reject impossible expansion ratios before allocating so a tiny forged varint
        // header cannot force a multi-MiB resize and zero-fill.
        if decoded_len > compressed.len().saturating_mul(MAX_SNAPPY_EXPANSION_RATIO) {
            return Err(IngestError::Decompress(format!(
                "snappy header declares {decoded_len} bytes from {} compressed bytes",
                compressed.len()
            )));
        }
        if decoded_len > max_decoded_bytes {
            return Err(IngestError::PayloadTooLarge {
                limit: max_decoded_bytes,
            });
        }
        self.buf.resize(decoded_len, 0);
        let actual = self
            .snap
            .decompress(compressed, &mut self.buf)
            .map_err(|e| IngestError::Decompress(format!("snappy decode: {e}")))?;
        self.buf.truncate(actual);
        Ok(())
    }

    /// Decodes a Zstd stream of one or more frames into `self.buf`, skipping skippable frames.
    fn decompress_zstd(
        &mut self,
        compressed: &[u8],
        max_decoded_bytes: usize,
        max_zstd_window_bytes: u64,
    ) -> Result<(), IngestError> {
        if compressed.is_empty() {
            return Err(IngestError::Decompress("empty zstd payload".to_owned()));
        }
        self.zstd.set_max_window_size(max_zstd_window_bytes);
        let mut cursor = compressed;
        // Support both single-frame and concatenated multi-frame zstd streams.
        while !cursor.is_empty() {
            match peek_zstd_frame_header(cursor)? {
                ZstdFrameStart::Skippable { total_len } => {
                    // Per RFC 8878 §3.1.2, decoders must skip skippable frames.
                    cursor = &cursor[total_len..];
                }
                ZstdFrameStart::Data {
                    window_size,
                    fcs,
                    dict_id,
                    reserved_bit,
                    header_len,
                } => {
                    check_zstd_data_frame(
                        window_size,
                        dict_id,
                        reserved_bit,
                        max_zstd_window_bytes,
                    )?;
                    // Reject impossible content sizes before checking them against the limit,
                    // like the Snappy expansion ratio, so a tiny forged header fails at once
                    // instead of asking for a larger limit.
                    if let Some(fcs) = fcs
                        && !zstd_content_fits(fcs, cursor.len() - header_len)
                    {
                        return Err(IngestError::Decompress(format!(
                            "zstd header declares {fcs} bytes from {} compressed bytes",
                            cursor.len() - header_len
                        )));
                    }
                    self.decode_zstd_frame(
                        &mut cursor,
                        window_size,
                        fcs,
                        max_decoded_bytes,
                        max_zstd_window_bytes,
                    )?;
                }
            }
        }
        Ok(())
    }

    /// Decodes the data frame at the start of `cursor` into `self.buf`, advancing `cursor` past it.
    ///
    /// `frame_window_size` and `declared_fcs` come from [`peek_zstd_frame_header`], and the frame
    /// must have passed [`check_zstd_data_frame`].
    fn decode_zstd_frame(
        &mut self,
        cursor: &mut &[u8],
        frame_window_size: u64,
        declared_fcs: Option<u64>,
        max_decoded_bytes: usize,
        max_zstd_window_bytes: u64,
    ) -> Result<(), IngestError> {
        let remaining_bytes = max_decoded_bytes.saturating_sub(self.buf.len());
        // Reject frames whose declared Frame_Content_Size exceeds the remaining
        // budget before initializing ruzstd or allocating a window RingBuffer.
        if let Some(declared_size) = declared_fcs
            && declared_size > remaining_bytes as u64
        {
            return Err(IngestError::PayloadTooLarge {
                limit: max_decoded_bytes,
            });
        }

        let window_usize = usize::try_from(frame_window_size).unwrap_or(usize::MAX);
        // `can_collect()` reports nothing until `ruzstd` buffers more than the window,
        // so a window above the budget would let a frame of compressed blocks buffer
        // up to the window before the checks below see it. Decode such a frame in one
        // go instead, stopping once it is over the budget.
        let bounded = window_usize > remaining_bytes;

        // ruzstd's FrameDecoderState::reset eagerly reserves the full window_size on
        // reused decoders, whereas FrameDecoder::new grows lazily on actual bytes.
        // Reset before init for windows above MAX_RETAINED_BUF_BYTES to avoid 8 MiB
        // amplification on small payloads and ensure trim_buffers drops it afterwards.
        // Also reset when the window is above the budget, so a reused decoder does not
        // reserve a window that the frame may not fill.
        if frame_window_size > MAX_RETAINED_BUF_BYTES as u64 || bounded {
            self.zstd = FrameDecoder::new();
            self.zstd.set_max_window_size(max_zstd_window_bytes);
            self.zstd_oversized |= frame_window_size > MAX_RETAINED_BUF_BYTES as u64;
        }
        self.zstd
            .init(&mut *cursor)
            .map_err(|e| IngestError::Decompress(format!("zstd header: {e}")))?;

        if let Some(declared_size) = declared_fcs
            && declared_size > 0
        {
            // Cap speculative reserve so a tiny forged FCS cannot preallocate 32 MiB
            // before block decoding detects truncation.
            let reserve = (declared_size as usize)
                .min(cursor.len().saturating_mul(16))
                .min(remaining_bytes);
            self.buf.reserve(reserve);
        }

        // Decode block by block and drain directly via `collect_to_writer` to avoid
        // `Read::read_to_end` zero-filling spare capacity while still bounding memory.
        let frame_start = self.buf.len();
        let mut known_decoded_in_frame = 0usize;
        loop {
            let avail = self.zstd.can_collect();
            if avail > 0 {
                let finished = self.zstd.is_finished();
                // While decoding, `can_collect()` withholds `window_size` bytes still
                // buffered in `ruzstd`, so include them in the decoded-byte check.
                let total_decoded = if finished {
                    self.buf.len().saturating_add(avail)
                } else {
                    self.buf
                        .len()
                        .saturating_add(avail)
                        .saturating_add(window_usize)
                };
                if total_decoded > max_decoded_bytes {
                    return Err(IngestError::PayloadTooLarge {
                        limit: max_decoded_bytes,
                    });
                }
                self.zstd
                    .collect_to_writer(&mut self.buf)
                    .map_err(|e| IngestError::Decompress(format!("zstd decode: {e}")))?;
                known_decoded_in_frame = known_decoded_in_frame.max(self.buf.len() - frame_start);
            }
            if self.zstd.is_finished() {
                break;
            }
            // Raw/RLE blocks cannot expand past `max_decoded_bytes` while hidden inside a
            // larger window.
            if let Some(block_size) = peek_zstd_raw_or_rle_block_size(cursor) {
                known_decoded_in_frame = known_decoded_in_frame.saturating_add(block_size);
                if frame_start.saturating_add(known_decoded_in_frame) > max_decoded_bytes {
                    return Err(IngestError::PayloadTooLarge {
                        limit: max_decoded_bytes,
                    });
                }
            }
            if bounded {
                // Stops after the block that takes the frame past `remaining_bytes`,
                // so `ruzstd` buffers at most one block more than the budget. That is
                // up to 128 KiB for Raw and RLE blocks, but `ruzstd` 0.9 does not cap a
                // compressed block without sequences, whose literals alone can decode
                // to about 1 MiB: with its literals buffer, one such block can take
                // about 2.25 MiB before this stops.
                let finished = self
                    .zstd
                    .decode_blocks(
                        &mut *cursor,
                        BlockDecodingStrategy::UptoBytes(remaining_bytes.saturating_add(1)),
                    )
                    .map_err(|e| IngestError::Decompress(format!("zstd decode: {e}")))?;
                if !finished {
                    return Err(IngestError::PayloadTooLarge {
                        limit: max_decoded_bytes,
                    });
                }
                continue;
            }
            self.zstd
                .decode_blocks(&mut *cursor, BlockDecodingStrategy::UptoBlocks(1))
                .map_err(|e| IngestError::Decompress(format!("zstd decode: {e}")))?;
        }

        // Per RFC 8878 §3.1.1.1.4, reject frames whose actual decoded byte count
        // disagrees with a declared Frame_Content_Size (ruzstd does not verify this).
        if let Some(expected_fcs) = declared_fcs {
            let actual = (self.buf.len() - frame_start) as u64;
            if actual != expected_fcs {
                return Err(IngestError::Decompress(format!(
                    "zstd frame content size mismatch: decoded {actual} bytes, header declared {expected_fcs}"
                )));
            }
        }

        // ruzstd records and hashes the optional 4-byte content checksum but never
        // compares them, so verify integrity explicitly after draining the frame.
        if let Some(expected) = self.zstd.get_checksum_from_data()
            && self.zstd.get_calculated_checksum() != Some(expected)
        {
            return Err(IngestError::Decompress(
                "zstd content checksum mismatch".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Rejects a Zstd data frame header that this decoder does not accept, before `ruzstd` sees it.
fn check_zstd_data_frame(
    window_size: u64,
    dict_id: u32,
    reserved_bit: bool,
    max_zstd_window_bytes: u64,
) -> Result<(), IngestError> {
    if reserved_bit {
        return Err(IngestError::Decompress(
            "zstd header: reserved bit set".to_owned(),
        ));
    }
    if dict_id != 0 {
        return Err(IngestError::Decompress(format!(
            "zstd header: unsupported dictionary id {dict_id}"
        )));
    }
    if window_size > max_zstd_window_bytes {
        return Err(IngestError::Decompress(format!(
            "zstd header: window size {window_size} exceeds limit {max_zstd_window_bytes}"
        )));
    }
    Ok(())
}

/// Returns the decoded size of the Zstd block at the start of `cursor` if it is a Raw or RLE
/// block, read from its 3-byte header (RFC 8878 §3.1.1.2).
fn peek_zstd_raw_or_rle_block_size(cursor: &[u8]) -> Option<usize> {
    let (hdr, _) = cursor.split_first_chunk::<3>()?;
    let bh = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], 0]);
    let block_type = (bh >> 1) & 0x03;
    (block_type == 0 || block_type == 1).then_some((bh >> 3) as usize)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_type_validation() {
        for valid in [
            RW2_CONTENT_TYPE,
            "APPLICATION/X-PROTOBUF; proto=\"io.prometheus.write.v2.Request\"",
            "application/x-protobuf; PROTO = io.prometheus.write.v2.Request; mode=none",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=stateless",
            "application/x-protobuf;mode=\"stateless-st\";proto=io.prometheus.write.v2.Request",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;",
            "application/x-protobuf;\tproto=io.prometheus.write.v2.Request; \t",
        ] {
            assert!(
                parse_rw2_content_type(valid).is_ok(),
                "expected ok: {valid}"
            );
        }
        let accept_types: Vec<&str> = RW2_ACCEPT.split(',').map(str::trim).collect();
        assert_eq!(accept_types.len(), 4);
        for media_type in accept_types {
            assert!(
                parse_rw2_content_type(media_type).is_ok(),
                "RW2_ACCEPT entry must be accepted: {media_type}"
            );
        }

        for invalid in [
            "",
            "application/json",
            "application/x-protobuf",
            "application/x-protobuf;proto=prometheus.WriteRequest",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;foo=bar",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=unknown",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=",
            "application/x-protobuf;proto=prometheus.WriteRequest;proto=io.prometheus.write.v2.Request",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=none;mode=stateless",
            "application/x-protobuf;;proto=io.prometheus.write.v2.Request",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request;;",
            "application/x-protobuf\u{00a0};proto=io.prometheus.write.v2.Request",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request\r\n",
            "application/x-protobuf;proto=\"\"",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request\"",
            "application/x-protobuf;proto=\"io.prometheus.\"write.v2.Request\"",
            "application/x-protobuf;proto=\"io.prometheus.write.v2.Request",
            "application/x-protobuf;proto",
        ] {
            let err = parse_rw2_content_type(invalid).unwrap_err();
            assert_eq!(err.http_status_code(), 415, "expected 415: {invalid}");
        }
    }

    #[test]
    fn content_encoding_validation() {
        assert_eq!(parse_content_encoding([]).unwrap(), Compression::Snappy);
        assert_eq!(parse_content_encoding([""]).unwrap(), Compression::Snappy);
        assert_eq!(
            parse_content_encoding(["SNAPPY"]).unwrap(),
            Compression::Snappy
        );
        assert_eq!(
            parse_content_encoding(["  zstd\t"]).unwrap(),
            Compression::Zstd
        );
        assert_eq!(
            parse_content_encoding(["", "snappy"]).unwrap(),
            Compression::Snappy
        );
        assert_eq!(
            parse_content_encoding(["zstd", ""]).unwrap(),
            Compression::Zstd
        );

        for invalid in [
            vec!["snappy, zstd"],
            vec!["gzip"],
            vec![" , "],
            vec!["   "],
            vec!["snappÿ"],
            vec!["", ""],
            vec!["snappy", "zstd"],
            vec!["snappy", "snappy"],
        ] {
            let err = parse_content_encoding(invalid.iter().copied()).unwrap_err();
            assert_eq!(err.http_status_code(), 415, "expected 415 for {invalid:?}");
        }
    }

    #[test]
    fn snappy_enforces_size_limits() {
        let payload = vec![b'a'; 1024];
        let compressed = snap::raw::Encoder::new().compress_vec(&payload).unwrap();

        let mut dec = Decompressor::new();
        let err = dec
            .decompress(
                Compression::Snappy,
                &compressed,
                DEFAULT_MAX_BODY_BYTES,
                512,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert_eq!(err.http_status_code(), 413);

        let out = dec
            .decompress(
                Compression::Snappy,
                &compressed,
                DEFAULT_MAX_BODY_BYTES,
                1024,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap();
        assert_eq!(out, payload.as_slice());
    }

    #[test]
    fn snappy_rejects_forged_header_without_allocating() {
        // 5-byte payload whose varint header claims 32 MiB of decoded output.
        let forged = [0x80, 0x80, 0x80, 0x10, 0xff];
        let mut dec = Decompressor::new();
        let err = dec
            .decompress(
                Compression::Snappy,
                &forged,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert_eq!(err.http_status_code(), 400);
        assert_eq!(dec.buf.capacity(), 0);
    }

    #[test]
    fn zstd_rejects_bad_content_checksum() {
        // Minimal valid single-segment zstd frame containing raw block "hello" with
        // Content_Checksum_flag = 1 and a corrupted 4-byte checksum trailer.
        let mut frame = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x24, // FHD: Single_Segment=1, Content_Checksum=1, 1-byte FCS
            0x05, // FCS = 5
            0x29, 0x00, 0x00, // Last raw block of length 5: (5 << 3) | 1
        ];
        frame.extend_from_slice(b"hello");
        frame.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);

        let mut dec = Decompressor::new();
        let err = dec
            .decompress(
                Compression::Zstd,
                &frame,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert_eq!(err.http_status_code(), 400);
        assert!(err.to_string().contains("checksum"), "got: {err}");
    }

    #[test]
    fn zstd_prechecks_fcs_and_handles_skippable_frames() {
        let mut dec = Decompressor::new();

        // Frame declaring Window=1 KiB and 4-byte FCS = 10 MiB, followed by enough zero bytes for
        // 10 MiB of blocks but not valid ones. Must fail immediately with 413 from the FCS
        // pre-check rather than 400 truncated block.
        let mut fcs_bomb = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x80, // FHD: Single_Segment=0, FCS_Flag=2 (4-byte FCS)
            0x00, // Window_Descriptor: 1 KiB
        ];
        fcs_bomb.extend_from_slice(&(10u32 * 1024 * 1024).to_le_bytes());
        fcs_bomb.resize(fcs_bomb.len() + 320, 0);
        let err = dec
            .decompress(
                Compression::Zstd,
                &fcs_bomb,
                DEFAULT_MAX_BODY_BYTES,
                1024,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert_eq!(err.http_status_code(), 413);

        // RFC 8878 skippable frame followed by a normal compressed frame.
        let payload = b"prometheus rw2 zstd payload";
        let mut with_skip = vec![
            0x50, 0x2a, 0x4d, 0x18, // Skippable magic 0x184D2A50
            0x04, 0x00, 0x00, 0x00, // Skippable frame length = 4
            0xde, 0xad, 0xbe, 0xef, // Skippable payload
        ];
        with_skip.extend_from_slice(&ruzstd::encoding::compress_to_vec(
            payload.as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        ));
        let out = dec
            .decompress(
                Compression::Zstd,
                &with_skip,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap();
        assert_eq!(out, payload);

        // Truncated skippable frame must return 400.
        let truncated_skip = [0x50, 0x2a, 0x4d, 0x18, 0x10, 0x00, 0x00, 0x00, 0x01, 0x02];
        let err = dec
            .decompress(
                Compression::Zstd,
                &truncated_skip,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert_eq!(err.http_status_code(), 400);
    }

    #[test]
    fn decompressor_enforces_compressed_window_corrupt_and_recovers_on_reuse() {
        let payload = b"remote write 2.0 recovery payload repeated repeated repeated";
        let valid_snappy = snap::raw::Encoder::new()
            .compress_vec(payload.as_slice())
            .unwrap();
        let valid_zstd = ruzstd::encoding::compress_to_vec(
            payload.as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        );

        let mut dec = Decompressor::new();

        // Compressed size limit -> 413 for both Snappy and Zstd.
        for (enc, wire) in [
            (Compression::Snappy, valid_snappy.as_slice()),
            (Compression::Zstd, valid_zstd.as_slice()),
        ] {
            let err = dec
                .decompress(
                    enc,
                    wire,
                    wire.len() - 1,
                    DEFAULT_MAX_BODY_BYTES,
                    DEFAULT_MAX_ZSTD_WINDOW_BYTES,
                )
                .unwrap_err();
            assert_eq!(err.http_status_code(), 413);
        }

        // Empty and corrupt Snappy inputs -> 400.
        for bad_snappy in [&[][..], &[0x80][..], &[0x04, 0x00][..]] {
            let err = dec
                .decompress(
                    Compression::Snappy,
                    bad_snappy,
                    DEFAULT_MAX_BODY_BYTES,
                    DEFAULT_MAX_BODY_BYTES,
                    DEFAULT_MAX_ZSTD_WINDOW_BYTES,
                )
                .unwrap_err();
            assert_eq!(err.http_status_code(), 400);
        }

        // Empty, bad magic, trailing garbage, and truncated Zstd inputs -> 400.
        let mut with_trailing_garbage = valid_zstd.clone();
        with_trailing_garbage.extend_from_slice(&[0x00, 0x01, 0x02, 0x03]);
        let truncated_zstd = &valid_zstd[..valid_zstd.len() - 2];
        for bad_zstd in [
            &[][..],
            &[0x00, 0x01, 0x02, 0x03][..],
            with_trailing_garbage.as_slice(),
            truncated_zstd,
        ] {
            let err = dec
                .decompress(
                    Compression::Zstd,
                    bad_zstd,
                    DEFAULT_MAX_BODY_BYTES,
                    DEFAULT_MAX_BODY_BYTES,
                    DEFAULT_MAX_ZSTD_WINDOW_BYTES,
                )
                .unwrap_err();
            assert_eq!(err.http_status_code(), 400);
        }

        // Zstd window size limit exceeded -> 400.
        let window_frame = [
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x00, // FHD: Single_Segment=0, no FCS
            0x00, // Window_Descriptor: 1024 bytes
        ];
        let err = dec
            .decompress(
                Compression::Zstd,
                &window_frame,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                512,
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::Decompress(_)), "got: {err:?}");
        assert!(err.to_string().contains("window size"), "got: {err}");
        assert_eq!(err.http_status_code(), 400);

        // Same Decompressor instance recovers cleanly for both encodings after errors.
        assert_eq!(
            dec.decompress(
                Compression::Snappy,
                &valid_snappy,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap(),
            payload
        );
        assert_eq!(
            dec.decompress(
                Compression::Zstd,
                &valid_zstd,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap(),
            payload
        );
    }

    /// A zstd frame header with `fhd` and the header bytes after it, followed by `payload` zero
    /// bytes standing in for blocks.
    fn zstd_header(fhd: u8, rest: &[u8], payload: usize) -> Vec<u8> {
        let mut frame = vec![0x28, 0xb5, 0x2f, 0xfd, fhd];
        frame.extend_from_slice(rest);
        frame.resize(frame.len() + payload, 0);
        frame
    }

    #[test]
    fn zstd_content_len_hint_comes_from_the_first_data_frame() {
        let max_window = DEFAULT_MAX_ZSTD_WINDOW_BYTES;
        // FHD 0xe0: Single_Segment=1 with an 8-byte content size, here 1 MiB.
        let declared = zstd_header(0xe0, &(1u64 << 20).to_le_bytes(), 1000);
        assert_eq!(zstd_content_len_hint(&declared, max_window), Some(1 << 20));
        // The other content size fields: 1 byte, 2 bytes plus 256, and 4 bytes.
        let one = zstd_header(0x20, &[200], 100);
        assert_eq!(zstd_content_len_hint(&one, max_window), Some(200));
        let two = zstd_header(0x60, &1000u16.to_le_bytes(), 100);
        assert_eq!(zstd_content_len_hint(&two, max_window), Some(1256));
        let four = zstd_header(0xa0, &300_000u32.to_le_bytes(), 100);
        assert_eq!(zstd_content_len_hint(&four, max_window), Some(300_000));

        // Skippable frames before it are skipped.
        let skip = [
            0x50, 0x2a, 0x4d, 0x18, // Skippable magic 0x184D2A50
            0x01, 0x00, 0x00, 0x00, // Skippable frame length = 1
            0x00, // Skippable payload
        ];
        let mut with_skip = skip.to_vec();
        with_skip.extend_from_slice(&declared);
        assert_eq!(zstd_content_len_hint(&with_skip, max_window), Some(1 << 20));
        // But a body of skippable frames alone declares nothing.
        assert_eq!(zstd_content_len_hint(&skip, max_window), None);

        // A frame without a content size declares nothing. `ruzstd` writes no content size.
        let window_only = zstd_header(0x00, &[0x68], 100);
        assert_eq!(zstd_content_len_hint(&window_only, max_window), None);
        let encoded = ruzstd::encoding::compress_to_vec(
            [7u8; 10_000].as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        );
        assert_eq!(zstd_content_len_hint(&encoded, max_window), None);

        // Headers that decoding rejects declare nothing: a reserved bit, a dictionary, a window
        // over the limit, and a size the rest of the body cannot decompress to.
        let reserved = zstd_header(0xe8, &(1u64 << 20).to_le_bytes(), 1000);
        let dict = zstd_header(
            0xe1,
            &[&[42][..], &(1u64 << 20).to_le_bytes()].concat(),
            1000,
        );
        let wide = zstd_header(
            0xc0,
            &[&[0x78][..], &(1u64 << 20).to_le_bytes()].concat(),
            1000,
        );
        // Not single-segment, whose window would be its 64 MiB content size, over the window
        // limit: FHD 0xc0 with an 8-byte content size and a 1 MiB window.
        let forged = zstd_header(
            0xc0,
            &[&[0x50][..], &(64u64 << 20).to_le_bytes()].concat(),
            10,
        );
        for (name, body) in [
            ("reserved", reserved),
            ("dict", dict),
            ("wide", wide),
            ("forged", forged),
        ] {
            assert_eq!(zstd_content_len_hint(&body, max_window), None, "{name}");
        }
        // Each 4 bytes after the header decompress to at most one 128 KiB block.
        let most = zstd_header(0xe0, &(128u64 << 10).to_le_bytes(), 4);
        assert_eq!(zstd_content_len_hint(&most, max_window), Some(128 << 10));
        let one_more = zstd_header(0xe0, &((128u64 << 10) + 1).to_le_bytes(), 4);
        assert_eq!(zstd_content_len_hint(&one_more, max_window), None);

        assert_eq!(zstd_content_len_hint(&[0x28, 0xb5], max_window), None);
        assert_eq!(zstd_content_len_hint(b"not zstd", max_window), None);
    }

    #[test]
    fn zstd_rejects_content_sizes_the_body_cannot_hold() {
        let mut dec = Decompressor::new();
        // Declares 64 MiB in a body of a few bytes: rejected as malformed, not as too large, so
        // that a caller does not retry it with a larger limit. Not single-segment, whose window
        // would be its content size, over the window limit: a 1 MiB window.
        let forged = zstd_header(
            0xc0,
            &[&[0x50][..], &(64u64 << 20).to_le_bytes()].concat(),
            10,
        );
        let err = dec
            .decompress(
                Compression::Zstd,
                &forged,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::Decompress(_)), "got: {err}");
        assert!(err.to_string().contains("declares"), "got: {err}");
    }

    #[test]
    fn zstd_preparses_header_rejects_dict_and_releases_oversized_window() {
        let mut dec = Decompressor::new();

        // Dictionary_ID = 42 must fail cleanly with 400 before initializing ruzstd.
        let dict_frame = [
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x01, // FHD: Dict_ID_Flag = 1 (1-byte dict ID), no FCS
            0x00, // Window_Descriptor: 1 KiB
            0x2a, // Dict ID = 42
        ];
        let err = dec
            .decompress(
                Compression::Zstd,
                &dict_frame,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::Decompress(_)), "got: {err}");
        assert!(err.to_string().contains("dictionary"), "got: {err}");

        // Valid tiny payload declaring an 8 MiB window (Window_Descriptor = (13 << 3) = 0x68).
        // Must decode cleanly, mark zstd_oversized, and reset on trim_buffers() even though
        // self.buf stayed well below MAX_RETAINED_BUF_BYTES.
        let mut big_win_frame = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x00, // FHD: Single_Segment=0, no FCS
            0x68, // Window_Descriptor: 1 << (10 + 13) = 8 MiB
            0x29, 0x00, 0x00, // Last raw block of length 5: (5 << 3) | 1
        ];
        big_win_frame.extend_from_slice(b"hello");
        // The window does not count against the limit on decompressed bytes.
        assert_eq!(
            Decompressor::new()
                .decompress(
                    Compression::Zstd,
                    &big_win_frame,
                    DEFAULT_MAX_BODY_BYTES,
                    5,
                    DEFAULT_MAX_ZSTD_WINDOW_BYTES,
                )
                .unwrap(),
            b"hello"
        );
        assert_eq!(
            dec.decompress(
                Compression::Zstd,
                &big_win_frame,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap(),
            b"hello"
        );
        assert!(dec.zstd_oversized);
        dec.trim_buffers();
        assert!(!dec.zstd_oversized);
    }

    #[test]
    fn zstd_rejects_rle_bomb_under_larger_window_before_decoding() {
        let mut dec = Decompressor::new();
        // Streaming frame (no FCS) with 8 MiB window and a single 64 KiB RLE block (type=1, last=1).
        let rle_size = 64u32 * 1024;
        let bh = (rle_size << 3) | (1 << 1) | 1;
        let bh_bytes = bh.to_le_bytes();
        let rle_bomb = [
            0x28,
            0xb5,
            0x2f,
            0xfd, // Zstd magic
            0x00, // FHD: Single_Segment=0, no FCS
            0x68, // Window_Descriptor: 8 MiB
            bh_bytes[0],
            bh_bytes[1],
            bh_bytes[2],
            b'A', // RLE repeated byte
        ];
        // `decompress_inner` skips the reset on error, so the decoder shows what it decoded.
        let err = dec
            .decompress_inner(
                Compression::Zstd,
                &rle_bomb,
                DEFAULT_MAX_BODY_BYTES,
                4096,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert!(
            matches!(err, IngestError::PayloadTooLarge { limit: 4096 }),
            "got: {err}"
        );
        assert_eq!(dec.zstd.blocks_decoded(), 0);
        assert_eq!(dec.buf.capacity(), 0);
    }

    /// A reused decoder reserves a frame's whole window when it starts the frame. For a window
    /// above the budget, a fresh one is used instead, which grows with what the frame decodes.
    #[test]
    fn zstd_does_not_reserve_a_window_above_the_budget_on_a_reused_decoder() {
        // Streaming frame (no FCS) with a 1 MiB window and a single 100 byte Raw block.
        let mut frame = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x00, // FHD: Single_Segment=0, no FCS
            0x50, // Window_Descriptor: 1 MiB
        ];
        frame.extend_from_slice(&((100u32 << 3) | 1).to_le_bytes()[..3]);
        frame.extend_from_slice(&[b'A'; 100]);
        let mut dec = Decompressor::new();
        let mut decompress = |max_decoded_bytes| {
            dec.decompress(
                Compression::Zstd,
                &frame,
                DEFAULT_MAX_BODY_BYTES,
                max_decoded_bytes,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .map(<[u8]>::len)
        };
        // The window is within this budget, so the decoder is kept for the next call.
        assert_eq!(decompress(DEFAULT_MAX_BODY_BYTES).unwrap(), 100);

        let before = crate::ALLOC.snapshot();
        assert_eq!(decompress(4096).unwrap(), 100);
        let allocated = before.delta_to(crate::ALLOC.snapshot()).bytes;
        assert!(allocated < 256 * 1024, "allocated {allocated} bytes");
    }

    /// Returns a streaming frame (no FCS) with an 8 MiB window and `blocks` compressed blocks that
    /// each decode to 64 KiB: RLE literals and no sequences, which the block header peek does not
    /// count.
    fn zstd_rle_literals_frame(blocks: usize) -> Vec<u8> {
        const BLOCK: u32 = 64 * 1024;
        let mut frame = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x00, // FHD: Single_Segment=0, no FCS
            0x68, // Window_Descriptor: 8 MiB
        ];
        for i in 0..blocks {
            let last = u32::from(i + 1 == blocks);
            let header = (5 << 3) | (2 << 1) | last; // Compressed block of 5 bytes
            frame.extend_from_slice(&header.to_le_bytes()[..3]);
            frame.extend_from_slice(&[
                (1 | (3 << 2) | ((BLOCK & 0xf) << 4)) as u8, // RLE literals, 20-bit size
                (BLOCK >> 4) as u8,
                (BLOCK >> 12) as u8,
                b'A',
                0x00, // No sequences
            ]);
        }
        frame
    }

    #[test]
    fn zstd_stops_a_frame_at_the_budget_when_its_window_is_larger() {
        let block = 64 * 1024;
        let mut dec = Decompressor::new();
        let decompress = |dec: &mut Decompressor, frame: &[u8], max_decoded_bytes| {
            dec.decompress_inner(
                Compression::Zstd,
                frame,
                DEFAULT_MAX_BODY_BYTES,
                max_decoded_bytes,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
        };
        let frame = zstd_rle_literals_frame(64);
        decompress(&mut dec, &frame, 64 * block).unwrap();
        assert_eq!(dec.buf.len(), 64 * block);
        assert!(dec.buf.iter().all(|&b| b == b'A'));

        let two = zstd_rle_literals_frame(2);
        decompress(&mut dec, &two, 2 * block).unwrap();
        assert_eq!(dec.buf.len(), 2 * block);
        let err = decompress(&mut dec, &two, 2 * block - 1).unwrap_err();
        assert!(
            matches!(err, IngestError::PayloadTooLarge { limit } if limit == 2 * block - 1),
            "got: {err}"
        );

        // Fails after the block that goes over, instead of decoding all 4 MiB into the window.
        let mut dec = Decompressor::new();
        let err = decompress(&mut dec, &frame, block + 1).unwrap_err();
        assert!(
            matches!(err, IngestError::PayloadTooLarge { limit } if limit == block + 1),
            "got: {err}"
        );
        assert_eq!(dec.zstd.blocks_decoded(), 2);

        // A full block that is not the last one, then an empty last block. `ruzstd` checks the
        // byte target only after a block that is not the last, so the target must be one past the
        // budget for the frame to finish.
        let mut exact = zstd_rle_literals_frame(1);
        let last_bit = exact.len() - 8; // Low byte of the block header.
        exact[last_bit] &= !1;
        exact.extend_from_slice(&1u32.to_le_bytes()[..3]); // Raw block of 0 bytes, last.
        let mut dec = Decompressor::new();
        decompress(&mut dec, &exact, block).unwrap();
        assert_eq!(dec.buf.len(), block);

        // In the second of two frames, the budget left, not the whole budget, decides whether
        // decoding is bounded and where it stops. The second frame's 128 KiB window is within
        // the whole budget but above what is left of it.
        let mut second = zstd_rle_literals_frame(3);
        second[5] = 0x38; // Window_Descriptor: 128 KiB
        let mut frames = zstd_rle_literals_frame(1);
        frames.extend_from_slice(&second);
        let mut dec = Decompressor::new();
        decompress(&mut dec, &frames, 4 * block).unwrap();
        assert_eq!(dec.buf.len(), 4 * block);
        let err = decompress(&mut dec, &frames, 2 * block).unwrap_err();
        assert!(
            matches!(err, IngestError::PayloadTooLarge { limit } if limit == 2 * block),
            "got: {err}"
        );
        assert_eq!(dec.zstd.blocks_decoded(), 2);
    }

    #[test]
    fn decoded_len_hint_returns_only_sizes_that_decoding_accepts() {
        let mut dec = Decompressor::new();
        let mut decompress = |encoding, body: &[u8]| {
            dec.decompress(
                encoding,
                body,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .map(<[u8]>::len)
        };
        // An empty body is invalid, while a single zero is an empty block.
        assert_eq!(decoded_len_hint(Compression::Snappy, &[]), None);
        assert!(matches!(
            decompress(Compression::Snappy, &[]),
            Err(IngestError::Decompress(_))
        ));
        assert_eq!(decoded_len_hint(Compression::Snappy, &[0x00]), Some(0));
        assert_eq!(decompress(Compression::Snappy, &[0x00]).unwrap(), 0);

        // A header that declares `len`, padded to `body_len` bytes.
        let header = |mut len: usize, body_len: usize| {
            let mut body = Vec::new();
            while len >= 0x80 {
                body.push((len as u8) | 0x80);
                len >>= 7;
            }
            body.push(len as u8);
            body.resize(body_len, 0);
            body
        };
        let most = 8 * MAX_SNAPPY_EXPANSION_RATIO;
        assert_eq!(
            decoded_len_hint(Compression::Snappy, &header(most, 8)),
            Some(most)
        );
        assert_eq!(
            decoded_len_hint(Compression::Snappy, &header(most + 1, 8)),
            None
        );
        assert!(matches!(
            decompress(Compression::Snappy, &header(most + 1, 8)),
            Err(IngestError::Decompress(_))
        ));

        // Zstd declares nothing, even for a frame with a content size.
        let zstd = ruzstd::encoding::compress_to_vec(
            &b"hello"[..],
            ruzstd::encoding::CompressionLevel::Fastest,
        );
        assert_eq!(decompress(Compression::Zstd, &zstd).unwrap(), 5);
        assert_eq!(decoded_len_hint(Compression::Zstd, &zstd), None);
        assert_eq!(decoded_len_hint(Compression::Zstd, &[]), None);
    }

    #[test]
    fn zstd_rejects_reserved_header_bit_and_fcs_mismatch() {
        let mut dec = Decompressor::new();

        // Reserved_Bit (bit 3 = 0x08) set in Frame_Header_Descriptor -> 400 Decompress.
        let mut reserved_frame = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x28, // FHD: Single_Segment=1, Reserved_Bit=1, 1-byte FCS
            0x05, // FCS = 5
            0x29, 0x00, 0x00, // Last raw block of length 5
        ];
        reserved_frame.extend_from_slice(b"hello");
        let err = dec
            .decompress(
                Compression::Zstd,
                &reserved_frame,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::Decompress(_)), "got: {err}");
        assert!(err.to_string().contains("reserved"), "got: {err}");

        // FCS mismatch: non-single-segment frame with 1 KiB window declares 4-byte FCS of 0, 4, or
        // 10 bytes while the raw block emits 5 bytes.
        for declared in [0u32, 4, 10] {
            let mut mismatch = vec![
                0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
                0x80, // FHD: Single_Segment=0, FCS_Flag=2 (4-byte FCS), no checksum
                0x00, // Window_Descriptor: 1 KiB
            ];
            mismatch.extend_from_slice(&declared.to_le_bytes());
            mismatch.extend_from_slice(&[0x29, 0x00, 0x00]); // Last raw block of length 5
            mismatch.extend_from_slice(b"hello");
            let err = dec
                .decompress(
                    Compression::Zstd,
                    &mismatch,
                    DEFAULT_MAX_BODY_BYTES,
                    DEFAULT_MAX_BODY_BYTES,
                    DEFAULT_MAX_ZSTD_WINDOW_BYTES,
                )
                .unwrap_err();
            assert!(matches!(err, IngestError::Decompress(_)), "got: {err}");
            assert!(
                err.to_string().contains("content size mismatch"),
                "declared={declared}, got: {err}"
            );
        }
    }

    #[test]
    fn trim_buffers_shrinks_oversized_decompressed_buffer_and_reuses_cleanly() {
        let mut dec = Decompressor::new();
        let large = vec![b'x'; MAX_RETAINED_BUF_BYTES + 512 * 1024];
        let compressed = snap::raw::Encoder::new().compress_vec(&large).unwrap();

        let out = dec
            .decompress(
                Compression::Snappy,
                &compressed,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap();
        assert_eq!(out.len(), large.len());
        assert!(dec.buf.capacity() > MAX_RETAINED_BUF_BYTES);

        dec.trim_buffers();
        assert!(dec.buf.is_empty());
        assert!(dec.buf.capacity() <= MAX_RETAINED_BUF_BYTES);

        let small = b"small payload after trim";
        let small_snappy = snap::raw::Encoder::new().compress_vec(small).unwrap();
        assert_eq!(
            dec.decompress(
                Compression::Snappy,
                &small_snappy,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap(),
            small
        );
    }

    #[test]
    fn zstd_multiblock_midframe_drain_limit_checksum_and_forged_fcs_reserve_cap() {
        let mut dec = Decompressor::new();

        // Build a 4-block Zstd frame with a 1 KiB window (Window_Descriptor = 0x00) and no FCS:
        // 4 raw blocks of 768 bytes each (3072 bytes total), guaranteeing can_collect() > 0 while
        // !is_finished() so mid-frame draining and window-aware budget checks execute.
        let mut expected = Vec::with_capacity(4 * 768);
        let mut multiblock = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x00, // FHD: Single_Segment=0, no FCS, no checksum
            0x00, // Window_Descriptor: 1 KiB
        ];
        for blk_idx in 0u8..4 {
            let last = u32::from(blk_idx == 3);
            let bh = (768u32 << 3) | last; // Raw block (type 0)
            let bh_bytes = bh.to_le_bytes();
            multiblock.extend_from_slice(&bh_bytes[..3]);
            let chunk = vec![b'a' + blk_idx; 768];
            multiblock.extend_from_slice(&chunk);
            expected.extend_from_slice(&chunk);
        }

        let decoded = dec
            .decompress(
                Compression::Zstd,
                &multiblock,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap();
        assert_eq!(decoded, expected.as_slice());

        // Mid-frame PayloadTooLarge without FCS (limit = 2000 < 3072 total).
        let err = dec
            .decompress(
                Compression::Zstd,
                &multiblock,
                DEFAULT_MAX_BODY_BYTES,
                2000,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert!(
            matches!(err, IngestError::PayloadTooLarge { limit: 2000 }),
            "got: {err:?}"
        );

        // Multi-block compressed stream (> 256 KiB -> multiple 128 KiB compressed blocks) exercises
        // mid-frame draining on compressed blocks (not only raw blocks) and mid-frame 413.
        let mut large_payload = Vec::with_capacity(300 * 1024);
        for i in 0..(300 * 1024usize) {
            large_payload.push(((i.wrapping_mul(31) ^ (i >> 5)) & 0xff) as u8);
        }
        let large_zstd = ruzstd::encoding::compress_to_vec(
            large_payload.as_slice(),
            ruzstd::encoding::CompressionLevel::Fastest,
        );
        let decoded_large = dec
            .decompress(
                Compression::Zstd,
                &large_zstd,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap();
        assert_eq!(decoded_large, large_payload.as_slice());

        // Same multi-block frame with Content_Checksum=1 and a bad trailing checksum fails after
        // mid-frame drains with checksum mismatch.
        let mut multiblock_bad_cksum = multiblock.clone();
        multiblock_bad_cksum[4] = 0x04; // Content_Checksum_flag = 1
        multiblock_bad_cksum.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
        let err = dec
            .decompress(
                Compression::Zstd,
                &multiblock_bad_cksum,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::Decompress(_)), "got: {err:?}");
        assert!(err.to_string().contains("checksum"), "got: {err}");

        // A frame declaring 10 MiB FCS under DEFAULT_MAX_BODY_BYTES (32 MiB), followed by enough
        // zero bytes for 10 MiB of blocks, so that the content-size check lets it through, but not
        // valid ones, reaches the speculative reserve cap, fails on truncated blocks with 400
        // Decompress, and never preallocates multi-MiB capacity.
        let mut fresh_dec = Decompressor::new();
        let mut forged_fcs = vec![
            0x28, 0xb5, 0x2f, 0xfd, // Zstd magic
            0x80, // FHD: Single_Segment=0, FCS_Flag=2 (4-byte FCS)
            0x00, // Window_Descriptor: 1 KiB
        ];
        forged_fcs.extend_from_slice(&(10u32 * 1024 * 1024).to_le_bytes());
        forged_fcs.resize(forged_fcs.len() + 320, 0);
        let err = fresh_dec
            .decompress(
                Compression::Zstd,
                &forged_fcs,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_BODY_BYTES,
                DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            )
            .unwrap_err();
        assert!(matches!(err, IngestError::Decompress(_)), "got: {err:?}");
        assert!(!err.to_string().contains("declares"), "got: {err}");
        // At most 16 bytes per compressed byte after the header.
        assert!(fresh_dec.buf.capacity() <= 320 * 16);
    }
}
