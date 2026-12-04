//! Streaming, read-only decoding of Prometheus WAL record framing.

use crate::ErrorKind;
use std::io::{self, Read};
use std::iter::FusedIterator;

use crate::{Result, decode::verify_crc};

const PAGE_SIZE: usize = 32 * 1024;
const HEADER_SIZE: usize = 7;
pub(crate) const DEFAULT_MAX_RECORD_BYTES: usize = 64 * 1024 * 1024;
/// Zstandard window cap, whatever the record cap: Go's encoder uses 8 MiB
/// windows, and a lifted record cap must not let a frame claim a huge window.
const MAX_ZSTD_WINDOW_BYTES: usize = 64 * 1024 * 1024;
/// Scratch buffers larger than this are released after the record completes so
/// an unusually large record does not pin memory for the rest of the segment.
const MAX_RETAINED_SCRATCH_BYTES: usize = 1024 * 1024;

/// Reads complete records from a Prometheus WAL byte stream.
///
/// Supports uncompressed, raw Snappy and Zstandard records. The input must start
/// at a segment boundary and remain immutable while being read. Segments may be
/// concatenated only when earlier segments end at page boundaries. Directory
/// discovery, segment continuity and record interpretation belong to the caller.
///
/// CRC failures, malformed fragment sequences and truncated headers, payloads or
/// padding are errors. The reader never repairs input and ends after one error.
/// Each returned record owns its bytes and survives later calls to `next`.
#[derive(Debug)]
pub struct WalReader<R> {
    reader: R,
    offset: u64,
    max_record_bytes: usize,
    done: bool,
    encoded: Vec<u8>,
    decoded: Vec<u8>,
    snappy: snap::raw::Decoder,
}

impl<R: Read> WalReader<R> {
    /// Creates a reader with a 64 MiB limit on encoded and decoded record sizes.
    pub fn new(reader: R) -> Self {
        Self::with_max_record_bytes(reader, DEFAULT_MAX_RECORD_BYTES)
    }

    /// Sets independent encoded-record, decoded-record and Zstandard-window caps.
    /// The window cap is the smaller of `max_record_bytes` and 64 MiB.
    ///
    /// This bounds individual buffers, not total process memory: compressed and
    /// decoded bytes and the decoder's working state can coexist. Zero allows
    /// only empty records. Allocation failure is returned when supported by the
    /// underlying decoder; decoder libraries can allocate their own workspace.
    pub fn with_max_record_bytes(reader: R, max_record_bytes: usize) -> Self {
        Self::with_offset(reader, 0, max_record_bytes)
    }

    /// Resumes reading from an absolute byte `offset` within a WAL segment,
    /// preserving 32 KiB page alignment and reported offsets.
    pub(crate) fn with_offset(reader: R, offset: u64, max_record_bytes: usize) -> Self {
        Self {
            reader,
            offset,
            max_record_bytes,
            done: false,
            encoded: Vec::new(),
            decoded: Vec::new(),
            snappy: snap::raw::Decoder::new(),
        }
    }

    /// Returns the current byte offset in the stream, including framing and padding.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Borrows the underlying reader, e.g. a [`crate::WalSegmentsReader`] position.
    pub fn get_ref(&self) -> &R {
        &self.reader
    }

    /// Returns the underlying reader.
    pub fn into_inner(self) -> R {
        self.reader
    }

    fn read_exact(&mut self, bytes: &mut [u8]) -> Result<()> {
        let mut remaining = bytes;
        while !remaining.is_empty() {
            match self.reader.read(remaining) {
                Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                Ok(count) => {
                    self.offset = self.offset.checked_add(count as u64).ok_or_else(|| {
                        crate::Error::from(ErrorKind::InvalidData("WAL offset overflow"))
                    })?;
                    remaining = &mut remaining[count..];
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    fn first_byte(&mut self) -> Result<Option<u8>> {
        let mut byte = [0];
        loop {
            match self.reader.read(&mut byte) {
                Ok(0) => return Ok(None),
                Ok(_) => {
                    self.offset = self.offset.checked_add(1).ok_or_else(|| {
                        crate::Error::from(ErrorKind::InvalidData("WAL offset overflow"))
                    })?;
                    return Ok(Some(byte[0]));
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }

    fn read_encoded(&mut self) -> Result<Option<u8>> {
        if self.encoded.capacity() > MAX_RETAINED_SCRATCH_BYTES {
            self.encoded = Vec::new();
        } else {
            self.encoded.clear();
        }
        let mut compression = None;
        loop {
            let page_remaining = PAGE_SIZE - (self.offset % PAGE_SIZE as u64) as usize;
            let Some(first) = self.first_byte()? else {
                return if compression.is_some() {
                    Err(ErrorKind::InvalidData("torn WAL record").into())
                } else {
                    Ok(None)
                };
            };
            if first == 0 {
                let mut remaining = page_remaining - 1;
                let mut zeros = [0; 4096];
                while remaining > 0 {
                    let count = remaining.min(zeros.len());
                    self.read_exact(&mut zeros[..count])?;
                    if zeros[..count].iter().any(|&byte| byte != 0) {
                        return Err(ErrorKind::InvalidData("nonzero WAL page padding").into());
                    }
                    remaining -= count;
                }
                continue;
            }
            if first & 0xe0 != 0 || first & 0x18 == 0x18 {
                return Err(ErrorKind::InvalidData("invalid WAL compression flags").into());
            }
            let kind = first & 7;
            let codec = first & 0x18;
            match (kind, compression) {
                (1 | 2, None) => {}
                (3 | 4, Some(previous)) if previous == codec => {}
                (3 | 4, Some(_)) => {
                    return Err(ErrorKind::InvalidData("WAL fragment compression changed").into());
                }
                _ => return Err(ErrorKind::InvalidData("invalid WAL fragment sequence").into()),
            }
            if page_remaining < HEADER_SIZE {
                return Err(ErrorKind::InvalidData("WAL header crosses page boundary").into());
            }
            let mut header = [0; HEADER_SIZE - 1];
            self.read_exact(&mut header)?;
            let length = usize::from(u16::from_be_bytes([header[0], header[1]]));
            if length > page_remaining - HEADER_SIZE {
                return Err(ErrorKind::InvalidData("WAL fragment crosses page boundary").into());
            }
            let total = self
                .encoded
                .len()
                .checked_add(length)
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
            self.check_limit(total, "WAL encoded record bytes")?;
            reserve_record_space(&mut self.encoded, total, self.max_record_bytes)?;
            let start = self.encoded.len();
            self.encoded.resize(total, 0);
            let mut body = std::mem::take(&mut self.encoded);
            let read = self.read_exact(&mut body[start..]);
            self.encoded = body;
            read?;
            verify_crc(
                &self.encoded[start..],
                u32::from_be_bytes(header[2..].try_into().unwrap()),
            )?;
            if kind == 1 || kind == 4 {
                return Ok(Some(codec));
            }
            compression = Some(codec);
        }
    }

    fn finish(&mut self) {
        self.done = true;
        self.encoded = Vec::new();
        self.decoded = Vec::new();
    }

    fn read_record(&mut self) -> Result<Option<Vec<u8>>> {
        let Some(codec) = self.read_encoded()? else {
            return Ok(None);
        };
        if codec == 0 || self.encoded.is_empty() {
            return Ok(Some(std::mem::take(&mut self.encoded)));
        }
        let mut output = Vec::new();
        let result = decode_into(
            &mut self.snappy,
            &self.encoded,
            codec,
            self.max_record_bytes,
            &mut output,
        );
        if self.encoded.capacity() > MAX_RETAINED_SCRATCH_BYTES {
            self.encoded = Vec::new();
        }
        result?;
        Ok(Some(output))
    }

    /// Reads the next record into internal scratch buffers and borrows it
    /// until the following call, matching [`Iterator::next`] error/fusing rules.
    pub(crate) fn next_borrowed(&mut self) -> Option<Result<&[u8]>> {
        if self.done {
            return None;
        }
        if self.decoded.capacity() > MAX_RETAINED_SCRATCH_BYTES {
            self.decoded = Vec::new();
        }
        let codec = match self.read_encoded() {
            Ok(Some(codec)) => codec,
            Ok(None) => {
                self.finish();
                return None;
            }
            Err(error) => {
                self.finish();
                return Some(Err(error));
            }
        };
        if codec == 0 || self.encoded.is_empty() {
            return Some(Ok(&self.encoded));
        }
        let result = decode_into(
            &mut self.snappy,
            &self.encoded,
            codec,
            self.max_record_bytes,
            &mut self.decoded,
        );
        if self.encoded.capacity() > MAX_RETAINED_SCRATCH_BYTES {
            self.encoded = Vec::new();
        }
        match result {
            Ok(()) => Some(Ok(&self.decoded)),
            Err(error) => {
                self.finish();
                Some(Err(error))
            }
        }
    }

    fn check_limit(&self, size: usize, resource: &'static str) -> Result<()> {
        check_limit(size, self.max_record_bytes, resource)
    }
}

impl<R: Read> Iterator for WalReader<R> {
    type Item = Result<Vec<u8>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        match self.read_record() {
            Ok(Some(record)) => Some(Ok(record)),
            Ok(None) => {
                self.finish();
                None
            }
            Err(error) => {
                self.finish();
                Some(Err(error))
            }
        }
    }
}

impl<R: Read> FusedIterator for WalReader<R> {}

fn check_limit(size: usize, limit: usize, resource: &'static str) -> Result<()> {
    if size > limit {
        Err(ErrorKind::LimitExceeded { resource, limit }.into())
    } else {
        Ok(())
    }
}

fn reserve_record_space(bytes: &mut Vec<u8>, required: usize, limit: usize) -> Result<()> {
    if required > bytes.capacity() {
        let capacity = bytes.capacity().saturating_mul(2).max(required).min(limit);
        bytes
            .try_reserve_exact(capacity - bytes.len())
            .map_err(|_| ErrorKind::AllocationFailed)?;
    }
    Ok(())
}

#[cfg(test)]
fn decode(encoded: Vec<u8>, codec: u8, limit: usize) -> Result<Vec<u8>> {
    if codec == 0 || encoded.is_empty() {
        return Ok(encoded);
    }
    let mut snappy = snap::raw::Decoder::new();
    let mut output = Vec::new();
    decode_into(&mut snappy, &encoded, codec, limit, &mut output)?;
    Ok(output)
}

fn decode_into(
    snappy: &mut snap::raw::Decoder,
    encoded: &[u8],
    codec: u8,
    limit: usize,
    output: &mut Vec<u8>,
) -> Result<()> {
    if codec == 8 {
        let length = snap::raw::decompress_len(encoded)
            .map_err(|_| ErrorKind::InvalidData("invalid Snappy WAL record"))?;
        check_limit(length, limit, "WAL decoded record bytes")?;
        output.clear();
        if length > output.capacity() {
            output
                .try_reserve_exact(length)
                .map_err(|_| ErrorKind::AllocationFailed)?;
        }
        output.resize(length, 0);
        let written = snappy
            .decompress(encoded, output)
            .map_err(|_| ErrorKind::InvalidData("invalid Snappy WAL record"))?;
        if written != length {
            return Err(ErrorKind::InvalidData("Snappy WAL length mismatch").into());
        }
        return Ok(());
    }
    decode_zstd_into(encoded, limit, output)
}

fn decode_zstd_into(mut input: &[u8], limit: usize, output: &mut Vec<u8>) -> Result<()> {
    use ruzstd::decoding::{StreamingDecoder, errors::FrameDecoderError};
    output.clear();
    while !input.is_empty() {
        if input.len() >= 4
            && (0x184d2a50..=0x184d2a5f)
                .contains(&u32::from_le_bytes(input[..4].try_into().unwrap()))
        {
            if input.len() < 8 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            let skip = u32::from_le_bytes(input[4..8].try_into().unwrap()) as usize;
            input = input
                .get(8..)
                .and_then(|bytes| bytes.get(skip..))
                .ok_or_else(|| crate::Error::from(ErrorKind::UnexpectedEof))?;
            continue;
        }
        let descriptor = *input
            .get(4)
            .ok_or_else(|| crate::Error::from(ErrorKind::UnexpectedEof))?;
        if descriptor & 8 != 0 {
            return Err(ErrorKind::InvalidData("reserved Zstandard frame flag").into());
        }
        let has_content_size = descriptor & 0xe0 != 0;
        let window = limit.min(MAX_ZSTD_WINDOW_BYTES);
        let mut decoder = StreamingDecoder::new_with_max_window_size(input, window as u64)
            .map_err(|error| match error {
                FrameDecoderError::WindowSizeTooBig { .. } => ErrorKind::LimitExceeded {
                    resource: "WAL Zstandard window bytes",
                    limit: window,
                },
                _ => ErrorKind::InvalidData("invalid Zstandard WAL frame"),
            })?;
        let expected = decoder.decoder.content_size();
        if expected > limit.saturating_sub(output.len()) as u64 {
            return Err(ErrorKind::LimitExceeded {
                resource: "WAL decoded record bytes",
                limit,
            }
            .into());
        }
        let start = output.len();
        let mut buffer = [0; 8192];
        loop {
            let count = decoder
                .read(&mut buffer)
                .map_err(|_| ErrorKind::InvalidData("invalid Zstandard WAL record"))?;
            if count == 0 {
                break;
            }
            let total = output
                .len()
                .checked_add(count)
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
            check_limit(total, limit, "WAL decoded record bytes")?;
            reserve_record_space(output, total, limit)?;
            output.extend_from_slice(&buffer[..count]);
        }
        if has_content_size && expected != (output.len() - start) as u64 {
            return Err(ErrorKind::InvalidData("Zstandard WAL content length mismatch").into());
        }
        if let Some(expected) = decoder.decoder.get_checksum_from_data()
            && decoder.decoder.get_calculated_checksum() != Some(expected)
        {
            return Err(ErrorKind::InvalidData("Zstandard WAL content checksum mismatch").into());
        }
        input = decoder.into_inner();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;
    use crate::decode::crc32c;

    fn fragment(kind: u8, payload: &[u8]) -> Vec<u8> {
        let mut bytes = vec![kind];
        bytes.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        bytes.extend_from_slice(&crc32c(payload).to_be_bytes());
        bytes.extend_from_slice(payload);
        bytes
    }

    fn error_is_fused(bytes: &[u8]) -> Error {
        let mut reader = WalReader::new(bytes);
        let error = reader.next().unwrap().unwrap_err();
        assert!(reader.next().is_none());
        assert!(reader.next().is_none());
        error
    }

    fn expected_records() -> Vec<Vec<u8>> {
        let mut state = 0x12345678u32;
        let noise = (0..70000)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            })
            .collect();
        vec![
            vec![],
            b"hello".to_vec(),
            b"prometheus-tsdb\0".repeat(8192),
            noise,
            b"tail".to_vec(),
        ]
    }

    #[test]
    fn official_go_none_snappy_zstd_files_decode_all_records_and_padding() {
        for bytes in [
            include_bytes!("../../../testdata/tsdb/wal-framing/none.wal").as_slice(),
            include_bytes!("../../../testdata/tsdb/wal-framing/snappy.wal").as_slice(),
            include_bytes!("../../../testdata/tsdb/wal-framing/zstd.wal").as_slice(),
        ] {
            let mut reader = WalReader::new(bytes);
            let records = reader.by_ref().collect::<Result<Vec<_>>>().unwrap();
            assert_eq!(records, expected_records());
            assert_eq!(reader.offset(), bytes.len() as u64);
            assert!(reader.next().is_none());
        }
    }

    #[test]
    fn returned_records_are_owned_and_empty_records_are_not_eof() {
        let mut bytes = fragment(1, b"first");
        bytes.extend(fragment(1, &[]));
        bytes.extend(fragment(1, b"last"));
        let mut reader = WalReader::new(bytes.as_slice());
        let first = reader.next().unwrap().unwrap();
        assert!(reader.next().unwrap().unwrap().is_empty());
        assert_eq!(reader.next().unwrap().unwrap(), b"last");
        assert_eq!(first, b"first");
        assert!(reader.next().is_none());
    }

    #[test]
    fn fragmented_records_cross_pages_and_ignore_zero_padding() {
        let mut bytes = fragment(2, b"first");
        bytes.resize(PAGE_SIZE, 0);
        bytes.extend(fragment(3, b"middle"));
        bytes.resize(PAGE_SIZE * 2, 0);
        bytes.extend(fragment(4, b"last"));
        assert_eq!(
            WalReader::new(bytes.as_slice())
                .collect::<Result<Vec<_>>>()
                .unwrap(),
            [b"firstmiddlelast".to_vec()]
        );
    }

    #[test]
    fn last_page_byte_can_be_a_single_padding_zero() {
        let mut bytes = fragment(1, &vec![42; PAGE_SIZE - HEADER_SIZE - 1]);
        bytes.push(0);
        bytes.extend(fragment(1, b"next"));
        let records = WalReader::new(bytes.as_slice())
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(records[0].len(), PAGE_SIZE - HEADER_SIZE - 1);
        assert_eq!(records[1], b"next");
    }

    #[test]
    fn incomplete_headers_payloads_and_padding_are_errors() {
        let bytes = fragment(1, b"payload");
        for end in 1..bytes.len() {
            assert!(matches!(
                (error_is_fused(&bytes[..end])).kind(),
                ErrorKind::UnexpectedEof
            ));
        }
        for length in [1, 6, PAGE_SIZE - 1] {
            assert!(matches!(
                (error_is_fused(&vec![0; length])).kind(),
                ErrorKind::UnexpectedEof
            ));
        }
        assert!(WalReader::new(&[][..]).next().is_none());
        assert!(WalReader::new(&vec![0; PAGE_SIZE][..]).next().is_none());
    }

    #[test]
    fn torn_first_and_middle_fragments_are_errors() {
        for kinds in [&[2][..], &[2, 3][..]] {
            let bytes: Vec<_> = kinds
                .iter()
                .flat_map(|kind| fragment(*kind, b"part"))
                .collect();
            assert!(matches!(
                (error_is_fused(&bytes)).kind(),
                ErrorKind::InvalidData("torn WAL record")
            ));
        }
    }

    #[test]
    fn invalid_fragment_order_and_flags_are_errors() {
        for kinds in [
            &[3][..],
            &[4],
            &[2, 1],
            &[2, 2],
            &[5],
            &[6],
            &[7],
            &[8],
            &[0x19],
            &[0x21],
            &[0xff],
        ] {
            let bytes: Vec<_> = kinds
                .iter()
                .flat_map(|kind| fragment(*kind, b"part"))
                .collect();
            assert!(
                matches!((error_is_fused(&bytes)).kind(), ErrorKind::InvalidData(_)),
                "{kinds:?}"
            );
        }
        let mut bytes = fragment(2, b"part");
        bytes.extend(fragment(4 | 8, b"part"));
        assert!(matches!(
            (error_is_fused(&bytes)).kind(),
            ErrorKind::InvalidData("WAL fragment compression changed")
        ));
    }

    #[test]
    fn checksum_and_nonzero_padding_fail_before_later_records() {
        let mut bytes = fragment(1, b"payload");
        bytes[HEADER_SIZE] ^= 1;
        assert!(matches!(
            (error_is_fused(&bytes)).kind(),
            ErrorKind::ChecksumMismatch
        ));
        let mut bytes = vec![0; PAGE_SIZE];
        bytes[PAGE_SIZE - 1] = 1;
        assert!(matches!(
            (error_is_fused(&bytes)).kind(),
            ErrorKind::InvalidData("nonzero WAL page padding")
        ));
        let mut bytes = fragment(1, b"good");
        bytes.extend(fragment(3, b"bad"));
        let mut reader = WalReader::new(bytes.as_slice());
        assert_eq!(reader.next().unwrap().unwrap(), b"good");
        assert!(reader.next().unwrap().is_err());
        assert!(reader.next().is_none());
    }

    #[test]
    fn fragments_and_headers_cannot_cross_page_boundaries() {
        let bytes = fragment(1, &vec![0; PAGE_SIZE - HEADER_SIZE + 1]);
        assert!(matches!(
            (error_is_fused(&bytes)).kind(),
            ErrorKind::InvalidData("WAL fragment crosses page boundary")
        ));
        let mut bytes = fragment(1, &vec![0; PAGE_SIZE - HEADER_SIZE - 3]);
        bytes.extend(fragment(1, b"x"));
        let mut reader = WalReader::new(bytes.as_slice());
        reader.next().unwrap().unwrap();
        assert!(matches!(
            reader
                .next()
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::InvalidData(
                "WAL header crosses page boundary"
            )))
        ));
    }

    #[test]
    fn encoded_limits_apply_to_whole_fragmented_records() {
        let mut bytes = fragment(2, b"123");
        bytes.extend(fragment(4, b"456"));
        assert_eq!(
            WalReader::with_max_record_bytes(bytes.as_slice(), 6)
                .next()
                .unwrap()
                .unwrap(),
            b"123456"
        );
        assert!(matches!(
            (WalReader::with_max_record_bytes(bytes.as_slice(), 5).next())
                .as_ref()
                .map(|r| r.as_ref().map_err(|e| e.kind())),
            Some(Err(ErrorKind::LimitExceeded {
                resource: "WAL encoded record bytes",
                limit: 5
            }))
        ));
        assert!(
            WalReader::with_max_record_bytes(fragment(1, &[]).as_slice(), 0)
                .next()
                .unwrap()
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn snappy_decoded_limit_and_trailing_bytes_are_checked() {
        let payload = snap::raw::Encoder::new()
            .compress_vec(&vec![0; 1000])
            .unwrap();
        assert!(payload.len() < 100);
        assert!(matches!(
            (decode(payload.clone(), 8, 100))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "WAL decoded record bytes",
                limit: 100
            })
        ));
        assert_eq!(decode(payload.clone(), 8, 1000).unwrap(), vec![0; 1000]);
        let mut trailing = payload;
        trailing.push(0);
        assert!(decode(trailing, 8, 1000).is_err());
        assert!(decode(vec![0x80; 10], 8, 1000).is_err());
    }

    fn raw_zstd(payload: &[u8]) -> Vec<u8> {
        assert!(payload.len() < 256);
        let mut frame = vec![0x28, 0xb5, 0x2f, 0xfd, 0x20, payload.len() as u8];
        let header = ((payload.len() as u32) << 3) | 1;
        frame.extend_from_slice(&header.to_le_bytes()[..3]);
        frame.extend_from_slice(payload);
        frame
    }

    #[test]
    fn zstd_reads_all_frames_and_skippable_frames_without_ignoring_trailing_data() {
        let mut frames = raw_zstd(b"first");
        frames.extend_from_slice(&[0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 1, 2, 3]);
        frames.extend(raw_zstd(b"last"));
        assert_eq!(decode(frames.clone(), 16, 100).unwrap(), b"firstlast");
        frames.push(42);
        assert!(decode(frames, 16, 100).is_err());
        assert!(decode(vec![0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0], 16, 100).is_err());
    }

    #[test]
    fn zstd_window_and_combined_decoded_limit_are_checked() {
        let oversized_window = vec![0x28, 0xb5, 0x2f, 0xfd, 0, 0x38, 1, 0, 0];
        assert!(matches!(
            (decode(oversized_window, 16, 1024))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "WAL Zstandard window bytes",
                ..
            })
        ));
        // Lifting the record cap keeps the window bounded: 128 MiB here.
        let huge_window = vec![0x28, 0xb5, 0x2f, 0xfd, 0, 0x88, 1, 0, 0];
        assert!(matches!(
            (decode(huge_window, 16, usize::MAX))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "WAL Zstandard window bytes",
                limit: MAX_ZSTD_WINDOW_BYTES,
            })
        ));
        let mut frames = raw_zstd(b"12345");
        frames.extend(raw_zstd(b"67890"));
        assert!(matches!(
            (decode(frames, 16, 9)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "WAL decoded record bytes",
                ..
            })
        ));
        let mut wrong_length = raw_zstd(b"12345");
        wrong_length[5] = 4;
        assert!(decode(wrong_length, 16, 100).is_err());
    }

    #[test]
    fn zstd_unknown_content_size_still_obeys_the_decoded_limit() {
        let mut frame = vec![0x28, 0xb5, 0x2f, 0xfd, 0, 0];
        for last in [0, 1] {
            let header = (1024u32 << 3) | last;
            frame.extend_from_slice(&header.to_le_bytes()[..3]);
            frame.extend_from_slice(&[42; 1024]);
        }
        assert!(matches!(
            (decode(frame, 16, 1024)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "WAL decoded record bytes",
                limit: 1024,
            })
        ));
        assert!(decode(raw_zstd(&[]), 16, 0).unwrap().is_empty());
        let mut zero_size = raw_zstd(b"wrong");
        zero_size[5] = 0;
        assert!(decode(zero_size, 16, 100).is_err());
        let mut reserved = raw_zstd(b"payload");
        reserved[4] |= 8;
        assert!(matches!(
            (decode(reserved, 16, 100)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData("reserved Zstandard frame flag"))
        ));
    }

    #[test]
    fn io_errors_are_reported_once_and_preserve_consumed_offset() {
        struct Fails {
            remaining: usize,
        }
        impl Read for Fails {
            fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
                if self.remaining == 0 {
                    return Err(io::ErrorKind::PermissionDenied.into());
                }
                output[0] = 1;
                self.remaining -= 1;
                Ok(1)
            }
        }
        let mut reader = WalReader::new(Fails { remaining: 3 });
        assert!(
            matches!(reader.next().as_ref().map(|r| r.as_ref().map_err(|e| e.kind())), Some(Err(ErrorKind::Io(error))) if error.kind() == io::ErrorKind::PermissionDenied)
        );
        assert_eq!(reader.offset(), 3);
        assert!(reader.next().is_none());
    }

    #[test]
    fn malformed_compressed_records_never_panic_or_escape_the_limit() {
        let mut state = 7u32;
        for codec in [8, 16] {
            for length in 1..128 {
                let payload: Vec<_> = (0..length)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 17;
                        state ^= state << 5;
                        state as u8
                    })
                    .collect();
                let bytes = fragment(codec | 1, &payload);
                let mut reader = WalReader::with_max_record_bytes(bytes.as_slice(), 4096);
                if let Ok(record) = reader.next().unwrap() {
                    assert!(record.len() <= 4096);
                }
                assert!(reader.next().is_none());
            }
        }
    }

    #[test]
    fn zstd_content_checksum_is_verified_separately_from_wal_crc() {
        let bytes = include_bytes!("../../../testdata/tsdb/wal-framing/zstd.wal");
        let mut offset = 0;
        let payload = loop {
            let length = u16::from_be_bytes([bytes[offset + 1], bytes[offset + 2]]) as usize;
            if bytes[offset] == 17 {
                break bytes[offset + HEADER_SIZE..offset + HEADER_SIZE + length].to_vec();
            }
            offset += HEADER_SIZE + length;
        };
        assert_ne!(payload[4] & 4, 0);
        let mut corrupted = payload;
        *corrupted.last_mut().unwrap() ^= 1;
        let framed = fragment(17, &corrupted);
        assert!(matches!(
            (error_is_fused(&framed)).kind(),
            ErrorKind::InvalidData("Zstandard WAL content checksum mismatch")
        ));
    }

    #[test]
    fn short_reads_and_interrupted_reads_preserve_record_boundaries() {
        struct Choppy<'a> {
            input: &'a [u8],
            interrupt: bool,
        }
        impl Read for Choppy<'_> {
            fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
                self.interrupt = !self.interrupt;
                if self.interrupt {
                    return Err(io::ErrorKind::Interrupted.into());
                }
                let count = output.len().min(self.input.len()).min(3);
                output[..count].copy_from_slice(&self.input[..count]);
                self.input = &self.input[count..];
                Ok(count)
            }
        }
        let bytes = fragment(1, b"short reads");
        let mut reader = WalReader::new(Choppy {
            input: &bytes,
            interrupt: false,
        });
        assert_eq!(reader.next().unwrap().unwrap(), b"short reads");
        assert_eq!(reader.offset(), bytes.len() as u64);
        assert!(reader.next().is_none());
    }

    #[test]
    fn with_offset_aligns_page_boundaries_and_padding_to_segment() {
        let start = 100usize;
        let mut segment = vec![0xaa; start];
        // Fill page 0 up to 3 bytes before the real page boundary, then pad
        // with zeros to PAGE_SIZE.
        let fill = PAGE_SIZE - start - HEADER_SIZE - 3;
        segment.extend(fragment(1, &vec![1; fill]));
        segment.resize(PAGE_SIZE, 0);
        // Page 1: a record crossing `start + PAGE_SIZE`, followed by a
        // fragmented record crossing page 1->2.
        segment.extend(fragment(1, &vec![2; start + 200]));
        let tail = PAGE_SIZE - (HEADER_SIZE + start + 200) - HEADER_SIZE;
        segment.extend(fragment(2, &vec![3; tail]));
        assert_eq!(segment.len(), 2 * PAGE_SIZE);
        segment.extend(fragment(4, b"done"));
        segment.resize(3 * PAGE_SIZE, 0);

        let mut reader =
            WalReader::with_offset(&segment[start..], start as u64, DEFAULT_MAX_RECORD_BYTES);
        let records = reader.by_ref().collect::<Result<Vec<_>>>().unwrap();
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].len(), fill);
        assert_eq!(records[1], vec![2; start + 200]);
        let mut expected_frag = vec![3; tail];
        expected_frag.extend_from_slice(b"done");
        assert_eq!(records[2], expected_frag);
        assert_eq!(reader.offset(), (3 * PAGE_SIZE) as u64);
    }

    #[test]
    fn next_borrowed_reuses_buffers_and_matches_owned_decoding() {
        for bytes in [
            include_bytes!("../../../testdata/tsdb/wal-framing/none.wal").as_slice(),
            include_bytes!("../../../testdata/tsdb/wal-framing/snappy.wal").as_slice(),
            include_bytes!("../../../testdata/tsdb/wal-framing/zstd.wal").as_slice(),
        ] {
            let mut reader = WalReader::new(bytes);
            let mut records = Vec::new();
            while let Some(record) = reader.next_borrowed() {
                records.push(record.unwrap().to_vec());
            }
            assert_eq!(records, expected_records());
            assert_eq!(reader.offset(), bytes.len() as u64);
            assert!(reader.next_borrowed().is_none());
            assert_eq!(reader.encoded.capacity(), 0);
            assert_eq!(reader.decoded.capacity(), 0);
        }
        // Scratch buffers are reused across Snappy records without shrinking
        // below the cap, and released when fused on error.
        let mut encoder = snap::raw::Encoder::new();
        let compressed = encoder.compress_vec(&vec![7u8; 4096]).unwrap();
        let mut stream = fragment(1 | 8, &compressed);
        stream.extend(fragment(1 | 8, &compressed));
        stream.extend(fragment(3, b"bad"));
        let mut reader = WalReader::new(stream.as_slice());
        assert_eq!(reader.next_borrowed().unwrap().unwrap().len(), 4096);
        let encoded_ptr = reader.encoded.as_ptr();
        let decoded_ptr = reader.decoded.as_ptr();
        assert_eq!(reader.next_borrowed().unwrap().unwrap().len(), 4096);
        assert_eq!(reader.encoded.as_ptr(), encoded_ptr);
        assert_eq!(reader.decoded.as_ptr(), decoded_ptr);
        assert!(reader.next_borrowed().unwrap().is_err());
        assert!(reader.next_borrowed().is_none());
        assert_eq!(reader.encoded.capacity(), 0);
        assert_eq!(reader.decoded.capacity(), 0);

        // An oversized compressed record followed by an uncompressed record
        // releases the oversized decompression buffer on the next read.
        let oversized = encoder
            .compress_vec(&vec![9u8; MAX_RETAINED_SCRATCH_BYTES + 4096])
            .unwrap();
        let mut mixed = Vec::new();
        let chunks: Vec<&[u8]> = oversized.chunks(PAGE_SIZE - HEADER_SIZE).collect();
        for (i, chunk) in chunks.iter().enumerate() {
            let kind = match (i == 0, i + 1 == chunks.len()) {
                (true, true) => 1,
                (true, false) => 2,
                (false, false) => 3,
                (false, true) => 4,
            };
            mixed.extend(fragment(kind | 8, chunk));
        }
        mixed.extend(fragment(1, b"plain"));
        let mut reader = WalReader::new(mixed.as_slice());
        assert_eq!(
            reader.next_borrowed().unwrap().unwrap().len(),
            MAX_RETAINED_SCRATCH_BYTES + 4096
        );
        assert!(reader.decoded.capacity() > MAX_RETAINED_SCRATCH_BYTES);
        assert_eq!(reader.next_borrowed().unwrap().unwrap(), b"plain");
        assert_eq!(reader.decoded.capacity(), 0);

        // Owned `next()` releases oversized encoded scratch before returning.
        let mut state = 0x1234_5678u32;
        let raw_large: Vec<u8> = (0..MAX_RETAINED_SCRATCH_BYTES + 8192)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            })
            .collect();
        let encoded_large = encoder.compress_vec(&raw_large).unwrap();
        assert!(encoded_large.len() > MAX_RETAINED_SCRATCH_BYTES);
        let mut framed_large = Vec::new();
        let chunks: Vec<&[u8]> = encoded_large.chunks(PAGE_SIZE - HEADER_SIZE).collect();
        for (i, chunk) in chunks.iter().enumerate() {
            let kind = match (i == 0, i + 1 == chunks.len()) {
                (true, true) => 1,
                (true, false) => 2,
                (false, false) => 3,
                (false, true) => 4,
            };
            framed_large.extend(fragment(kind | 8, chunk));
        }
        let mut reader = WalReader::new(framed_large.as_slice());
        assert_eq!(reader.next().unwrap().unwrap(), raw_large);
        assert_eq!(reader.encoded.capacity(), 0);
    }
}
