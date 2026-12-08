//! Decompresses zstd-compressed JSON fixtures embedded with `include_bytes!`.

use std::io::Read;

/// Returns the decompressed UTF-8 text of a zstd frame.
pub fn text(compressed: &[u8]) -> String {
    let mut decoder = ruzstd::decoding::StreamingDecoder::new(compressed).unwrap();
    let mut out = String::new();
    decoder.read_to_string(&mut out).unwrap();
    out
}
