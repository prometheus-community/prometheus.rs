//! XOR chunk decoding microbenchmarks using `benchfmt.rs`.
//!
//! Recommended CLI invocation:
//! ```sh
//! cargo bench -p prometheus-tsdb --bench xor_decode -- -benchtime 1s -count 8 -cpu 1 -benchmem
//! ```

use std::hint::black_box;

use benchfmt::{CountingAlloc, Suite};
use prometheus_tsdb::{EncodedChunk, FloatChunkEncoding, Sample, XorSamples};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

fn encode(samples: impl IntoIterator<Item = (i64, f64)>) -> Vec<u8> {
    let chunk = EncodedChunk::from_float_samples(
        FloatChunkEncoding::Xor,
        samples.into_iter().map(|(timestamp, value)| Sample {
            timestamp,
            start_timestamp: None,
            value,
        }),
    )
    .expect("valid XOR benchmark input");
    chunk.bytes().to_vec()
}

fn fixture_mixed_300() -> Vec<u8> {
    let corpus: serde_json::Value =
        serde_json::from_str(include_str!("../../../testdata/tsdb/codec-edges.json"))
            .expect("valid codec-edges.json");
    let case = corpus
        .as_array()
        .expect("array")
        .iter()
        .find(|case| case["encoding"] == "xor" && case["name"] == "deterministic_mixed_300")
        .expect("deterministic_mixed_300 xor case");
    case["hex"]
        .as_str()
        .expect("hex string")
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

fn main() {
    let cases: Vec<(&str, Vec<u8>)> = vec![
        (
            "short_4",
            encode([(1_000, 1.0), (16_000, 1.0), (31_000, 2.0), (46_000, 3.0)]),
        ),
        (
            "short_10_const",
            encode((0..10).map(|i| (1_700_000_000_000 + i * 15_000, 42.0))),
        ),
        (
            "short_10_varying",
            encode((0..10).map(|i| {
                let jitter = ((i * 7) % 5) * 13;
                (
                    1_700_000_000_000 + i * 15_000 + jitter,
                    100.0 + (i as f64) * 1.37,
                )
            })),
        ),
        (
            "regular_120_const",
            encode((0..120).map(|i| (1_700_000_000_000 + i * 15_000, 42.0))),
        ),
        (
            "regular_120_counter",
            encode((0..120).map(|i| (1_700_000_000_000 + i * 15_000, 1_000.0 + (i as f64) * 3.25))),
        ),
        (
            "irregular_120",
            encode((0..120).map(|i| {
                let jitter = ((i * 131) % 997) - 498;
                let value = ((i as f64) * 0.37).sin() * 1_000.0 + (i as f64) * 1.1;
                (1_700_000_000_000 + i * 15_000 + jitter, value)
            })),
        ),
        ("mixed_300", fixture_mixed_300()),
    ];

    let mut suite = Suite::from_env("prometheus_tsdb").with_alloc(&ALLOC);
    for (name, payload) in cases {
        let expected_samples = XorSamples::new(&payload).expect("valid chunk").count();
        suite = suite.bench(format!("XorDecode/case={name}"), move |b| {
            b.set_bytes(payload.len() as u64);
            b.report_allocs();
            while b.keep_running() {
                let mut count = 0usize;
                let mut checksum = 0u64;
                for sample in XorSamples::new(black_box(payload.as_slice())).expect("valid chunk") {
                    let sample = sample.expect("valid sample");
                    checksum ^= sample.timestamp as u64 ^ sample.value.to_bits();
                    count += 1;
                }
                black_box(checksum);
                debug_assert_eq!(count, expected_samples);
            }
            b.report_metric(expected_samples as f64, "samples/op");
        });
    }
    suite.run();
}
