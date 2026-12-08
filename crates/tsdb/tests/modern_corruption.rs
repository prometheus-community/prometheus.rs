//! Public chunk dispatch, malformed layout bounds, and sample ownership checks.

use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{ChunkSamples, SampleValue};

#[derive(Default)]
struct Payload {
    bytes: Vec<u8>,
    bits: usize,
}

impl Payload {
    fn push(&mut self, value: u64, width: u8) {
        for shift in (0..width).rev() {
            if self.bits.is_multiple_of(8) {
                self.bytes.push(0);
            }
            let last = self.bytes.len() - 1;
            self.bytes[last] |= (((value >> shift) & 1) as u8) << (7 - self.bits % 8);
            self.bits += 1;
        }
    }

    fn full_varbit(&mut self, value: u64) {
        self.push(255, 8);
        self.push(value, 64);
    }

    fn chunk(self, count: u16) -> Vec<u8> {
        let mut bytes = count.to_be_bytes().to_vec();
        bytes.push(0);
        bytes.extend(self.bytes);
        bytes
    }
}

fn assert_fused_error(encoding: u8, payload: &[u8]) {
    let mut samples = ChunkSamples::new(encoding, payload).unwrap();
    assert!(
        matches!(samples.next(), Some(Err(_))),
        "encoding {encoding}"
    );
    assert!(samples.next().is_none());
    assert!(samples.next().is_none());
    assert_eq!(samples.size_hint(), (0, Some(0)));
}

#[test]
fn dispatch_rejects_unknown_encodings_and_short_headers() {
    for encoding in [0, 7, 127, 255] {
        assert!(matches!(
            (ChunkSamples::new(encoding, &[0; 3])).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::UnsupportedEncoding(tag)) if *tag == encoding
        ));
    }
    for encoding in 1..=6 {
        let header_length = if encoding == 1 { 2 } else { 3 };
        for length in 0..header_length {
            assert!(matches!(
                (ChunkSamples::new(encoding, &vec![0; length]))
                    .as_ref()
                    .map_err(|e| e.kind()),
                Err(ErrorKind::UnexpectedEof)
            ));
        }
        let mut header = vec![0; header_length];
        header[1] = 1;
        assert_fused_error(encoding, &header);
    }
}

#[test]
fn histogram_layout_counts_are_bounded_by_the_payload() {
    for encoding in [2, 3, 5, 6] {
        let mut spans = Payload::default();
        spans.push(0, 8);
        spans.push(0, 1);
        spans.full_varbit(u64::MAX);
        assert_fused_error(encoding, &spans.chunk(1));

        let mut buckets = Payload::default();
        buckets.push(0, 8);
        buckets.push(0, 1);
        buckets.push(0b10001, 5);
        buckets.full_varbit(u64::from(u32::MAX));
        buckets.push(0, 1);
        buckets.push(0, 1);
        for _ in 0..4 {
            buckets.push(0, 64);
        }
        assert_fused_error(encoding, &buckets.chunk(1));

        let mut custom_bounds = Payload::default();
        custom_bounds.push(0, 8);
        custom_bounds.full_varbit((-53i64) as u64);
        custom_bounds.push(0, 2);
        custom_bounds.full_varbit(u64::MAX);
        assert_fused_error(encoding, &custom_bounds.chunk(1));
    }
}

#[test]
fn histogram_samples_own_their_buckets_and_spans() {
    for encoding in [2, 3, 5, 6] {
        let floating = encoding == 3 || encoding == 6;
        let mut payload = Payload::default();
        payload.push(0, 8);
        payload.push(0, 1);
        payload.push(0b10001, 5);
        payload.push(0b10001, 5);
        payload.push(0, 3);
        if floating {
            payload.push(1.0f64.to_bits(), 64);
            payload.push(0, 64);
        } else {
            payload.push(0b10001, 5);
            payload.push(0, 1);
        }
        payload.push(1.0f64.to_bits(), 64);
        if floating {
            payload.push(1.0f64.to_bits(), 64);
        } else {
            payload.push(0b10001, 5);
        }
        payload.push(0, 5);
        let data = payload.chunk(2);
        let mut samples = ChunkSamples::new(encoding, &data).unwrap();
        let mut first = samples.next().unwrap().unwrap();
        match &mut first.value {
            SampleValue::Histogram(value) => {
                value.positive_buckets[0] = 99;
                value.positive_spans[0].offset = 99;
            }
            SampleValue::FloatHistogram(value) => {
                value.positive_buckets[0] = 99.0;
                value.positive_spans[0].offset = 99;
            }
            SampleValue::Float(_) => panic!("expected histogram"),
        }
        let second = samples.next().unwrap().unwrap();
        match second.value {
            SampleValue::Histogram(value) => {
                assert_eq!(value.positive_buckets, [1]);
                assert_eq!(value.positive_spans[0].offset, 0);
            }
            SampleValue::FloatHistogram(value) => {
                assert_eq!(value.positive_buckets, [1.0]);
                assert_eq!(value.positive_spans[0].offset, 0);
            }
            SampleValue::Float(_) => panic!("expected histogram"),
        }
        assert!(samples.next().is_none());
    }
}
