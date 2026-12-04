//! Append-only native histogram chunk encoding, like Go's histogram appenders
//! when they neither cut nor recode the chunk.
use crate::ErrorKind;
use crate::{
    CounterResetHint as Hint, FloatHistogram, Histogram, Result, Sample, Span, encode::BitBytes,
    sample::STALE_NAN,
};
use std::borrow::Cow;

pub(crate) trait Bucket: Copy + Default + PartialEq + PartialOrd {
    fn add(self, other: Self) -> Self;
    fn sub(self, other: Self) -> Self;
    fn bits(self) -> u64;
}
impl Bucket for i64 {
    fn add(self, other: Self) -> Self {
        self.wrapping_add(other)
    }
    fn sub(self, other: Self) -> Self {
        self.wrapping_sub(other)
    }
    fn bits(self) -> u64 {
        self as u64
    }
}
impl Bucket for f64 {
    fn add(self, other: Self) -> Self {
        self + other
    }
    fn sub(self, other: Self) -> Self {
        self - other
    }
    fn bits(self) -> u64 {
        self.to_bits()
    }
}

/// A native histogram value the encoder can append.
pub(crate) trait Native: Default + Clone {
    type B: Bucket;
    /// Whether buckets are absolute floats rather than integer deltas.
    const FLOAT: bool;
    fn hint(&self) -> Hint;
    fn sum(&self) -> f64;
    fn schema(&self) -> i32;
    fn threshold(&self) -> f64;
    fn custom(&self) -> &[f64];
    fn counts(&self) -> (u64, u64);
    fn counts_decrease(&self, other: &Self) -> bool;
    fn side(&self, positive: bool) -> (&[Span], &[Self::B]);
    fn side_mut(&mut self, positive: bool) -> (&mut Vec<Span>, &mut Vec<Self::B>);
    fn make_stale(&mut self);
}
macro_rules! native {
    ($ty:ty,$bucket:ty,$float:expr,$bits:expr) => {
        impl Native for $ty {
            type B = $bucket;
            const FLOAT: bool = $float;
            fn hint(&self) -> Hint {
                self.counter_reset_hint
            }
            fn sum(&self) -> f64 {
                self.sum
            }
            fn schema(&self) -> i32 {
                self.schema
            }
            fn threshold(&self) -> f64 {
                self.zero_threshold
            }
            fn custom(&self) -> &[f64] {
                &self.custom_values
            }
            fn counts(&self) -> (u64, u64) {
                let bits = $bits;
                (bits(self.count), bits(self.zero_count))
            }
            fn counts_decrease(&self, other: &Self) -> bool {
                self.count > other.count || self.zero_count > other.zero_count
            }
            fn side(&self, positive: bool) -> (&[Span], &[Self::B]) {
                if positive {
                    (&self.positive_spans, &self.positive_buckets)
                } else {
                    (&self.negative_spans, &self.negative_buckets)
                }
            }
            fn side_mut(&mut self, positive: bool) -> (&mut Vec<Span>, &mut Vec<Self::B>) {
                if positive {
                    (&mut self.positive_spans, &mut self.positive_buckets)
                } else {
                    (&mut self.negative_spans, &mut self.negative_buckets)
                }
            }
            fn make_stale(&mut self) {
                *self = Self {
                    sum: f64::from_bits(STALE_NAN),
                    ..Self::default()
                };
            }
        }
    };
}
native!(Histogram, i64, false, |v: u64| v);
native!(FloatHistogram, f64, true, f64::to_bits);

// Make room for one more element, failing instead of aborting.
fn slot<T>(values: &mut Vec<T>) -> Result<()> {
    if values.len() == values.capacity() {
        values
            .try_reserve_exact(values.capacity().max(4))
            .map_err(|_| ErrorKind::AllocationFailed)?;
    }
    Ok(())
}

#[derive(Clone)]
struct Indices<'a> {
    spans: &'a [Span],
    span: usize,
    left: u32,
    index: i64,
}
impl<'a> Indices<'a> {
    fn new(spans: &'a [Span]) -> Self {
        Self {
            spans,
            span: 0,
            left: 0,
            index: 0,
        }
    }
}
impl Iterator for Indices<'_> {
    type Item = i64;
    fn next(&mut self) -> Option<i64> {
        while self.left == 0 {
            let span = self.spans.get(self.span)?;
            self.index += i64::from(span.offset);
            self.left = span.length;
            self.span += 1;
        }
        let index = self.index;
        self.index += 1;
        self.left -= 1;
        Some(index)
    }
}
fn populations<B: Bucket>(
    spans: &[Span],
    buckets: &[B],
    floating: bool,
) -> impl Iterator<Item = (i64, B)> {
    let mut last = B::default();
    Indices::new(spans)
        .zip(buckets.iter().copied())
        .map(move |(index, value)| {
            last = if floating { value } else { last.add(value) };
            (index, last)
        })
}

// Compares two bucket layouts without allocating. Returns whether the second
// can follow the first in one chunk, whether it adds buckets (forward), and
// whether it lacks buckets the first has (backward).
fn compatible_side<B: Bucket>(
    a: (&[Span], &[B]),
    b: (&[Span], &[B]),
    floating: bool,
    gauge: bool,
) -> (bool, bool, bool) {
    let mut ai = populations(a.0, a.1, floating).peekable();
    let mut bi = populations(b.0, b.1, floating).peekable();
    let (mut forward, mut backward) = (false, false);
    loop {
        match (ai.peek().copied(), bi.peek().copied()) {
            (Some((x, av)), Some((y, bv))) if x == y => {
                if !gauge && av > bv {
                    return (false, false, false);
                }
                ai.next();
                bi.next();
            }
            (Some((x, av)), b) if b.is_none_or(|(y, _)| x < y) => {
                if !gauge && av != B::default() {
                    return (false, false, false);
                }
                backward = true;
                ai.next();
            }
            (_, Some(_)) => {
                forward = true;
                bi.next();
            }
            _ => return (true, forward, backward),
        }
    }
}
fn copy_spans(spans: &[Span]) -> Result<Vec<Span>> {
    let mut result = Vec::new();
    for &span in spans {
        slot(&mut result)?;
        result.push(span);
    }
    Ok(result)
}
// Rewrite one side onto the `target` layout, inserting empty buckets.
fn expand<H: Native>(histogram: &mut H, positive: bool, target: &[Span]) -> Result<()> {
    let (spans, buckets) = histogram.side_mut(positive);
    let mut input = populations(spans, buckets, H::FLOAT).peekable();
    let mut output = Vec::new();
    let mut previous = H::B::default();
    for index in Indices::new(target) {
        slot(&mut output)?;
        let value = if input.peek().is_some_and(|(i, _)| *i == index) {
            input.next().expect("matching bucket").1
        } else {
            H::B::default()
        };
        output.push(if H::FLOAT { value } else { value.sub(previous) });
        previous = value;
    }
    drop(input);
    *spans = copy_spans(target)?;
    *buckets = output;
    Ok(())
}

#[derive(Default)]
struct Value {
    last: u64,
    delta: i64,
    leading: u32,
    trailing: u32,
}
impl Value {
    fn int(&mut self, sink: &mut BitBytes, value: u64, first: bool, unsigned: bool, stale: bool) {
        let delta = if first {
            0
        } else {
            value.wrapping_sub(self.last) as i64
        };
        if first {
            if unsigned {
                sink.varbit_uint(value);
            } else {
                sink.varbit(value as i64);
            }
        } else {
            sink.varbit(if stale {
                0
            } else {
                delta.wrapping_sub(self.delta)
            });
        }
        self.last = value;
        self.delta = delta;
    }
    fn float(&mut self, sink: &mut BitBytes, value: u64, first: bool) {
        if first {
            self.last = value;
            self.leading = 255;
            sink.write(value, 64);
            return;
        }
        let xor = value ^ self.last;
        self.last = value;
        if xor == 0 {
            sink.write(0, 1);
            return;
        }
        let leading = xor.leading_zeros().min(31);
        let trailing = xor.trailing_zeros();
        if self.leading != 255 && leading >= self.leading && trailing >= self.trailing {
            let sig_bits = 64 - self.leading - self.trailing;
            let payload = xor >> self.trailing;
            if 2 + sig_bits <= 64 {
                sink.write((0b10u64 << sig_bits) | payload, 2 + sig_bits);
            } else {
                sink.write(0b10, 2);
                sink.write(payload, sig_bits);
            }
        } else {
            self.leading = leading;
            self.trailing = trailing;
            let sig_bits = 64 - leading - trailing;
            let header = (0b11u64 << 11) | (u64::from(leading) << 6) | u64::from(sig_bits & 63);
            let payload = xor >> trailing;
            if 13 + sig_bits <= 64 {
                sink.write((header << sig_bits) | payload, 13 + sig_bits);
            } else {
                sink.write(header, 13);
                sink.write(payload, sig_bits);
            }
        }
    }
}
fn write_layout<H: Native>(h: &H, sink: &mut BitBytes) {
    let threshold = h.threshold();
    let bits = threshold.to_bits();
    if threshold == 0.0 {
        sink.write(0, 8);
    } else if bits & 0x800f_ffff_ffff_ffff == 0 && (780..=1033).contains(&((bits >> 52) & 0x7ff)) {
        sink.write(((bits >> 52) & 0x7ff) - 779, 8);
    } else {
        sink.write(255, 8);
        sink.write(bits, 64);
    }
    sink.varbit(i64::from(h.schema()));
    for positive in [true, false] {
        let spans = h.side(positive).0;
        sink.varbit_uint(spans.len() as u64);
        for span in spans {
            sink.varbit_uint(u64::from(span.length));
            sink.varbit(i64::from(span.offset));
        }
    }
    if h.schema() == -53 {
        sink.varbit_uint(h.custom().len() as u64);
        for &bound in h.custom() {
            let scaled = bound * 1000.0;
            if (0.0..=33554430.0).contains(&scaled) && scaled.round() / 1000.0 == bound {
                sink.varbit_uint(scaled.round() as u64 + 1);
            } else {
                sink.write(0, 1);
                sink.write(bound.to_bits(), 64);
            }
        }
    }
}

struct HistogramEncoder {
    sink: BitBytes,
    reset_header: u8,
    count: usize,
    time: Value,
    cnt: Value,
    zero: Value,
    sum: Value,
    buckets: Vec<Value>,
    start: i64,
    difference: i64,
    st_header: u8,
}
impl HistogramEncoder {
    fn with_sink(mut sink: BitBytes) -> Self {
        sink.write(0, 24);
        Self {
            sink,
            reset_header: 0,
            count: 0,
            time: Value::default(),
            cnt: Value::default(),
            zero: Value::default(),
            sum: Value::default(),
            buckets: Vec::new(),
            start: 0,
            difference: 0,
            st_header: 0,
        }
    }
    fn append<H: Native>(&mut self, h: &H, t: i64, st: Option<i64>, store_st: bool) -> Result<()> {
        let first = self.count == 0;
        let stale = h.sum().to_bits() == STALE_NAN;
        let previous = self.time.last as i64;
        if first {
            self.reset_header = match h.hint() {
                Hint::Gauge => 0xc0,
                Hint::Reset => 0x80,
                _ => 0,
            };
        }
        let mut empty = H::default();
        let h = if stale {
            empty.make_stale();
            &empty
        } else {
            h
        };
        if first {
            write_layout(h, &mut self.sink);
        }
        self.time.int(&mut self.sink, t as u64, first, false, false);
        let (count, zero) = h.counts();
        if H::FLOAT {
            self.cnt.float(&mut self.sink, count, first);
            self.zero.float(&mut self.sink, zero, first);
        } else {
            self.cnt.int(&mut self.sink, count, first, true, stale);
            self.zero.int(&mut self.sink, zero, first, true, stale);
        }
        self.sum.float(&mut self.sink, h.sum().to_bits(), first);
        if !stale {
            for (index, value) in h.side(true).1.iter().chain(h.side(false).1).enumerate() {
                if first {
                    slot(&mut self.buckets)?;
                    self.buckets.push(Value::default());
                }
                let state = &mut self.buckets[index];
                if H::FLOAT {
                    state.float(&mut self.sink, value.bits(), first);
                } else {
                    state.int(&mut self.sink, value.bits(), first, false, false);
                }
            }
        }
        let start = st.unwrap_or(0);
        if store_st {
            if first {
                if start != 0 {
                    self.sink.varint(t.wrapping_sub(start));
                    self.st_header = 128;
                }
            } else {
                let difference = previous.wrapping_sub(start);
                if self.st_header & 127 != 0 {
                    self.sink.varbit(difference.wrapping_sub(self.difference));
                    self.difference = difference;
                } else if start != self.start || self.count == 127 {
                    self.sink.varbit(difference);
                    self.difference = difference;
                    self.st_header |= self.count as u8;
                }
            }
        }
        self.start = start;
        self.count += 1;
        self.sink.header(
            0,
            (self.count >> 8) as u8 | if store_st { self.reset_header } else { 0 },
        );
        self.sink.header(1, self.count as u8);
        self.sink.header(
            2,
            if store_st {
                self.st_header
            } else {
                self.reset_header
            },
        );
        Ok(())
    }
}

fn validate_layout<H: Native>(h: &H) -> Result<()> {
    for positive in [true, false] {
        let (spans, buckets) = h.side(positive);
        let mut count = 0usize;
        for (index, span) in spans.iter().enumerate() {
            if index > 0 && span.offset < 0 {
                return Err(ErrorKind::InvalidData("negative histogram span gap").into());
            }
            count = count.checked_add(span.length as usize).ok_or_else(|| {
                crate::Error::from(ErrorKind::InvalidData("histogram bucket count overflow"))
            })?;
        }
        if count != buckets.len() {
            return Err(ErrorKind::InvalidData("histogram span and bucket counts differ").into());
        }
    }
    Ok(())
}

// Reserve enough for one sample and, if needed, its initial layout.
// Integer varbits need at most nine bytes; float XOR fields need ten.
fn sample_capacity<H: Native>(h: &H, first: bool) -> Result<usize> {
    if h.sum().to_bits() == STALE_NAN {
        return Ok(128);
    }
    let buckets = h
        .side(true)
        .1
        .len()
        .checked_add(h.side(false).1.len())
        .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
    let mut bytes = buckets
        .checked_mul(10)
        .and_then(|n| n.checked_add(128))
        .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
    if first {
        let spans = h
            .side(true)
            .0
            .len()
            .checked_add(h.side(false).0.len())
            .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
        bytes = spans
            .checked_mul(18)
            .and_then(|n| n.checked_add(bytes))
            .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
        if h.schema() == -53 {
            bytes = h
                .custom()
                .len()
                .checked_mul(9)
                .and_then(|n| n.checked_add(bytes))
                .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
        }
    }
    Ok(bytes)
}

fn encode_chunk<H: Native>(samples: &[Sample<H>], store_st: bool) -> Result<Vec<u8>> {
    let limit = if store_st { 0x3fff } else { 0xffff };
    if samples.len() > limit {
        return Err(ErrorKind::InvalidData("histogram chunk capacity exceeded").into());
    }
    let mut sink = BitBytes::default();
    let capacity = samples
        .first()
        .map(|s| sample_capacity(&s.value, true))
        .transpose()?
        .unwrap_or(0)
        .checked_add(3)
        .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
    sink.bytes
        .try_reserve(capacity)
        .map_err(|_| ErrorKind::AllocationFailed)?;
    let mut encoder = HistogramEncoder::with_sink(sink);
    let gauge = samples
        .first()
        .is_some_and(|s| s.value.hint() == Hint::Gauge);
    let mut previous: Option<Cow<'_, H>> = None;
    for sample in samples {
        if encoder.count > 0 && sample.timestamp < encoder.time.last as i64 {
            return Err(
                ErrorKind::InvalidData("histogram chunk timestamps must be nondecreasing").into(),
            );
        }
        let mut current = Cow::Borrowed(&sample.value);
        let stale = current.sum().to_bits() == STALE_NAN;
        if !stale {
            validate_layout(current.as_ref())?;
            if !crate::histogram_projection::known_schema(current.schema()) {
                return Err(ErrorKind::InvalidData("unknown histogram schema").into());
            }
        }
        if let Some(prior) = previous.as_ref() {
            if (current.hint() == Hint::Gauge) != gauge || (!gauge && current.hint() == Hint::Reset)
            {
                return Err(ErrorKind::InvalidData("histogram reset requires a new chunk").into());
            }
            if !stale {
                if prior.sum().to_bits() == STALE_NAN
                    || prior.schema() != current.schema()
                    || prior.threshold() != current.threshold()
                    || (current.schema() == -53 && prior.custom() != current.custom())
                {
                    return Err(ErrorKind::InvalidData(
                        "histogram schema change requires a new chunk",
                    )
                    .into());
                }
                if !gauge && prior.counts_decrease(current.as_ref()) {
                    return Err(
                        ErrorKind::InvalidData("histogram reset requires a new chunk").into(),
                    );
                }
                let mut backward = [false; 2];
                for (side, positive) in [true, false].into_iter().enumerate() {
                    let (compatible, forward, back) = compatible_side(
                        prior.side(positive),
                        current.side(positive),
                        H::FLOAT,
                        gauge,
                    );
                    if !compatible {
                        return Err(
                            ErrorKind::InvalidData("histogram reset requires a new chunk").into(),
                        );
                    }
                    if forward || (gauge && back) {
                        return Err(
                            ErrorKind::InvalidData("histogram layout requires recoding").into()
                        );
                    }
                    backward[side] = back;
                }
                // Go's appender inserts the previous sample's missing empty
                // buckets into the new one.
                if backward.iter().any(|b| *b) {
                    let mut expanded = current.into_owned();
                    for (side, positive) in [true, false].into_iter().enumerate() {
                        if backward[side] {
                            expand(&mut expanded, positive, prior.side(positive).0)?;
                        }
                    }
                    current = Cow::Owned(expanded);
                }
            }
        }
        let bytes = sample_capacity(current.as_ref(), encoder.count == 0)?;
        encoder
            .sink
            .bytes
            .try_reserve(bytes)
            .map_err(|_| ErrorKind::AllocationFailed)?;
        encoder.append(
            current.as_ref(),
            sample.timestamp,
            sample.start_timestamp,
            store_st,
        )?;
        previous = Some(current);
    }
    Ok(encoder.sink.bytes)
}

pub(crate) fn encode_integer(samples: &[Sample<Histogram>], store_st: bool) -> Result<Vec<u8>> {
    encode_chunk(samples, store_st)
}

pub(crate) fn encode_float(samples: &[Sample<FloatHistogram>], store_st: bool) -> Result<Vec<u8>> {
    encode_chunk(samples, store_st)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_layouts_fail_before_expansion() {
        for (spans, buckets) in [
            (
                vec![Span {
                    offset: 0,
                    length: u32::MAX,
                }],
                vec![1],
            ),
            (vec![], vec![1]),
            (
                vec![
                    Span {
                        offset: 0,
                        length: 1,
                    },
                    Span {
                        offset: -1,
                        length: 1,
                    },
                ],
                vec![1, 0],
            ),
        ] {
            let h = Histogram {
                positive_spans: spans,
                positive_buckets: buckets,
                ..Default::default()
            };
            assert!(validate_layout(&h).is_err());
        }
    }
}
