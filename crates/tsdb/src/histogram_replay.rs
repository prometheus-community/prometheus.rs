//! Histogram appender layouts, shared byte/length encoding and replay chunk cuts.
use crate::ErrorKind;
use crate::{
    CounterResetHint as Hint, FloatHistogram, Histogram, Result, Span,
    encode::{BitBytes, BitCount, Sink},
    head::{HeadSample, HeadValue, ReplayedChunk, Workspace},
    histogram_common::STALE_NAN,
};
use std::mem::size_of;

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
pub(crate) trait Native: Default + Clone {
    type B: Bucket;
    const FLOAT: bool;
    fn get(value: &HeadValue) -> Option<&Self>;
    fn get_mut(value: &mut HeadValue) -> Option<&mut Self>;
    fn hint(&self) -> Hint;
    fn set_hint(&mut self, hint: Hint);
    fn sum(&self) -> f64;
    fn schema(&self) -> i32;
    fn threshold(&self) -> f64;
    fn custom(&self) -> &[f64];
    fn counts(&self) -> (u64, u64);
    fn counts_decrease(&self, other: &Self) -> bool;
    fn total_decreases(&self, other: &Self) -> bool;
    fn zero_decreases(&self, other: &Self) -> bool;
    type Decoder<'a>: Iterator<Item = Result<crate::Sample<Self>>>;
    fn decoder(bytes: &[u8], store_st: bool) -> Result<Self::Decoder<'_>>;
    fn side(&self, positive: bool) -> (&[Span], &[Self::B]);
    fn side_mut(&mut self, positive: bool) -> (&mut Vec<Span>, &mut Vec<Self::B>);
    fn make_stale(&mut self);
    fn normalize_zeros(&mut self);
}
macro_rules! native {
    ($ty:ty,$bucket:ty,$variant:ident,$decoder:ident,$float:expr,$bits:expr) => {
        impl Native for $ty {
            type B = $bucket;
            type Decoder<'a> = crate::$decoder<'a>;
            fn decoder(bytes: &[u8], store_st: bool) -> Result<Self::Decoder<'_>> {
                let decoder = if store_st {
                    crate::$decoder::with_start_timestamps(bytes)?
                } else {
                    crate::$decoder::new(bytes)?
                };
                Ok(decoder.without_projection())
            }
            fn total_decreases(&self, other: &Self) -> bool {
                self.count > other.count
            }
            fn zero_decreases(&self, other: &Self) -> bool {
                self.zero_count > other.zero_count
            }
            const FLOAT: bool = $float;
            fn get(value: &HeadValue) -> Option<&Self> {
                if let HeadValue::$variant(h) = value {
                    Some(h)
                } else {
                    None
                }
            }
            fn get_mut(value: &mut HeadValue) -> Option<&mut Self> {
                if let HeadValue::$variant(h) = value {
                    Some(h)
                } else {
                    None
                }
            }
            fn hint(&self) -> Hint {
                self.counter_reset_hint
            }
            fn set_hint(&mut self, hint: Hint) {
                self.counter_reset_hint = hint;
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
            fn normalize_zeros(&mut self) {
                if self.zero_threshold == 0.0 {
                    self.zero_threshold = 0.0;
                }
                if self.schema == -53 {
                    for value in &mut self.custom_values {
                        if *value == 0.0 {
                            *value = 0.0;
                        }
                    }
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
native!(
    Histogram,
    i64,
    Histogram,
    HistogramSamples,
    false,
    |v: u64| v
);
native!(
    FloatHistogram,
    f64,
    FloatHistogram,
    FloatHistogramSamples,
    true,
    f64::to_bits
);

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

// Analyze without allocating when layouts are unchanged.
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
fn union_spans(a: &[Span], b: &[Span], workspace: &mut Workspace<'_>) -> Result<Vec<Span>> {
    let mut ai = Indices::new(a).peekable();
    let mut bi = Indices::new(b).peekable();
    let mut result: Vec<Span> = Vec::new();
    let mut previous = None;
    loop {
        let index = match (ai.peek().copied(), bi.peek().copied()) {
            (Some(x), Some(y)) if x == y => {
                ai.next();
                bi.next();
                x
            }
            (Some(x), y) if y.is_none_or(|y| x < y) => {
                ai.next();
                x
            }
            (_, Some(y)) => {
                bi.next();
                y
            }
            _ => break,
        };
        if previous.is_some_and(|p| p + 1 == index) {
            result.last_mut().expect("preceding span").length += 1;
        } else {
            let offset = i32::try_from(previous.map_or(index, |p| index - p - 1))
                .map_err(|_| ErrorKind::InvalidData("histogram span offset overflow"))?;
            workspace.slot(&mut result)?;
            result.push(Span { offset, length: 1 });
        }
        previous = Some(index);
    }
    Ok(result)
}
fn copy_spans(spans: &[Span], workspace: &mut Workspace<'_>) -> Result<Vec<Span>> {
    let mut result = Vec::new();
    for &span in spans {
        workspace.slot(&mut result)?;
        result.push(span);
    }
    Ok(result)
}
fn expand<H: Native>(
    histogram: &mut H,
    positive: bool,
    target: &[Span],
    workspace: &mut Workspace<'_>,
) -> Result<()> {
    let (spans, buckets) = histogram.side_mut(positive);
    let mut input = populations(spans, buckets, H::FLOAT).peekable();
    let mut output = Vec::new();
    let mut previous = H::B::default();
    for index in Indices::new(target) {
        workspace.slot(&mut output)?;
        let value = if input.peek().is_some_and(|(i, _)| *i == index) {
            input.next().expect("matching bucket").1
        } else {
            H::B::default()
        };
        output.push(if H::FLOAT { value } else { value.sub(previous) });
        previous = value;
    }
    drop(input);
    let new_spans = copy_spans(target, workspace)?;
    workspace.used -= spans.capacity() * size_of::<Span>() + buckets.capacity() * size_of::<H::B>();
    *spans = new_spans;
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
    fn int<S: Sink>(&mut self, sink: &mut S, value: u64, first: bool, unsigned: bool, stale: bool) {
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
    fn float<S: Sink>(&mut self, sink: &mut S, value: u64, first: bool) {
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
fn write_layout<H: Native, S: Sink>(h: &H, sink: &mut S) {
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
struct HistogramEncoder<S = BitCount> {
    sink: S,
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
impl<S: Sink + Default> HistogramEncoder<S> {
    fn new() -> Self {
        Self::with_sink(S::default())
    }
    fn with_sink(mut sink: S) -> Self {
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
    fn reset(&mut self) {
        let buckets = std::mem::take(&mut self.buckets);
        *self = Self::new();
        self.buckets = buckets;
        self.buckets.clear();
    }
    fn len(&self) -> usize {
        self.sink.len()
    }
    fn append<H: Native>(
        &mut self,
        h: &H,
        t: i64,
        st: Option<i64>,
        store_st: bool,
        workspace: &mut Workspace<'_>,
    ) -> Result<()> {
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
                    workspace.slot(&mut self.buckets)?;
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

fn range_end(t: i64, width: i64) -> i64 {
    (t / width).wrapping_mul(width).wrapping_add(width)
}
fn predicted_end(start: i64, current: i64, end: i64, ratio: f64) -> i64 {
    let width = end.wrapping_sub(start);
    let n = width as f64 / (current.wrapping_sub(start).wrapping_add(1) as f64 * ratio);
    if n <= 1.0 {
        return end;
    }
    let predicted = start as f64 + width as f64 / n.floor();
    if !predicted.is_finite() || predicted >= 9223372036854775808.0 {
        i64::MIN
    } else {
        predicted as i64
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

/// Initial counter-reset context for the first reconstructed in-order histogram
/// chunk of a series.
#[derive(Clone, Copy)]
pub(crate) enum HistogramSeed<'a> {
    /// Last value of a preceding chunk and whether that chunk was a gauge.
    Sample(&'a HeadValue, bool),
    /// Exact precomputed reset header of the first remaining histogram chunk
    /// after earlier chunks were m-mapped to `chunks_head`.
    ResetHeader(u8),
}

enum TypedSeed<'a, H> {
    Sample(&'a H, bool),
    ResetHeader(u8),
}

/// Reconstruct in-order chunks after an optional restored head chunk.
///
/// `previous` is the last value of a chunk-snapshot head chunk and whether that
/// chunk is a gauge, or the exact reset header of the first surviving chunk.
/// Go keeps its appender, so the first cut of a same-typed histogram run
/// compares against it instead of starting with an unknown reset.
pub(crate) fn reconstruct_after(
    samples: &mut [HeadSample],
    ranges: &mut Vec<ReplayedChunk>,
    previous: Option<HistogramSeed<'_>>,
    workspace: &mut Workspace<'_>,
) -> Result<()> {
    // Scalar cuts are already complete; avoid revisiting every scalar sample.
    if ranges.iter().map(ReplayedChunk::len).sum::<usize>() == samples.len() {
        return Ok(());
    }
    let mut index = 0;
    while index < samples.len() {
        let previous = previous.filter(|_| index == 0);
        // An encoded scalar chunk between decoded samples ends their run.
        let limit = ranges
            .iter()
            .filter(|range| range.is_encoded() && range.start > index)
            .map(|range| range.start)
            .min()
            .unwrap_or(samples.len());
        let samples = &mut samples[..limit];
        index = match samples[index].value {
            HeadValue::Float(_) => index + 1,
            HeadValue::Histogram(_) => {
                let previous = previous.and_then(|seed| match seed {
                    HistogramSeed::Sample(value, gauge) => {
                        Histogram::get(value).map(|value| TypedSeed::Sample(value, gauge))
                    }
                    HistogramSeed::ResetHeader(header) => Some(TypedSeed::ResetHeader(header)),
                });
                run::<Histogram>(samples, ranges, index, previous, workspace, true)?
            }
            HeadValue::FloatHistogram(_) => {
                let previous = previous.and_then(|seed| match seed {
                    HistogramSeed::Sample(value, gauge) => {
                        FloatHistogram::get(value).map(|value| TypedSeed::Sample(value, gauge))
                    }
                    HistogramSeed::ResetHeader(header) => Some(TypedSeed::ResetHeader(header)),
                });
                run::<FloatHistogram>(samples, ranges, index, previous, workspace, true)?
            }
        };
    }
    // Encoded chunks precede decoded ones starting at the same sample and
    // keep their time order among themselves.
    ranges.sort_unstable_by_key(|range| {
        (
            range.start,
            !range.is_encoded(),
            if range.is_encoded() {
                range.min_time
            } else {
                0
            },
        )
    });
    Ok(())
}
// OOO chunks have a sample cap, but no in-order byte or time cuts.
pub(crate) fn reconstruct_ooo(
    samples: &mut [HeadSample],
    ranges: &mut Vec<ReplayedChunk>,
    start: usize,
    workspace: &mut Workspace<'_>,
) -> Result<()> {
    let mut index = start;
    while index < samples.len() {
        workspace.check()?;
        index = match samples[index].value {
            HeadValue::Float(_) => {
                let start = index;
                while index < samples.len() && matches!(samples[index].value, HeadValue::Float(_)) {
                    if workspace.options.float_chunk_encoding == crate::FloatChunkEncoding::Xor {
                        samples[index].start_timestamp = None;
                    }
                    index += 1;
                }
                workspace.slot(ranges)?;
                ranges.push(ReplayedChunk::new(
                    start..index,
                    match workspace.options.float_chunk_encoding {
                        crate::FloatChunkEncoding::Xor => 1,
                        crate::FloatChunkEncoding::Xor2 => 4,
                    },
                    0,
                ));
                index
            }
            HeadValue::Histogram(_) => {
                run::<Histogram>(samples, ranges, index, None, workspace, false)?
            }
            HeadValue::FloatHistogram(_) => {
                run::<FloatHistogram>(samples, ranges, index, None, workspace, false)?
            }
        };
    }
    Ok(())
}
fn run<H: Native>(
    samples: &mut [HeadSample],
    ranges: &mut Vec<ReplayedChunk>,
    mut index: usize,
    seed: Option<TypedSeed<'_, H>>,
    workspace: &mut Workspace<'_>,
    in_order: bool,
) -> Result<usize> {
    let run_start = index;
    let mut start = index;
    let mut next_at = range_end(samples[index].timestamp, workspace.options.chunk_range_ms);
    let mut computed = false;
    let mut chunk_gauge = false;
    let mut length = HistogramEncoder::<BitCount>::new();
    let store_st = workspace.options.store_histogram_start_timestamps;
    while index < samples.len() && H::get(&samples[index].value).is_some() {
        workspace.check()?;
        let time = samples[index].timestamp;
        let h = H::get_mut(&mut samples[index].value).expect("histogram run");
        if h.sum().to_bits() != STALE_NAN {
            validate_layout(h)?;
            h.normalize_zeros();
        }
        let mut cut = index == start;
        if !cut && in_order {
            let boundary = if computed {
                range_end(samples[start].timestamp, workspace.options.chunk_range_ms)
            } else {
                next_at
            };
            if !computed && length.len() >= 256 {
                next_at = predicted_end(
                    samples[start].timestamp,
                    samples[index - 1].timestamp,
                    next_at,
                    1024.0 / length.len() as f64,
                );
                computed = true;
            }
            cut = (time >= next_at || length.len() >= 2048)
                && (length.count >= 10 || time >= boundary);
        }
        let preprocessor_cut = cut;
        let current = H::get(&samples[index].value).expect("histogram run");
        let gauge = current.hint() == Hint::Gauge;
        let stale = current.sum().to_bits() == STALE_NAN;
        let mut sides = [(false, false); 2];
        if !cut {
            let previous = H::get(&samples[index - 1].value).expect("histogram predecessor");
            cut = gauge != chunk_gauge || (!gauge && current.hint() == Hint::Reset);
            if !cut && !stale {
                cut = previous.sum().to_bits() == STALE_NAN
                    || previous.schema() != current.schema()
                    || previous.threshold() != current.threshold()
                    || (current.schema() == -53 && previous.custom() != current.custom())
                    || (!gauge && previous.counts_decrease(current));
                if !cut {
                    for (side, positive) in [true, false].into_iter().enumerate() {
                        let (compatible, forward, backward) = compatible_side(
                            previous.side(positive),
                            current.side(positive),
                            H::FLOAT,
                            gauge,
                        );
                        if !compatible {
                            cut = true;
                            break;
                        }
                        sides[side] = (forward, backward);
                    }
                }
            }
        }
        if cut {
            let reset_header = if index == run_start
                && let Some(TypedSeed::ResetHeader(header)) = seed
            {
                header
            } else if gauge {
                0xc0
            } else if preprocessor_cut && current.hint() == Hint::Reset {
                0x80
            } else if index == run_start {
                // The restored chunk's appender is a previous appender at a
                // preprocessor cut; otherwise the run starts without one.
                match seed {
                    Some(TypedSeed::Sample(previous, previous_gauge)) => {
                        let header = counter_header(previous, current, previous_gauge);
                        if H::FLOAT && header == 0 {
                            0x40
                        } else {
                            header
                        }
                    }
                    Some(TypedSeed::ResetHeader(_)) | None => 0,
                }
            } else {
                let previous = H::get(&samples[index - 1].value).expect("histogram predecessor");
                let header = counter_header(previous, current, chunk_gauge);
                // A float head preprocessor cut retains its previous appender;
                // its boolean reset result maps unknown to not-reset.
                if H::FLOAT && preprocessor_cut && header == 0 {
                    0x40
                } else {
                    header
                }
            };
            start = index;
            length.reset();
            if preprocessor_cut {
                computed = false;
            }
            chunk_gauge = gauge;
            next_at = range_end(time, workspace.options.chunk_range_ms);
            workspace.slot(ranges)?;
            ranges.push(ReplayedChunk::new(
                index..index,
                if H::FLOAT { 3 } else { 2 } + if store_st { 3 } else { 0 },
                reset_header,
            ));
        } else if !stale && sides.iter().any(|&(f, b)| f || b) {
            let any_forward = sides.iter().any(|&(f, _)| f);
            let any_backward = sides.iter().any(|&(_, b)| b);
            for (side, positive) in [true, false].into_iter().enumerate() {
                let (side_forward, backward) = sides[side];
                if !any_forward && !backward {
                    continue;
                }
                let previous = H::get(&samples[index - 1].value).expect("histogram predecessor");
                let current = H::get(&samples[index].value).expect("histogram run");
                let prev_spans = previous.side(positive).0;
                let curr_spans = current.side(positive).0;
                if !side_forward
                    && !backward
                    && !(gauge && any_backward)
                    && prev_spans == curr_spans
                {
                    continue;
                }
                let target = if !any_forward {
                    copy_spans(prev_spans, workspace)?
                } else if !backward && !(gauge && any_backward) {
                    copy_spans(curr_spans, workspace)?
                } else {
                    union_spans(prev_spans, curr_spans, workspace)?
                };
                let prev_spans_differ = prev_spans != target.as_slice();
                if side_forward {
                    for sample in &mut samples[start..index] {
                        expand(
                            H::get_mut(&mut sample.value).expect("histogram run"),
                            positive,
                            &target,
                            workspace,
                        )?;
                    }
                } else if any_forward && prev_spans_differ {
                    // Bucket indices are unchanged on this side; only span
                    // framing (e.g. merged or zero-length spans) differs.
                    for sample in &mut samples[start..index] {
                        let new_spans = copy_spans(&target, workspace)?;
                        let (spans, _) = H::get_mut(&mut sample.value)
                            .expect("histogram run")
                            .side_mut(positive);
                        workspace.used -= spans.capacity() * size_of::<Span>();
                        *spans = new_spans;
                    }
                }
                if backward {
                    expand(
                        H::get_mut(&mut samples[index].value).expect("histogram run"),
                        positive,
                        &target,
                        workspace,
                    )?;
                }
                workspace.used -= target.capacity() * size_of::<Span>();
            }
            if in_order && any_forward {
                length.reset();
                for sample in &samples[start..index] {
                    length.append(
                        H::get(&sample.value).expect("histogram run"),
                        sample.timestamp,
                        sample.start_timestamp,
                        store_st,
                        workspace,
                    )?;
                }
            }
        }
        if !cut && !stale {
            // Chunk layout also normalizes equivalent split or zero-length spans.
            for positive in [true, false] {
                let previous = H::get(&samples[index - 1].value)
                    .expect("histogram predecessor")
                    .side(positive)
                    .0;
                let current = H::get(&samples[index].value)
                    .expect("histogram run")
                    .side(positive)
                    .0;
                if previous != current {
                    let target = copy_spans(previous, workspace)?;
                    let (spans, _) = H::get_mut(&mut samples[index].value)
                        .expect("histogram run")
                        .side_mut(positive);
                    workspace.used -= spans.capacity() * size_of::<Span>();
                    *spans = target;
                }
            }
        }
        let current = H::get_mut(&mut samples[index].value).expect("histogram run");
        if stale {
            current.make_stale();
        } else {
            current.set_hint(if gauge {
                Hint::Gauge
            } else if cut {
                Hint::Unknown
            } else {
                Hint::NotReset
            });
        }
        if !store_st {
            samples[index].start_timestamp = None;
        }
        if in_order {
            length.append(
                H::get(&samples[index].value).expect("histogram run"),
                time,
                samples[index].start_timestamp,
                store_st,
                workspace,
            )?;
        }
        ranges.last_mut().expect("histogram chunk").end = index + 1;
        index += 1;
    }
    workspace.used -= length.buckets.capacity() * size_of::<Value>();
    Ok(index)
}

fn counter_header<H: Native>(previous: &H, current: &H, previous_gauge: bool) -> u8 {
    if previous_gauge {
        return if H::FLOAT { 0 } else { 0x40 };
    }
    if current.hint() == Hint::Reset {
        return 0x80;
    }
    if current.sum().to_bits() == STALE_NAN {
        return 0x40;
    }
    if previous.sum().to_bits() == STALE_NAN {
        return 0;
    }
    if previous.total_decreases(current) {
        return 0x80;
    }
    if previous.schema() != current.schema() || previous.threshold() != current.threshold() {
        return 0;
    }
    if (current.schema() == -53 && previous.custom() != current.custom())
        || previous.zero_decreases(current)
        || [true, false].into_iter().any(|positive| {
            !compatible_side(
                previous.side(positive),
                current.side(positive),
                H::FLOAT,
                false,
            )
            .0
        })
    {
        return 0x80;
    }
    0x40
}

fn owned_sides<H: Native>(h: &mut H) -> usize {
    [true, false]
        .into_iter()
        .map(|positive| {
            let (spans, buckets) = h.side_mut(positive);
            spans.capacity() * size_of::<Span>() + buckets.capacity() * size_of::<H::B>()
        })
        .sum()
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

// Default options for workspaces that only encode: no deadline, no memory
// limit and a token that is never cancelled. Shared so that encoding a chunk
// does not allocate a fresh cancellation token.
fn unlimited_options() -> &'static crate::ReplayOptions {
    static OPTIONS: std::sync::OnceLock<crate::ReplayOptions> = std::sync::OnceLock::new();
    OPTIONS.get_or_init(crate::ReplayOptions::default)
}

fn encode_stream<'a, H: Native + 'a>(
    mut samples: impl Iterator<Item = Result<crate::Sample<std::borrow::Cow<'a, H>>>>,
    store_st: bool,
) -> Result<Vec<u8>> {
    use std::borrow::Cow;
    let limit = if store_st { 0x3fff } else { 0xffff };
    let first = samples.next().transpose()?;
    let mut workspace = Workspace {
        options: std::borrow::Cow::Borrowed(unlimited_options()),
        used: 0,
    };
    let mut sink = BitBytes::default();
    let capacity = first
        .as_ref()
        .map(|s| sample_capacity(s.value.as_ref(), true))
        .transpose()?
        .unwrap_or(0)
        .checked_add(3)
        .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
    sink.bytes
        .try_reserve(capacity)
        .map_err(|_| ErrorKind::AllocationFailed)?;
    let mut encoder = HistogramEncoder::with_sink(sink);
    let gauge = first
        .as_ref()
        .is_some_and(|s| s.value.hint() == Hint::Gauge);
    let mut previous: Option<Cow<'_, H>> = None;
    for sample in first.into_iter().map(Ok).chain(samples) {
        let sample = sample?;
        if encoder.count == limit {
            return Err(ErrorKind::InvalidData("histogram chunk capacity exceeded").into());
        }
        if encoder.count > 0 && sample.timestamp < encoder.time.last as i64 {
            return Err(
                ErrorKind::InvalidData("histogram chunk timestamps must be nondecreasing").into(),
            );
        }
        let mut current = sample.value;
        if let Cow::Owned(h) = &mut current {
            workspace.charge(owned_sides(h))?;
        }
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
                if backward.iter().any(|b| *b) {
                    let borrowed = matches!(current, Cow::Borrowed(_));
                    let mut expanded = current.into_owned();
                    if borrowed {
                        workspace.charge(owned_sides(&mut expanded))?;
                    }
                    for (side, positive) in [true, false].into_iter().enumerate() {
                        if backward[side] {
                            expand(
                                &mut expanded,
                                positive,
                                prior.side(positive).0,
                                &mut workspace,
                            )?;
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
            &mut workspace,
        )?;
        if let Some(Cow::Owned(mut old)) = previous {
            workspace.used -= owned_sides(&mut old);
        }
        previous = Some(current);
    }
    Ok(encoder.sink.bytes)
}

fn encode_chunk<H: Native>(samples: &[crate::Sample<H>], store_st: bool) -> Result<Vec<u8>> {
    if samples.len() > if store_st { 0x3fff } else { 0xffff } {
        return Err(ErrorKind::InvalidData("histogram chunk capacity exceeded").into());
    }
    encode_stream(
        samples.iter().map(|s| {
            Ok(crate::Sample {
                timestamp: s.timestamp,
                start_timestamp: s.start_timestamp,
                value: std::borrow::Cow::Borrowed(&s.value),
            })
        }),
        store_st,
    )
}

pub(crate) fn encode_integer_stream(
    samples: impl Iterator<Item = Result<crate::Sample<Histogram>>>,
    store_st: bool,
) -> Result<Vec<u8>> {
    encode_stream(
        samples.map(|s| s.map(|s| s.map(std::borrow::Cow::<Histogram>::Owned))),
        store_st,
    )
}

pub(crate) fn encode_float_stream(
    samples: impl Iterator<Item = Result<crate::Sample<FloatHistogram>>>,
    store_st: bool,
) -> Result<Vec<u8>> {
    encode_stream(
        samples.map(|s| s.map(|s| s.map(std::borrow::Cow::<FloatHistogram>::Owned))),
        store_st,
    )
}

pub(crate) fn encode_integer(
    samples: &[crate::Sample<Histogram>],
    store_st: bool,
) -> Result<Vec<u8>> {
    encode_chunk(samples, store_st)
}
pub(crate) fn encode_float(
    samples: &[crate::Sample<FloatHistogram>],
    store_st: bool,
) -> Result<Vec<u8>> {
    encode_chunk(samples, store_st)
}

fn query_replay_options(
    context: Option<&crate::control::QueryContext>,
) -> Result<std::borrow::Cow<'static, crate::ReplayOptions>> {
    match context {
        Some(context) => {
            context.check()?;
            Ok(std::borrow::Cow::Owned(crate::ReplayOptions {
                cancellation: context.cancellation(),
                deadline: context.deadline(),
                ..Default::default()
            }))
        }
        None => Ok(std::borrow::Cow::Borrowed(unlimited_options())),
    }
}

pub(crate) fn encode_replayed<H: Native>(
    samples: &[HeadSample],
    store_st: bool,
    header: u8,
    context: Option<&crate::control::QueryContext>,
) -> Result<Vec<u8>> {
    let first = H::get(&samples[0].value).expect("reconstructed histogram chunk");
    let options = query_replay_options(context)?;
    let mut encoder = byte_encoder(first)?;
    let mut workspace = Workspace { options, used: 0 };
    for sample in samples {
        workspace.check()?;
        let value = H::get(&sample.value).expect("reconstructed histogram chunk");
        reserve_sample(&mut encoder, value)?;
        encoder.append(
            value,
            sample.timestamp,
            sample.start_timestamp,
            store_st,
            &mut workspace,
        )?;
    }
    set_reset_header(&mut encoder, header, store_st);
    Ok(encoder.sink.bytes)
}

/// Mutable payload state used by composite query encoding.
pub(crate) struct GrowingHistogram<H: Native> {
    encoder: HistogramEncoder<BitBytes>,
    previous: Option<H>,
    store_st: bool,
    options: std::borrow::Cow<'static, crate::ReplayOptions>,
}

impl<H: Native> GrowingHistogram<H> {
    pub(crate) fn new(
        store_st: bool,
        first: &H,
        context: Option<&crate::control::QueryContext>,
    ) -> Result<Self> {
        Ok(Self {
            encoder: byte_encoder(first)?,
            previous: None,
            store_st,
            options: query_replay_options(context)?,
        })
    }
    pub(crate) fn len(&self) -> usize {
        self.encoder.len()
    }
    pub(crate) fn count(&self) -> usize {
        self.encoder.count
    }
    pub(crate) fn into_bytes(self) -> Vec<u8> {
        self.encoder.sink.bytes
    }

    // Set `completed` to the completed payload when the appender starts a new
    // chunk. It is set before the sample is appended, so a failure to append
    // it does not lose the completed chunk.
    pub(crate) fn append(
        &mut self,
        sample: crate::Sample<H>,
        completed: &mut Option<Vec<u8>>,
    ) -> Result<()> {
        let mut current = sample.value;
        let stale = current.sum().to_bits() == STALE_NAN;
        if !stale {
            validate_layout(&current)?;
            if !crate::histogram_projection::known_schema(current.schema()) {
                return Err(ErrorKind::InvalidData("unknown histogram schema").into());
            }
        }
        if self.count() > 0 && sample.timestamp < self.encoder.time.last as i64 {
            return Err(
                ErrorKind::InvalidData("histogram chunk timestamps must be nondecreasing").into(),
            );
        }
        if self.count() == if self.store_st { 0x3fff } else { 0xffff } {
            return Err(ErrorKind::InvalidData("histogram chunk capacity exceeded").into());
        }
        let gauge = current.hint() == Hint::Gauge;
        let mut sides = [(false, false); 2];
        let split = self.previous.as_ref().and_then(|prior| {
            if gauge {
                if self.encoder.reset_header != 0xc0 {
                    return Some(0xc0);
                }
                if stale {
                    return None;
                }
                if prior.sum().to_bits() == STALE_NAN
                    || prior.schema() != current.schema()
                    || prior.threshold() != current.threshold()
                    || (current.schema() == -53 && prior.custom() != current.custom())
                {
                    return Some(0xc0);
                }
            } else {
                // This ordering also decides the reset header of the new chunk.
                if self.encoder.reset_header == 0xc0 {
                    return Some(if H::FLOAT { 0 } else { 0x40 });
                }
                if current.hint() == Hint::Reset {
                    return Some(0x80);
                }
                if stale {
                    return None;
                }
                if prior.sum().to_bits() == STALE_NAN {
                    return Some(0);
                }
                if prior.total_decreases(&current) {
                    return Some(0x80);
                }
                if prior.schema() != current.schema() || prior.threshold() != current.threshold() {
                    return Some(0);
                }
                if (current.schema() == -53 && prior.custom() != current.custom())
                    || prior.zero_decreases(&current)
                {
                    return Some(0x80);
                }
            }
            for (side, positive) in [true, false].into_iter().enumerate() {
                let (compatible, forward, backward) = compatible_side(
                    prior.side(positive),
                    current.side(positive),
                    H::FLOAT,
                    gauge,
                );
                if !compatible {
                    return Some(0x80);
                }
                sides[side] = (forward, backward);
            }
            None
        });
        if split.is_some() {
            *completed = Some(
                std::mem::replace(&mut self.encoder, byte_encoder(&current)?)
                    .sink
                    .bytes,
            );
            self.previous = None;
        }
        let mut used =
            owned_sides(&mut current) + self.encoder.buckets.capacity() * size_of::<Value>();
        if let Some(prior) = self.previous.as_mut() {
            used += owned_sides(prior);
        }
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(self.options.as_ref()),
            used,
        };
        workspace.check()?;
        if let Some(prior) = self.previous.as_ref() {
            let forward = sides.iter().any(|s| s.0);
            let backward = sides.iter().any(|s| s.1);
            if !stale && (forward || backward) {
                let mut targets: [Option<Vec<Span>>; 2] = [None, None];
                for (side, positive) in [true, false].into_iter().enumerate() {
                    let (side_forward, side_backward) = sides[side];
                    let prior_spans = prior.side(positive).0;
                    if !side_forward
                        && !side_backward
                        && !(gauge && backward)
                        && prior_spans == current.side(positive).0
                    {
                        continue;
                    }
                    let target = if !forward && !gauge {
                        copy_spans(prior_spans, &mut workspace)?
                    } else if side_backward || (gauge && backward) {
                        union_spans(prior_spans, current.side(positive).0, &mut workspace)?
                    } else {
                        copy_spans(current.side(positive).0, &mut workspace)?
                    };
                    if side_backward {
                        expand(&mut current, positive, &target, &mut workspace)?;
                    }
                    targets[side] = Some(target);
                }
                if forward {
                    let header = self.encoder.reset_header;
                    let mut replacement = byte_encoder(&current)?;
                    for sample in H::decoder(&self.encoder.sink.bytes, self.store_st)? {
                        let mut old = sample?;
                        workspace.charge(owned_sides(&mut old.value))?;
                        for (side, positive) in [true, false].into_iter().enumerate() {
                            let Some(target) = targets[side].as_deref() else {
                                continue;
                            };
                            if sides[side].0 {
                                expand(&mut old.value, positive, target, &mut workspace)?;
                            } else if replacement.count == 0 && old.value.side(positive).0 != target
                            {
                                // Only sample 0 writes the chunk layout; bucket
                                // populations on an unchanged side stay intact.
                                let new_spans = copy_spans(target, &mut workspace)?;
                                let (spans, _) = old.value.side_mut(positive);
                                workspace.used -= spans.capacity() * size_of::<Span>();
                                *spans = new_spans;
                            }
                        }
                        reserve_sample(&mut replacement, &old.value)?;
                        replacement.append(
                            &old.value,
                            old.timestamp,
                            old.start_timestamp,
                            self.store_st,
                            &mut workspace,
                        )?;
                        workspace.used -= owned_sides(&mut old.value);
                    }
                    workspace.used -= self.encoder.buckets.capacity() * size_of::<Value>();
                    self.encoder = replacement;
                    set_reset_header(&mut self.encoder, header, self.store_st);
                }
                // Recode adopts both target layouts, even when only one side grows.
                for (side, positive) in [true, false].into_iter().enumerate() {
                    if let Some(target) = targets[side].take() {
                        let (spans, _) = current.side_mut(positive);
                        workspace.used -= spans.capacity() * size_of::<Span>();
                        *spans = target;
                    }
                }
            } else if !stale {
                for positive in [true, false] {
                    if current.side(positive).0 != prior.side(positive).0 {
                        let target = copy_spans(prior.side(positive).0, &mut workspace)?;
                        let (spans, _) = current.side_mut(positive);
                        workspace.used -= spans.capacity() * size_of::<Span>();
                        *spans = target;
                    }
                }
            }
        }
        reserve_sample(&mut self.encoder, &current)?;
        self.encoder.append(
            &current,
            sample.timestamp,
            sample.start_timestamp,
            self.store_st,
            &mut workspace,
        )?;
        if let Some(header) = split {
            set_reset_header(&mut self.encoder, header, self.store_st);
        }
        if stale {
            current.make_stale();
        } else {
            current.normalize_zeros();
        }
        self.previous = Some(current);
        Ok(())
    }
}

fn byte_encoder<H: Native>(first: &H) -> Result<HistogramEncoder<BitBytes>> {
    let mut sink = BitBytes::default();
    let capacity = sample_capacity(first, true)?
        .checked_add(3)
        .ok_or_else(|| crate::Error::from(ErrorKind::AllocationFailed))?;
    sink.bytes
        .try_reserve(capacity)
        .map_err(|_| ErrorKind::AllocationFailed)?;
    Ok(HistogramEncoder::with_sink(sink))
}

fn reserve_sample<H: Native>(encoder: &mut HistogramEncoder<BitBytes>, h: &H) -> Result<()> {
    encoder
        .sink
        .bytes
        .try_reserve(sample_capacity(h, encoder.count == 0)?)
        .map_err(|_| ErrorKind::AllocationFailed.into())
}
fn set_reset_header(encoder: &mut HistogramEncoder<BitBytes>, header: u8, store_st: bool) {
    encoder.reset_header = header;
    encoder.sink.header(
        if store_st { 0 } else { 2 },
        if store_st {
            (encoder.count >> 8) as u8 | header
        } else {
            header
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ReplayOptions, Store, head::HeadSnapshot};
    use serde::Deserialize;
    #[derive(Deserialize)]
    struct Case {
        st: bool,
        range: i64,
        series: Vec<Series>,
    }
    #[derive(Deserialize)]
    struct Series {
        name: String,
        chunks: Vec<Chunk>,
    }
    #[derive(Debug, PartialEq, Deserialize)]
    struct Chunk {
        min: i64,
        max: i64,
        bytes: usize,
        count: usize,
    }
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

    #[test]
    fn length_workspace_obeys_limits_and_cancellation() {
        let options = ReplayOptions {
            max_head_bytes: Some(0),
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let h = Histogram {
            positive_spans: vec![Span {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![1],
            ..Default::default()
        };
        let mut length = HistogramEncoder::<BitCount>::new();
        assert!(matches!(
            (length.append(&h, 0, None, true, &mut workspace))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "head bytes",
                limit: 0
            })
        ));
        assert_eq!(length.buckets.capacity(), 0);
        options.cancellation.cancel();
        assert!(matches!(
            workspace.check().as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
    }
    #[test]
    fn ooo_layout_growth_obeys_replay_limits_and_cancellation() -> Result<()> {
        let make_samples = || {
            vec![
                HeadSample {
                    timestamp: 0,
                    start_timestamp: None,
                    value: HeadValue::Histogram(Box::new(Histogram {
                        count: 1,
                        positive_spans: vec![Span {
                            offset: 0,
                            length: 1,
                        }],
                        positive_buckets: vec![1],
                        ..Default::default()
                    })),
                },
                HeadSample {
                    timestamp: 1,
                    start_timestamp: None,
                    value: HeadValue::Histogram(Box::new(Histogram {
                        count: 2,
                        positive_spans: vec![Span {
                            offset: -1,
                            length: 3,
                        }],
                        positive_buckets: vec![0, 2, -2],
                        ..Default::default()
                    })),
                },
            ]
        };
        // Pre-existing allocations are charged before replay appender work.
        let options = ReplayOptions {
            max_head_bytes: Some(4096),
            ..Default::default()
        };
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 4096,
        };
        let mut ranges = Vec::with_capacity(4);
        assert!(matches!(
            (reconstruct_ooo(&mut make_samples(), &mut ranges, 0, &mut workspace))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::LimitExceeded {
                resource: "head bytes",
                ..
            })
        ));
        options.cancellation.cancel();
        assert!(matches!(
            (reconstruct_ooo(&mut make_samples(), &mut ranges, 0, &mut workspace))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));
        let options = ReplayOptions::default();
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 4096,
        };
        let mut samples = make_samples();
        let mut ranges = Vec::with_capacity(4);
        reconstruct_ooo(&mut samples, &mut ranges, 0, &mut workspace)?;
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].range(), 0..2);
        assert!(workspace.used > 4096);
        let HeadValue::Histogram(first) = &samples[0].value else {
            unreachable!()
        };
        assert_eq!(first.positive_buckets, [0, 1, -1]);
        Ok(())
    }

    #[test]
    fn encoding_workspaces_share_one_unlimited_options_value() {
        let options = unlimited_options();
        assert!(std::ptr::eq(options, unlimited_options()));
        let defaults = ReplayOptions::default();
        assert!(!options.cancellation.is_cancelled());
        assert_eq!(options.deadline, defaults.deadline);
        assert_eq!(options.max_head_bytes, defaults.max_head_bytes);
        assert_eq!(options.chunk_range_ms, defaults.chunk_range_ms);
        assert_eq!(
            options.store_histogram_start_timestamps,
            defaults.store_histogram_start_timestamps
        );
        assert!(
            Workspace {
                options: std::borrow::Cow::Borrowed(options),
                used: usize::MAX / 2,
            }
            .check()
            .is_ok()
        );
    }

    #[test]
    fn single_side_forward_growth_skips_unchanged_side_expansion_and_matches_bytes() -> Result<()> {
        let h0 = Histogram {
            count: 10,
            sum: 5.0,
            positive_spans: vec![Span {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![2],
            negative_spans: vec![Span {
                offset: 1,
                length: 2,
            }],
            negative_buckets: vec![3, 1],
            ..Default::default()
        };
        let h1 = Histogram {
            count: 15,
            sum: 9.0,
            positive_spans: vec![Span {
                offset: -1,
                length: 3,
            }],
            positive_buckets: vec![1, 3, -2],
            negative_spans: vec![Span {
                offset: 1,
                length: 2,
            }],
            negative_buckets: vec![4, 1],
            ..Default::default()
        };
        // Replay `run()`: positive grows forward while negative is unchanged.
        let mut samples = vec![
            HeadSample {
                timestamp: 100,
                start_timestamp: None,
                value: HeadValue::Histogram(Box::new(h0.clone())),
            },
            HeadSample {
                timestamp: 200,
                start_timestamp: None,
                value: HeadValue::Histogram(Box::new(h1.clone())),
            },
        ];
        let (neg_spans_ptr, neg_buckets_ptr) = match &samples[0].value {
            HeadValue::Histogram(h) => (h.negative_spans.as_ptr(), h.negative_buckets.as_ptr()),
            _ => unreachable!(),
        };
        let options = ReplayOptions::default();
        let mut workspace = Workspace {
            options: std::borrow::Cow::Borrowed(&options),
            used: 0,
        };
        let mut ranges = Vec::new();
        reconstruct_ooo(&mut samples, &mut ranges, 0, &mut workspace)?;
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].range(), 0..2);
        let HeadValue::Histogram(first) = &samples[0].value else {
            unreachable!()
        };
        assert_eq!(first.positive_buckets, [0, 2, -2]);
        assert_eq!(first.negative_spans.as_ptr(), neg_spans_ptr);
        assert_eq!(first.negative_buckets.as_ptr(), neg_buckets_ptr);

        // GrowingHistogram::append(): same scenario keeps unchanged side spans untouched
        // on `current` and produces exact same encoded bytes as `encode_replayed`.
        let replayed_bytes = encode_replayed::<Histogram>(&samples, false, 0, None)?;
        let mut growing = GrowingHistogram::new(false, &h0, None)?;
        let mut completed = None;
        growing.append(
            crate::Sample {
                timestamp: 100,
                start_timestamp: None,
                value: h0.clone(),
            },
            &mut completed,
        )?;
        assert!(completed.is_none());
        let h1_growing = h1.clone();
        let curr_neg_spans_ptr = h1_growing.negative_spans.as_ptr();
        let curr_neg_buckets_ptr = h1_growing.negative_buckets.as_ptr();
        growing.append(
            crate::Sample {
                timestamp: 200,
                start_timestamp: None,
                value: h1_growing,
            },
            &mut completed,
        )?;
        assert!(completed.is_none());
        let stored = growing.previous.as_ref().unwrap();
        assert_eq!(stored.negative_spans.as_ptr(), curr_neg_spans_ptr);
        assert_eq!(stored.negative_buckets.as_ptr(), curr_neg_buckets_ptr);
        assert_eq!(growing.into_bytes(), replayed_bytes);

        // Split-span framing on the unchanged negative side still normalizes on recode.
        let mut h0_split = h0.clone();
        h0_split.negative_spans = vec![
            Span {
                offset: 1,
                length: 1,
            },
            Span {
                offset: 0,
                length: 1,
            },
        ];
        let mut split_samples = vec![
            HeadSample {
                timestamp: 100,
                start_timestamp: None,
                value: HeadValue::Histogram(Box::new(h0_split.clone())),
            },
            HeadSample {
                timestamp: 200,
                start_timestamp: None,
                value: HeadValue::Histogram(Box::new(h1.clone())),
            },
        ];
        let mut split_ranges = Vec::new();
        reconstruct_ooo(&mut split_samples, &mut split_ranges, 0, &mut workspace)?;
        let split_replayed = encode_replayed::<Histogram>(&split_samples, false, 0, None)?;
        let mut growing_split = GrowingHistogram::new(false, &h0_split, None)?;
        growing_split.append(
            crate::Sample {
                timestamp: 100,
                start_timestamp: None,
                value: h0_split,
            },
            &mut completed,
        )?;
        growing_split.append(
            crate::Sample {
                timestamp: 200,
                start_timestamp: None,
                value: h1,
            },
            &mut completed,
        )?;
        assert_eq!(growing_split.into_bytes(), split_replayed);
        assert_eq!(split_replayed, replayed_bytes);
        Ok(())
    }

    #[test]
    fn reserved_schema_one_sided_growth_recodes_at_original_resolution() -> Result<()> {
        for gauge in [false, true] {
            let hint = if gauge { Hint::Gauge } else { Hint::Unknown };
            for with_st in [false, true] {
                let st = with_st.then_some(1);
                // Integer histograms: schema 9, positive grows 1 -> 2, negative stays 2.
                let int_stream = [1u32, 2].into_iter().map(|len| {
                    let mut positive_buckets = vec![0i64; len as usize];
                    positive_buckets[0] = 1;
                    Ok(crate::Sample {
                        timestamp: i64::from(len) * 10,
                        start_timestamp: st,
                        value: crate::SampleValue::Histogram(Box::new(Histogram {
                            counter_reset_hint: hint,
                            schema: 9,
                            count: u64::from(len) + 2,
                            sum: f64::from(len),
                            positive_spans: vec![Span {
                                offset: 1,
                                length: len,
                            }],
                            negative_spans: vec![Span {
                                offset: 1,
                                length: 2,
                            }],
                            positive_buckets,
                            negative_buckets: vec![1, 0],
                            ..Default::default()
                        })),
                    })
                });
                let int_chunks =
                    crate::SampleChunks::new(int_stream).collect::<Result<Vec<_>>>()?;
                assert_eq!(int_chunks.len(), 1);
                let raw_int = if with_st {
                    crate::HistogramSamples::with_start_timestamps(int_chunks[0].chunk.bytes())?
                } else {
                    crate::HistogramSamples::new(int_chunks[0].chunk.bytes())?
                }
                .without_projection()
                .collect::<Result<Vec<_>>>()?;
                assert_eq!(raw_int.len(), 2);
                assert_eq!(raw_int[0].value.schema, 9);
                assert_eq!(raw_int[0].value.positive_buckets, [1, -1]);
                assert_eq!(raw_int[0].value.negative_buckets, [1, 0]);
                assert_eq!(raw_int[1].value.positive_buckets, [1, 0]);
                assert_eq!(raw_int[1].value.negative_buckets, [1, 0]);
                let projected_int = int_chunks[0].chunk.samples()?.collect::<Result<Vec<_>>>()?;
                assert_eq!(projected_int.len(), 2);
                for (sample, expected_pos) in projected_int.iter().zip([[1], [2]]) {
                    let crate::SampleValue::Histogram(h) = &sample.value else {
                        panic!("expected integer histogram");
                    };
                    assert_eq!(h.schema, 8);
                    assert_eq!(h.positive_buckets, expected_pos);
                    assert_eq!(h.negative_buckets, [2]);
                }

                // Float histograms: schema 9, positive grows 1 -> 2, negative stays 2.
                let float_stream = [1u32, 2].into_iter().map(|len| {
                    Ok(crate::Sample {
                        timestamp: i64::from(len) * 10,
                        start_timestamp: st,
                        value: crate::SampleValue::FloatHistogram(Box::new(FloatHistogram {
                            counter_reset_hint: hint,
                            schema: 9,
                            count: f64::from(len) + 2.0,
                            sum: f64::from(len),
                            positive_spans: vec![Span {
                                offset: 1,
                                length: len,
                            }],
                            negative_spans: vec![Span {
                                offset: 1,
                                length: 2,
                            }],
                            positive_buckets: vec![1.0; len as usize],
                            negative_buckets: vec![1.0, 1.0],
                            ..Default::default()
                        })),
                    })
                });
                let float_chunks =
                    crate::SampleChunks::new(float_stream).collect::<Result<Vec<_>>>()?;
                assert_eq!(float_chunks.len(), 1);
                let raw_float = if with_st {
                    crate::FloatHistogramSamples::with_start_timestamps(
                        float_chunks[0].chunk.bytes(),
                    )?
                } else {
                    crate::FloatHistogramSamples::new(float_chunks[0].chunk.bytes())?
                }
                .without_projection()
                .collect::<Result<Vec<_>>>()?;
                assert_eq!(raw_float.len(), 2);
                assert_eq!(raw_float[0].value.schema, 9);
                assert_eq!(raw_float[0].value.positive_buckets, [1.0, 0.0]);
                assert_eq!(raw_float[0].value.negative_buckets, [1.0, 1.0]);
                assert_eq!(raw_float[1].value.positive_buckets, [1.0, 1.0]);
                assert_eq!(raw_float[1].value.negative_buckets, [1.0, 1.0]);
                let projected_float = float_chunks[0]
                    .chunk
                    .samples()?
                    .collect::<Result<Vec<_>>>()?;
                assert_eq!(projected_float.len(), 2);
                for (sample, expected_pos) in projected_float.iter().zip([[1.0], [2.0]]) {
                    let crate::SampleValue::FloatHistogram(h) = &sample.value else {
                        panic!("expected float histogram");
                    };
                    assert_eq!(h.schema, 8);
                    assert_eq!(h.positive_buckets, expected_pos);
                    assert_eq!(h.negative_buckets, [2.0]);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn reconstructed_bounds_and_encoded_lengths_match_go() -> Result<()> {
        let cases: Vec<Case> = serde_json::from_str(&crate::test_zst::text(include_bytes!(
            "../../../testdata/tsdb/histogram-replay/expected.json.zst"
        )))?;
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../testdata/tsdb/histogram-replay/input");
        let store = Store::from_blocks(Vec::new())?;
        for case in cases {
            let options = ReplayOptions {
                store_histogram_start_timestamps: case.st,
                chunk_range_ms: case.range,
                ..Default::default()
            };
            let head = HeadSnapshot::open(&root, &store, &options)?;
            for expected in case.series {
                let series = head
                    .series
                    .iter()
                    .find(|s| {
                        s.labels
                            .iter()
                            .any(|(k, v)| k == "__name__" && *v == expected.name)
                    })
                    .unwrap();
                let mut actual = Vec::new();
                for range in &series.in_order_chunks {
                    let mut length = HistogramEncoder::<BitCount>::new();
                    let mut workspace = Workspace {
                        options: std::borrow::Cow::Borrowed(&options),
                        used: 0,
                    };
                    for sample in &series.samples[range.range()] {
                        match &sample.value {
                            HeadValue::Histogram(h) => length.append(
                                h.as_ref(),
                                sample.timestamp,
                                sample.start_timestamp,
                                case.st,
                                &mut workspace,
                            )?,
                            HeadValue::FloatHistogram(h) => length.append(
                                h.as_ref(),
                                sample.timestamp,
                                sample.start_timestamp,
                                case.st,
                                &mut workspace,
                            )?,
                            _ => panic!("histogram expected"),
                        }
                    }
                    actual.push(Chunk {
                        min: series.samples[range.start].timestamp,
                        max: series.samples[range.end - 1].timestamp,
                        count: range.len(),
                        bytes: length.len(),
                    });
                }
                assert_eq!(
                    actual, expected.chunks,
                    "{} st={} range={}",
                    expected.name, case.st, case.range
                );
            }
        }
        Ok(())
    }

    #[test]
    fn growing_histogram_obeys_query_cancellation_and_deadline() -> Result<()> {
        let h1 = Histogram {
            count: 1,
            sum: 1.0,
            positive_spans: vec![Span {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![1],
            ..Default::default()
        };
        let h2 = Histogram {
            count: 2,
            sum: 2.0,
            positive_spans: vec![Span {
                offset: 0,
                length: 2,
            }],
            positive_buckets: vec![1, 1],
            ..Default::default()
        };
        let token = crate::CancellationToken::new();
        let context = crate::control::QueryContext::new(crate::QueryOptions {
            cancellation: token.clone(),
            ..Default::default()
        });
        let mut growing = GrowingHistogram::new(false, &h1, Some(&context))?;
        let mut completed = None;
        growing.append(
            crate::Sample {
                timestamp: 1,
                start_timestamp: None,
                value: h1.clone(),
            },
            &mut completed,
        )?;
        token.cancel();
        assert!(matches!(
            growing
                .append(
                    crate::Sample {
                        timestamp: 2,
                        start_timestamp: None,
                        value: h2.clone(),
                    },
                    &mut completed,
                )
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::Cancelled)
        ));

        let expired = crate::control::QueryContext::new(crate::QueryOptions {
            deadline: Some(std::time::Instant::now() - std::time::Duration::from_secs(1)),
            ..Default::default()
        });
        assert!(matches!(
            GrowingHistogram::new(false, &h1, Some(&expired))
                .as_ref()
                .map_err(|e| e.kind()),
            Err(ErrorKind::DeadlineExceeded)
        ));
        Ok(())
    }
}
