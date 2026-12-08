//! Project reserved histogram resolutions to the supported query schema.
use crate::ErrorKind;
use crate::{FloatHistogram, Histogram, Result, Span};

pub(crate) fn known_schema(schema: i32) -> bool {
    (-9..=52).contains(&schema) || schema == -53
}

pub(crate) fn histogram(value: &mut Histogram) -> Result<()> {
    if (9..=52).contains(&value.schema) {
        reduce(
            &mut value.positive_spans,
            &mut value.positive_buckets,
            value.schema,
        )?;
        reduce(
            &mut value.negative_spans,
            &mut value.negative_buckets,
            value.schema,
        )?;
        value.schema = 8;
    }
    Ok(())
}

pub(crate) fn float_histogram(value: &mut FloatHistogram) -> Result<()> {
    if (9..=52).contains(&value.schema) {
        reduce(
            &mut value.positive_spans,
            &mut value.positive_buckets,
            value.schema,
        )?;
        reduce(
            &mut value.negative_spans,
            &mut value.negative_buckets,
            value.schema,
        )?;
        value.schema = 8;
    }
    Ok(())
}

pub(crate) fn absolute_float_buckets(deltas: &[i64]) -> Vec<f64> {
    let mut count = 0i64;
    deltas
        .iter()
        .map(|delta| {
            count = count.wrapping_add(*delta);
            count as f64
        })
        .collect()
}

// Like `absolute_float_buckets`, reusing the output's allocation.
pub(crate) fn absolute_float_buckets_into(deltas: &[i64], into: &mut Vec<f64>) {
    let mut count = 0i64;
    into.clear();
    into.extend(deltas.iter().map(|delta| {
        count = count.wrapping_add(*delta);
        count as f64
    }));
}

// Like `float_from_integer`, reusing the allocations of `into`.
pub(crate) fn float_from_integer_into(value: &Histogram, into: &mut FloatHistogram) {
    into.counter_reset_hint = value.counter_reset_hint;
    into.schema = value.schema;
    into.zero_threshold = value.zero_threshold;
    into.zero_count = value.zero_count as f64;
    into.count = value.count as f64;
    into.sum = value.sum;
    into.positive_spans.clone_from(&value.positive_spans);
    into.negative_spans.clone_from(&value.negative_spans);
    absolute_float_buckets_into(&value.positive_buckets, &mut into.positive_buckets);
    absolute_float_buckets_into(&value.negative_buckets, &mut into.negative_buckets);
    into.custom_values.clone_from(&value.custom_values);
}

pub(crate) fn float_from_integer(value: &Histogram) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: value.counter_reset_hint,
        schema: value.schema,
        zero_threshold: value.zero_threshold,
        zero_count: value.zero_count as f64,
        count: value.count as f64,
        sum: value.sum,
        positive_spans: value.positive_spans.clone(),
        negative_spans: value.negative_spans.clone(),
        positive_buckets: absolute_float_buckets(&value.positive_buckets),
        negative_buckets: absolute_float_buckets(&value.negative_buckets),
        custom_values: value.custom_values.clone(),
    }
}

#[derive(Clone, Debug)]
pub(crate) enum ChunkProjection {
    Valid {
        positive: SideProjection,
        negative: SideProjection,
    },
    Invalid(&'static str),
}

impl ChunkProjection {
    /// Precomputes schema `9..=52` reduction for a fixed chunk layout.
    ///
    /// Returns `Ok(None)` for schemas that do not need projection. Validation
    /// failures (such as a negative span gap) are captured in
    /// [`Self::Invalid`] so stale samples and skipped advances keep Go's error
    /// timing.
    pub(crate) fn build(schema: i32, positive: &[Span], negative: &[Span]) -> Result<Option<Self>> {
        if !(9..=52).contains(&schema) {
            return Ok(None);
        }
        let positive = match SideProjection::build(positive, schema)? {
            Ok(side) => side,
            Err(message) => return Ok(Some(Self::Invalid(message))),
        };
        let negative = match SideProjection::build(negative, schema)? {
            Ok(side) => side,
            Err(message) => return Ok(Some(Self::Invalid(message))),
        };
        Ok(Some(Self::Valid { positive, negative }))
    }

    #[inline]
    pub(crate) fn sides(&self) -> Result<(&SideProjection, &SideProjection)> {
        match self {
            Self::Valid { positive, negative } => Ok((positive, negative)),
            Self::Invalid(message) => Err(ErrorKind::InvalidData(message).into()),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BucketStep {
    New,
    Merge,
    Drop,
}

#[derive(Clone, Debug)]
enum BucketPlan {
    /// Common case without int32 wraparound: each entry is the number of
    /// consecutive input buckets merged into one output bucket (`>= 1`).
    Groups(Vec<u32>),
    /// Wraparound case where some input buckets are dropped.
    Steps(Vec<BucketStep>),
}

#[derive(Clone, Debug)]
pub(crate) struct SideProjection {
    pub(crate) spans: Vec<Span>,
    output_len: usize,
    input_len: usize,
    plan: BucketPlan,
}

impl SideProjection {
    fn build(spans: &[Span], schema: i32) -> Result<std::result::Result<Self, &'static str>> {
        let mut count = 0usize;
        for (index, span) in spans.iter().enumerate() {
            if index > 0 && span.offset < 0 {
                return Ok(Err("negative histogram span gap"));
            }
            match count.checked_add(span.length as usize) {
                Some(total) => count = total,
                None => return Ok(Err("histogram bucket count overflow")),
            }
        }
        let mut reduced_spans = Vec::new();
        let mut groups: Vec<u32> = Vec::new();
        let mut steps: Option<Vec<BucketStep>> = None;
        let mut output_len = 0usize;
        let mut index = 0i32;
        let mut last_index = 0i32;
        // Go sign-extends shifts of 32 or more on an int32; Rust masks the shift.
        let shift = (schema - 8).min(31) as u32;
        for &span in spans {
            index = index.wrapping_add(span.offset);
            for _ in 0..span.length {
                let target = (index.wrapping_sub(1) >> shift).wrapping_add(1);
                if reduced_spans.is_empty() {
                    reduced_spans
                        .try_reserve(1)
                        .map_err(|_| ErrorKind::AllocationFailed)?;
                    reduced_spans.push(Span {
                        offset: target,
                        length: 1,
                    });
                    groups
                        .try_reserve(1)
                        .map_err(|_| ErrorKind::AllocationFailed)?;
                    groups.push(1);
                    output_len = 1;
                    last_index = target;
                } else if target == last_index {
                    if let Some(steps) = &mut steps {
                        steps
                            .try_reserve(1)
                            .map_err(|_| ErrorKind::AllocationFailed)?;
                        steps.push(BucketStep::Merge);
                    } else {
                        *groups.last_mut().expect("non-empty groups") += 1;
                    }
                } else if target >= last_index.wrapping_add(1) {
                    if target == last_index.wrapping_add(1) {
                        let last = reduced_spans.last_mut().expect("non-empty spans");
                        last.length = last.length.wrapping_add(1);
                    } else {
                        reduced_spans
                            .try_reserve(1)
                            .map_err(|_| ErrorKind::AllocationFailed)?;
                        reduced_spans.push(Span {
                            offset: target.wrapping_sub(last_index).wrapping_sub(1),
                            length: 1,
                        });
                    }
                    last_index = target;
                    output_len += 1;
                    if let Some(steps) = &mut steps {
                        steps
                            .try_reserve(1)
                            .map_err(|_| ErrorKind::AllocationFailed)?;
                        steps.push(BucketStep::New);
                    } else {
                        groups
                            .try_reserve(1)
                            .map_err(|_| ErrorKind::AllocationFailed)?;
                        groups.push(1);
                    }
                } else {
                    // Wraparound dropped bucket: switch to explicit per-input steps.
                    let step_vec = match &mut steps {
                        Some(step_vec) => step_vec,
                        None => {
                            let mut expanded = Vec::new();
                            expanded
                                .try_reserve_exact(count)
                                .map_err(|_| ErrorKind::AllocationFailed)?;
                            for group in groups.drain(..) {
                                expanded.push(BucketStep::New);
                                expanded.resize(
                                    expanded.len() + (group as usize - 1),
                                    BucketStep::Merge,
                                );
                            }
                            steps.insert(expanded)
                        }
                    };
                    step_vec
                        .try_reserve(1)
                        .map_err(|_| ErrorKind::AllocationFailed)?;
                    step_vec.push(BucketStep::Drop);
                }
                index = index.wrapping_add(1);
            }
        }
        let plan = match steps {
            Some(steps) => BucketPlan::Steps(steps),
            None => BucketPlan::Groups(groups),
        };
        Ok(Ok(Self {
            spans: reduced_spans,
            output_len,
            input_len: count,
            plan,
        }))
    }

    /// Reduces delta-encoded integer buckets into `out`, reusing its capacity.
    pub(crate) fn apply_deltas(&self, buckets: &[i64], out: &mut Vec<i64>) {
        debug_assert_eq!(buckets.len(), self.input_len);
        out.clear();
        out.reserve(self.output_len);
        let mut last_count = 0i64;
        let mut last_total = 0i64;
        match &self.plan {
            BucketPlan::Groups(groups) => {
                let mut pos = 0usize;
                for &group in groups {
                    let len = group as usize;
                    let slice = &buckets[pos..pos + len];
                    pos += len;
                    last_count = last_count.wrapping_add(slice[0]);
                    let mut acc = last_count.wrapping_sub(last_total);
                    last_total = last_count;
                    for &delta in &slice[1..] {
                        last_count = last_count.wrapping_add(delta);
                        acc = acc.wrapping_add(last_count);
                        last_total = last_total.wrapping_add(last_count);
                    }
                    out.push(acc);
                }
            }
            BucketPlan::Steps(steps) => {
                for (&step, &delta) in steps.iter().zip(buckets) {
                    match step {
                        BucketStep::New => {
                            last_count = last_count.wrapping_add(delta);
                            out.push(last_count.wrapping_sub(last_total));
                            last_total = last_count;
                        }
                        BucketStep::Merge => {
                            last_count = last_count.wrapping_add(delta);
                            let last = out.last_mut().expect("merge follows new");
                            *last = last.wrapping_add(last_count);
                            last_total = last_total.wrapping_add(last_count);
                        }
                        BucketStep::Drop => {}
                    }
                }
            }
        }
    }

    /// Converts delta-encoded integer buckets to absolute floats and reduces
    /// them into `out` in a single pass, reusing `out`'s capacity.
    pub(crate) fn apply_deltas_as_floats(&self, buckets: &[i64], out: &mut Vec<f64>) {
        debug_assert_eq!(buckets.len(), self.input_len);
        out.clear();
        out.reserve(self.output_len);
        let mut running = 0i64;
        match &self.plan {
            BucketPlan::Groups(groups) => {
                let mut pos = 0usize;
                for &group in groups {
                    let len = group as usize;
                    let slice = &buckets[pos..pos + len];
                    pos += len;
                    running = running.wrapping_add(slice[0]);
                    let mut acc = running as f64;
                    for &delta in &slice[1..] {
                        running = running.wrapping_add(delta);
                        acc += running as f64;
                    }
                    out.push(acc);
                }
            }
            BucketPlan::Steps(steps) => {
                for (&step, &delta) in steps.iter().zip(buckets) {
                    running = running.wrapping_add(delta);
                    let value = running as f64;
                    match step {
                        BucketStep::New => out.push(value),
                        BucketStep::Merge => {
                            *out.last_mut().expect("merge follows new") += value;
                        }
                        BucketStep::Drop => {}
                    }
                }
            }
        }
    }

    /// Reduces absolute floating-point buckets into `out`, reusing its capacity.
    pub(crate) fn apply_floats(&self, buckets: &[f64], out: &mut Vec<f64>) {
        debug_assert_eq!(buckets.len(), self.input_len);
        out.clear();
        out.reserve(self.output_len);
        match &self.plan {
            BucketPlan::Groups(groups) => {
                let mut pos = 0usize;
                for &group in groups {
                    let len = group as usize;
                    let slice = &buckets[pos..pos + len];
                    pos += len;
                    let mut acc = slice[0];
                    for &value in &slice[1..] {
                        acc = add_float_bucket(acc, value);
                    }
                    out.push(acc);
                }
            }
            BucketPlan::Steps(steps) => {
                for (&step, &value) in steps.iter().zip(buckets) {
                    match step {
                        BucketStep::New => out.push(value),
                        BucketStep::Merge => {
                            let last = out.last_mut().expect("merge follows new");
                            *last = add_float_bucket(*last, value);
                        }
                        BucketStep::Drop => {}
                    }
                }
            }
        }
    }
}

/// Adds two float bucket populations while matching pinned Go's left-to-right
/// amd64 `ADDSD` NaN propagation (retaining the first NaN's payload and
/// quietening signaling NaNs regardless of build optimization level).
#[inline]
fn add_float_bucket(a: f64, b: f64) -> f64 {
    if a.is_nan() {
        f64::from_bits(a.to_bits() | 0x0008_0000_0000_0000)
    } else {
        a + b
    }
}

trait Bucket: Copy + Default {
    const DELTA: bool;
    fn add(self, other: Self) -> Self;
    fn sub(self, other: Self) -> Self;
}
impl Bucket for i64 {
    const DELTA: bool = true;
    fn add(self, other: Self) -> Self {
        self.wrapping_add(other)
    }
    fn sub(self, other: Self) -> Self {
        self.wrapping_sub(other)
    }
}
impl Bucket for f64 {
    const DELTA: bool = false;
    fn add(self, other: Self) -> Self {
        add_float_bucket(self, other)
    }
    fn sub(self, other: Self) -> Self {
        self - other
    }
}

// The output never overtakes unread input, so both vectors can be compacted
// in place without allocating temporary spans or buckets.
fn reduce<B: Bucket>(spans: &mut Vec<Span>, buckets: &mut Vec<B>, schema: i32) -> Result<()> {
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
    // Like Go's reduceResolution, a target index below the last one (only
    // possible after int32 index wraparound) has no branch: the bucket is
    // dropped. With delta buckets its delta is not accumulated either, so the
    // integer path also shifts later counts. Matching Go keeps query output
    // identical; see issue #38.
    let mut input = 0;
    let mut span_count = 0;
    let mut output = 0;
    let mut index = 0i32;
    let mut last_index = 0i32;
    let mut last_count = B::default();
    let mut last_total = B::default();
    // Go sign-extends shifts of 32 or more on an int32; Rust masks the shift.
    let shift = (schema - 8).min(31) as u32;
    for n in 0..spans.len() {
        let span = spans[n];
        index = index.wrapping_add(span.offset);
        for _ in 0..span.length {
            let target = (index.wrapping_sub(1) >> shift).wrapping_add(1);
            let value = buckets[input];
            if span_count == 0 {
                spans[0] = Span {
                    offset: target,
                    length: 1,
                };
                buckets[0] = value;
                span_count = 1;
                output = 1;
                last_index = target;
                last_count = value;
                last_total = value;
            } else if target == last_index {
                if B::DELTA {
                    last_count = last_count.add(value);
                    buckets[output - 1] = buckets[output - 1].add(last_count);
                    last_total = last_total.add(last_count);
                } else {
                    buckets[output - 1] = buckets[output - 1].add(value);
                }
            } else if target >= last_index.wrapping_add(1) {
                if target == last_index.wrapping_add(1) {
                    spans[span_count - 1].length = spans[span_count - 1].length.wrapping_add(1);
                } else {
                    spans[span_count] = Span {
                        offset: target.wrapping_sub(last_index).wrapping_sub(1),
                        length: 1,
                    };
                    span_count += 1;
                }
                last_index = target;
                buckets[output] = if B::DELTA {
                    last_count = last_count.add(value);
                    let delta = last_count.sub(last_total);
                    last_total = last_count;
                    delta
                } else {
                    value
                };
                output += 1;
            }
            index = index.wrapping_add(1);
            input += 1;
        }
    }
    spans.truncate(span_count);
    buckets.truncate(output);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn float_from_integer_into_matches_float_from_integer_and_reuses_storage() {
        let value = Histogram {
            counter_reset_hint: crate::CounterResetHint::NotReset,
            schema: 3,
            zero_threshold: 0.001,
            zero_count: 7,
            count: u64::MAX,
            sum: -12.5,
            positive_spans: vec![
                Span {
                    offset: -2,
                    length: 2,
                },
                Span {
                    offset: 3,
                    length: 1,
                },
            ],
            negative_spans: vec![Span {
                offset: 1,
                length: 2,
            }],
            positive_buckets: vec![5, -2, i64::MAX],
            negative_buckets: vec![1, 3],
            custom_values: vec![1.0, 2.5],
        };
        // A previous, larger sample leaves stale values and spare capacity.
        let mut into = FloatHistogram {
            counter_reset_hint: crate::CounterResetHint::Gauge,
            schema: -53,
            zero_threshold: 9.0,
            zero_count: 9.0,
            count: 9.0,
            sum: 9.0,
            positive_spans: vec![
                Span {
                    offset: 0,
                    length: 0,
                };
                8
            ],
            negative_spans: vec![
                Span {
                    offset: 0,
                    length: 0,
                };
                8
            ],
            positive_buckets: vec![9.0; 8],
            negative_buckets: vec![9.0; 8],
            custom_values: vec![9.0; 8],
        };
        let pointers = (
            into.positive_spans.as_ptr(),
            into.negative_spans.as_ptr(),
            into.positive_buckets.as_ptr(),
            into.negative_buckets.as_ptr(),
            into.custom_values.as_ptr(),
        );
        float_from_integer_into(&value, &mut into);
        assert_eq!(into, float_from_integer(&value));
        assert_eq!(
            (
                into.positive_spans.as_ptr(),
                into.negative_spans.as_ptr(),
                into.positive_buckets.as_ptr(),
                into.negative_buckets.as_ptr(),
                into.custom_values.as_ptr(),
            ),
            pointers
        );
        // An empty histogram clears every vector.
        float_from_integer_into(&Histogram::default(), &mut into);
        assert_eq!(into, float_from_integer(&Histogram::default()));
    }

    #[test]
    fn projection_reuses_storage_and_preserves_unrelated_fields() -> Result<()> {
        let mut h = Histogram {
            schema: 9,
            count: u64::MAX,
            zero_count: 42,
            sum: f64::from_bits(0x7ff8000000001234),
            positive_spans: vec![Span {
                offset: 0,
                length: 5,
            }],
            positive_buckets: vec![1, 1, 1, 1, 1],
            ..Default::default()
        };
        let pointers = (h.positive_spans.as_ptr(), h.positive_buckets.as_ptr());
        let capacities = (h.positive_spans.capacity(), h.positive_buckets.capacity());
        histogram(&mut h)?;
        assert_eq!(h.schema, 8);
        assert_eq!(
            h.positive_spans,
            [Span {
                offset: 0,
                length: 3
            }]
        );
        assert_eq!(h.positive_buckets, [1, 4, 4]);
        assert_eq!(
            (h.positive_spans.as_ptr(), h.positive_buckets.as_ptr()),
            pointers
        );
        assert_eq!(
            (h.positive_spans.capacity(), h.positive_buckets.capacity()),
            capacities
        );
        assert_eq!(h.count, u64::MAX);
        assert_eq!(h.zero_count, 42);
        assert_eq!(h.sum.to_bits(), 0x7ff8000000001234);
        Ok(())
    }

    // Expected values come from Go reduceResolution at
    // bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
    #[test]
    fn wrapped_indices_drop_buckets_like_go() -> Result<()> {
        let wrap = vec![Span {
            offset: i32::MAX - 2,
            length: 6,
        }];
        // Origin indices MAX-2..=MIN+2; the last two map below the previous
        // target and are dropped.
        let mut h = Histogram {
            schema: 9,
            positive_spans: wrap.clone(),
            positive_buckets: vec![1; 6],
            ..Default::default()
        };
        histogram(&mut h)?;
        let kept = [Span {
            offset: (1 << 30) - 1,
            length: 2,
        }];
        assert_eq!(h.positive_spans, kept);
        assert_eq!(h.positive_buckets, [3, 4]);
        let mut f = FloatHistogram {
            schema: 9,
            positive_spans: wrap,
            positive_buckets: vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
            ..Default::default()
        };
        float_histogram(&mut f)?;
        assert_eq!(f.positive_spans, kept);
        assert_eq!(f.positive_buckets, [3.0, 7.0]);

        // A dropped bucket followed by a kept one: Go's delta path does not
        // accumulate the dropped delta, so integer and float results differ.
        let spans = vec![
            Span {
                offset: i32::MAX - 1,
                length: 2,
            },
            Span {
                offset: 1,
                length: 1,
            },
            Span {
                offset: i32::MAX,
                length: 1,
            },
            Span {
                offset: 1_073_741_830,
                length: 1,
            },
        ];
        let one = [Span {
            offset: 1,
            length: 1,
        }];
        let mut h = Histogram {
            schema: 52,
            positive_spans: spans.clone(),
            positive_buckets: vec![1, 2, 3, 4, 5],
            ..Default::default()
        };
        histogram(&mut h)?;
        assert_eq!(h.positive_spans, one);
        assert_eq!(h.positive_buckets, [23]);
        let mut f = FloatHistogram {
            schema: 52,
            positive_spans: spans,
            positive_buckets: vec![1.0, 3.0, 6.0, 10.0, 15.0],
            ..Default::default()
        };
        float_histogram(&mut f)?;
        assert_eq!(f.positive_spans, one);
        assert_eq!(f.positive_buckets, [29.0]);
        Ok(())
    }

    #[test]
    fn inconsistent_large_spans_fail_without_expansion() {
        let mut h = FloatHistogram {
            schema: 52,
            positive_spans: vec![Span {
                offset: 0,
                length: u32::MAX,
            }],
            positive_buckets: vec![1.0],
            ..Default::default()
        };
        let pointer = h.positive_buckets.as_ptr();
        assert!(matches!(
            (float_histogram(&mut h)).as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData(_))
        ));
        assert_eq!(h.positive_buckets.as_ptr(), pointer);
        assert_eq!(h.positive_buckets.len(), 1);
    }

    #[test]
    fn chunk_projection_matches_in_place_reduce_across_schemas_and_wraparound() -> Result<()> {
        let span_cases = [
            vec![],
            vec![
                Span {
                    offset: -3,
                    length: 0,
                },
                Span {
                    offset: 2,
                    length: 5,
                },
                Span {
                    offset: 4,
                    length: 3,
                },
            ],
            // Wraparound with dropped buckets followed by a merged bucket.
            vec![
                Span {
                    offset: i32::MAX - 1,
                    length: 2,
                },
                Span {
                    offset: 1,
                    length: 1,
                },
                Span {
                    offset: i32::MAX,
                    length: 1,
                },
                Span {
                    offset: 1_073_741_830,
                    length: 1,
                },
            ],
        ];
        for schema in [9, 10, 12, 39, 40, 52] {
            for spans in &span_cases {
                let count: usize = spans.iter().map(|s| s.length as usize).sum();
                let projection = ChunkProjection::build(schema, spans, spans)?.unwrap();
                let (pos, _) = projection.sides()?;

                let mut int_out = Vec::with_capacity(16);
                let mut float_out = Vec::with_capacity(16);
                let mut int_as_float_out = Vec::with_capacity(16);
                let ptrs = (
                    int_out.as_ptr(),
                    float_out.as_ptr(),
                    int_as_float_out.as_ptr(),
                );

                for sample_idx in 0..4i64 {
                    let deltas: Vec<i64> = (0..count as i64)
                        .map(|i| (i + 1) * (sample_idx + 1) - (i % 2))
                        .collect();
                    let floats: Vec<f64> = (0..count)
                        .map(|i| (i + 1) as f64 * 0.5 + sample_idx as f64)
                        .collect();

                    let mut expected_int = Histogram {
                        schema,
                        positive_spans: spans.clone(),
                        positive_buckets: deltas.clone(),
                        ..Default::default()
                    };
                    histogram(&mut expected_int)?;
                    pos.apply_deltas(&deltas, &mut int_out);
                    assert_eq!(pos.spans, expected_int.positive_spans);
                    assert_eq!(int_out, expected_int.positive_buckets);

                    let mut expected_float = FloatHistogram {
                        schema,
                        positive_spans: spans.clone(),
                        positive_buckets: floats.clone(),
                        ..Default::default()
                    };
                    float_histogram(&mut expected_float)?;
                    pos.apply_floats(&floats, &mut float_out);
                    assert_eq!(float_out, expected_float.positive_buckets);

                    let mut expected_int_as_float = FloatHistogram {
                        schema,
                        positive_spans: spans.clone(),
                        positive_buckets: absolute_float_buckets(&deltas),
                        ..Default::default()
                    };
                    float_histogram(&mut expected_int_as_float)?;
                    pos.apply_deltas_as_floats(&deltas, &mut int_as_float_out);
                    assert_eq!(int_as_float_out, expected_int_as_float.positive_buckets);
                }
                assert_eq!(
                    (
                        int_out.as_ptr(),
                        float_out.as_ptr(),
                        int_as_float_out.as_ptr()
                    ),
                    ptrs
                );
            }
        }
        // Negative span gap is deferred to `sides()` rather than failing build().
        let bad = [
            Span {
                offset: 0,
                length: 1,
            },
            Span {
                offset: -1,
                length: 1,
            },
        ];
        let invalid = ChunkProjection::build(9, &bad, &[])?.unwrap();
        assert!(matches!(
            invalid.sides().as_ref().map_err(|e| e.kind()),
            Err(ErrorKind::InvalidData(_))
        ));
        assert!(ChunkProjection::build(8, &bad, &[])?.is_none());
        Ok(())
    }

    #[test]
    fn float_projection_preserves_first_nan_payload_like_go() -> Result<()> {
        let cases = [
            (
                0x7ff8_0000_0000_0001u64,
                0x7ff8_0000_0000_0002u64,
                0x7ff8_0000_0000_0001u64,
            ),
            (
                0x7ff8_0000_0000_0002u64,
                0x7ff8_0000_0000_0001u64,
                0x7ff8_0000_0000_0002u64,
            ),
            (
                0xfff0_0000_0000_0100u64,
                0x7ff8_0000_0000_0001u64,
                0xfff8_0000_0000_0100u64,
            ),
            (
                0x7ff0_0000_0000_0800u64,
                0x7ff8_0000_0000_0002u64,
                0x7ff8_0000_0000_0800u64,
            ),
        ];
        // Normal grouping (offset 1, length 2 merges into target bucket 1) and
        // wraparound stepping (offset i32::MAX - 1, length 4 merges first two
        // and drops the wrapped two).
        let span_cases = [
            (
                vec![Span {
                    offset: 1,
                    length: 2,
                }],
                false,
            ),
            (
                vec![Span {
                    offset: i32::MAX - 2,
                    length: 5,
                }],
                true,
            ),
        ];
        for (spans, wrapped) in span_cases {
            let projection = ChunkProjection::build(9, &spans, &[])?.unwrap();
            let (side, _) = projection.sides()?;
            assert_eq!(matches!(side.plan, BucketPlan::Steps(_)), wrapped);
            for (a, b, expected) in cases {
                let buckets = if wrapped {
                    vec![f64::from_bits(a), f64::from_bits(b), 1.0, 2.0, 3.0]
                } else {
                    vec![f64::from_bits(a), f64::from_bits(b)]
                };
                let mut in_place = FloatHistogram {
                    schema: 9,
                    positive_spans: spans.clone(),
                    positive_buckets: buckets.clone(),
                    ..Default::default()
                };
                float_histogram(&mut in_place)?;
                assert_eq!(in_place.positive_buckets[0].to_bits(), expected);

                let mut projected = Vec::new();
                side.apply_floats(&buckets, &mut projected);
                assert_eq!(projected[0].to_bits(), expected);
            }
        }
        Ok(())
    }

    #[test]
    fn skipped_wal_schemas_are_counted_before_replay() -> Result<()> {
        let f: serde_json::Value = serde_json::from_str(&crate::test_zst::text(include_bytes!(
            "../../../testdata/tsdb/histogram-projection/expected.json.zst"
        )))?;
        let mut count = 0;
        for record in f["records"].as_array().unwrap() {
            if !record["name"].as_str().unwrap().starts_with("unknown_") {
                continue;
            }
            let bytes = record["hex"]
                .as_str()
                .unwrap()
                .as_bytes()
                .as_chunks::<2>()
                .0
                .iter()
                .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
                .collect::<Vec<_>>();
            let mut skipped = 0;
            let decoded =
                crate::wal_record::decode_record_counting_unknown_schemas(&bytes, &mut skipped)?;
            assert_eq!(skipped, 3);
            let crate::WalRecord::Samples(samples) = decoded else {
                panic!("samples expected")
            };
            assert_eq!(samples.len(), 3);
            count += 1;
        }
        assert_eq!(count, 4);
        Ok(())
    }
}
