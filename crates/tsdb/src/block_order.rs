// Copyright 2022 The Go Authors. All rights reserved.
// Use of this source code is governed by the BSD-style license in LICENSE-Go.

//! Preserve Go 1.26's observable ordering of blocks with equal minimum times.
//!
//! Adapted from Go's slices/zsortanyfunc.go. Standard Rust sorts need not choose
//! the same permutation of equal keys, which changes duplicate query values.
//! This compatibility sort is limited to block discovery, outside query loops.

pub(crate) fn sort<T, K: Ord>(data: &mut [T], key: impl Fn(&T) -> K) {
    let len = data.len();
    let limit = usize::BITS - len.leading_zeros();
    Sorter { data, key }.partition_sort(0, len, limit);
}

struct Sorter<'a, T, F> {
    data: &'a mut [T],
    key: F,
}
#[derive(PartialEq)]
enum Hint {
    Unknown,
    Increasing,
    Decreasing,
}

impl<T, K: Ord, F: Fn(&T) -> K> Sorter<'_, T, F> {
    fn less(&self, a: usize, b: usize) -> bool {
        (self.key)(&self.data[a]) < (self.key)(&self.data[b])
    }
    fn insertion_sort(&mut self, a: usize, b: usize) {
        for i in a + 1..b {
            let mut j = i;
            while j > a && self.less(j, j - 1) {
                self.data.swap(j, j - 1);
                j -= 1;
            }
        }
    }
    fn sift_down(&mut self, mut root: usize, hi: usize, first: usize) {
        loop {
            let mut child = root * 2 + 1;
            if child >= hi {
                break;
            }
            if child + 1 < hi && self.less(first + child, first + child + 1) {
                child += 1;
            }
            if !self.less(first + root, first + child) {
                break;
            }
            self.data.swap(first + root, first + child);
            root = child;
        }
    }
    fn heap_sort(&mut self, a: usize, b: usize) {
        let hi = b - a;
        for i in (0..=(hi - 1) / 2).rev() {
            self.sift_down(i, hi, a);
        }
        for i in (0..hi).rev() {
            self.data.swap(a, a + i);
            self.sift_down(0, i, a);
        }
    }
    fn partition_sort(&mut self, mut a: usize, mut b: usize, mut limit: u32) {
        let mut balanced = true;
        let mut partitioned = true;
        loop {
            let len = b - a;
            if len <= 12 {
                self.insertion_sort(a, b);
                return;
            }
            if limit == 0 {
                self.heap_sort(a, b);
                return;
            }
            if !balanced {
                self.break_patterns(a, b);
                limit -= 1;
            }
            let (mut pivot, mut hint) = self.choose_pivot(a, b);
            if hint == Hint::Decreasing {
                self.data[a..b].reverse();
                pivot = b - 1 - (pivot - a);
                hint = Hint::Increasing;
            }
            if balanced && partitioned && hint == Hint::Increasing && self.partial_insertion(a, b) {
                return;
            }
            if a > 0 && !self.less(a - 1, pivot) {
                a = self.partition_equal(a, b, pivot);
                continue;
            }
            let (mid, already_partitioned) = self.partition(a, b, pivot);
            partitioned = already_partitioned;
            let left = mid - a;
            let right = b - mid;
            if left < right {
                balanced = left >= len / 8;
                self.partition_sort(a, mid, limit);
                a = mid + 1;
            } else {
                balanced = right >= len / 8;
                self.partition_sort(mid + 1, b, limit);
                b = mid;
            }
        }
    }
    fn partition(&mut self, a: usize, b: usize, pivot: usize) -> (usize, bool) {
        self.data.swap(a, pivot);
        let mut i = a + 1;
        let mut j = b - 1;
        while i <= j && self.less(i, a) {
            i += 1;
        }
        while i <= j && !self.less(j, a) {
            j -= 1;
        }
        if i > j {
            self.data.swap(j, a);
            return (j, true);
        }
        self.data.swap(i, j);
        i += 1;
        j -= 1;
        loop {
            while i <= j && self.less(i, a) {
                i += 1;
            }
            while i <= j && !self.less(j, a) {
                j -= 1;
            }
            if i > j {
                break;
            }
            self.data.swap(i, j);
            i += 1;
            j -= 1;
        }
        self.data.swap(j, a);
        (j, false)
    }
    fn partition_equal(&mut self, a: usize, b: usize, pivot: usize) -> usize {
        self.data.swap(a, pivot);
        let mut i = a + 1;
        let mut j = b - 1;
        loop {
            while i <= j && !self.less(a, i) {
                i += 1;
            }
            while i <= j && self.less(a, j) {
                j -= 1;
            }
            if i > j {
                break;
            }
            self.data.swap(i, j);
            i += 1;
            j -= 1;
        }
        i
    }
    fn partial_insertion(&mut self, a: usize, b: usize) -> bool {
        let mut i = a + 1;
        for _ in 0..5 {
            while i < b && !self.less(i, i - 1) {
                i += 1;
            }
            if i == b {
                return true;
            }
            if b - a < 50 {
                return false;
            }
            self.data.swap(i, i - 1);
            if i - a >= 2 {
                // Go permits shifting into the already ordered preceding range.
                for j in (1..i).rev() {
                    if !self.less(j, j - 1) {
                        break;
                    }
                    self.data.swap(j, j - 1);
                }
            }
            if b - i >= 2 {
                for j in i + 1..b {
                    if !self.less(j, j - 1) {
                        break;
                    }
                    self.data.swap(j, j - 1);
                }
            }
        }
        false
    }
    fn break_patterns(&mut self, a: usize, b: usize) {
        let len = b - a;
        if len < 8 {
            return;
        }
        let mut random = len as u64;
        let mask = (1usize << (usize::BITS - len.leading_zeros())) - 1;
        for index in a + (len / 4) * 2 - 1..=a + (len / 4) * 2 + 1 {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            let mut other = (random as usize) & mask;
            if other >= len {
                other -= len;
            }
            self.data.swap(index, a + other);
        }
    }
    fn order2(&self, a: usize, b: usize, swaps: &mut usize) -> (usize, usize) {
        if self.less(b, a) {
            *swaps += 1;
            (b, a)
        } else {
            (a, b)
        }
    }
    fn median(&self, a: usize, b: usize, c: usize, swaps: &mut usize) -> usize {
        let (a, b) = self.order2(a, b, swaps);
        let (b, _) = self.order2(b, c, swaps);
        self.order2(a, b, swaps).1
    }
    fn choose_pivot(&self, a: usize, b: usize) -> (usize, Hint) {
        let len = b - a;
        let mut swaps = 0;
        let mut i = a + len / 4;
        let mut j = a + len / 4 * 2;
        let mut k = a + len / 4 * 3;
        if len >= 8 {
            if len >= 50 {
                i = self.median(i - 1, i, i + 1, &mut swaps);
                j = self.median(j - 1, j, j + 1, &mut swaps);
                k = self.median(k - 1, k, k + 1, &mut swaps);
            }
            j = self.median(i, j, k, &mut swaps);
        }
        let hint = match swaps {
            0 => Hint::Increasing,
            12 => Hint::Decreasing,
            _ => Hint::Unknown,
        };
        (j, hint)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(serde::Deserialize)]
    struct Case {
        pattern: usize,
        minima: Vec<i64>,
        order: Vec<usize>,
    }
    #[test]
    fn permutations_match_go_sort_including_equal_keys() {
        let decoder = ruzstd::decoding::StreamingDecoder::new(
            &include_bytes!("../../../testdata/tsdb/block-order/sort.json.zst")[..],
        )
        .unwrap();
        let cases: Vec<Case> = serde_json::from_reader(std::io::BufReader::new(decoder)).unwrap();
        assert_eq!(cases.len(), 290);
        for case in cases {
            let mut order: Vec<_> = (0..case.minima.len()).collect();
            sort(&mut order, |&i| case.minima[i]);
            assert_eq!(
                order,
                case.order,
                "length={} pattern={}",
                case.minima.len(),
                case.pattern
            );
        }
    }
}
