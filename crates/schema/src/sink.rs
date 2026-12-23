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

//! [`SeriesSink`]: where decoders write series and their samples.

/// Takes decoded series and samples, so that a decoder can write to an in-memory table without
/// building a [`PromBatch`](crate::PromBatch) in between.
///
/// It has the shape of `prometheus-storage`'s write API: a decoder registers each series once and
/// gets a reference back, then stages samples as columns of references, timestamps, and values.
pub trait SeriesSink {
    /// Cheap handle to a registered series.
    type SeriesRef: Copy;
    /// Error returned by the sink.
    type Error;

    /// Returns the reference for a series, adding it if necessary.
    ///
    /// `name` is not empty, and `labels` does not contain `__name__`. Labels may come in any order.
    fn register<'a>(
        &mut self,
        name: &str,
        labels: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self::SeriesRef, Self::Error>;

    /// Stages columns of samples, where `series[i]` has `values[i]` at `timestamps_ms[i]`.
    ///
    /// The columns have equal lengths. When a series has several samples with the same timestamp,
    /// the later one wins.
    fn append_columns(
        &mut self,
        series: &[Self::SeriesRef],
        timestamps_ms: &[i64],
        values: &[f64],
    ) -> Result<(), Self::Error>;
}
