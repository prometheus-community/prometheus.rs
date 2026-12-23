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

use crate::{ChunkBatchBuilder, Error, Sample};

/// Takes decoded series and their samples, one series at a time.
///
/// Decoders write to a sink instead of building a [`PromBatch`](crate::PromBatch), so that a
/// consumer such as an in-memory table can take samples without the batch in between.
/// [`ChunkBatchBuilder`] is a sink too, for callers that do want the batch.
pub trait SeriesSink {
    /// Error returned by the sink.
    type Error;

    /// Called once before the first [`write_series`](Self::write_series) with the number of
    /// samples that follow, so that a sink can reject them all before taking any.
    fn reserve(&mut self, samples: usize) -> Result<(), Self::Error> {
        let _ = samples;
        Ok(())
    }

    /// Takes one series and its samples.
    ///
    /// `name` is not empty, and `labels` does not contain `__name__`. Label keys are unique and
    /// their values are not empty, but the labels may come in any order. `samples` is not empty.
    ///
    /// The same label set can come more than once, for example from repeated entries of a Remote
    /// Write request. Then its later samples win on equal timestamps.
    fn write_series(
        &mut self,
        name: &str,
        labels: &[(&str, &str)],
        samples: &[Sample],
    ) -> Result<(), Self::Error>;
}

impl SeriesSink for ChunkBatchBuilder {
    type Error = Error;

    fn write_series(
        &mut self,
        name: &str,
        labels: &[(&str, &str)],
        samples: &[Sample],
    ) -> Result<(), Error> {
        self.push_series(name, labels.iter().copied(), samples.iter().copied())
    }
}
