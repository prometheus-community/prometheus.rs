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

//! WAL-less ingester for Distributed Prometheus.rs (`prom-ingester`).
//!
//! [`Ingester`] decodes Remote Write 2.0 requests straight into `chunk_hot_variant_v1` Arrow
//! batches, or takes such batches as they are from `prom-router` over Arrow Flight (see
//! [`flight`]), commits them to one in-memory [`MemTable`](prometheus_storage::MemTable) per tenant,
//! and on a timer cuts the committed samples into immutable local `.vortex` parts with an atomic
//! write, `fsync`, and rename. The parts are the only durable copy of the data; there is no
//! separate write-ahead log. After a crash, [`Ingester::open`] finds the parts left on disk.
//!
//! Samples that are acknowledged but not yet cut live only in memory, so a crash loses them. While
//! cuts keep up, that is at most one part interval. When they fail or fall behind, a tenant's
//! writes are rejected with 503 and `/-/ready` fails once its samples have waited
//! [`IngesterConfig::unflushed_age_limit`], so that the loss stays bounded.
//!
//! The ingester never serves queries. Uploading parts to object storage and registering them in
//! the catalog follow in later changes ([#23]); until then parts accumulate on local disk, and
//! writes are rejected with HTTP 429 once they reach [`IngesterConfig::max_local_bytes`].
//!
//! [#23]: https://github.com/prometheus-community/prometheus.rs/issues/23

mod admission;
mod config;
mod cut;
mod error;
pub mod flight;
pub mod http;
mod ingester;
mod parts;
mod tenant;

pub use config::{
    BUILD_BYTES_PER_SAMPLE, DECODER_RETAINED_BYTES, DEFAULT_BODY_TIMEOUT,
    DEFAULT_FLIGHT_MAX_BATCH_BYTES, DEFAULT_MAX_CONCURRENT_CUTS, DEFAULT_MAX_LOCAL_BYTES,
    DEFAULT_MAX_TENANTS, DEFAULT_MEMORY_BYTES, DEFAULT_PART_INTERVAL, DEFAULT_QUEUE_TIMEOUT,
    DEFAULT_TENANT_ID, FLIGHT_FRAME_OVERHEAD, IngesterConfig, MAX_TENANT_SERIES_BYTES,
};
pub use cut::run_ingester_cut;
pub use error::{Error, Result};
pub use ingester::{CutReport, Ingester};
pub use parts::{PART_EXTENSION, Part};
pub use tenant::{MAX_TENANT_ID_LEN, validate_tenant_id};
