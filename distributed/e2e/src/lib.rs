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

//! End-to-end test harness for Distributed Prometheus.rs.
//!
//! Runs the `prometheus-distributed` roles in Docker containers with
//! [testcontainers](https://docs.rs/testcontainers), writes to them the way clients do, and reads
//! back what they stored:
//!
//! - [`image`] builds the `prometheus-distributed` image from this checkout, once per process.
//! - [`Cluster`] starts ingesters and a router on a network of their own.
//! - [`write`](mod@write) encodes Remote Write 2.0 requests and posts them; [`otap`] sends OTAP
//!   batches over Arrow Flight.
//! - [`Parts`] copies the `.vortex` parts an ingester cut out of its container and queries them
//!   with PromQL, since ingesters do not serve queries.
//!
//! ```no_run
//! use prometheus_e2e::write::{Series, WriteRequest};
//! use prometheus_e2e::{Cluster, Result};
//!
//! # async fn example() -> Result<()> {
//! let cluster = Cluster::builder().ingesters(2).start().await?;
//! let request = WriteRequest::new([Series::new("up", [("job", "api")]).sample(1_000, 1.0)]);
//! cluster.router().remote_write(&request).send().await?.expect_written(1)?;
//! let parts = cluster.wait_for_samples("anonymous", 1).await?;
//! assert_eq!(parts.raw_series().await?.len(), 1);
//! # Ok(())
//! # }
//! ```

mod cluster;
pub mod image;
pub mod otap;
mod parts;
pub mod wait;
pub mod write;

pub use cluster::{Cluster, ClusterBuilder, Ingester, Router};
pub use parts::Parts;

/// Error returned by the harness: Docker, HTTP, Flight, and query errors, or a failed
/// expectation.
pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// Result returned by the harness.
pub type Result<T, E = Error> = std::result::Result<T, E>;
