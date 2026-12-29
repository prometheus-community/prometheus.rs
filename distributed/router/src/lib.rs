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

//! Stateless Rendezvous (HRW) sharding router for Distributed Prometheus.rs (`prom-router`).
//!
//! Normalizes incoming Remote Write 2.0 and OTAP payloads into canonical `chunk_hot_variant_v1`
//! Arrow batches, shards rows across `prom-ingester` peers by `(tenant_id, series_id)` (or by
//! configured labels such as `__name__`), and forwards shard batches concurrently over Arrow
//! Flight `do_put`.

mod discovery;
mod forward;
mod metrics;
mod server;
mod shard;

pub use discovery::{DiscoveryLookups, DnsDiscovery, PeerDiscovery, StaticDiscovery};
pub use forward::{
    DEFAULT_FORWARD_TIMEOUT, FlightForwarder, ForwardError, ShardForwarder,
    validate_ingester_endpoint,
};
pub use server::{
    DEFAULT_BODY_READ_TIMEOUT, HttpState, RouterOtapFlightService, http_router, otap_flight_service,
};
pub use shard::{
    Peer, RendezvousRouter, ShardByLabels, ShardKey, ShardRouter, SubShardRule,
    partition_batch_by_shard,
};

use std::sync::Arc;

use arrow_array::RecordBatch;
use futures_util::future::join_all;
use prometheus_ingest::IngestError;
use thiserror::Error;

use crate::metrics::{ForwardInFlight, Metrics};

/// Failure details for one target `prom-ingester` shard during fan-out.
#[derive(Debug)]
pub struct ShardFailure {
    /// Target peer identity.
    pub peer_id: String,
    /// Target peer Arrow Flight endpoint.
    pub endpoint: String,
    /// Underlying forwarding or ingester error.
    pub error: IngestError,
}

/// Errors returned while partitioning or forwarding an ingestion batch.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RouterError {
    /// Invalid router configuration (for example empty or duplicate `shard_by_labels`).
    #[error("invalid router config: {0}")]
    InvalidConfig(String),

    /// No healthy `prom-ingester` peers are currently available.
    #[error("no ingester peers available")]
    NoPeers,

    /// Incoming Arrow batch failed canonical `chunk_hot_variant_v1` validation.
    #[error("invalid batch: {0}")]
    InvalidBatch(String),

    /// Internal error while slicing, gathering, or compacting an already-validated batch.
    #[error("internal router error: {0}")]
    Internal(String),

    /// One or more target shards failed during concurrent fan-out.
    #[error("failed forwarding to {} shard(s) ({written_samples} samples written)", failures.len())]
    PartialFailure {
        /// Total samples acknowledged before reporting the failure (across succeeded shards and
        /// earlier split chunks of failed shards).
        written_samples: u64,
        /// Per-shard errors collected across failed targets.
        failures: Vec<ShardFailure>,
    },
}

fn is_internal_error(err: &IngestError) -> bool {
    matches!(
        err,
        IngestError::InvalidConfig(_) | IngestError::Internal(_)
    ) || matches!(
        err,
        IngestError::Schema(e) if !matches!(e, prometheus_schema::Error::InvalidData(_))
    )
}

impl RouterError {
    /// Maps this router error to an HTTP status code, prioritizing 503 unavailability over 429
    /// backpressure and generic errors so default Prometheus clients (which disable
    /// `retry_on_http_429`) retry batches affected by an unavailable shard.
    #[must_use]
    pub fn http_status_code(&self) -> u16 {
        match self {
            Self::InvalidConfig(_) | Self::Internal(_) => 500,
            Self::NoPeers => 503,
            Self::InvalidBatch(_) => 400,
            Self::PartialFailure { failures, .. } => {
                if failures
                    .iter()
                    .any(|f| matches!(f.error, IngestError::Unavailable(_)))
                {
                    return 503;
                }
                if failures
                    .iter()
                    .any(|f| matches!(f.error, IngestError::RateLimited(_)))
                {
                    return 429;
                }
                if failures.iter().any(|f| is_internal_error(&f.error)) {
                    return 500;
                }
                if failures
                    .iter()
                    .any(|f| matches!(f.error, IngestError::PayloadTooLarge { .. }))
                {
                    return 413;
                }
                failures.first().map_or(500, |f| f.error.http_status_code())
            }
        }
    }

    /// Converts this router error into an [`IngestError`] for Arrow Flight `do_put` status
    /// propagation.
    #[must_use]
    pub fn into_ingest_error(self) -> IngestError {
        match self {
            Self::InvalidConfig(msg) => IngestError::InvalidConfig(msg),
            Self::NoPeers => IngestError::Unavailable("no ingester peers available".to_owned()),
            Self::InvalidBatch(msg) => IngestError::InvalidRequest(msg),
            Self::Internal(msg) => IngestError::Internal(msg),
            Self::PartialFailure {
                written_samples,
                failures,
            } => {
                let summary = failures
                    .iter()
                    .map(|f| format!("{} ({}): {}", f.peer_id, f.endpoint, f.error))
                    .collect::<Vec<_>>()
                    .join("; ");
                let detail = format!("{summary} (partial written={written_samples})");
                if failures
                    .iter()
                    .any(|f| matches!(f.error, IngestError::Unavailable(_)))
                {
                    return IngestError::Unavailable(detail);
                }
                if failures
                    .iter()
                    .any(|f| matches!(f.error, IngestError::RateLimited(_)))
                {
                    return IngestError::RateLimited(detail);
                }
                if let Some(internal) = failures.iter().find(|f| is_internal_error(&f.error)) {
                    return match internal.error {
                        IngestError::Schema(_) => {
                            IngestError::Schema(prometheus_schema::Error::InvalidSchema(detail))
                        }
                        IngestError::Internal(_) => IngestError::Internal(detail),
                        _ => IngestError::InvalidConfig(detail),
                    };
                }
                if let Some(limit) = failures.iter().find_map(|f| match f.error {
                    IngestError::PayloadTooLarge { limit } => Some(limit),
                    _ => None,
                }) {
                    return IngestError::PayloadTooLarge { limit };
                }
                if failures.is_empty() {
                    return IngestError::Internal(detail);
                }
                IngestError::InvalidRequest(detail)
            }
        }
    }
}

/// Summary returned when every shard in a routed batch succeeded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteOutcome {
    /// Sum of acknowledged written samples across all target shards.
    pub written_samples: u64,
    /// Number of target ingester shards contacted for this request.
    pub shards_sent: usize,
}

/// Stateless sharding router partitioning canonical batches and forwarding them to `prom-ingester`
/// peers via Arrow Flight `do_put`.
pub struct Router {
    discovery: Arc<dyn PeerDiscovery>,
    shard_router: Arc<dyn ShardRouter>,
    forwarder: Arc<dyn ShardForwarder>,
    shard_by_labels: ShardByLabels,
    metrics: Metrics,
}

impl Router {
    /// Creates a [`Router`] using the default [`RendezvousRouter`], pooled [`FlightForwarder`],
    /// and default empty [`ShardByLabels`] (sharding by `(tenant_id, series_id)`, matching
    /// Prometheus `queue_config.shard_by_labels` in `prometheus/prometheus#20687`).
    #[must_use]
    pub fn new(discovery: Arc<dyn PeerDiscovery>) -> Self {
        Self::with_components(
            discovery,
            Arc::new(RendezvousRouter),
            Arc::new(FlightForwarder::default()),
            ShardByLabels::default(),
        )
    }

    /// Configures label-based sharding (for example `["job", "instance"]` or `["__name__"]`).
    #[must_use]
    pub fn with_shard_by_labels(mut self, shard_by_labels: ShardByLabels) -> Self {
        self.shard_by_labels = shard_by_labels;
        self
    }

    /// Creates a [`Router`] with custom [`ShardRouter`], [`ShardForwarder`], and
    /// [`ShardByLabels`] configuration.
    #[must_use]
    pub fn with_components(
        discovery: Arc<dyn PeerDiscovery>,
        shard_router: Arc<dyn ShardRouter>,
        forwarder: Arc<dyn ShardForwarder>,
        shard_by_labels: ShardByLabels,
    ) -> Self {
        Self {
            metrics: Metrics::new(Arc::clone(&discovery)),
            discovery,
            shard_router,
            forwarder,
            shard_by_labels,
        }
    }

    pub(crate) fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    /// Returns the configured [`ShardByLabels`].
    #[inline]
    #[must_use]
    pub fn shard_by_labels(&self) -> &ShardByLabels {
        &self.shard_by_labels
    }

    /// Returns `true` if peer discovery currently reports at least one `prom-ingester` peer.
    #[must_use]
    pub fn has_peers(&self) -> bool {
        !self.discovery.peers().is_empty()
    }

    /// Partitions `batch` across the current peer snapshot according to [`Self::shard_by_labels`]
    /// and forwards every shard concurrently over Arrow Flight `do_put`.
    pub async fn route_batch(
        &self,
        tenant_id: &str,
        batch: &RecordBatch,
    ) -> Result<RouteOutcome, RouterError> {
        self.route_batch_counting(tenant_id, batch, |_| ()).await
    }

    /// Like [`Self::route_batch`], and calls `on_written` with the acknowledged samples of each
    /// shard as soon as it is done. The caller would otherwise miss them if it is dropped while
    /// another shard is pending.
    pub(crate) async fn route_batch_counting(
        &self,
        tenant_id: &str,
        batch: &RecordBatch,
        on_written: impl Fn(u64),
    ) -> Result<RouteOutcome, RouterError> {
        let peers = self.discovery.peers();
        if peers.is_empty() {
            return Err(RouterError::NoPeers);
        }
        // Skip pruning on an empty snapshot so a transient empty discovery result does not wipe
        // pooled channels and learned peer limits.
        self.forwarder.retain_peers(&peers);

        // TODO(bwplotka): #102 Offload `partition_batch_by_shard` off Tokio worker threads
        // alongside decode and encode once measured with `benchfmt`.
        let partitions = partition_batch_by_shard(
            tenant_id,
            batch,
            &peers,
            self.shard_router.as_ref(),
            &self.shard_by_labels,
        )?;
        if partitions.is_empty() {
            return Ok(RouteOutcome {
                written_samples: 0,
                shards_sent: 0,
            });
        }

        let shards_sent = partitions.len();
        let shard_metrics = self
            .metrics
            .ingesters_for(&peers, partitions.iter().map(|(peer_idx, _)| *peer_idx));
        let futs =
            partitions
                .into_iter()
                .zip(shard_metrics)
                .map(|((peer_idx, shard_batch), forwards)| {
                    let peer = peers[peer_idx].clone();
                    let forwarder = Arc::clone(&self.forwarder);
                    let tenant = tenant_id.to_owned();
                    let on_written = &on_written;
                    async move {
                        let in_flight = ForwardInFlight::start(forwards);
                        let res = forwarder.forward(&peer, &tenant, shard_batch).await;
                        in_flight.finish(res.is_ok());
                        on_written(match &res {
                            Ok(written) => *written,
                            Err(err) => err.written_samples,
                        });
                        (peer, res)
                    }
                });

        let results = join_all(futs).await;
        let mut written_samples = 0u64;
        let mut failures = Vec::new();
        for (peer, res) in results {
            match res {
                Ok(n) => written_samples = written_samples.saturating_add(n),
                Err(err) => {
                    written_samples = written_samples.saturating_add(err.written_samples);
                    failures.push(ShardFailure {
                        peer_id: peer.id,
                        endpoint: peer.endpoint,
                        error: err.error,
                    });
                }
            }
        }

        if failures.is_empty() {
            Ok(RouteOutcome {
                written_samples,
                shards_sent,
            })
        } else {
            Err(RouterError::PartialFailure {
                written_samples,
                failures,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shard_failure(peer_id: &str, error: IngestError) -> ShardFailure {
        ShardFailure {
            peer_id: peer_id.to_owned(),
            endpoint: format!("http://{peer_id}:9095"),
            error,
        }
    }

    #[test]
    fn partial_failure_prioritizes_unavailable_over_rate_limited() {
        let err = RouterError::PartialFailure {
            written_samples: 10,
            failures: vec![
                shard_failure("ingester-0", IngestError::RateLimited("busy".to_owned())),
                shard_failure(
                    "ingester-1",
                    IngestError::Unavailable("restarting".to_owned()),
                ),
            ],
        };
        assert_eq!(err.http_status_code(), 503);
        assert!(matches!(
            err.into_ingest_error(),
            IngestError::Unavailable(_)
        ));

        let rl_only = RouterError::PartialFailure {
            written_samples: 5,
            failures: vec![shard_failure(
                "ingester-0",
                IngestError::RateLimited("disk 85%".to_owned()),
            )],
        };
        assert_eq!(rl_only.http_status_code(), 429);
        assert!(matches!(
            rl_only.into_ingest_error(),
            IngestError::RateLimited(_)
        ));
    }

    #[test]
    fn partial_failure_preserves_internal_and_payload_too_large_error_classes() {
        let cfg_err = RouterError::PartialFailure {
            written_samples: 0,
            failures: vec![
                shard_failure("ingester-0", IngestError::InvalidRequest("bad".to_owned())),
                shard_failure(
                    "ingester-1",
                    IngestError::InvalidConfig("bad peer url".to_owned()),
                ),
            ],
        };
        assert_eq!(cfg_err.http_status_code(), 500);
        let mapped = cfg_err.into_ingest_error();
        assert_eq!(mapped.grpc_status().code(), tonic::Code::Internal);

        let schema_err = RouterError::PartialFailure {
            written_samples: 0,
            failures: vec![shard_failure(
                "ingester-0",
                IngestError::Schema(prometheus_schema::Error::InvalidSchema(
                    "mismatch".to_owned(),
                )),
            )],
        };
        assert_eq!(schema_err.http_status_code(), 500);
        assert_eq!(
            schema_err.into_ingest_error().grpc_status().code(),
            tonic::Code::Internal
        );

        let invalid_data = RouterError::PartialFailure {
            written_samples: 0,
            failures: vec![shard_failure(
                "ingester-0",
                IngestError::Schema(prometheus_schema::Error::InvalidData("empty".to_owned())),
            )],
        };
        assert_eq!(invalid_data.http_status_code(), 400);
        assert_eq!(
            invalid_data.into_ingest_error().grpc_status().code(),
            tonic::Code::InvalidArgument
        );

        let internal_err = RouterError::PartialFailure {
            written_samples: 0,
            failures: vec![
                shard_failure("ingester-0", IngestError::InvalidRequest("bad".to_owned())),
                shard_failure("ingester-1", IngestError::Internal("boom".to_owned())),
            ],
        };
        assert_eq!(internal_err.http_status_code(), 500);
        let mapped_internal = internal_err.into_ingest_error();
        assert!(matches!(mapped_internal, IngestError::Internal(_)));
        assert_eq!(mapped_internal.grpc_status().code(), tonic::Code::Internal);

        let internal_router = RouterError::Internal("concat overflow".to_owned());
        assert_eq!(internal_router.http_status_code(), 500);
        let mapped_router_internal = internal_router.into_ingest_error();
        assert!(matches!(mapped_router_internal, IngestError::Internal(_)));
        assert_eq!(
            mapped_router_internal.grpc_status().code(),
            tonic::Code::Internal
        );

        let too_large = RouterError::PartialFailure {
            written_samples: 0,
            failures: vec![shard_failure(
                "ingester-0",
                IngestError::PayloadTooLarge { limit: 1024 },
            )],
        };
        assert_eq!(too_large.http_status_code(), 413);
        assert!(matches!(
            too_large.into_ingest_error(),
            IngestError::PayloadTooLarge { limit: 1024 }
        ));
    }

    #[tokio::test]
    async fn route_batch_skips_retain_peers_when_discovery_is_empty() {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use prometheus_schema::{ChunkBatchBuilder, SchemaConfig};

        struct RecordingForwarder {
            retain_calls: AtomicUsize,
        }

        impl ShardForwarder for RecordingForwarder {
            fn forward<'a>(
                &'a self,
                _peer: &'a Peer,
                _tenant_id: &'a str,
                _batch: RecordBatch,
            ) -> Pin<Box<dyn Future<Output = Result<u64, ForwardError>> + Send + 'a>> {
                Box::pin(async { unreachable!("empty batch must not forward") })
            }

            fn retain_peers(&self, _peers: &[Peer]) {
                self.retain_calls.fetch_add(1, Ordering::SeqCst);
            }
        }

        let discovery = Arc::new(StaticDiscovery::new(Vec::new()));
        let forwarder = Arc::new(RecordingForwarder {
            retain_calls: AtomicUsize::new(0),
        });
        let router = Router::with_components(
            Arc::clone(&discovery) as _,
            Arc::new(RendezvousRouter),
            Arc::clone(&forwarder) as _,
            ShardByLabels::default(),
        );
        let empty = ChunkBatchBuilder::new(SchemaConfig::default())
            .finish()
            .unwrap()
            .batch;

        let err = router.route_batch("default", &empty).await.unwrap_err();
        assert!(matches!(err, RouterError::NoPeers), "got {err:?}");
        assert_eq!(forwarder.retain_calls.load(Ordering::SeqCst), 0);

        discovery.update(vec![Peer::from_endpoint("http://127.0.0.1:9095")]);
        let outcome = router.route_batch("default", &empty).await.unwrap();
        assert_eq!(
            outcome,
            RouteOutcome {
                written_samples: 0,
                shards_sent: 0,
            }
        );
        assert_eq!(forwarder.retain_calls.load(Ordering::SeqCst), 1);
    }
}
