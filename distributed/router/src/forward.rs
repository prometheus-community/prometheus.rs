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

//! Arrow Flight shard forwarding with per-peer connection pooling.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_flight::flight_service_client::FlightServiceClient;
use prometheus_ingest::{IngestError, send_canonical_batch};
use tokio::sync::RwLock;
use tonic::transport::{Channel, Endpoint};

use crate::Peer;

/// Default connect and per-request timeout for Arrow Flight forwarding to `prom-ingester`.
pub const DEFAULT_FORWARD_TIMEOUT: Duration = Duration::from_secs(10);

/// Default interval between HTTP/2 keepalive pings on pooled ingester channels.
const DEFAULT_HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Default timeout waiting for an HTTP/2 keepalive acknowledgment before treating a peer as dead.
const DEFAULT_HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// Async transport seam sending one partitioned canonical `chunk_hot_variant_v1` batch to a peer.
pub trait ShardForwarder: Send + Sync {
    /// Forwards `batch` belonging to `tenant_id` to `peer` and returns the acknowledged written
    /// sample count.
    fn forward<'a>(
        &'a self,
        peer: &'a Peer,
        tenant_id: &'a str,
        batch: RecordBatch,
    ) -> Pin<Box<dyn Future<Output = Result<u64, IngestError>> + Send + 'a>>;
}

/// Pooled tonic Arrow Flight `do_put` forwarder maintaining one multiplexed HTTP/2 [`Channel`] per
/// `prom-ingester` endpoint.
#[derive(Debug)]
pub struct FlightForwarder {
    timeout: Duration,
    channels: RwLock<HashMap<String, Channel>>,
}

impl Default for FlightForwarder {
    fn default() -> Self {
        Self::new(DEFAULT_FORWARD_TIMEOUT)
    }
}

impl FlightForwarder {
    /// Creates a [`FlightForwarder`] with per-RPC and connect timeout `timeout`.
    #[must_use]
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            channels: RwLock::new(HashMap::new()),
        }
    }

    async fn channel(&self, endpoint: &str) -> Result<Channel, IngestError> {
        if let Some(ch) = self.channels.read().await.get(endpoint).cloned() {
            return Ok(ch);
        }

        let ep = Endpoint::from_shared(endpoint.to_owned())
            .map_err(|e| {
                IngestError::InvalidConfig(format!("invalid peer endpoint {endpoint:?}: {e}"))
            })?
            .connect_timeout(self.timeout)
            .timeout(self.timeout)
            .http2_keep_alive_interval(DEFAULT_HTTP2_KEEPALIVE_INTERVAL)
            .keep_alive_timeout(DEFAULT_HTTP2_KEEPALIVE_TIMEOUT)
            .keep_alive_while_idle(true);
        let ch = ep.connect().await.map_err(|e| {
            IngestError::Unavailable(format!("failed to connect to ingester {endpoint}: {e}"))
        })?;

        let mut map = self.channels.write().await;
        Ok(map.entry(endpoint.to_owned()).or_insert(ch).clone())
    }

    async fn evict(&self, endpoint: &str) {
        self.channels.write().await.remove(endpoint);
    }
}

impl ShardForwarder for FlightForwarder {
    fn forward<'a>(
        &'a self,
        peer: &'a Peer,
        tenant_id: &'a str,
        batch: RecordBatch,
    ) -> Pin<Box<dyn Future<Output = Result<u64, IngestError>> + Send + 'a>> {
        Box::pin(async move {
            let channel = self.channel(&peer.endpoint).await?;
            let mut client = FlightServiceClient::new(channel);
            // `Endpoint::timeout` only bounds waiting for initial response headers, whereas
            // `CanonicalFlightService::do_put` returns headers immediately and runs ingestion while
            // the client drains the ack stream. Wrap the whole call to bound stuck ingesters.
            let res = match tokio::time::timeout(
                self.timeout,
                send_canonical_batch(&mut client, tenant_id, &batch),
            )
            .await
            {
                Ok(inner) => inner,
                Err(_) => Err(IngestError::Unavailable(format!(
                    "forwarding to ingester {} ({}) timed out after {:?}",
                    peer.id, peer.endpoint, self.timeout
                ))),
            };
            match res {
                Ok(written) => Ok(written),
                Err(err) => {
                    // Evict broken transport channels so subsequent writes reconnect cleanly.
                    if matches!(err, IngestError::Unavailable(_)) {
                        self.evict(&peer.endpoint).await;
                    }
                    Err(err)
                }
            }
        })
    }
}
