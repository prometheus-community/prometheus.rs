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

//! [`LocalForwarder`]: an in-process ingester as the only shard of a `prom-router`
//! [`Router`](prometheus_router::Router), so that one process accepts Remote Write 2.0 without a
//! router of its own in front.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use arrow_array::RecordBatch;
use prometheus_ingest::IngestError;
use prometheus_router::{
    ForwardError, HttpState, Peer, RendezvousRouter, Router, RouterError, ShardByLabels,
    ShardForwarder, StaticDiscovery,
};

use crate::{Error, Ingester};

/// A [`ShardForwarder`] that commits routed batches to an [`Ingester`] in this process with
/// [`Ingester::push_chunk_batch`], on a blocking thread, instead of sending them over Arrow Flight.
///
/// Use it with one peer, such as a
/// [`StaticDiscovery`](prometheus_router::StaticDiscovery) of one endpoint, which every batch is
/// routed to whole. It also rejects a write before its body is read when the ingester has no room
/// for its tenant, see [`admit`](ShardForwarder::admit), and fails `/-/ready` while the ingester
/// cannot take writes, see [`readiness`](ShardForwarder::readiness).
///
/// To keep requests and samples within one memory limit, give the router's
/// [`HttpState`](prometheus_router::HttpState) the ingester's
/// [`requests`](Ingester::requests) budget. Each commit takes a decode slot of that budget, so
/// that decodes and commits together use at most
/// [`IngesterConfig::max_concurrent_decodes`](crate::IngesterConfig::max_concurrent_decodes)
/// blocking threads: the router frees a request's slot once it is decoded, before it routes the
/// batch, so without this only request memory would bound the commits that run at once.
#[derive(Debug, Clone)]
pub struct LocalForwarder {
    ingester: Arc<Ingester>,
}

impl LocalForwarder {
    /// Creates a forwarder that commits to `ingester`.
    #[must_use]
    pub fn new(ingester: Arc<Ingester>) -> Self {
        Self { ingester }
    }

    /// Returns the ingester it commits to.
    #[must_use]
    pub fn ingester(&self) -> &Arc<Ingester> {
        &self.ingester
    }

    /// Returns a [`Router`] whose only shard is this ingester.
    #[must_use]
    pub fn into_router(self) -> Router {
        let peer = Peer::new(LOCAL_PEER, LOCAL_PEER);
        Router::with_components(
            Arc::new(StaticDiscovery::new(vec![peer])),
            Arc::new(RendezvousRouter),
            Arc::new(self),
            ShardByLabels::default(),
        )
    }

    /// Returns the state of the `prom-router` HTTP endpoints, see
    /// [`http_router`](prometheus_router::http_router), for a [`Router`] whose only shard is this
    /// ingester. It decodes with the ingester's [`IngesterConfig::rw2`](crate::IngesterConfig::rw2),
    /// reads bodies within its [`IngesterConfig::body_timeout`](crate::IngesterConfig::body_timeout),
    /// writes requests without a tenant header to its
    /// [`IngesterConfig::default_tenant_id`](crate::IngesterConfig::default_tenant_id), and takes
    /// request memory from its [`requests`](Ingester::requests) budget.
    pub fn into_http_state(self) -> Result<HttpState, RouterError> {
        let config = self.ingester.config();
        let rw2 = config.rw2.clone();
        let body_timeout = config.body_timeout;
        let default_tenant = config.default_tenant_id.clone();
        let requests = Arc::clone(self.ingester.requests());
        HttpState::new(Arc::new(self.into_router()), rw2)
            .with_default_tenant(default_tenant)
            .with_request_budget(requests)
            .with_body_read_timeout(body_timeout)
    }
}

/// The ID and endpoint of the one peer of [`LocalForwarder::into_router`].
const LOCAL_PEER: &str = "local";

impl ShardForwarder for LocalForwarder {
    fn forward<'a>(
        &'a self,
        _peer: &'a Peer,
        tenant_id: &'a str,
        batch: RecordBatch,
    ) -> Pin<Box<dyn Future<Output = Result<u64, ForwardError>> + Send + 'a>> {
        let ingester = Arc::clone(&self.ingester);
        let tenant_id = tenant_id.to_owned();
        Box::pin(async move {
            // Committing copies the samples, so it runs off the threads that serve connections,
            // under a decode slot like decoding, so that both together stay within the slots.
            let slot = ingester
                .requests()
                .decode_slot()
                .await
                .map_err(IngestError::from)?;
            let pushed = tokio::task::spawn_blocking(move || {
                let _slot = slot;
                ingester.push_chunk_batch(&tenant_id, &batch)
            })
            .await
            .map_err(|e| IngestError::Internal(format!("commit task failed: {e}")))?;
            pushed.map_err(|e| {
                let written = e.written().map_or(0, |w| w.written_samples);
                ForwardError::with_written(e.into(), written)
            })
        })
    }

    fn admit(&self, tenant_id: &str) -> Result<(), IngestError> {
        crate::validate_tenant_id(tenant_id)
            .and_then(|()| self.ingester.check_room(tenant_id))
            .map_err(IngestError::from)
    }

    fn readiness(&self) -> Result<(), String> {
        let ingester = &self.ingester;
        if ingester.is_closed() {
            return Err(Error::Closed.to_string());
        }
        if ingester.is_flush_behind() {
            let age = ingester.unflushed_age();
            return Err(format!(
                "samples have waited {age:?} to be written to local parts"
            ));
        }
        if ingester.is_local_full() {
            return Err(format!(
                "local parts take up {} bytes, the most allowed",
                ingester.local_bytes()
            ));
        }
        Ok(())
    }
}

impl From<Error> for IngestError {
    /// Keeps the HTTP status of [`Error::http_status_code`], the way `prom-router` maps the gRPC
    /// statuses of a remote ingester: 429 becomes [`RateLimited`](IngestError::RateLimited), 503
    /// [`Unavailable`](IngestError::Unavailable), 413 [`TooLarge`](IngestError::TooLarge), other
    /// 4xx [`InvalidRequest`](IngestError::InvalidRequest), and 5xx
    /// [`Internal`](IngestError::Internal). A 413 such as one batch with more samples than a
    /// table holds is not an [`IngestError::PayloadTooLarge`], so that it is not mistaken for a
    /// batch that fits under a smaller byte limit.
    fn from(e: Error) -> Self {
        if let Error::Ingest(e) = e {
            return e;
        }
        let message = e.to_string();
        match e.http_status_code() {
            413 => Self::TooLarge(message),
            429 => Self::RateLimited(message),
            503 => Self::Unavailable(message),
            400..=499 => Self::InvalidRequest(message),
            _ => Self::Internal(message),
        }
    }
}
