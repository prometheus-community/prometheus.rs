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

//! Metrics of the router, served on `/metrics` in the Prometheus text format.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use prometheus_client::collector::Collector;
pub(crate) use prometheus_client::encoding::prometheus_text::CONTENT_TYPE;
use prometheus_client::encoding::{
    DescriptorEncoder, EncodeLabelSet, EncodeMetric, prometheus_text,
};
use prometheus_client::metrics::MetricType;
use prometheus_client::metrics::counter::{ConstCounter, Counter};
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::ConstGauge;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::metrics::info::Info;
use prometheus_client::registry::Registry;

use crate::{Peer, PeerDiscovery};

/// Upper bounds of the duration histograms, in seconds. The last one covers the default timeout for
/// reading a request body.
const BUCKETS: [f64; 12] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

/// Outcome of a request that was dropped before it completed, usually because the client went away.
const CANCELED: &str = "canceled";

/// HTTP status codes of the Remote Write handler.
const HTTP_CODES: [&str; 8] = ["204", "400", "408", "413", "415", "429", "500", "503"];

/// gRPC status codes of `IngestError::grpc_status`, and `OutOfRange`, which tonic returns for frames
/// that are too large.
const GRPC_CODES: [&str; 6] = [
    OTAP_OK,
    "InvalidArgument",
    "ResourceExhausted",
    "Unavailable",
    "Internal",
    "OutOfRange",
];

/// Outcome of an OTAP batch that was written.
pub(crate) const OTAP_OK: &str = "OK";

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct VersionLabel {
    version: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CodeLabel {
    code: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ProtocolLabel {
    protocol: &'static str,
}

/// All metrics of one [`Router`](crate::Router).
pub(crate) struct Metrics {
    registry: Registry,
    pub(crate) remote_write: Ingress,
    pub(crate) otap: Ingress,
    ingesters: Arc<Ingesters>,
}

impl Metrics {
    // The library adds the suffixes `_total` and `_info`. It also adds a dot after the help, but not
    // for collectors.
    pub(crate) fn new(discovery: Arc<dyn PeerDiscovery>) -> Self {
        let mut registry = Registry::with_prefix("prometheus_router");
        registry.register(
            "build",
            "Version of the router. The value is always 1",
            Info::new(VersionLabel {
                version: env!("CARGO_PKG_VERSION"),
            }),
        );

        let received = Family::<ProtocolLabel, Counter>::default();
        let written = Family::<ProtocolLabel, Counter>::default();
        let ingress = |protocol, codes| {
            let protocol = ProtocolLabel { protocol };
            Ingress::new(
                codes,
                received.get_or_create_owned(&protocol),
                written.get_or_create_owned(&protocol),
            )
        };
        let remote_write = ingress("remote_write", &HTTP_CODES[..]);
        let otap = ingress("otap", &GRPC_CODES[..]);

        registry.register(
            "remote_write_requests",
            "Remote Write requests by HTTP status code, or \"canceled\" if the client went away",
            remote_write.requests.clone(),
        );
        registry.register(
            "remote_write_request_duration_seconds",
            "Time to handle a Remote Write request, including reading its body",
            remote_write.duration.clone(),
        );
        registry.register(
            "otap_batches",
            "OTAP batches and failed streams by gRPC status code, or \"canceled\" if the client went away",
            otap.requests.clone(),
        );
        registry.register(
            "otap_batch_duration_seconds",
            "Time to route a decoded OTAP batch to the ingesters",
            otap.duration.clone(),
        );
        registry.register("received_samples", "Valid samples received", received);
        registry.register(
            "written_samples",
            "Samples acknowledged by ingesters",
            written,
        );

        let ingesters = Arc::new(Ingesters {
            discovery,
            known: Mutex::default(),
        });
        registry.register_collector(Box::new(Arc::clone(&ingesters)));

        Self {
            registry,
            remote_write,
            otap,
            ingesters,
        }
    }

    /// Returns the metrics of the ingester `id`.
    ///
    /// The caller can hold an older list of peers than discovery. If `id` is gone in the meantime,
    /// the result is not part of the output, so that it neither brings its series back nor resets
    /// those of the current ingesters.
    pub(crate) fn ingester(&self, id: &str) -> Forwards {
        let mut known = lock(&self.ingesters.known);
        if !known.contains_key(id) {
            sync_ingesters(&mut known, &self.ingesters.discovery.peers());
        }
        known.get(id).cloned().unwrap_or_else(Forwards::new)
    }

    /// Writes all metrics in the Prometheus text format.
    pub(crate) fn render(&self) -> String {
        let mut out = String::with_capacity(8 * 1024);
        prometheus_text::encode(&mut out, &self.registry)
            .expect("writing to a String does not fail");
        out
    }
}

/// Metrics of one ingress protocol.
pub(crate) struct Ingress {
    requests: Family<CodeLabel, Counter>,
    duration: Histogram,
    /// Samples of decoded batches, before they are routed.
    pub(crate) received: Counter,
    /// Samples that an ingester acknowledged.
    pub(crate) written: Counter,
}

impl Ingress {
    /// Starts `codes` and [`CANCELED`] at zero, because `rate()` cannot see the first event of a
    /// series that starts at one.
    fn new(codes: &[&str], received: Counter, written: Counter) -> Self {
        let ingress = Self {
            requests: Family::default(),
            duration: Histogram::new(BUCKETS),
            received,
            written,
        };
        for code in codes.iter().chain([&CANCELED]) {
            ingress.requests(*code);
        }
        ingress
    }

    /// Returns the counter of the requests that ended with `code`.
    pub(crate) fn requests(&self, code: impl Into<String>) -> Counter {
        let label = CodeLabel { code: code.into() };
        self.requests.get_or_create_owned(&label)
    }

    /// Starts measuring a request. Dropping the result counts the request as canceled.
    pub(crate) fn start(&self) -> InFlight {
        InFlight::new(self.duration.clone(), self.requests(CANCELED))
    }
}

/// Metrics of the current ingesters, and those that [`PeerDiscovery`] keeps itself.
struct Ingesters {
    discovery: Arc<dyn PeerDiscovery>,
    /// Metrics by [`Peer::id`].
    known: Mutex<BTreeMap<String, Forwards>>,
}

impl fmt::Debug for Ingesters {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ingesters").finish_non_exhaustive()
    }
}

impl Collector for Ingesters {
    fn encode(&self, mut encoder: DescriptorEncoder) -> fmt::Result {
        // One snapshot for all metrics, because the peers can change at any time.
        let (peers, ingesters) = {
            let mut known = lock(&self.known);
            let peers = self.discovery.peers();
            sync_ingesters(&mut known, &peers);
            (peers.len() as u64, known.clone())
        };

        ConstGauge::new(peers).encode(encoder.encode_descriptor(
            "ingesters",
            "Ingesters currently known from discovery.",
            None,
            MetricType::Gauge,
        )?)?;

        let mut family = encoder.encode_descriptor(
            "ingester_forwards",
            "Batches forwarded to each ingester by result. Splits and retries of a batch are not counted.",
            None,
            MetricType::Counter,
        )?;
        for (id, forwards) in &ingesters {
            for (result, counter) in [
                ("success", &forwards.success),
                ("error", &forwards.error),
                (CANCELED, &forwards.canceled),
            ] {
                let labels = [("ingester", id.as_str()), ("result", result)];
                counter.encode(family.encode_family(&labels)?)?;
            }
        }

        let mut family = encoder.encode_descriptor(
            "ingester_forward_duration_seconds",
            "Time to forward a batch to an ingester, including splits and retries.",
            None,
            MetricType::Histogram,
        )?;
        for (id, forwards) in &ingesters {
            let labels = [("ingester", id.as_str())];
            forwards.duration.encode(family.encode_family(&labels)?)?;
        }

        if let Some(lookups) = self.discovery.lookups() {
            ConstCounter::new(lookups.total).encode(encoder.encode_descriptor(
                "discovery_lookups",
                "DNS lookups of the ingesters.",
                None,
                MetricType::Counter,
            )?)?;
            ConstCounter::new(lookups.failures).encode(encoder.encode_descriptor(
                "discovery_lookup_failures",
                "Failed DNS lookups of the ingesters.",
                None,
                MetricType::Counter,
            )?)?;
        }
        Ok(())
    }
}

/// Removes ingesters that are gone and adds new ones.
fn sync_ingesters(known: &mut BTreeMap<String, Forwards>, peers: &[Peer]) {
    let ids: HashSet<&str> = peers.iter().map(|p| p.id.as_str()).collect();
    known.retain(|id, _| ids.contains(id.as_str()));
    for id in ids {
        if !known.contains_key(id) {
            known.insert(id.to_owned(), Forwards::new());
        }
    }
}

/// Metrics of the batches forwarded to one ingester.
#[derive(Clone)]
pub(crate) struct Forwards {
    pub(crate) success: Counter,
    pub(crate) error: Counter,
    canceled: Counter,
    duration: Histogram,
}

impl Forwards {
    fn new() -> Self {
        Self {
            success: Counter::default(),
            error: Counter::default(),
            canceled: Counter::default(),
            duration: Histogram::new(BUCKETS),
        }
    }

    /// Starts measuring a forward. Dropping the result counts the forward as canceled.
    pub(crate) fn start(&self) -> InFlight {
        InFlight::new(self.duration.clone(), self.canceled.clone())
    }
}

/// A request being measured.
#[must_use]
pub(crate) struct InFlight {
    start: Instant,
    duration: Histogram,
    /// Incremented on drop.
    outcome: Option<Counter>,
}

impl InFlight {
    fn new(duration: Histogram, canceled: Counter) -> Self {
        Self {
            start: Instant::now(),
            duration,
            outcome: Some(canceled),
        }
    }

    /// Measures the request and increments `outcome`.
    pub(crate) fn finish(mut self, outcome: Counter) {
        self.outcome = Some(outcome);
    }

    /// Measures the request only, because the caller counts it.
    pub(crate) fn finish_uncounted(mut self) {
        self.outcome = None;
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.duration.observe(self.start.elapsed().as_secs_f64());
        if let Some(outcome) = &self.outcome {
            outcome.inc();
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::StaticDiscovery;

    #[test]
    fn dropped_requests_count_as_canceled() {
        let metrics = Metrics::new(Arc::new(StaticDiscovery::default()));
        let otap = &metrics.otap;
        drop(otap.start());
        otap.start().finish(otap.requests(OTAP_OK));
        otap.start().finish_uncounted();
        let text = metrics.render();
        for line in [
            "prometheus_router_otap_batches_total{code=\"OK\"} 1\n",
            "prometheus_router_otap_batches_total{code=\"Internal\"} 0\n",
            "prometheus_router_otap_batches_total{code=\"canceled\"} 1\n",
            "prometheus_router_otap_batch_duration_seconds_count 3\n",
        ] {
            assert!(text.contains(line), "missing {line} in\n{text}");
        }
    }

    /// Loses its only peer after the first call.
    #[derive(Default)]
    struct VanishingPeer(AtomicBool);

    impl PeerDiscovery for VanishingPeer {
        fn peers(&self) -> Vec<Peer> {
            if self.0.swap(true, Ordering::Relaxed) {
                Vec::new()
            } else {
                vec![Peer::new("a", "http://a:1")]
            }
        }
    }

    #[test]
    fn scrape_sees_one_list_of_peers() {
        let text = Metrics::new(Arc::new(VanishingPeer::default())).render();
        for line in [
            "prometheus_router_ingesters 1\n",
            "forwards_total{ingester=\"a\",result=\"success\"} 0\n",
            "forward_duration_seconds_count{ingester=\"a\"} 0\n",
        ] {
            assert!(text.contains(line), "missing {line} in\n{text}");
        }
    }

    #[test]
    fn series_of_removed_ingesters_go_away() {
        let (a, b, c) = (
            Peer::new("a", "http://a:1"),
            Peer::new("b", "http://b:1"),
            Peer::new("c", "http://c:1"),
        );
        let discovery = Arc::new(StaticDiscovery::new(vec![a.clone(), b]));
        let metrics = Metrics::new(Arc::clone(&discovery) as Arc<dyn PeerDiscovery>);
        let forward = |id: &str| {
            let forwards = metrics.ingester(id);
            forwards.start().finish(forwards.success.clone());
        };
        let b_forwards = metrics.ingester("b");
        let on_b = b_forwards.start();
        forward("a");
        let text = metrics.render();
        assert!(text.contains("forwards_total{ingester=\"a\",result=\"success\"} 1\n"));
        assert!(text.contains("forwards_total{ingester=\"b\",result=\"error\"} 0\n"));

        // A new ingester also removes the old ones, so that they do not pile up without scrapes.
        discovery.update(vec![a, c]);
        forward("c");
        let ids: Vec<String> = lock(&metrics.ingesters.known).keys().cloned().collect();
        assert_eq!(ids, ["a", "c"]);

        // Requests that still use the old list of peers neither bring `b` back nor reset `c`.
        on_b.finish(b_forwards.error.clone());
        forward("b");
        let text = metrics.render();
        assert!(!text.contains("ingester=\"b\""), "{text}");
        assert!(text.contains("forwards_total{ingester=\"a\",result=\"success\"} 1\n"));
        assert!(text.contains("forwards_total{ingester=\"c\",result=\"success\"} 1\n"));
        assert!(text.contains("prometheus_router_ingesters 2\n"));
    }
}
