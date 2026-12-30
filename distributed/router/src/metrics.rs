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

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Instant;

use axum::http::StatusCode;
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

/// Upper bounds of the duration histograms, in seconds. The last one is the default timeout for
/// reading a request body, so requests that hit it (408) land in `+Inf`.
const BUCKETS: [f64; 12] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

/// Outcome of a request that was dropped before it completed, usually because the client went away.
const CANCELED: &str = "canceled";

/// HTTP status code of a successful Remote Write 2.0 request.
const HTTP_OK: &str = "204";

/// HTTP status codes of the Remote Write handler.
const HTTP_CODES: [&str; 8] = [HTTP_OK, "400", "408", "413", "415", "429", "500", "503"];

/// Outcome of an OTAP batch that was written.
const OTAP_OK: &str = "OK";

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

/// Maps an HTTP status code to its `code` label without allocating for known codes.
pub(crate) fn http_code(status: StatusCode) -> Cow<'static, str> {
    match status.as_u16() {
        204 => Cow::Borrowed(HTTP_OK),
        400 => Cow::Borrowed("400"),
        408 => Cow::Borrowed("408"),
        413 => Cow::Borrowed("413"),
        415 => Cow::Borrowed("415"),
        429 => Cow::Borrowed("429"),
        500 => Cow::Borrowed("500"),
        503 => Cow::Borrowed("503"),
        _ => Cow::Owned(status.as_str().to_owned()),
    }
}

/// Maps a gRPC status code to its `code` label.
///
/// [`tonic::Code::Cancelled`] maps to [`CANCELED`] so stream resets and dropped futures share one
/// series.
pub(crate) fn grpc_code(code: tonic::Code) -> Cow<'static, str> {
    match code {
        tonic::Code::Ok => Cow::Borrowed(OTAP_OK),
        tonic::Code::Cancelled => Cow::Borrowed(CANCELED),
        tonic::Code::InvalidArgument => Cow::Borrowed("InvalidArgument"),
        tonic::Code::ResourceExhausted => Cow::Borrowed("ResourceExhausted"),
        tonic::Code::Unavailable => Cow::Borrowed("Unavailable"),
        tonic::Code::Internal => Cow::Borrowed("Internal"),
        tonic::Code::OutOfRange => Cow::Borrowed("OutOfRange"),
        other => Cow::Owned(format!("{other:?}")),
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct VersionLabel {
    version: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CodeLabel {
    code: Cow<'static, str>,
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
        let ingress = |protocol, ok_code, codes| {
            let protocol = ProtocolLabel { protocol };
            Ingress::new(
                ok_code,
                codes,
                received.get_or_create_owned(&protocol),
                written.get_or_create_owned(&protocol),
            )
        };
        let remote_write = ingress("remote_write", HTTP_OK, &HTTP_CODES[..]);
        let otap = ingress("otap", OTAP_OK, &GRPC_CODES[..]);

        registry.register(
            "remote_write_requests",
            "Remote Write requests by HTTP status code, or \"canceled\" if the client went away. A body cut over HTTP/2 counts as 400",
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
            known: RwLock::default(),
        });
        registry.register_collector(Box::new(Arc::clone(&ingesters)));

        Self {
            registry,
            remote_write,
            otap,
            ingesters,
        }
    }

    /// Returns the metrics for each peer referenced by `peer_indices`, taking one shared read lock
    /// in the common case.
    ///
    /// The caller can hold an older list of peers than discovery. Any peer that is gone in the
    /// meantime gets `None`, so that it neither brings its series back nor allocates throwaway
    /// metrics.
    pub(crate) fn ingesters_for(
        &self,
        peers: &[Peer],
        peer_indices: impl ExactSizeIterator<Item = usize> + Clone,
    ) -> Vec<Option<Arc<Forwards>>> {
        let mut out = Vec::with_capacity(peer_indices.len());
        let mut missing = false;
        {
            let known = read_lock(&self.ingesters.known);
            for idx in peer_indices.clone() {
                let entry = known.get(&peers[idx].id).cloned();
                missing |= entry.is_none();
                out.push(entry);
            }
        }
        if !missing {
            return out;
        }

        // Fetch current discovery outside the `known` lock to check if any missing id is live.
        // Stale snapshots during DNS churn take no write lock and allocate no throwaway metrics.
        let current = self.ingesters.discovery.peers();
        let has_new_peer = peer_indices
            .clone()
            .zip(&out)
            .any(|(idx, entry)| entry.is_none() && current.iter().any(|p| p.id == peers[idx].id));
        if !has_new_peer {
            return out;
        }

        let mut known = write_lock(&self.ingesters.known);
        // Re-read discovery under the write lock so an older snapshot cannot evict a peer that
        // was added after `current` was fetched.
        let current = self.ingesters.discovery.peers();
        sync_ingesters(&mut known, &current);
        for (idx, entry) in peer_indices.zip(&mut out) {
            *entry = known.get(&peers[idx].id).cloned();
        }
        out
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
    canceled: Counter,
    ok: Counter,
    duration: Histogram,
    /// Samples of decoded batches, before they are routed.
    pub(crate) received: Counter,
    /// Samples that an ingester acknowledged.
    pub(crate) written: Counter,
}

impl Ingress {
    /// Starts `codes` and [`CANCELED`] at zero, because `rate()` cannot see the first event of a
    /// series that starts at one.
    fn new(
        ok_code: &'static str,
        codes: &[&'static str],
        received: Counter,
        written: Counter,
    ) -> Self {
        let requests = Family::<CodeLabel, Counter>::default();
        for &code in codes.iter().chain([&CANCELED]) {
            let label = CodeLabel {
                code: Cow::Borrowed(code),
            };
            let _ = requests.get_or_create(&label);
        }
        let canceled = requests.get_or_create_owned(&CodeLabel {
            code: Cow::Borrowed(CANCELED),
        });
        let ok = requests.get_or_create_owned(&CodeLabel {
            code: Cow::Borrowed(ok_code),
        });
        Self {
            requests,
            canceled,
            ok,
            duration: Histogram::new(BUCKETS),
            received,
            written,
        }
    }

    /// Increments the counter of the requests that ended with `code`.
    pub(crate) fn inc_code(&self, code: Cow<'static, str>) {
        let label = CodeLabel { code };
        self.requests.get_or_create(&label).inc();
    }

    /// Starts measuring a request. Dropping the result counts the request as canceled.
    pub(crate) fn start(&self) -> IngressInFlight<'_> {
        IngressInFlight {
            start: Instant::now(),
            ingress: self,
            outcome: IngressOutcome::Canceled,
        }
    }
}

enum IngressOutcome {
    Canceled,
    Ok,
    Code(Cow<'static, str>),
    Uncounted,
}

/// An ingress request being measured.
#[must_use]
pub(crate) struct IngressInFlight<'a> {
    start: Instant,
    ingress: &'a Ingress,
    outcome: IngressOutcome,
}

impl IngressInFlight<'_> {
    /// Measures the request and increments the success counter without looking up the family map.
    pub(crate) fn finish_ok(mut self) {
        self.outcome = IngressOutcome::Ok;
    }

    /// Measures the request and increments the counter for `code`.
    pub(crate) fn finish_code(mut self, code: Cow<'static, str>) {
        self.outcome = IngressOutcome::Code(code);
    }

    /// Measures the request only, because the caller counts it.
    pub(crate) fn finish_uncounted(mut self) {
        self.outcome = IngressOutcome::Uncounted;
    }
}

impl Drop for IngressInFlight<'_> {
    fn drop(&mut self) {
        self.ingress
            .duration
            .observe(self.start.elapsed().as_secs_f64());
        match &self.outcome {
            IngressOutcome::Canceled => {
                self.ingress.canceled.inc();
            }
            IngressOutcome::Ok => {
                self.ingress.ok.inc();
            }
            IngressOutcome::Code(code) => {
                self.ingress.inc_code(code.clone());
            }
            IngressOutcome::Uncounted => {}
        }
    }
}

/// Metrics of the current ingesters, and those that [`PeerDiscovery`] keeps itself.
struct Ingesters {
    discovery: Arc<dyn PeerDiscovery>,
    /// Metrics by [`Peer::id`].
    known: RwLock<BTreeMap<String, Arc<Forwards>>>,
}

impl fmt::Debug for Ingesters {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ingesters").finish_non_exhaustive()
    }
}

impl Collector for Ingesters {
    fn encode(&self, mut encoder: DescriptorEncoder) -> fmt::Result {
        // One snapshot for all metrics, because the peers can change at any time. Reading
        // discovery under the write lock ensures a concurrent scrape cannot prune a newly added
        // peer using an older snapshot.
        let ingesters: Vec<(String, Arc<Forwards>)> = {
            let mut known = write_lock(&self.known);
            let peers = self.discovery.peers();
            if peers.is_empty() {
                // Skip pruning on an empty snapshot so a brief empty discovery result does not
                // reset counters, matching `Router::route_batch`. Still expose zero ingester
                // series so they agree with `prometheus_router_ingesters 0`.
                Vec::new()
            } else {
                sync_ingesters(&mut known, &peers);
                known
                    .iter()
                    .map(|(id, forwards)| (id.clone(), Arc::clone(forwards)))
                    .collect()
            }
        };

        ConstGauge::new(ingesters.len() as u64).encode(encoder.encode_descriptor(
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
                "Discovery lookups of the ingesters.",
                None,
                MetricType::Counter,
            )?)?;
            ConstCounter::new(lookups.failures).encode(encoder.encode_descriptor(
                "discovery_lookup_failures",
                "Failed discovery lookups of the ingesters.",
                None,
                MetricType::Counter,
            )?)?;
        }
        Ok(())
    }
}

/// Removes ingesters that are gone and adds new ones.
///
/// Skips pruning when `peers` is empty so a transient empty discovery snapshot does not reset
/// existing counters.
fn sync_ingesters(known: &mut BTreeMap<String, Arc<Forwards>>, peers: &[Peer]) {
    if peers.is_empty() {
        return;
    }
    let ids: HashSet<&str> = peers.iter().map(|p| p.id.as_str()).collect();
    known.retain(|id, _| ids.contains(id.as_str()));
    for id in ids {
        if !known.contains_key(id) {
            known.insert(id.to_owned(), Arc::new(Forwards::new()));
        }
    }
}

/// Metrics of the batches forwarded to one ingester.
pub(crate) struct Forwards {
    success: Counter,
    error: Counter,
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
}

enum ForwardOutcome {
    Canceled,
    Success,
    Error,
}

/// A shard forward being measured. Dropping before [`Self::finish`] counts it as canceled.
#[must_use]
pub(crate) struct ForwardInFlight {
    inner: Option<(Instant, Arc<Forwards>)>,
    outcome: ForwardOutcome,
}

impl ForwardInFlight {
    pub(crate) fn start(forwards: Option<Arc<Forwards>>) -> Self {
        Self {
            inner: forwards.map(|f| (Instant::now(), f)),
            outcome: ForwardOutcome::Canceled,
        }
    }

    pub(crate) fn finish(mut self, ok: bool) {
        self.outcome = if ok {
            ForwardOutcome::Success
        } else {
            ForwardOutcome::Error
        };
    }
}

impl Drop for ForwardInFlight {
    fn drop(&mut self) {
        if let Some((start, forwards)) = &self.inner {
            forwards.duration.observe(start.elapsed().as_secs_f64());
            match self.outcome {
                ForwardOutcome::Success => {
                    forwards.success.inc();
                }
                ForwardOutcome::Error => {
                    forwards.error.inc();
                }
                ForwardOutcome::Canceled => {
                    forwards.canceled.inc();
                }
            }
        }
    }
}

fn read_lock<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(PoisonError::into_inner)
}

fn write_lock<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(PoisonError::into_inner)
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
        otap.start().finish_ok();
        otap.start().finish_uncounted();
        otap.inc_code(grpc_code(tonic::Code::Cancelled));
        let text = metrics.render();
        for line in [
            "prometheus_router_otap_batches_total{code=\"OK\"} 1\n",
            "prometheus_router_otap_batches_total{code=\"Internal\"} 0\n",
            "prometheus_router_otap_batches_total{code=\"canceled\"} 2\n",
            "prometheus_router_otap_batch_duration_seconds_count 3\n",
        ] {
            assert!(text.contains(line), "missing {line} in\n{text}");
        }
        assert!(!text.contains("code=\"Cancelled\""), "{text}");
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
    fn discovery_lookups_are_exposed_only_when_discovery_counts_them() {
        struct Counting;

        impl PeerDiscovery for Counting {
            fn peers(&self) -> Vec<Peer> {
                vec![Peer::new("a", "http://a:1")]
            }

            fn lookups(&self) -> Option<crate::DiscoveryLookups> {
                Some(crate::DiscoveryLookups::new(3, 1))
            }
        }

        let text = Metrics::new(Arc::new(Counting)).render();
        for line in [
            "prometheus_router_discovery_lookups_total 3\n",
            "prometheus_router_discovery_lookup_failures_total 1\n",
        ] {
            assert!(text.contains(line), "missing {line} in\n{text}");
        }
        let text = Metrics::new(Arc::new(StaticDiscovery::default())).render();
        assert!(!text.contains("discovery_lookup"), "{text}");
    }

    #[test]
    fn empty_discovery_hides_series_without_resetting_counters() {
        let a = Peer::new("a", "http://a:1");
        let discovery = Arc::new(StaticDiscovery::new(vec![a.clone()]));
        let metrics = Metrics::new(Arc::clone(&discovery) as Arc<dyn PeerDiscovery>);
        let forwards = metrics.ingesters_for(std::slice::from_ref(&a), std::iter::once(0));
        ForwardInFlight::start(forwards[0].clone()).finish(true);
        assert!(
            metrics
                .render()
                .contains("forwards_total{ingester=\"a\",result=\"success\"} 1\n")
        );

        // Transient empty discovery snapshot: scrape exposes 0 ingesters and no series,
        // without pruning `known`.
        discovery.update(Vec::new());
        let empty = metrics.render();
        assert!(empty.contains("prometheus_router_ingesters 0\n"), "{empty}");
        assert!(!empty.contains("ingester=\"a\""), "{empty}");

        // Once the same ingester returns, its counter continues from 1 instead of resetting.
        discovery.update(vec![a]);
        let restored = metrics.render();
        assert!(
            restored.contains("prometheus_router_ingesters 1\n"),
            "{restored}"
        );
        assert!(
            restored.contains("forwards_total{ingester=\"a\",result=\"success\"} 1\n"),
            "{restored}"
        );
    }

    #[test]
    fn stale_slow_path_does_not_evict_newly_discovered_peer() {
        use std::sync::{Barrier, Mutex};

        struct RacingDiscovery {
            first: Mutex<Option<Vec<Peer>>>,
            paused_in_first: Barrier,
            resume_first: Barrier,
            current: Peer,
        }

        impl PeerDiscovery for RacingDiscovery {
            fn peers(&self) -> Vec<Peer> {
                let first = self.first.lock().unwrap().take();
                if let Some(first) = first {
                    self.paused_in_first.wait();
                    self.resume_first.wait();
                    return first;
                }
                vec![self.current.clone()]
            }
        }

        let a = Peer::new("a", "http://a:1");
        let b = Peer::new("b", "http://b:1");
        let discovery = Arc::new(RacingDiscovery {
            first: Mutex::new(Some(vec![a.clone()])),
            paused_in_first: Barrier::new(2),
            resume_first: Barrier::new(2),
            current: b.clone(),
        });
        let metrics = Arc::new(Metrics::new(
            Arc::clone(&discovery) as Arc<dyn PeerDiscovery>
        ));

        // Thread 1 misses `a` in `known`, drops the read lock, and pauses inside its pre-lock
        // `discovery.peers()` call with stale snapshot `[a]`.
        let m_bg = Arc::clone(&metrics);
        let a_bg = a.clone();
        let stale_route = std::thread::spawn(move || {
            m_bg.ingesters_for(std::slice::from_ref(&a_bg), std::iter::once(0))
        });

        discovery.paused_in_first.wait();

        // Meanwhile discovery has moved to `[b]` and `b` records a successful forward.
        let forwards_b = metrics.ingesters_for(std::slice::from_ref(&b), std::iter::once(0));
        ForwardInFlight::start(forwards_b[0].clone()).finish(true);
        assert!(
            metrics
                .render()
                .contains("forwards_total{ingester=\"b\",result=\"success\"} 1\n")
        );

        // Resume Thread 1 with its stale `[a]` snapshot; re-reading discovery under the write lock
        // must keep `b` intact and return `None` for stale `a`.
        discovery.resume_first.wait();
        let stale_result = stale_route.join().unwrap();
        assert!(stale_result[0].is_none());

        let text = metrics.render();
        assert!(
            text.contains("forwards_total{ingester=\"b\",result=\"success\"} 1\n"),
            "{text}"
        );
        assert!(!text.contains("ingester=\"a\""), "{text}");
    }

    #[test]
    fn series_of_removed_ingesters_go_away() {
        let (a, b, c) = (
            Peer::new("a", "http://a:1"),
            Peer::new("b", "http://b:1"),
            Peer::new("c", "http://c:1"),
        );
        let discovery = Arc::new(StaticDiscovery::new(vec![a.clone(), b.clone()]));
        let metrics = Metrics::new(Arc::clone(&discovery) as Arc<dyn PeerDiscovery>);
        let forward = |peer: &Peer| {
            let forwards = metrics.ingesters_for(std::slice::from_ref(peer), std::iter::once(0));
            let had = forwards[0].is_some();
            ForwardInFlight::start(forwards.into_iter().next().unwrap()).finish(true);
            had
        };
        let b_forwards = metrics
            .ingesters_for(std::slice::from_ref(&b), std::iter::once(0))
            .into_iter()
            .next()
            .unwrap();
        let on_b = ForwardInFlight::start(b_forwards);
        assert!(forward(&a));
        let text = metrics.render();
        assert!(text.contains("forwards_total{ingester=\"a\",result=\"success\"} 1\n"));
        assert!(text.contains("forwards_total{ingester=\"b\",result=\"error\"} 0\n"));

        // A new ingester also removes the old ones, so that they do not pile up without scrapes.
        discovery.update(vec![a, c.clone()]);
        assert!(forward(&c));
        let ids: Vec<String> = read_lock(&metrics.ingesters.known)
            .keys()
            .cloned()
            .collect();
        assert_eq!(ids, ["a", "c"]);

        // Requests that still use the old list of peers get `None` and neither bring `b` back
        // nor reset `c`.
        on_b.finish(false);
        assert!(!forward(&b));
        let text = metrics.render();
        assert!(!text.contains("ingester=\"b\""), "{text}");
        assert!(text.contains("forwards_total{ingester=\"a\",result=\"success\"} 1\n"));
        assert!(text.contains("forwards_total{ingester=\"c\",result=\"success\"} 1\n"));
        assert!(text.contains("prometheus_router_ingesters 2\n"));
    }
}
