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
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::{Peer, PeerDiscovery};

/// `Content-Type` of the text format that [`Metrics::render`] writes.
pub(crate) const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Upper bounds of the duration histograms, in seconds. The last one covers the default timeout for
/// reading a request body.
const BUCKETS: [f64; 12] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

/// Outcome of a request that was dropped before it completed, usually because the client went away.
const CANCELED: &str = "canceled";

/// Ingress protocol of a batch.
#[derive(Clone, Copy)]
pub(crate) enum Protocol {
    RemoteWrite,
    Otap,
}

/// HTTP status codes of the Remote Write handler.
const HTTP_CODES: [&str; 8] = ["204", "400", "408", "413", "415", "429", "500", "503"];

/// gRPC status codes of `IngestError::grpc_status`.
const GRPC_CODES: [&str; 5] = [
    OTAP_OK,
    "InvalidArgument",
    "ResourceExhausted",
    "Unavailable",
    "Internal",
];

/// Outcome of an OTAP batch that was written.
pub(crate) const OTAP_OK: &str = "OK";

/// All metrics of one [`Router`](crate::Router).
pub(crate) struct Metrics {
    pub(crate) remote_write: Arc<Requests>,
    pub(crate) otap: Arc<Requests>,
    remote_write_samples: Samples,
    otap_samples: Samples,
    /// Requests by [`Peer::id`].
    ingesters: Mutex<BTreeMap<String, Arc<Requests>>>,
}

impl Default for Metrics {
    fn default() -> Self {
        Self {
            remote_write: Arc::new(Requests::new(&HTTP_CODES)),
            otap: Arc::new(Requests::new(&GRPC_CODES)),
            remote_write_samples: Samples::default(),
            otap_samples: Samples::default(),
            ingesters: Mutex::default(),
        }
    }
}

#[derive(Default)]
struct Samples {
    received: AtomicU64,
    written: AtomicU64,
}

impl Metrics {
    fn samples(&self, protocol: Protocol) -> &Samples {
        match protocol {
            Protocol::RemoteWrite => &self.remote_write_samples,
            Protocol::Otap => &self.otap_samples,
        }
    }

    /// Counts the samples of a decoded batch, before it is routed.
    pub(crate) fn add_received(&self, protocol: Protocol, samples: u64) {
        self.samples(protocol)
            .received
            .fetch_add(samples, Ordering::Relaxed);
    }

    /// Counts samples that an ingester acknowledged.
    pub(crate) fn add_written(&self, protocol: Protocol, samples: u64) {
        self.samples(protocol)
            .written
            .fetch_add(samples, Ordering::Relaxed);
    }

    /// Returns the metrics of the ingester `id`.
    ///
    /// The caller can hold an older list of peers than `discovery`. If `id` is gone in the
    /// meantime, the result is not part of the output, so that it neither brings its series back
    /// nor resets those of the current ingesters.
    pub(crate) fn ingester(&self, id: &str, discovery: &dyn PeerDiscovery) -> Arc<Requests> {
        let mut ingesters = lock(&self.ingesters);
        if !ingesters.contains_key(id) {
            sync_ingesters(&mut ingesters, &discovery.peers());
        }
        ingesters.get(id).map(Arc::clone).unwrap_or_default()
    }

    /// Writes all metrics in the Prometheus text format.
    pub(crate) fn render(&self, discovery: &dyn PeerDiscovery) -> String {
        let mut out = String::with_capacity(8 * 1024);

        header(
            &mut out,
            "prometheus_router_build_info",
            "gauge",
            "Version of the router. The value is always 1.",
        );
        sample(
            &mut out,
            "prometheus_router_build_info",
            &[("version", env!("CARGO_PKG_VERSION"))],
            1,
        );

        header(
            &mut out,
            "prometheus_router_remote_write_requests_total",
            "counter",
            "Remote Write requests by HTTP status code, or \"canceled\" if the client went away.",
        );
        self.remote_write.render_outcomes(
            &mut out,
            "prometheus_router_remote_write_requests_total",
            None,
            "code",
        );
        header(
            &mut out,
            "prometheus_router_remote_write_request_duration_seconds",
            "histogram",
            "Time to handle a Remote Write request, including reading its body.",
        );
        self.remote_write.duration.render(
            &mut out,
            "prometheus_router_remote_write_request_duration_seconds",
            None,
        );

        header(
            &mut out,
            "prometheus_router_otap_batches_total",
            "counter",
            "OTAP batches and failed streams by gRPC status code, or \"canceled\" if the client went away.",
        );
        self.otap.render_outcomes(
            &mut out,
            "prometheus_router_otap_batches_total",
            None,
            "code",
        );
        header(
            &mut out,
            "prometheus_router_otap_batch_duration_seconds",
            "histogram",
            "Time to route a decoded OTAP batch to the ingesters.",
        );
        self.otap.duration.render(
            &mut out,
            "prometheus_router_otap_batch_duration_seconds",
            None,
        );

        let samples = [
            ("remote_write", &self.remote_write_samples),
            ("otap", &self.otap_samples),
        ];
        header(
            &mut out,
            "prometheus_router_received_samples_total",
            "counter",
            "Valid samples received.",
        );
        for (protocol, s) in samples {
            sample(
                &mut out,
                "prometheus_router_received_samples_total",
                &[("protocol", protocol)],
                s.received.load(Ordering::Relaxed),
            );
        }
        header(
            &mut out,
            "prometheus_router_written_samples_total",
            "counter",
            "Samples acknowledged by ingesters.",
        );
        for (protocol, s) in samples {
            sample(
                &mut out,
                "prometheus_router_written_samples_total",
                &[("protocol", protocol)],
                s.written.load(Ordering::Relaxed),
            );
        }

        let (known, ingesters) = {
            let mut ingesters = lock(&self.ingesters);
            let known = discovery.peers();
            sync_ingesters(&mut ingesters, &known);
            (known, ingesters.clone())
        };
        header(
            &mut out,
            "prometheus_router_ingesters",
            "gauge",
            "Ingesters currently known from discovery.",
        );
        sample(
            &mut out,
            "prometheus_router_ingesters",
            &[],
            known.len() as u64,
        );
        header(
            &mut out,
            "prometheus_router_ingester_forwards_total",
            "counter",
            "Batches forwarded to each ingester by result. Splits and retries of a batch are not counted.",
        );
        for (id, requests) in &ingesters {
            requests.render_outcomes(
                &mut out,
                "prometheus_router_ingester_forwards_total",
                Some(("ingester", id)),
                "result",
            );
        }
        header(
            &mut out,
            "prometheus_router_ingester_forward_duration_seconds",
            "histogram",
            "Time to forward a batch to an ingester, including splits and retries.",
        );
        for (id, requests) in &ingesters {
            requests.duration.render(
                &mut out,
                "prometheus_router_ingester_forward_duration_seconds",
                Some(("ingester", id)),
            );
        }

        if let Some(lookups) = discovery.lookups() {
            header(
                &mut out,
                "prometheus_router_discovery_lookups_total",
                "counter",
                "DNS lookups of the ingesters.",
            );
            sample(
                &mut out,
                "prometheus_router_discovery_lookups_total",
                &[],
                lookups.total,
            );
            header(
                &mut out,
                "prometheus_router_discovery_lookup_failures_total",
                "counter",
                "Failed DNS lookups of the ingesters.",
            );
            sample(
                &mut out,
                "prometheus_router_discovery_lookup_failures_total",
                &[],
                lookups.failures,
            );
        }
        out
    }
}

/// Removes ingesters that are gone and adds new ones.
fn sync_ingesters(ingesters: &mut BTreeMap<String, Arc<Requests>>, known: &[Peer]) {
    let ids: HashSet<&str> = known.iter().map(|p| p.id.as_str()).collect();
    ingesters.retain(|id, _| ids.contains(id.as_str()));
    for id in ids {
        if !ingesters.contains_key(id) {
            ingesters.insert(
                id.to_owned(),
                Arc::new(Requests::new(&["success", "error"])),
            );
        }
    }
}

/// Counts requests by outcome and measures their duration.
#[derive(Default)]
pub(crate) struct Requests {
    outcomes: Mutex<BTreeMap<String, u64>>,
    duration: Histogram,
}

impl Requests {
    /// Starts `outcomes` and [`CANCELED`] at zero, because `rate()` cannot see the first event of a
    /// series that starts at one.
    fn new(outcomes: &[&str]) -> Self {
        let outcomes = outcomes.iter().chain([&CANCELED]);
        Self {
            outcomes: Mutex::new(outcomes.map(|&o| (o.to_owned(), 0)).collect()),
            duration: Histogram::default(),
        }
    }

    /// Starts measuring a request. Dropping the result counts the request as canceled.
    pub(crate) fn start(self: &Arc<Self>) -> InFlight {
        InFlight {
            requests: Arc::clone(self),
            start: Instant::now(),
            outcome: Some(CANCELED.to_owned()),
        }
    }

    /// Counts a request without measuring it.
    pub(crate) fn count(&self, outcome: impl Into<String>) {
        *lock(&self.outcomes).entry(outcome.into()).or_default() += 1;
    }

    fn render_outcomes(
        &self,
        out: &mut String,
        name: &str,
        label: Option<(&str, &str)>,
        outcome_label: &str,
    ) {
        for (outcome, count) in lock(&self.outcomes).iter() {
            let mut labels: Vec<(&str, &str)> = label.into_iter().collect();
            labels.push((outcome_label, outcome));
            sample(out, name, &labels, *count);
        }
    }
}

/// A request being measured.
#[must_use]
pub(crate) struct InFlight {
    requests: Arc<Requests>,
    start: Instant,
    outcome: Option<String>,
}

impl InFlight {
    /// Measures the request and counts it with `outcome`.
    pub(crate) fn finish(mut self, outcome: impl Into<String>) {
        self.outcome = Some(outcome.into());
    }

    /// Measures the request only, because the caller counts it with [`Requests::count`].
    pub(crate) fn finish_uncounted(mut self) {
        self.outcome = None;
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.requests.duration.observe(self.start.elapsed());
        if let Some(outcome) = self.outcome.take() {
            self.requests.count(outcome);
        }
    }
}

/// Histogram with the fixed bounds [`BUCKETS`].
#[derive(Default)]
struct Histogram {
    /// Observations by bucket, not cumulative. The last one is `+Inf`.
    counts: [AtomicU64; BUCKETS.len() + 1],
    /// Microseconds, because nanoseconds could overflow within months on a busy router.
    sum_micros: AtomicU64,
}

impl Histogram {
    fn observe(&self, duration: Duration) {
        let secs = duration.as_secs_f64();
        let idx = BUCKETS.partition_point(|&bound| bound < secs);
        self.counts[idx].fetch_add(1, Ordering::Relaxed);
        self.sum_micros
            .fetch_add(duration.as_micros() as u64, Ordering::Relaxed);
    }

    fn render(&self, out: &mut String, name: &str, label: Option<(&str, &str)>) {
        let bucket = format!("{name}_bucket");
        let mut total = 0;
        for (idx, count) in self.counts.iter().enumerate() {
            total += count.load(Ordering::Relaxed);
            let le = BUCKETS
                .get(idx)
                .map_or_else(|| "+Inf".to_owned(), f64::to_string);
            let labels: Vec<(&str, &str)> =
                label.into_iter().chain([("le", le.as_str())]).collect();
            sample(out, &bucket, &labels, total);
        }
        let labels: Vec<(&str, &str)> = label.into_iter().collect();
        let sum = Duration::from_micros(self.sum_micros.load(Ordering::Relaxed)).as_secs_f64();
        sample(out, &format!("{name}_sum"), &labels, sum);
        // From the buckets, because the count must equal the `+Inf` bucket.
        sample(out, &format!("{name}_count"), &labels, total);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn header(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

fn sample(out: &mut String, name: &str, labels: &[(&str, &str)], value: impl std::fmt::Display) {
    out.push_str(name);
    for (idx, (label, val)) in labels.iter().enumerate() {
        out.push(if idx == 0 { '{' } else { ',' });
        let _ = write!(out, "{label}=\"");
        for c in val.chars() {
            match c {
                '\\' => out.push_str("\\\\"),
                '"' => out.push_str("\\\""),
                '\n' => out.push_str("\\n"),
                c => out.push(c),
            }
        }
        out.push('"');
    }
    if !labels.is_empty() {
        out.push('}');
    }
    let _ = writeln!(out, " {value}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StaticDiscovery;

    #[test]
    fn histogram_buckets_are_cumulative_and_include_their_upper_bound() {
        let h = Histogram::default();
        for millis in [1, 5, 6, 60_000] {
            h.observe(Duration::from_millis(millis));
        }
        let mut out = String::new();
        h.render(&mut out, "d", Some(("ingester", "a")));
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), BUCKETS.len() + 3);
        assert_eq!(lines[0], "d_bucket{ingester=\"a\",le=\"0.005\"} 2");
        assert_eq!(lines[1], "d_bucket{ingester=\"a\",le=\"0.01\"} 3");
        assert_eq!(lines[11], "d_bucket{ingester=\"a\",le=\"30\"} 3");
        assert_eq!(lines[12], "d_bucket{ingester=\"a\",le=\"+Inf\"} 4");
        assert_eq!(lines[13], "d_sum{ingester=\"a\"} 60.012");
        assert_eq!(lines[14], "d_count{ingester=\"a\"} 4");
    }

    #[test]
    fn label_values_are_escaped() {
        let mut out = String::new();
        sample(&mut out, "m", &[("a", "\\ \" \n é"), ("b", "")], 1);
        assert_eq!(out, "m{a=\"\\\\ \\\" \\n é\",b=\"\"} 1\n");
    }

    #[test]
    fn dropped_requests_count_as_canceled() {
        let requests = Arc::new(Requests::default());
        drop(requests.start());
        requests.start().finish("204");
        requests.start().finish_uncounted();
        let mut out = String::new();
        requests.render_outcomes(&mut out, "r", None, "code");
        assert_eq!(out, "r{code=\"204\"} 1\nr{code=\"canceled\"} 1\n");
        out.clear();
        requests.duration.render(&mut out, "d", None);
        assert!(out.ends_with("d_count 3\n"), "{out}");
    }

    #[test]
    fn series_of_removed_ingesters_go_away() {
        let (a, b, c) = (
            Peer::new("a", "http://a:1"),
            Peer::new("b", "http://b:1"),
            Peer::new("c", "http://c:1"),
        );
        let metrics = Metrics::default();
        let discovery = StaticDiscovery::new(vec![a.clone(), b]);
        let on_b = metrics.ingester("b", &discovery).start();
        metrics.ingester("a", &discovery).start().finish("success");
        let text = metrics.render(&discovery);
        assert!(text.contains("forwards_total{ingester=\"a\",result=\"success\"} 1\n"));
        assert!(text.contains("forwards_total{ingester=\"b\",result=\"error\"} 0\n"));

        // A new ingester also removes the old ones, so that they do not pile up without scrapes.
        discovery.update(vec![a, c]);
        metrics.ingester("c", &discovery).start().finish("success");
        let ids: Vec<String> = lock(&metrics.ingesters).keys().cloned().collect();
        assert_eq!(ids, ["a", "c"]);

        // Requests that still use the old list of peers neither bring `b` back nor reset `c`.
        on_b.finish("error");
        metrics.ingester("b", &discovery).start().finish("error");
        let text = metrics.render(&discovery);
        assert!(!text.contains("ingester=\"b\""), "{text}");
        assert!(text.contains("forwards_total{ingester=\"a\",result=\"success\"} 1\n"));
        assert!(text.contains("forwards_total{ingester=\"c\",result=\"success\"} 1\n"));
        assert!(text.contains("prometheus_router_ingesters 2\n"));
    }
}
