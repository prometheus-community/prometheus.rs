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

//! Peer discovery for `prom-ingester` pods (static lists and headless DNS polling).

use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use tokio::task::JoinHandle;

use crate::Peer;

/// Supplies the current sorted list of live `prom-ingester` peers.
pub trait PeerDiscovery: Send + Sync {
    /// Returns a snapshot of currently known healthy peers.
    fn peers(&self) -> Vec<Peer>;

    /// Returns how many lookups were done so far, or `None` if this discovery does none.
    fn lookups(&self) -> Option<DiscoveryLookups> {
        None
    }
}

/// Number of lookups done by a [`PeerDiscovery`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct DiscoveryLookups {
    /// All lookups, including the failed ones.
    pub total: u64,
    /// Lookups that failed and left the peers unchanged.
    pub failures: u64,
}

impl DiscoveryLookups {
    /// Creates [`DiscoveryLookups`] from the number of all lookups and of those that failed.
    #[must_use]
    pub fn new(total: u64, failures: u64) -> Self {
        Self { total, failures }
    }
}

/// Mutable static peer list backed by a [`RwLock`], supporting live updates for reloads and tests.
#[derive(Debug, Default)]
pub struct StaticDiscovery {
    peers: RwLock<Vec<Peer>>,
}

impl StaticDiscovery {
    /// Creates a [`StaticDiscovery`] seeded with `peers` (deduplicated and sorted by `id`).
    #[must_use]
    pub fn new(peers: Vec<Peer>) -> Self {
        let discovery = Self::default();
        discovery.update(peers);
        discovery
    }

    /// Replaces the active peer set with `peers` (deduplicated and sorted by `id`).
    pub fn update(&self, mut peers: Vec<Peer>) {
        peers.sort();
        peers.dedup();
        *self.peers.write().unwrap_or_else(PoisonError::into_inner) = peers;
    }
}

impl PeerDiscovery for StaticDiscovery {
    fn peers(&self) -> Vec<Peer> {
        self.peers
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Headless Kubernetes service / DNS peer discovery backed by [`tokio::net::lookup_host`].
///
/// Resolves `host:port` periodically in a background task and constructs `http://<ip>:<port>`
/// Arrow Flight peer endpoints keyed by IP string, retaining the last good peer snapshot across
/// transient DNS errors.
///
/// Because `lookup_host` returns only IP addresses (avoiding extra SRV/PTR DNS resolver
/// dependencies in the MVP), each peer's HRW [`Peer::id`] is its resolved IP. Recreating a pod
/// assigns a new IP and remaps series across peers. When zero remapping across StatefulSet pod
/// restarts is required, use [`StaticDiscovery`] with stable per-pod DNS names instead.
#[derive(Debug)]
pub struct DnsDiscovery {
    target: String,
    peers: Arc<RwLock<Vec<Peer>>>,
    lookups: Mutex<DiscoveryLookups>,
}

impl DnsDiscovery {
    /// Creates a new [`DnsDiscovery`] for `host_port` (for example
    /// `"prom-ingester-headless.monitoring.svc.cluster.local:9095"`).
    #[must_use]
    pub fn new(host_port: impl Into<String>) -> Self {
        Self {
            target: host_port.into(),
            peers: Arc::new(RwLock::new(Vec::new())),
            lookups: Mutex::default(),
        }
    }

    /// Resolves DNS once immediately and updates the cached peer list.
    pub async fn resolve_once(&self) -> std::io::Result<Vec<Peer>> {
        let result = resolve_dns_peers(&self.target).await;
        {
            let mut lookups = self.lookups.lock().unwrap_or_else(PoisonError::into_inner);
            lookups.total += 1;
            lookups.failures += u64::from(result.is_err());
        }
        let resolved = result?;
        *self.peers.write().unwrap_or_else(PoisonError::into_inner) = resolved.clone();
        Ok(resolved)
    }

    /// Spawns a background polling task refreshing peers every `interval`.
    #[must_use]
    pub fn spawn_poller(self: &Arc<Self>, interval: Duration) -> JoinHandle<()> {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                if let Err(err) = this.resolve_once().await {
                    eprintln!("router dns discovery failed for {}: {err}", this.target);
                }
            }
        })
    }
}

impl PeerDiscovery for DnsDiscovery {
    fn peers(&self) -> Vec<Peer> {
        self.peers
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn lookups(&self) -> Option<DiscoveryLookups> {
        Some(*self.lookups.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

fn peers_from_socket_addrs(addrs: impl IntoIterator<Item = std::net::SocketAddr>) -> Vec<Peer> {
    let mut peers: Vec<Peer> = addrs
        .into_iter()
        .filter_map(|addr| {
            let endpoint = match addr {
                std::net::SocketAddr::V4(v4) => format!("http://{v4}"),
                // Format from `ip()` and `port()` so link-local IPv6 scope IDs (e.g.
                // `[fe80::1%eth0]:9095`) do not produce invalid HTTP URIs.
                std::net::SocketAddr::V6(v6) => format!("http://[{}]:{}", v6.ip(), v6.port()),
            };
            if let Err(err) = crate::validate_ingester_endpoint(&endpoint) {
                eprintln!("router dns discovery skipping invalid endpoint {endpoint:?}: {err}");
                return None;
            }
            Some(Peer::new(addr.ip().to_string(), endpoint))
        })
        .collect();
    peers.sort();
    peers.dedup();
    peers
}

async fn resolve_dns_peers(host_port: &str) -> std::io::Result<Vec<Peer>> {
    let addrs = tokio::net::lookup_host(host_port).await?;
    Ok(peers_from_socket_addrs(addrs))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn static_discovery_sorts_dedups_and_updates() {
        let disc = StaticDiscovery::new(vec![
            Peer::from_endpoint("http://b:9095"),
            Peer::from_endpoint("http://a:9095"),
            Peer::from_endpoint("http://a:9095"),
        ]);
        assert_eq!(disc.peers().len(), 2);
        assert_eq!(disc.peers()[0].id, "http://a:9095");
        assert_eq!(disc.peers()[1].id, "http://b:9095");

        disc.update(vec![Peer::from_endpoint("http://c:9095")]);
        assert_eq!(disc.peers().len(), 1);
        assert_eq!(disc.peers()[0].id, "http://c:9095");
    }

    #[test]
    fn peers_from_socket_addrs_strips_ipv6_scope_id_and_validates_endpoints() {
        let addrs = [
            std::net::SocketAddr::V6(std::net::SocketAddrV6::new(
                std::net::Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1),
                9095,
                0,
                4,
            )),
            std::net::SocketAddr::V6(std::net::SocketAddrV6::new(
                std::net::Ipv6Addr::LOCALHOST,
                9095,
                0,
                0,
            )),
            std::net::SocketAddr::V4(std::net::SocketAddrV4::new(
                std::net::Ipv4Addr::LOCALHOST,
                9095,
            )),
        ];
        let peers = peers_from_socket_addrs(addrs);
        assert_eq!(
            peers,
            vec![
                Peer::new("127.0.0.1", "http://127.0.0.1:9095"),
                Peer::new("::1", "http://[::1]:9095"),
                Peer::new("fe80::1", "http://[fe80::1]:9095"),
            ]
        );
        for peer in &peers {
            crate::validate_ingester_endpoint(&peer.endpoint).unwrap();
        }
    }

    #[tokio::test]
    async fn dns_discovery_resolves_localhost() {
        let disc = DnsDiscovery::new("127.0.0.1:9095");
        let peers = disc.resolve_once().await.unwrap();
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0], Peer::new("127.0.0.1", "http://127.0.0.1:9095"));
        assert_eq!(disc.peers(), peers);
        let lookups = |total, failures| Some(DiscoveryLookups { total, failures });
        assert_eq!(disc.lookups(), lookups(1, 0));

        // Invalid port, so that it fails without a DNS query.
        let broken = DnsDiscovery::new("127.0.0.1:port");
        assert!(broken.resolve_once().await.is_err());
        assert_eq!(broken.lookups(), lookups(1, 1));
        assert_eq!(StaticDiscovery::default().lookups(), None);
    }
}
