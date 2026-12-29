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

//! Router and ingester containers on a Docker network of their own.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_util::future::try_join_all;
use prometheus_ingest::TENANT_HEADER as ROUTER_TENANT_HEADER;
use prometheus_vortex::TEMP_FILE_PREFIX;
use testcontainers::core::{ExecCommand, IntoContainerPort, NetworkAttachment, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::{Mutex, MutexGuard};

use crate::image::distributed_image;
use crate::otap;
use crate::parts::Parts;
use crate::wait::eventually;
use crate::write::{RemoteWrite, WriteRequest};
use crate::{Error, Result};

/// HTTP port of every role: Remote Write, `/-/ready`, and `/-/healthy`.
const HTTP_PORT: u16 = 9090;
/// Arrow Flight port: `IngestAPI` on ingesters, OTAP on the router.
const FLIGHT_PORT: u16 = 9095;
/// `--storage.path` of the ingesters.
const DATA_DIR: &str = "/data";
/// Tenant header of the ingester's HTTP API. The router reads `x-scope-orgid` instead.
const INGESTER_TENANT_HEADER: &str = "X-Prom-Tenant";

/// How long one HTTP request or Flight call may take, so that a hung role fails the test
/// instead of stalling it.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a stopped ingester may take to drain and cut its last part before it is killed.
const STOP_TIMEOUT_SECS: i32 = 30;
/// How long a container may take to report it is ready.
const READY_TIMEOUT: Duration = Duration::from_secs(60);
/// How long [`Cluster::wait_for_samples`] waits for parts to be cut.
const SAMPLES_TIMEOUT: Duration = Duration::from_secs(30);

/// Clusters of one process run one at a time: they would only compete for the CPUs of the
/// Docker host, and every test runtime gets a Docker client of its own this way.
static SERIAL: Mutex<()> = Mutex::const_new(());

/// Configures and starts a [`Cluster`].
#[derive(Debug, Clone)]
#[must_use = "a cluster builder does nothing until started"]
pub struct ClusterBuilder {
    ingesters: usize,
    part_interval: Duration,
    ingester_args: Vec<String>,
    router_args: Vec<String>,
}

impl Default for ClusterBuilder {
    fn default() -> Self {
        Self {
            ingesters: 1,
            part_interval: Duration::from_secs(1),
            ingester_args: Vec::new(),
            router_args: Vec::new(),
        }
    }
}

impl ClusterBuilder {
    /// Number of ingesters behind the router, 1 by default.
    pub fn ingesters(mut self, count: usize) -> Self {
        self.ingesters = count;
        self
    }

    /// `--ingester.part-interval` of every ingester, 1s by default so that tests see parts soon.
    pub fn part_interval(mut self, interval: Duration) -> Self {
        self.part_interval = interval;
        self
    }

    /// Adds a flag to every ingester's command line, such as `--ingester.replica-label=replica`.
    pub fn ingester_arg(mut self, arg: impl Into<String>) -> Self {
        self.ingester_args.push(arg.into());
        self
    }

    /// Adds a flag to the router's command line, such as `--shard.by-labels=job`.
    pub fn router_arg(mut self, arg: impl Into<String>) -> Self {
        self.router_args.push(arg.into());
        self
    }

    /// Starts the ingesters, waits until they are ready, then starts the router in front of
    /// them and waits until it is ready.
    pub async fn start(self) -> Result<Cluster> {
        if self.ingesters == 0 {
            return Err("a cluster needs at least one ingester".into());
        }
        let serial = SERIAL.lock().await;
        let image = distributed_image().await?;
        let network = network_name();
        let http = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .build()?;

        let ingesters = try_join_all((0..self.ingesters).map(|i| {
            Ingester::launch(
                image.clone(),
                &network,
                format!("ingester-{i}"),
                &self,
                http.clone(),
            )
        }))
        .await?;

        let endpoints = ingesters
            .iter()
            .map(|i| format!("http://{}:{FLIGHT_PORT}", i.alias))
            .collect::<Vec<_>>()
            .join(",");
        let router = Router::launch(image, &network, &endpoints, &self.router_args, http).await?;
        Ok(Cluster {
            router,
            ingesters,
            _serial: serial,
        })
    }
}

fn network_name() -> String {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos());
    format!(
        "prom-e2e-{}-{nanos:x}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

/// A router in front of ingesters, each in a container of its own.
///
/// Containers and their network are removed when the cluster is dropped.
pub struct Cluster {
    router: Router,
    ingesters: Vec<Ingester>,
    // Declared last so that it is released after the containers are removed.
    _serial: MutexGuard<'static, ()>,
}

impl Cluster {
    /// Returns a builder of a cluster with one ingester.
    pub fn builder() -> ClusterBuilder {
        ClusterBuilder::default()
    }

    /// The router.
    pub fn router(&self) -> &Router {
        &self.router
    }

    /// The ingesters, in the order the router was given them.
    pub fn ingesters(&self) -> &[Ingester] {
        &self.ingesters
    }

    /// The ingesters, to stop and start them.
    pub fn ingesters_mut(&mut self) -> &mut [Ingester] {
        &mut self.ingesters
    }

    /// Snapshots the parts of every ingester, in ingester order.
    pub async fn parts(&self) -> Result<Vec<Parts>> {
        try_join_all(self.ingesters.iter().map(Ingester::parts)).await
    }

    /// Waits until the parts of all ingesters hold `samples` samples of `tenant`, and returns
    /// those parts.
    ///
    /// Fails right away if they hold more, since samples are never removed from parts.
    pub async fn wait_for_samples(&self, tenant: &str, samples: u64) -> Result<Parts> {
        let what = format!("{samples} samples of tenant {tenant:?} in parts");
        let result = eventually(&what, SAMPLES_TIMEOUT, || async {
            let parts = Parts::merge(self.parts().await?).tenant(tenant);
            match parts.sample_count() {
                n if n == samples => Ok(Some(Ok(parts))),
                n if n > samples => Ok(Some(Err(Error::from(format!(
                    "expected {samples} samples of tenant {tenant:?}, parts hold {n}: {parts:?}"
                ))))),
                _ => Ok(None),
            }
        })
        .await;
        match result {
            Ok(Ok(parts)) => Ok(parts),
            Ok(Err(err)) | Err(err) => Err(self.with_logs(err).await),
        }
    }

    /// Appends the logs of every container to `err`, to explain a failed expectation.
    pub async fn with_logs(&self, err: Error) -> Error {
        let mut message = err.to_string();
        let logs = std::iter::once(("router", &self.router.container)).chain(
            self.ingesters
                .iter()
                .map(|i| (i.alias.as_str(), &i.container)),
        );
        for (name, container) in logs {
            let stderr = container.stderr_to_vec().await.unwrap_or_default();
            message.push_str(&format!(
                "\n--- {name} stderr ---\n{}",
                String::from_utf8_lossy(&stderr)
            ));
        }
        message.into()
    }
}

/// Starts a container of `image` running `args` on `network` as `alias`, and waits until it
/// logs `ready_message` and answers `/-/ready` with 200.
async fn start_role(
    image: GenericImage,
    network: &str,
    alias: &str,
    ready_message: &str,
    args: Vec<String>,
    http: &reqwest::Client,
) -> Result<(ContainerAsync<GenericImage>, String)> {
    let container = image
        .with_exposed_port(HTTP_PORT.tcp())
        .with_exposed_port(FLIGHT_PORT.tcp())
        .with_wait_for(WaitFor::message_on_stderr(ready_message))
        .with_cmd(args)
        .with_network(NetworkAttachment::new(network).with_alias(alias))
        .with_startup_timeout(READY_TIMEOUT)
        .start()
        .await?;
    let http_url = wait_ready(&container, alias, http).await?;
    Ok((container, http_url))
}

/// Waits until `container` answers `/-/ready` with 200, and returns its HTTP base URL.
async fn wait_ready(
    container: &ContainerAsync<GenericImage>,
    alias: &str,
    http: &reqwest::Client,
) -> Result<String> {
    let http_url = host_url(container, HTTP_PORT).await?;
    let ready = format!("{http_url}/-/ready");
    eventually(&format!("{alias} to be ready"), READY_TIMEOUT, || async {
        let status = http.get(&ready).send().await?.status();
        Ok(status.is_success().then_some(()))
    })
    .await?;
    Ok(http_url)
}

async fn host_url(container: &ContainerAsync<GenericImage>, port: u16) -> Result<String> {
    let host = container.get_host().await?;
    let port = container.get_host_port_ipv4(port.tcp()).await?;
    Ok(format!("http://{host}:{port}"))
}

/// An ingester container, `prometheus-distributed ingest`.
pub struct Ingester {
    alias: String,
    container: ContainerAsync<GenericImage>,
    http_url: String,
    http: reqwest::Client,
}

impl Ingester {
    async fn launch(
        image: GenericImage,
        network: &str,
        alias: String,
        config: &ClusterBuilder,
        http: reqwest::Client,
    ) -> Result<Self> {
        let mut args = vec![
            "ingest".to_owned(),
            format!("--storage.path={DATA_DIR}"),
            format!("--web.listen-address=0.0.0.0:{HTTP_PORT}"),
            format!("--flight.listen-address=0.0.0.0:{FLIGHT_PORT}"),
            format!(
                "--ingester.part-interval={}ms",
                config.part_interval.as_millis()
            ),
            // The default 1GiB is more than a small Docker host has for several ingesters. Each
            // concurrent cut reserves 128MiB of it, so one cut at a time leaves room for samples.
            "--ingester.max-memory-bytes=512MiB".to_owned(),
            "--ingester.max-concurrent-cuts=1".to_owned(),
        ];
        args.extend(config.ingester_args.iter().cloned());
        let (container, http_url) = start_role(
            image,
            network,
            &alias,
            "accepting Arrow Flight IngestAPI batches",
            args,
            &http,
        )
        .await?;
        Ok(Self {
            alias,
            container,
            http_url,
            http,
        })
    }

    /// Host name of the ingester on the cluster network, such as `ingester-0`.
    pub fn alias(&self) -> &str {
        &self.alias
    }

    /// Base URL of the ingester's HTTP API, reachable from the test.
    pub fn http_url(&self) -> &str {
        &self.http_url
    }

    /// A Remote Write 2.0 request straight to the ingester, bypassing the router.
    pub fn remote_write<'a>(&'a self, request: &'a WriteRequest) -> RemoteWrite<'a> {
        RemoteWrite::new(
            &self.http,
            format!("{}/api/v1/write", self.http_url),
            INGESTER_TENANT_HEADER,
            request,
        )
    }

    /// Snapshots the parts the ingester has cut so far, of all tenants.
    pub async fn parts(&self) -> Result<Parts> {
        let parts_dir = format!("{DATA_DIR}/parts");
        // `-path` keeps `find` from failing before the first part creates the directory.
        let mut find = self
            .container
            .exec(ExecCommand::new([
                "find",
                DATA_DIR,
                "-path",
                &format!("{parts_dir}/*"),
                "-type",
                "f",
                "-name",
                "*.vortex",
            ]))
            .await?;
        let listing = String::from_utf8(find.stdout_to_vec().await?)?;
        let errors = String::from_utf8_lossy(&find.stderr_to_vec().await?).into_owned();
        match find.exit_code().await? {
            Some(0) => {}
            code => {
                return Err(format!("listing parts: find exited with {code:?}: {errors}").into());
            }
        }
        let mut files = Vec::new();
        for path in listing.lines() {
            let Some((dir, name)) = path.rsplit_once('/') else {
                continue;
            };
            // Parts are written under a temporary name and renamed once durable.
            if name.starts_with(TEMP_FILE_PREFIX) {
                continue;
            }
            let tenant = dir
                .strip_prefix(&parts_dir)
                .and_then(|t| t.strip_prefix('/'))
                .ok_or_else(|| format!("part {path} is not in a tenant directory"))?;
            let bytes = self
                .container
                .copy_file_from(path, Vec::<u8>::new())
                .await?;
            files.push((tenant.to_owned(), path.to_owned(), bytes));
        }
        Parts::read(files).await
    }

    /// Stops the ingester the way Kubernetes does, with `SIGTERM`, and returns its exit code.
    ///
    /// The ingester drains in-flight writes and cuts what is in memory into a last part before
    /// it exits; it is killed if that takes longer than 30s. Its parts stay in the stopped
    /// container: [`Self::start`] it again to read them.
    pub async fn stop(&self) -> Result<Option<i64>> {
        self.container
            .stop_with_timeout(Some(STOP_TIMEOUT_SECS))
            .await?;
        Ok(self.container.exit_code().await?)
    }

    /// Starts a stopped ingester again on the same data directory, under the same alias, and
    /// waits until it is ready. Its host port changes, so [`Self::http_url`] does too.
    pub async fn start(&mut self) -> Result<()> {
        self.container.start().await?;
        self.http_url = wait_ready(&self.container, &self.alias, &self.http).await?;
        Ok(())
    }

    /// The ingester's log so far, of every run.
    pub async fn logs(&self) -> Result<String> {
        Ok(String::from_utf8_lossy(&self.container.stderr_to_vec().await?).into_owned())
    }
}

/// The router container, `prometheus-distributed route`.
pub struct Router {
    container: ContainerAsync<GenericImage>,
    http_url: String,
    flight_url: String,
    http: reqwest::Client,
}

impl Router {
    async fn launch(
        image: GenericImage,
        network: &str,
        endpoints: &str,
        extra_args: &[String],
        http: reqwest::Client,
    ) -> Result<Self> {
        let mut args = vec![
            "route".to_owned(),
            format!("--web.listen-address=0.0.0.0:{HTTP_PORT}"),
            format!("--flight.listen-address=0.0.0.0:{FLIGHT_PORT}"),
            format!("--ingester.endpoints={endpoints}"),
        ];
        args.extend(extra_args.iter().cloned());
        let (container, http_url) = start_role(
            image,
            network,
            "router",
            "router listening for OTAP Arrow Flight",
            args,
            &http,
        )
        .await?;
        let flight_url = host_url(&container, FLIGHT_PORT).await?;
        Ok(Self {
            container,
            http_url,
            flight_url,
            http,
        })
    }

    /// Base URL of the router's HTTP API, reachable from the test.
    pub fn http_url(&self) -> &str {
        &self.http_url
    }

    /// URL of the router's OTAP Arrow Flight endpoint, reachable from the test.
    pub fn flight_url(&self) -> &str {
        &self.flight_url
    }

    /// A Remote Write 2.0 request to the router.
    pub fn remote_write<'a>(&'a self, request: &'a WriteRequest) -> RemoteWrite<'a> {
        RemoteWrite::new(
            &self.http,
            format!("{}/api/v1/write", self.http_url),
            ROUTER_TENANT_HEADER,
            request,
        )
    }

    /// Sends an OTAP batch over Arrow Flight, as `tenant` if given, and returns the samples
    /// written.
    pub async fn send_otap(
        &self,
        batch: &prometheus_ingest::OtapMetricBatch,
        tenant: Option<&str>,
    ) -> Result<u64> {
        otap::send(&self.flight_url, tenant, batch).await
    }

    /// The router's log so far.
    pub async fn logs(&self) -> Result<String> {
        Ok(String::from_utf8_lossy(&self.container.stderr_to_vec().await?).into_owned())
    }
}
