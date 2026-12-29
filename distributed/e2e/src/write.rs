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

//! Remote Write 2.0 requests and the client that posts them.

use std::collections::BTreeMap;

use prometheus_ingest::{HEADER_WRITTEN_SAMPLES, RW2_CONTENT_TYPE};
use prometheus_schema::{COL_NAME, compute_series_id};
use reqwest::header::{CONTENT_ENCODING, CONTENT_TYPE};

use crate::Result;

/// A label set with `__name__`, sorted by label name, as stored and queried.
pub type Labels = BTreeMap<String, String>;

/// One series and its float samples, the unit tests write and expect to read back.
#[derive(Debug, Clone, PartialEq)]
pub struct Series {
    labels: Labels,
    samples: Vec<(i64, f64)>,
}

impl Series {
    /// Creates a series of metric `name` with `labels` and no samples.
    pub fn new<K, V>(name: impl Into<String>, labels: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: Into<String>,
    {
        let mut labels: Labels = labels
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        labels.insert(COL_NAME.to_owned(), name.into());
        Self {
            labels,
            samples: Vec::new(),
        }
    }

    pub(crate) fn from_parts(labels: Labels, samples: Vec<(i64, f64)>) -> Self {
        Self { labels, samples }
    }

    /// Adds a sample at `timestamp_ms`.
    #[must_use]
    pub fn sample(mut self, timestamp_ms: i64, value: f64) -> Self {
        self.samples.push((timestamp_ms, value));
        self
    }

    /// Adds samples as `(timestamp_ms, value)` pairs.
    #[must_use]
    pub fn samples(mut self, samples: impl IntoIterator<Item = (i64, f64)>) -> Self {
        self.samples.extend(samples);
        self
    }

    /// The metric name, empty for a series that lost it, such as the result of `sum`.
    pub fn name(&self) -> &str {
        self.label(COL_NAME).unwrap_or_default()
    }

    /// The value of label `name`, if the series has it.
    pub fn label(&self, name: &str) -> Option<&str> {
        self.labels.get(name).map(String::as_str)
    }

    /// The labels, including `__name__`.
    pub fn labels(&self) -> &Labels {
        &self.labels
    }

    /// The canonical `series_id` the router and ingesters store the series under.
    pub fn series_id(&self) -> u64 {
        compute_series_id(
            self.name(),
            self.labels.iter().map(|(k, v)| (k.as_str(), v.as_str())),
        )
    }

    /// The samples as `(timestamp_ms, value)` pairs, in the order they were added.
    pub fn sample_pairs(&self) -> &[(i64, f64)] {
        &self.samples
    }
}

/// Combines `series` with equal labels into one series with all of their samples, sorted by
/// timestamp, and sorts the result by labels: what reading them back returns.
pub fn merged<'a>(series: impl IntoIterator<Item = &'a Series>) -> Vec<Series> {
    let mut by_labels: BTreeMap<&Labels, Vec<(i64, f64)>> = BTreeMap::new();
    for s in series {
        by_labels
            .entry(&s.labels)
            .or_default()
            .extend_from_slice(&s.samples);
    }
    by_labels
        .into_iter()
        .map(|(labels, mut samples)| {
            samples.sort_by_key(|&(ts, _)| ts);
            Series::from_parts(labels.clone(), samples)
        })
        .collect()
}

/// Samples by `series_id`, as `(timestamp_ms, value bits)` pairs sorted by timestamp and then
/// bits. Comparing bits instead of floats tells stale markers and other NaNs apart.
pub type SampleBits = BTreeMap<u64, Vec<(i64, u64)>>;

/// The [`SampleBits`] of `series`, what [`Parts::sample_bits`](crate::Parts::sample_bits)
/// returns once all of them are stored exactly once.
pub fn sample_bits<'a>(series: impl IntoIterator<Item = &'a Series>) -> SampleBits {
    let mut out = SampleBits::new();
    for s in series {
        out.entry(s.series_id())
            .or_default()
            .extend(s.samples.iter().map(|&(ts, v)| (ts, v.to_bits())));
    }
    for samples in out.values_mut() {
        samples.sort_unstable();
    }
    out
}

/// An `io.prometheus.write.v2.Request` holding float samples.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WriteRequest {
    series: Vec<Series>,
}

impl WriteRequest {
    /// Creates a request of `series`.
    pub fn new(series: impl IntoIterator<Item = Series>) -> Self {
        Self {
            series: series.into_iter().collect(),
        }
    }

    /// The series of the request.
    pub fn series(&self) -> &[Series] {
        &self.series
    }

    /// The number of samples in all series.
    pub fn sample_count(&self) -> usize {
        self.series.iter().map(|s| s.samples.len()).sum()
    }

    /// Encodes the request as uncompressed protobuf.
    pub fn encode(&self) -> Vec<u8> {
        // The symbol table must start with the empty string.
        let mut symbols: Vec<&str> = vec![""];
        let mut index: BTreeMap<&str, u64> = BTreeMap::from([("", 0)]);
        let mut timeseries = Vec::with_capacity(self.series.len());
        for series in &self.series {
            let mut refs = Vec::new();
            for (name, value) in &series.labels {
                for symbol in [name.as_str(), value.as_str()] {
                    let next = symbols.len() as u64;
                    let symbol_ref = *index.entry(symbol).or_insert_with(|| {
                        symbols.push(symbol);
                        next
                    });
                    put_varint(&mut refs, symbol_ref);
                }
            }
            let mut ts = Vec::new();
            put_len_field(&mut ts, 1, &refs);
            for (timestamp, value) in &series.samples {
                let mut sample = Vec::with_capacity(20);
                put_varint(&mut sample, (1 << 3) | 1);
                sample.extend_from_slice(&value.to_bits().to_le_bytes());
                put_varint(&mut sample, 2 << 3);
                put_varint(&mut sample, *timestamp as u64);
                put_len_field(&mut ts, 2, &sample);
            }
            timeseries.push(ts);
        }

        let mut request = Vec::new();
        for symbol in &symbols {
            put_len_field(&mut request, 4, symbol.as_bytes());
        }
        for ts in &timeseries {
            put_len_field(&mut request, 5, ts);
        }
        request
    }
}

fn put_varint(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push((v as u8) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

fn put_len_field(buf: &mut Vec<u8>, field: u64, bytes: &[u8]) {
    put_varint(buf, (field << 3) | 2);
    put_varint(buf, bytes.len() as u64);
    buf.extend_from_slice(bytes);
}

/// `Content-Encoding` of a Remote Write body.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Encoding {
    /// Snappy block format, the Remote Write default.
    #[default]
    Snappy,
    /// Zstandard frames.
    Zstd,
}

impl Encoding {
    /// The `Content-Encoding` header value.
    pub fn header_value(self) -> &'static str {
        match self {
            Self::Snappy => "snappy",
            Self::Zstd => "zstd",
        }
    }

    /// Compresses `bytes`.
    pub fn compress(self, bytes: &[u8]) -> Result<Vec<u8>> {
        Ok(match self {
            Self::Snappy => snap::raw::Encoder::new().compress_vec(bytes)?,
            Self::Zstd => ruzstd::encoding::compress_to_vec(
                bytes,
                ruzstd::encoding::CompressionLevel::Fastest,
            ),
        })
    }
}

/// A Remote Write 2.0 request on its way to an endpoint, built by
/// [`Router::remote_write`](crate::Router::remote_write) or
/// [`Ingester::remote_write`](crate::Ingester::remote_write).
#[derive(Debug)]
#[must_use = "a remote write does nothing until it is sent"]
pub struct RemoteWrite<'a> {
    client: &'a reqwest::Client,
    url: String,
    tenant_header: &'static str,
    tenant: Option<String>,
    encoding: Encoding,
    request: &'a WriteRequest,
}

impl<'a> RemoteWrite<'a> {
    pub(crate) fn new(
        client: &'a reqwest::Client,
        url: String,
        tenant_header: &'static str,
        request: &'a WriteRequest,
    ) -> Self {
        Self {
            client,
            url,
            tenant_header,
            tenant: None,
            encoding: Encoding::default(),
            request,
        }
    }

    /// Writes as `tenant` instead of the endpoint's default tenant.
    pub fn tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }

    /// Compresses the body with `encoding` instead of Snappy.
    pub fn encoding(mut self, encoding: Encoding) -> Self {
        self.encoding = encoding;
        self
    }

    /// Posts the request and returns the response, whatever its status.
    pub async fn send(self) -> Result<WriteResponse> {
        let body = self.encoding.compress(&self.request.encode())?;
        let mut request = self
            .client
            .post(&self.url)
            .header(CONTENT_TYPE, RW2_CONTENT_TYPE)
            .header(CONTENT_ENCODING, self.encoding.header_value())
            .body(body);
        if let Some(tenant) = &self.tenant {
            request = request.header(self.tenant_header, tenant);
        }
        let response = request
            .send()
            .await
            .map_err(|err| format!("POST {}: {err}", self.url))?;
        let status = response.status().as_u16();
        let samples_written = response
            .headers()
            .get(HEADER_WRITTEN_SAMPLES)
            .map(|v| v.to_str()?.parse::<u64>().map_err(crate::Error::from))
            .transpose()
            .map_err(|err| format!("malformed {HEADER_WRITTEN_SAMPLES}: {err}"))?;
        let body = response.text().await?;
        Ok(WriteResponse {
            status,
            samples_written,
            body,
        })
    }
}

/// The response to a Remote Write request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteResponse {
    /// HTTP status code.
    pub status: u16,
    /// `X-Prometheus-Remote-Write-Samples-Written`, if the response has it.
    pub samples_written: Option<u64>,
    /// Response body, which holds the error of a failed write.
    pub body: String,
}

impl WriteResponse {
    /// Returns an error unless the write succeeded with `samples` samples written.
    pub fn expect_written(&self, samples: usize) -> Result<()> {
        if self.status == 204 && self.samples_written == Some(samples as u64) {
            return Ok(());
        }
        Err(format!("expected 204 with {samples} samples written, got {self:?}").into())
    }
}

#[cfg(test)]
mod tests {
    use prometheus_ingest::{Rw2Config, Rw2Decoder};

    use super::*;

    #[test]
    fn encoded_requests_decode_with_every_encoding() {
        let request = WriteRequest::new([
            Series::new("up", [("job", "api"), ("instance", "a:9090")]).sample(1_000, 1.0),
            Series::new("up", [("job", "api"), ("instance", "b:9090")])
                .samples([(1_000, 0.0), (2_000, 1.0)]),
        ]);
        for encoding in [Encoding::Snappy, Encoding::Zstd] {
            let body = encoding.compress(&request.encode()).unwrap();
            let mut decoder = Rw2Decoder::new(Rw2Config::default());
            let (batch, _) = decoder
                .decode_http(RW2_CONTENT_TYPE, [encoding.header_value()], &body)
                .unwrap();
            assert_eq!(batch.batch.num_rows(), 2, "{encoding:?}");
            assert_eq!(batch.meta.sample_count, 3, "{encoding:?}");
        }
    }
}
