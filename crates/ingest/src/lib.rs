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

//! Direct-to-Arrow ingestion normalization for Prometheus.rs.
//!
//! Decodes wire metric payloads (currently Prometheus Remote Write `2.0-rc.7` via [`Rw2Decoder`])
//! into canonical `prometheus-schema` (`chunk_hot_variant_v1`) Apache Arrow `RecordBatch`es.

/// Counts the allocations of each test thread, for tests that bound what decoding allocates.
#[cfg(test)]
#[global_allocator]
static ALLOC: benchfmt::CountingAlloc = benchfmt::CountingAlloc::new();

mod decompress;
mod error;
#[cfg(feature = "flight")]
mod ingest_api;
mod otap;
#[cfg(feature = "flight")]
mod otap_flight;
mod rw2;
mod schema;
mod wire;

pub use decompress::{
    Compression, DEFAULT_MAX_BODY_BYTES, DEFAULT_MAX_ZSTD_WINDOW_BYTES, RW2_ACCEPT,
    RW2_ACCEPT_ENCODING, RW2_CONTENT_TYPE, decoded_len_hint, parse_content_encoding,
    parse_rw2_content_type, zstd_content_len_hint,
};
pub use error::IngestError;
#[cfg(feature = "flight")]
pub use ingest_api::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_HTTP2_KEEP_ALIVE_INTERVAL, DEFAULT_HTTP2_KEEP_ALIVE_TIMEOUT,
    DEFAULT_MAX_INGEST_BATCH_BYTES, DEFAULT_REQUEST_TIMEOUT, DEFAULT_TENANT_ID, INGEST_API_PATH,
    IngestFlightService, IngestRequest, IngestSink, IngestStreamDecoder, WRITTEN_SAMPLES_HEADER,
    compact_record_batch, connect_ingest_client, count_batch_samples, decode_ingest_flight_data,
    encode_ingest_flight_data, parse_tenant_header, send_ingest_batch,
    send_ingest_batch_with_timeout,
};
pub use otap::{
    DATA_POINT_FLAG_NO_RECORDED_VALUE, DEFAULT_MAX_OTAP_LABELS_PER_SERIES,
    DEFAULT_MAX_OTAP_SAMPLES_PER_BATCH, DEFAULT_MAX_OTAP_TOTAL_LABELS_PER_BATCH, OtapConfig,
    OtapMetricBatch, OtapNormalizer, OtapPayloadType,
};
#[cfg(feature = "flight")]
pub use otap_flight::{
    OTAP_FLUSH_APP_METADATA, OTAP_PAYLOAD_TYPE_METADATA_KEY, OtapBatchSink, OtapFlightService,
    OtapFlightStreamDecoder, OtapFlightStreamEncoder, decode_otap_flight_data,
    encode_otap_flight_data,
};
pub use prometheus_schema::{FileMeta, PromBatch, SchemaConfig};
pub use rw2::{
    DEFAULT_MAX_EXPANDED_LABEL_BYTES, DecodeLimit, DecodeLimits, HEADER_WRITTEN_EXEMPLARS,
    HEADER_WRITTEN_HISTOGRAMS, HEADER_WRITTEN_SAMPLES, Rw2Config, Rw2Decoder, Rw2ResponseHeaders,
};
pub use schema::{IngestConfig, IngestStats};

/// HTTP header, and gRPC metadata key, that names the tenant of a write. Header names are matched
/// case-insensitively.
pub const TENANT_HEADER: &str = "x-scope-orgid";
