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

#[cfg(feature = "flight")]
mod canonical_flight;
mod decompress;
mod error;
mod otap;
#[cfg(feature = "flight")]
mod otap_flight;
mod rw2;
mod schema;
mod wire;

#[cfg(feature = "flight")]
pub use canonical_flight::{
    CANONICAL_FLIGHT_PATH, CanonicalBatch, CanonicalBatchSink, CanonicalFlightService,
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_HTTP2_KEEP_ALIVE_INTERVAL, DEFAULT_HTTP2_KEEP_ALIVE_TIMEOUT,
    DEFAULT_MAX_CANONICAL_BATCH_BYTES, DEFAULT_REQUEST_TIMEOUT, DEFAULT_TENANT_ID, TENANT_HEADER,
    compact_record_batch, connect_canonical_client, count_batch_samples,
    decode_canonical_flight_data, encode_canonical_flight_data, send_canonical_batch,
    send_canonical_batch_with_timeout,
};
pub use decompress::{
    Compression, DEFAULT_MAX_BODY_BYTES, DEFAULT_MAX_ZSTD_WINDOW_BYTES, RW2_ACCEPT,
    RW2_ACCEPT_ENCODING, RW2_CONTENT_TYPE, parse_content_encoding, parse_rw2_content_type,
};
pub use error::IngestError;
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
    DEFAULT_MAX_EXPANDED_LABEL_BYTES, HEADER_WRITTEN_EXEMPLARS, HEADER_WRITTEN_HISTOGRAMS,
    HEADER_WRITTEN_SAMPLES, Rw2Config, Rw2Decoder, Rw2ResponseHeaders,
};
pub use schema::{IngestConfig, IngestStats};
