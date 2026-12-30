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

//! Prometheus `IngestAPI`: Arrow Flight `do_put` framing and server/client helpers for
//! `chunk_hot_variant_v1` batches.
//!
//! Used for internal distributed write hops such as `prom-router` -> `prom-ingester` so incoming
//! RW 2.0 and OTAP payloads are normalized once at the edge and forwarded as compact
//! `chunk_hot_variant_v1` Arrow batches carrying `tenant_id`.
//!
//! The Flight decoder validates the Arrow schema, IPC framing, buffer bounds, descriptor, and
//! tenant identifier. Row-level data invariants (such as canonical row order, non-empty `__name__`,
//! or duplicate series) are not checked on decode and remain the responsibility of the producer and
//! [`IngestSink`].

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, StructArray};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions};
use arrow_schema::{DataType, Schema, SchemaRef};
use futures_util::{Stream, StreamExt};
use prometheus_schema::{COL_SAMPLES, SchemaConfig, hot_variant_schema, validate_schema};
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response, Status, Streaming};

use crate::TENANT_HEADER;
use crate::decompress::DEFAULT_MAX_BODY_BYTES;
use crate::error::{GRPC_PAYLOAD_LIMIT_HEADER, IngestError};

/// `FlightDescriptor::path[0]` marker identifying Prometheus `IngestAPI` v1 streams.
pub const INGEST_API_PATH: &str = "prometheus.ingest.v1";

/// gRPC metadata key of an error status that ends an `IngestAPI` `do_put` stream after part of
/// a batch was written, such as when some of its series were over a limit: the number of samples
/// of that batch that were written, in decimal. Batches acknowledged before it are not included.
pub const WRITTEN_SAMPLES_HEADER: &str = "x-prometheus-written-samples";

/// Fallback tenant identifier used when neither descriptor path nor request metadata supplies one.
pub const DEFAULT_TENANT_ID: &str = "anonymous";

/// Default maximum total IPC payload bytes accepted for a single `IngestAPI` batch (32 MiB).
pub const DEFAULT_MAX_INGEST_BATCH_BYTES: usize = DEFAULT_MAX_BODY_BYTES;

/// Default timeout for establishing an `IngestAPI` Arrow Flight connection.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Default interval between client HTTP/2 keepalive pings on `IngestAPI` Flight connections.
pub const DEFAULT_HTTP2_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Default timeout waiting for an HTTP/2 keepalive ping reply before closing the channel.
pub const DEFAULT_HTTP2_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// Default end-to-end deadline for [`send_ingest_batch`], covering the RPC and final ack.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Schema-validated `IngestAPI` write request carrying a `chunk_hot_variant_v1` Arrow batch
/// received over Arrow Flight `do_put`.
///
/// Row-level data invariants (such as canonical row order, non-empty `__name__`, or duplicate
/// series) are not checked by the Flight decoder and remain the responsibility of the producer and
/// [`IngestSink`].
#[derive(Clone, Debug)]
pub struct IngestRequest {
    /// Tenant owning the series in `batch`.
    pub tenant_id: String,
    /// Schema-validated `chunk_hot_variant_v1` Arrow `RecordBatch`.
    pub batch: RecordBatch,
    /// Number of float64 samples contained in `batch`.
    pub sample_count: u64,
}

/// Caller-supplied async sink receiving schema-validated `IngestAPI` [`IngestRequest`]s from Arrow
/// Flight.
pub trait IngestSink: Send + Sync + 'static {
    /// Handles a schema-validated [`IngestRequest`] and returns the number of written samples to
    /// report in the Arrow Flight `PutResult` acknowledgment.
    ///
    /// Sinks are responsible for enforcing any row-level data invariants beyond Arrow schema and
    /// IPC framing validation.
    fn ingest(
        &self,
        request: IngestRequest,
    ) -> Pin<Box<dyn Future<Output = Result<u64, IngestError>> + Send + '_>>;
}

/// Counts total samples across all chunk rows in a schema-validated `chunk_hot_variant_v1` batch
/// in O(1).
pub fn count_batch_samples(batch: &RecordBatch) -> Result<u64, IngestError> {
    let samples = batch
        .column_by_name(COL_SAMPLES)
        .ok_or_else(|| {
            IngestError::InvalidRequest(format!("batch missing `{COL_SAMPLES}` column"))
        })?
        .as_list_opt::<i32>()
        .ok_or_else(|| {
            IngestError::InvalidRequest(format!("`{COL_SAMPLES}` column must be a ListArray"))
        })?;
    if samples.is_empty() {
        return Ok(0);
    }
    let offsets = samples.value_offsets();
    let first = offsets[0];
    let last = offsets[samples.len()];
    if first < 0 || last < first {
        return Err(IngestError::InvalidRequest(
            "invalid negative or decreasing offsets in `samples` column".to_owned(),
        ));
    }
    Ok((last - first) as u64)
}

/// Compacts sliced `Utf8View`, `BinaryView`, and `List` buffers inside `batch` so Arrow IPC
/// encoding transmits only the rows retained in `batch` instead of unreferenced parent buffers.
///
/// Slicing a [`RecordBatch`] keeps zero-copy `Arc` references to the original variadic string/byte
/// buffers and `ListArray` child arrays. Call this before encoding a shard slice for network
/// forwarding.
pub fn compact_record_batch(batch: &RecordBatch) -> Result<RecordBatch, IngestError> {
    let cols = batch
        .columns()
        .iter()
        .map(compact_array)
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(batch.schema(), cols).map_err(|e| IngestError::Schema(e.into()))
}

fn compact_array(arr: &ArrayRef) -> Result<ArrayRef, IngestError> {
    match arr.data_type() {
        DataType::Utf8View => Ok(Arc::new(arr.as_string_view().gc())),
        DataType::BinaryView => Ok(Arc::new(arr.as_binary_view().gc())),
        DataType::Struct(fields) => {
            let s = arr.as_struct();
            let children = s
                .columns()
                .iter()
                .map(compact_array)
                .collect::<Result<Vec<_>, _>>()?;
            let compacted = StructArray::try_new(fields.clone(), children, s.nulls().cloned())
                .map_err(|e| IngestError::Schema(e.into()))?;
            Ok(Arc::new(compacted))
        }
        DataType::List(field) => {
            let list = arr.as_list::<i32>();
            let offsets = list.value_offsets();
            let first = offsets[0] as usize;
            let last = offsets[list.len()] as usize;
            let values = if first > 0 || last < list.values().len() {
                let sliced = list.values().slice(first, last.saturating_sub(first));
                compact_array(&sliced)?
            } else {
                compact_array(list.values())?
            };
            let shifted: Vec<i32> = if first > 0 {
                offsets.iter().map(|&o| o - offsets[0]).collect()
            } else {
                offsets.to_vec()
            };
            let compacted = ListArray::try_new(
                Arc::clone(field),
                OffsetBuffer::new(ScalarBuffer::from(shifted)),
                values,
                list.nulls().cloned(),
            )
            .map_err(|e| IngestError::Schema(e.into()))?;
            Ok(Arc::new(compacted))
        }
        _ => Ok(Arc::clone(arr)),
    }
}

/// Encodes a schema-validated `chunk_hot_variant_v1` [`RecordBatch`] into `IngestAPI` Arrow Flight
/// `FlightData` messages tagged with `tenant_id`.
pub fn encode_ingest_flight_data(
    tenant_id: &str,
    batch: &RecordBatch,
) -> Result<Vec<FlightData>, IngestError> {
    validate_tenant_id(tenant_id, "tenant_id")?;
    validate_schema(batch.schema().as_ref())?;

    let write_options = IpcWriteOptions::default();
    let generator = IpcDataGenerator::default();
    let mut dict_tracker = DictionaryTracker::new(false);

    let schema_ipc = generator.schema_to_bytes_with_dictionary_tracker(
        batch.schema().as_ref(),
        &mut dict_tracker,
        &write_options,
    );
    let mut schema_flight = FlightData::from(schema_ipc);
    schema_flight.flight_descriptor = Some(FlightDescriptor {
        r#type: DescriptorType::Path as i32,
        cmd: Vec::new().into(),
        path: vec![INGEST_API_PATH.to_owned(), tenant_id.to_owned()],
    });

    let mut write_context = IpcWriteContext::default();
    let (encoded_dicts, encoded_batch) = generator
        .encode(batch, &mut dict_tracker, &write_options, &mut write_context)
        .map_err(|e| IngestError::Schema(e.into()))?;
    if !encoded_dicts.is_empty() {
        return Err(IngestError::InvalidRequest(
            "IngestAPI does not support dictionary-encoded Arrow columns".to_owned(),
        ));
    }

    Ok(vec![schema_flight, FlightData::from(encoded_batch)])
}

/// Decodes a sequence of `IngestAPI` `FlightData` messages into schema-validated
/// [`IngestRequest`]s.
pub fn decode_ingest_flight_data(
    messages: &[FlightData],
    max_batch_bytes: usize,
) -> Result<Vec<IngestRequest>, IngestError> {
    let mut decoder = IngestStreamDecoder::with_schema(max_batch_bytes, None, None);
    let mut out = Vec::new();
    for msg in messages {
        if let Some(req) = decoder.push_frame(msg)? {
            out.push(req);
        }
    }
    Ok(out)
}

/// Connects a [`FlightServiceClient`] to an `IngestAPI` `endpoint` (for example
/// `"http://127.0.0.1:9095"`) using default connect/request timeouts and HTTP/2 keepalive settings.
///
/// Callers needing custom TLS, timeouts, or keepalive settings can configure a
/// [`tonic::transport::Endpoint`] directly and wrap its channel in [`FlightServiceClient::new`].
pub async fn connect_ingest_client(
    endpoint: impl Into<String>,
) -> Result<FlightServiceClient<Channel>, IngestError> {
    let channel = Endpoint::from_shared(endpoint.into())
        .map_err(|e| IngestError::InvalidConfig(format!("invalid Flight endpoint: {e}")))?
        .connect_timeout(DEFAULT_CONNECT_TIMEOUT)
        .timeout(DEFAULT_REQUEST_TIMEOUT)
        .http2_keep_alive_interval(DEFAULT_HTTP2_KEEP_ALIVE_INTERVAL)
        .keep_alive_timeout(DEFAULT_HTTP2_KEEP_ALIVE_TIMEOUT)
        .keep_alive_while_idle(true)
        .connect()
        .await
        .map_err(|e| IngestError::Unavailable(format!("failed to connect Flight endpoint: {e}")))?;
    Ok(FlightServiceClient::new(channel))
}

/// Sends a `chunk_hot_variant_v1` [`RecordBatch`] to a remote `IngestAPI` Arrow Flight `do_put`
/// endpoint (such as `prom-ingester`) with [`DEFAULT_REQUEST_TIMEOUT`] and returns the
/// acknowledged written sample count.
pub async fn send_ingest_batch(
    client: &mut FlightServiceClient<Channel>,
    tenant_id: &str,
    batch: &RecordBatch,
) -> Result<u64, IngestError> {
    send_ingest_batch_with_timeout(client, tenant_id, batch, DEFAULT_REQUEST_TIMEOUT).await
}

/// Sends a `chunk_hot_variant_v1` [`RecordBatch`] to a remote `IngestAPI` Arrow Flight `do_put`
/// endpoint and returns the acknowledged written sample count, returning
/// [`IngestError::Unavailable`] if the RPC or streaming acknowledgment exceeds `timeout`.
pub async fn send_ingest_batch_with_timeout(
    client: &mut FlightServiceClient<Channel>,
    tenant_id: &str,
    batch: &RecordBatch,
    timeout: Duration,
) -> Result<u64, IngestError> {
    if timeout.is_zero() {
        return Err(IngestError::InvalidConfig(
            "IngestAPI request timeout must be greater than zero".to_owned(),
        ));
    }
    let frames = encode_ingest_flight_data(tenant_id, batch)?;
    let mut request = Request::new(futures_util::stream::iter(frames));
    let tenant_header = tenant_id.parse().map_err(|_| {
        IngestError::InvalidRequest(format!(
            "tenant_id must be valid visible ASCII for `{TENANT_HEADER}` header"
        ))
    })?;
    request.metadata_mut().insert(TENANT_HEADER, tenant_header);
    // Propagate the deadline via `grpc-timeout` so the server can cancel work on expiry.
    request.set_timeout(timeout);

    // Tonic's `GrpcTimeout` only bounds waiting for response headers; wrap both `do_put` and the
    // response stream read so a stalled sink cannot hang after `do_put` returns headers.
    tokio::time::timeout(timeout, async move {
        let response = client
            .do_put(request)
            .await
            .map_err(ingest_error_from_status)?;
        let mut acks = response.into_inner();
        let first = acks
            .message()
            .await
            .map_err(ingest_error_from_status)?
            .ok_or_else(|| {
                IngestError::Unavailable(
                    "IngestAPI stream closed without an acknowledgment".to_owned(),
                )
            })?;
        let bytes: [u8; 8] = first.app_metadata.as_ref().try_into().map_err(|_| {
            IngestError::Internal(format!(
                "IngestAPI acknowledgment had {} bytes, expected 8",
                first.app_metadata.len()
            ))
        })?;
        let written = u64::from_le_bytes(bytes);
        // Wait for EOF so a trailing gRPC error or an unexpected second ack is surfaced.
        if acks
            .message()
            .await
            .map_err(ingest_error_from_status)?
            .is_some()
        {
            return Err(IngestError::Internal(
                "IngestAPI stream returned more than one acknowledgment".to_owned(),
            ));
        }
        Ok(written)
    })
    .await
    .map_err(|_| IngestError::Unavailable(format!("IngestAPI send timed out after {timeout:?}")))?
}

fn ingest_error_from_status(status: Status) -> IngestError {
    match status.code() {
        tonic::Code::ResourceExhausted => {
            if let Some(limit) = status
                .metadata()
                .get(GRPC_PAYLOAD_LIMIT_HEADER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<usize>().ok())
            {
                return IngestError::PayloadTooLarge { limit };
            }
            IngestError::RateLimited(status.message().to_owned())
        }
        tonic::Code::Unavailable
        | tonic::Code::DeadlineExceeded
        | tonic::Code::Aborted
        // Tonic uses `Cancelled` for client-side request timeouts.
        | tonic::Code::Cancelled => IngestError::Unavailable(status.message().to_owned()),
        // Tonic wraps local transport and HTTP/2 failures as `Code::Unknown` with an underlying
        // source error; a remote server returning `Code::Unknown` over the wire has no source and
        // is treated as permanent.
        tonic::Code::Unknown if std::error::Error::source(&status).is_some() => {
            IngestError::Unavailable(status.message().to_owned())
        }
        tonic::Code::InvalidArgument => IngestError::InvalidRequest(status.message().to_owned()),
        tonic::Code::OutOfRange
        | tonic::Code::FailedPrecondition
        | tonic::Code::AlreadyExists
        | tonic::Code::NotFound => {
            IngestError::InvalidRequest(format!("{}: {}", status.code(), status.message()))
        }
        _ => IngestError::Internal(format!("{}: {}", status.code(), status.message())),
    }
}

/// Stateful, bounded Arrow IPC decoder for the frames of one `IngestAPI` Flight `do_put` stream.
///
/// [`IngestFlightService`] drives one decoder per stream. Receivers that must admit each frame
/// before reading it, for example to reserve memory for it, can drive one themselves: read a frame
/// from the stream, pass it to [`push_frame`](Self::push_frame), and hand each returned
/// [`IngestRequest`] to their sink. The decoder keeps no frame and no batch between calls.
pub struct IngestStreamDecoder {
    max_batch_bytes: usize,
    expected_schema: Option<SchemaRef>,
    header_tenant: Option<String>,
    /// Tenant of a stream that names none, [`DEFAULT_TENANT_ID`] if `None`.
    default_tenant: Option<String>,
    active_tenant: Option<String>,
    active_schema: Option<SchemaRef>,
    buffered_bytes: usize,
}

impl IngestStreamDecoder {
    /// Creates a decoder that rejects a batch of more than `max_batch_bytes` of IPC payload with
    /// [`IngestError::PayloadTooLarge`].
    ///
    /// With `expected`, a stream's schema must match the schema of that [`SchemaConfig`];
    /// without it, any canonical `chunk_hot_variant_v1` schema is accepted. `header_tenant` is the
    /// stream's [`TENANT_HEADER`], see [`parse_tenant_header`], and is rejected with
    /// [`IngestError::InvalidRequest`] if it is not a valid tenant ID. A tenant in the
    /// `FlightDescriptor` path must match it, and without either the tenant is
    /// [`DEFAULT_TENANT_ID`], or the one set with
    /// [`with_default_tenant`](Self::with_default_tenant).
    pub fn new(
        max_batch_bytes: usize,
        expected: Option<&SchemaConfig>,
        header_tenant: Option<String>,
    ) -> Result<Self, IngestError> {
        if max_batch_bytes == 0 {
            return Err(IngestError::InvalidConfig(
                "max_batch_bytes must be greater than 0".to_owned(),
            ));
        }
        if let Some(tenant) = &header_tenant {
            validate_tenant_id(tenant, &format!("`{TENANT_HEADER}` header"))?;
        }
        Ok(Self::with_schema(
            max_batch_bytes,
            expected.map(hot_variant_schema),
            header_tenant,
        ))
    }

    /// Sets the tenant of a stream that names none, in its [`TENANT_HEADER`] or its
    /// `FlightDescriptor` path, instead of [`DEFAULT_TENANT_ID`].
    ///
    /// Fails with [`IngestError::InvalidConfig`] if `tenant_id` is not a valid tenant ID.
    pub fn with_default_tenant(
        mut self,
        tenant_id: impl Into<String>,
    ) -> Result<Self, IngestError> {
        let tenant_id = tenant_id.into();
        validate_tenant_id(&tenant_id, "default tenant").map_err(|e| match e {
            IngestError::InvalidRequest(reason) => IngestError::InvalidConfig(reason),
            e => e,
        })?;
        self.default_tenant = Some(tenant_id);
        Ok(self)
    }

    /// Returns the most IPC payload bytes accepted per batch.
    #[must_use]
    pub const fn max_batch_bytes(&self) -> usize {
        self.max_batch_bytes
    }

    /// Returns the tenant of the stream once its first schema frame was decoded, and `None`
    /// before. All batches of the stream belong to it.
    #[must_use]
    pub fn tenant_id(&self) -> Option<&str> {
        self.active_tenant.as_deref()
    }

    fn with_schema(
        max_batch_bytes: usize,
        expected_schema: Option<SchemaRef>,
        header_tenant: Option<String>,
    ) -> Self {
        Self {
            max_batch_bytes,
            expected_schema,
            header_tenant,
            default_tenant: None,
            active_tenant: None,
            active_schema: None,
            buffered_bytes: 0,
        }
    }

    /// Feeds one `FlightData` frame of the stream to the decoder.
    ///
    /// Returns the decoded [`IngestRequest`] for a record batch frame, and `None` for a schema
    /// frame. After an error, the stream must be aborted.
    pub fn push_frame(&mut self, msg: &FlightData) -> Result<Option<IngestRequest>, IngestError> {
        let frame_bytes = msg.data_header.len().saturating_add(msg.data_body.len());
        self.buffered_bytes = self.buffered_bytes.saturating_add(frame_bytes);
        if self.buffered_bytes > self.max_batch_bytes {
            return Err(IngestError::PayloadTooLarge {
                limit: self.max_batch_bytes,
            });
        }

        if msg.data_header.is_empty() {
            return Err(IngestError::InvalidRequest(
                "FlightData frame has empty data_header".to_owned(),
            ));
        }

        let message = arrow_ipc::root_as_message(&msg.data_header[..])
            .map_err(|e| IngestError::InvalidRequest(format!("invalid IPC message header: {e}")))?;

        match message.header_type() {
            arrow_ipc::MessageHeader::Schema => {
                let schema = Arc::new(Schema::try_from(msg).map_err(|e| {
                    IngestError::InvalidRequest(format!("invalid Flight schema: {e}"))
                })?);
                // The schema comes from the remote peer, so schema violations are client errors.
                let hot_labels = validate_schema(schema.as_ref())
                    .map_err(|e| IngestError::InvalidRequest(e.to_string()))?;
                if let Some(expected) = &self.expected_schema {
                    if schema.fields() != expected.fields()
                        || schema.metadata() != expected.metadata()
                    {
                        return Err(IngestError::InvalidRequest(
                            "incoming IngestAPI Flight schema does not match configured SchemaConfig"
                                .to_owned(),
                        ));
                    }
                } else {
                    // Reject unexpected columns, field differences, and bogus or missing schema
                    // metadata by default even without a pinned `SchemaConfig`, while still
                    // accepting any valid hot-label set.
                    let canonical_cfg = SchemaConfig::new(hot_labels)
                        .map_err(|e| IngestError::InvalidRequest(e.to_string()))?;
                    let expected = hot_variant_schema(&canonical_cfg);
                    if schema.fields() != expected.fields()
                        || schema.metadata() != expected.metadata()
                    {
                        return Err(IngestError::InvalidRequest(
                            "incoming IngestAPI Flight schema does not match canonical chunk_hot_variant_v1 fields or metadata"
                                .to_owned(),
                        ));
                    }
                }
                let tenant = resolve_tenant(
                    msg.flight_descriptor.as_ref(),
                    self.header_tenant.as_deref(),
                    self.default_tenant.as_deref().unwrap_or(DEFAULT_TENANT_ID),
                )?;
                // Lock the stream's tenant on the first Schema frame so a later Schema frame cannot
                // silently switch tenants or fall back to `anonymous` mid-stream.
                if let Some(active) = &self.active_tenant {
                    if active != &tenant {
                        return Err(IngestError::InvalidRequest(format!(
                            "IngestAPI stream tenant changed from {active:?} to {tenant:?}"
                        )));
                    }
                } else {
                    self.active_tenant = Some(tenant);
                }
                self.active_schema = Some(schema);
                Ok(None)
            }
            arrow_ipc::MessageHeader::RecordBatch => {
                let schema = self.active_schema.as_ref().ok_or_else(|| {
                    IngestError::InvalidRequest(
                        "received Flight RecordBatch before schema message".to_owned(),
                    )
                })?;
                let rb_header = message.header_as_record_batch().ok_or_else(|| {
                    IngestError::InvalidRequest("missing IPC record batch header".to_owned())
                })?;
                if rb_header.compression().is_some() {
                    return Err(IngestError::InvalidRequest(
                        "compressed IPC record batches are not supported".to_owned(),
                    ));
                }
                validate_ipc_buffers(rb_header, msg.data_body.len())?;
                // Shares the frame's buffer instead of copying it. Decoding copies only the IPC
                // buffers that are not aligned, so a batch holds at most twice its frame.
                let body = arrow_buffer::Buffer::from(msg.data_body.clone());
                // `chunk_hot_variant_v1` has no dictionary columns; pass an empty map (no alloc).
                let empty_dicts = HashMap::new();
                let batch = arrow_ipc::reader::read_record_batch(
                    &body,
                    rb_header,
                    Arc::clone(schema),
                    &empty_dicts,
                    None,
                    &message.version(),
                )
                .map_err(|e| {
                    IngestError::InvalidRequest(format!("failed to decode IPC record batch: {e}"))
                })?;
                let sample_count = count_batch_samples(&batch)?;
                let tenant_id = self
                    .active_tenant
                    .clone()
                    .or_else(|| self.header_tenant.clone())
                    .or_else(|| self.default_tenant.clone())
                    .unwrap_or_else(|| DEFAULT_TENANT_ID.to_owned());
                // Reset per-batch byte accounting once the batch is materialized and handed off.
                self.buffered_bytes = 0;
                Ok(Some(IngestRequest {
                    tenant_id,
                    batch,
                    sample_count,
                }))
            }
            other => Err(IngestError::InvalidRequest(format!(
                "unsupported IPC message type {other:?} in IngestAPI Flight stream"
            ))),
        }
    }
}

/// Verifies that every IPC buffer descriptor fits inside `body_len` and that their lengths sum
/// to at most `body_len` before decoding.
///
/// Prevents a crafted batch from pointing many misaligned buffers at the same body slice to force
/// Arrow's alignment copy to allocate far more than `max_batch_bytes`. We avoid checking
/// `RecordBatch::get_array_memory_size()` afterward because zero-copy slices of a shared IPC body
/// count the full backing buffer capacity once per slice.
fn validate_ipc_buffers(
    rb: arrow_ipc::RecordBatch<'_>,
    body_len: usize,
) -> Result<(), IngestError> {
    let Some(buffers) = rb.buffers() else {
        return Ok(());
    };
    let mut total_len: usize = 0;
    for buf in buffers.iter() {
        let offset = usize::try_from(buf.offset()).map_err(|_| {
            IngestError::InvalidRequest("IPC buffer has negative or overflowing offset".to_owned())
        })?;
        let length = usize::try_from(buf.length()).map_err(|_| {
            IngestError::InvalidRequest("IPC buffer has negative or overflowing length".to_owned())
        })?;
        if offset.checked_add(length).is_none_or(|end| end > body_len) {
            return Err(IngestError::InvalidRequest(
                "IPC buffer range exceeds frame data_body length".to_owned(),
            ));
        }
        total_len = total_len.saturating_add(length);
        if total_len > body_len {
            return Err(IngestError::InvalidRequest(
                "IPC buffer lengths exceed frame data_body length".to_owned(),
            ));
        }
    }
    Ok(())
}

/// Validates a tenant identifier consistently across [`TENANT_HEADER`], `FlightDescriptor`, and
/// [`encode_ingest_flight_data`].
///
/// Requires non-empty visible non-whitespace ASCII (`0x21..=0x7e`) without path separators (`/`,
/// `\`) or `.` / `..` traversal segments so tenant IDs remain safe in gRPC headers and storage
/// paths.
fn validate_tenant_id(tenant_id: &str, source: &str) -> Result<(), IngestError> {
    if tenant_id.is_empty()
        || tenant_id == "."
        || tenant_id == ".."
        || !tenant_id
            .bytes()
            .all(|b| (0x21..=0x7e).contains(&b) && b != b'/' && b != b'\\')
    {
        return Err(IngestError::InvalidRequest(format!(
            "{source} must be non-empty printable ASCII without whitespace, `/`, `\\`, or `.`/`..`"
        )));
    }
    Ok(())
}

fn resolve_tenant(
    descriptor: Option<&FlightDescriptor>,
    header_tenant: Option<&str>,
    default_tenant: &str,
) -> Result<String, IngestError> {
    let desc = descriptor.ok_or_else(|| {
        IngestError::InvalidRequest(format!(
            "Schema frame missing FlightDescriptor with path[0]={INGEST_API_PATH:?}"
        ))
    })?;
    if desc.r#type != DescriptorType::Path as i32 || !desc.cmd.is_empty() {
        return Err(IngestError::InvalidRequest(format!(
            "IngestAPI FlightDescriptor must be PATH with path[0]={INGEST_API_PATH:?}"
        )));
    }
    if desc.path.first().map(String::as_str) != Some(INGEST_API_PATH) {
        return Err(IngestError::InvalidRequest(format!(
            "unexpected FlightDescriptor.path[0] {:?}, expected {INGEST_API_PATH:?}",
            desc.path.first()
        )));
    }
    if desc.path.len() > 2 {
        return Err(IngestError::InvalidRequest(format!(
            "FlightDescriptor.path must have 1 or 2 segments, got {}",
            desc.path.len()
        )));
    }
    if let Some(tenant) = desc.path.get(1) {
        validate_tenant_id(tenant, "FlightDescriptor tenant path segment")?;
        // Reject mismatches so a caller-supplied descriptor cannot override an authenticated
        // proxy's `x-scope-orgid` header, including an explicit `anonymous` header.
        if let Some(hdr) = header_tenant
            && hdr != tenant
        {
            return Err(IngestError::InvalidRequest(format!(
                "FlightDescriptor tenant {tenant:?} does not match `{TENANT_HEADER}` header {hdr:?}"
            )));
        }
        return Ok(tenant.clone());
    }
    Ok(header_tenant.unwrap_or(default_tenant).to_owned())
}

/// Tonic [`FlightService`] implementation of Prometheus `IngestAPI`, accepting
/// `chunk_hot_variant_v1` batches via `do_put` and forwarding them to any [`IngestSink`].
pub struct IngestFlightService<S> {
    sink: Arc<S>,
    max_batch_bytes: usize,
    expected_schema: Option<SchemaRef>,
}

impl<S: IngestSink> IngestFlightService<S> {
    /// Creates a new `IngestAPI` Arrow Flight receiver backed by `sink`.
    #[must_use]
    pub fn new(sink: Arc<S>) -> Self {
        Self {
            sink,
            max_batch_bytes: DEFAULT_MAX_INGEST_BATCH_BYTES,
            expected_schema: None,
        }
    }

    /// Sets the maximum IPC payload bytes accepted per canonical batch.
    pub fn with_max_batch_bytes(mut self, max_bytes: usize) -> Result<Self, IngestError> {
        if max_bytes == 0 {
            return Err(IngestError::InvalidConfig(
                "max_batch_bytes must be greater than 0".to_owned(),
            ));
        }
        self.max_batch_bytes = max_bytes;
        Ok(self)
    }

    /// Enforces that incoming batches match the exact Arrow schema derived from `config`.
    #[must_use]
    pub fn with_expected_schema(mut self, config: &SchemaConfig) -> Self {
        self.expected_schema = Some(hot_variant_schema(config));
        self
    }

    /// Wraps this service into a tonic [`FlightServiceServer`] with decoding limits set to
    /// `max_batch_bytes` plus protobuf framing headroom so `push_frame` enforces the documented
    /// IPC payload limit.
    #[must_use]
    pub fn into_server(self) -> FlightServiceServer<Self> {
        // Leave room for protobuf framing and descriptor bytes so `push_frame` returns
        // `PayloadTooLarge` instead of tonic rejecting near-boundary frames with `OutOfRange`.
        let max_msg_bytes = self.max_batch_bytes.saturating_add(64 * 1024);
        FlightServiceServer::new(self).max_decoding_message_size(max_msg_bytes)
    }
}

type BoxedStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// Extracts and validates an optional [`TENANT_HEADER`] from incoming gRPC metadata.
///
/// Rejects empty, non-ASCII, and repeated headers so malformed tenant headers never fall back to
/// [`DEFAULT_TENANT_ID`].
pub fn parse_tenant_header(
    metadata: &tonic::metadata::MetadataMap,
) -> Result<Option<String>, Status> {
    let mut values = metadata.get_all(TENANT_HEADER).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(Status::invalid_argument(format!(
            "multiple `{TENANT_HEADER}` headers are not allowed"
        )));
    }
    let tenant = value.to_str().map_err(|_| {
        Status::invalid_argument(format!(
            "`{TENANT_HEADER}` header must be valid visible ASCII"
        ))
    })?;
    validate_tenant_id(tenant, &format!("`{TENANT_HEADER}` header"))
        .map_err(|e| e.grpc_status())?;
    Ok(Some(tenant.to_owned()))
}

#[tonic::async_trait]
impl<S: IngestSink> FlightService for IngestFlightService<S> {
    type HandshakeStream = BoxedStream<HandshakeResponse>;
    type ListFlightsStream = BoxedStream<FlightInfo>;
    type DoGetStream = BoxedStream<FlightData>;
    type DoPutStream = BoxedStream<PutResult>;
    type DoActionStream = BoxedStream<arrow_flight::Result>;
    type ListActionsStream = BoxedStream<ActionType>;
    type DoExchangeStream = BoxedStream<FlightData>;

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented("handshake is not supported"))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("list_flights is not supported"))
    }

    async fn get_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Err(Status::unimplemented("get_flight_info is not supported"))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("poll_flight_info is not supported"))
    }

    async fn get_schema(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented("get_schema is not supported"))
    }

    async fn do_get(
        &self,
        _request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        Err(Status::unimplemented("do_get is not supported"))
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        let header_tenant = parse_tenant_header(request.metadata())?;

        struct DoPutState<S> {
            stream: Streaming<FlightData>,
            decoder: IngestStreamDecoder,
            sink: Arc<S>,
            done: bool,
        }

        let state = DoPutState {
            stream: request.into_inner(),
            decoder: IngestStreamDecoder::with_schema(
                self.max_batch_bytes,
                self.expected_schema.clone(),
                header_tenant,
            ),
            sink: Arc::clone(&self.sink),
            done: false,
        };

        let out_stream: Self::DoPutStream =
            Box::pin(futures_util::stream::unfold(state, |mut st| async move {
                if st.done {
                    return None;
                }
                loop {
                    match st.stream.next().await {
                        Some(Err(status)) => {
                            st.done = true;
                            // Tonic rejects frames above `max_decoding_message_size` with
                            // `OutOfRange`; translate that to `PayloadTooLarge` (413) so callers
                            // still get the configured limit when exceeding the 64 KiB headroom.
                            let status = if status.code() == tonic::Code::OutOfRange {
                                IngestError::PayloadTooLarge {
                                    limit: st.decoder.max_batch_bytes,
                                }
                                .grpc_status()
                            } else {
                                status
                            };
                            return Some((Err(status), st));
                        }
                        Some(Ok(msg)) => match st.decoder.push_frame(&msg) {
                            Ok(Some(batch)) => match st.sink.ingest(batch).await {
                                Ok(written) => {
                                    return Some((
                                        Ok(PutResult {
                                            app_metadata: written.to_le_bytes().to_vec().into(),
                                        }),
                                        st,
                                    ));
                                }
                                Err(e) => {
                                    st.done = true;
                                    return Some((Err(e.grpc_status()), st));
                                }
                            },
                            Ok(None) => continue,
                            Err(e) => {
                                st.done = true;
                                return Some((Err(e.grpc_status()), st));
                            }
                        },
                        None => return None,
                    }
                }
            }));

        Ok(Response::new(out_stream))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange is not supported"))
    }

    async fn do_action(
        &self,
        _request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        Err(Status::unimplemented("do_action is not supported"))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        Err(Status::unimplemented("list_actions is not supported"))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use prometheus_schema::{ChunkBatchBuilder, STALE_NAN, STALE_NAN_BITS, Sample};
    use tonic::transport::Server;

    use super::*;

    struct RecordingSink {
        batches: Mutex<Vec<IngestRequest>>,
        fail_with: Mutex<Option<fn() -> IngestError>>,
    }

    impl RecordingSink {
        fn new() -> Self {
            Self {
                batches: Mutex::new(Vec::new()),
                fail_with: Mutex::new(None),
            }
        }

        fn failing(f: fn() -> IngestError) -> Self {
            Self {
                batches: Mutex::new(Vec::new()),
                fail_with: Mutex::new(Some(f)),
            }
        }
    }

    impl IngestSink for RecordingSink {
        fn ingest(
            &self,
            batch: IngestRequest,
        ) -> Pin<Box<dyn Future<Output = Result<u64, IngestError>> + Send + '_>> {
            Box::pin(async move {
                if let Some(err_fn) = *self.fail_with.lock().unwrap() {
                    return Err(err_fn());
                }
                let count = batch.sample_count;
                self.batches.lock().unwrap().push(batch);
                Ok(count)
            })
        }
    }

    fn sample_prom_batch(cfg: &SchemaConfig, metric_count: usize) -> RecordBatch {
        let mut builder = ChunkBatchBuilder::new(cfg.clone());
        for i in 0..metric_count {
            let name = format!("metric_{i:04}_with_a_long_descriptive_name");
            let rare_val = format!("rare-payload-value-{i:04}-{}", "x".repeat(64));
            let samples: Vec<Sample> = (0..10)
                .map(|s| {
                    let v = if i == 0 && s == 9 {
                        STALE_NAN
                    } else {
                        (i * 10 + s) as f64
                    };
                    Sample::new(1_000 + (s as i64) * 1_000, v)
                })
                .collect();
            builder
                .push_series(
                    &name,
                    [
                        ("job", "api"),
                        ("namespace", "prod"),
                        ("rare_label", rare_val.as_str()),
                    ],
                    samples,
                )
                .unwrap();
        }
        builder.finish().unwrap().batch
    }

    fn record_batch_body_bytes(frames: &[FlightData]) -> usize {
        frames.iter().skip(1).map(|f| f.data_body.len()).sum()
    }

    #[test]
    fn compact_record_batch_shrinks_sliced_views_and_samples() {
        let cfg = SchemaConfig::default();
        let full = sample_prom_batch(&cfg, 50);
        let full_body =
            record_batch_body_bytes(&encode_ingest_flight_data("tenant-a", &full).unwrap());

        // Take a 1-of-50 slice from the middle of the batch.
        let raw_slice = full.slice(25, 1);
        let raw_slice_body =
            record_batch_body_bytes(&encode_ingest_flight_data("tenant-a", &raw_slice).unwrap());
        let compacted = compact_record_batch(&raw_slice).unwrap();
        let compacted_body =
            record_batch_body_bytes(&encode_ingest_flight_data("tenant-a", &compacted).unwrap());

        assert!(
            compacted_body < raw_slice_body / 4,
            "expected compaction to drop unreferenced buffers (full={full_body}, raw_slice={raw_slice_body}, compacted={compacted_body})"
        );
        assert!(
            compacted_body < full_body / 10,
            "expected 1/50 slice data body to shrink proportionally (full={full_body}, compacted={compacted_body})"
        );

        assert_eq!(compacted, raw_slice);
        let decoded = decode_ingest_flight_data(
            &encode_ingest_flight_data("tenant-a", &compacted).unwrap(),
            DEFAULT_MAX_INGEST_BATCH_BYTES,
        )
        .unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].tenant_id, "tenant-a");
        assert_eq!(decoded[0].sample_count, 10);
        assert_eq!(decoded[0].batch.num_rows(), 1);
        assert_eq!(decoded[0].batch, raw_slice);
    }

    #[test]
    fn encode_decode_round_trip_preserves_stale_nan_and_rejects_bad_frames() {
        let cfg = SchemaConfig::default();
        let batch = sample_prom_batch(&cfg, 2);
        let frames = encode_ingest_flight_data("team-1", &batch).unwrap();
        let decoded = decode_ingest_flight_data(&frames, DEFAULT_MAX_INGEST_BATCH_BYTES).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].tenant_id, "team-1");
        assert_eq!(decoded[0].sample_count, 20);
        assert_eq!(decoded[0].batch.num_rows(), 2);

        // Verify STALE_NAN bit pattern survived Arrow IPC round-trip.
        let samples = decoded[0]
            .batch
            .column_by_name(COL_SAMPLES)
            .unwrap()
            .as_list::<i32>();
        let values = samples
            .values()
            .as_struct()
            .column(1)
            .as_primitive::<arrow_array::types::Float64Type>()
            .values();
        assert_eq!(values[9].to_bits(), STALE_NAN_BITS);

        // Invalid tenant IDs rejected on encode (same rules as header and descriptor).
        for bad_tenant in [
            "", ".", "..", "../x", "a/b", "a\\b", "a b", "a\nb", "équipe",
        ] {
            assert!(
                matches!(
                    encode_ingest_flight_data(bad_tenant, &batch),
                    Err(IngestError::InvalidRequest(_))
                ),
                "expected encode to reject tenant {bad_tenant:?}"
            );
        }

        // Oversized payload rejected on decode.
        assert!(matches!(
            decode_ingest_flight_data(&frames, 32),
            Err(IngestError::PayloadTooLarge { limit: 32 })
        ));

        // RecordBatch without preceding schema rejected.
        assert!(matches!(
            decode_ingest_flight_data(&frames[1..], DEFAULT_MAX_INGEST_BATCH_BYTES),
            Err(IngestError::InvalidRequest(_))
        ));

        // Wrong descriptor path rejected.
        let mut bad_frames = frames.clone();
        bad_frames[0].flight_descriptor = Some(FlightDescriptor {
            r#type: DescriptorType::Path as i32,
            cmd: Vec::new().into(),
            path: vec!["wrong.protocol".to_owned(), "team-1".to_owned()],
        });
        assert!(matches!(
            decode_ingest_flight_data(&bad_frames, DEFAULT_MAX_INGEST_BATCH_BYTES),
            Err(IngestError::InvalidRequest(_))
        ));

        // Missing or non-PATH (`CMD`) descriptor rejected.
        let mut missing_desc = frames.clone();
        missing_desc[0].flight_descriptor = None;
        assert!(matches!(
            decode_ingest_flight_data(&missing_desc, DEFAULT_MAX_INGEST_BATCH_BYTES),
            Err(IngestError::InvalidRequest(_))
        ));

        let mut cmd_desc = frames.clone();
        cmd_desc[0].flight_descriptor = Some(FlightDescriptor {
            r#type: DescriptorType::Cmd as i32,
            cmd: b"prometheus.ingest.v2".to_vec().into(),
            path: Vec::new(),
        });
        assert!(matches!(
            decode_ingest_flight_data(&cmd_desc, DEFAULT_MAX_INGEST_BATCH_BYTES),
            Err(IngestError::InvalidRequest(_))
        ));

        // Non-canonical schema from a peer maps to InvalidRequest (400 / InvalidArgument), not 500.
        let non_canonical = Schema::new(vec![arrow_schema::Field::new(
            "not_a_metric",
            DataType::Int64,
            false,
        )]);
        let mut dict_tracker = DictionaryTracker::new(false);
        let mut bad_schema_frame = FlightData::from(
            IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
                &non_canonical,
                &mut dict_tracker,
                &IpcWriteOptions::default(),
            ),
        );
        bad_schema_frame.flight_descriptor = Some(FlightDescriptor {
            r#type: DescriptorType::Path as i32,
            cmd: Vec::new().into(),
            path: vec![INGEST_API_PATH.to_owned(), "team-1".to_owned()],
        });
        let err = decode_ingest_flight_data(&[bad_schema_frame], DEFAULT_MAX_INGEST_BATCH_BYTES)
            .unwrap_err();
        assert!(matches!(err, IngestError::InvalidRequest(_)), "got {err:?}");

        // `chunk_hot_variant_v1` has no dictionary columns; IPC DictionaryBatch frames are rejected.
        let dict_array: arrow_array::DictionaryArray<arrow_array::types::Int32Type> =
            ["a"].into_iter().collect();
        let dict_schema = Arc::new(Schema::new(vec![arrow_schema::Field::new_dictionary(
            "k",
            DataType::Int32,
            DataType::Utf8,
            false,
        )]));
        let dict_batch =
            RecordBatch::try_new(Arc::clone(&dict_schema), vec![Arc::new(dict_array)]).unwrap();
        let mut dict_tracker = DictionaryTracker::new(false);
        let write_opts = IpcWriteOptions::default();
        let generator = IpcDataGenerator::default();
        let _ = generator.schema_to_bytes_with_dictionary_tracker(
            &dict_schema,
            &mut dict_tracker,
            &write_opts,
        );
        let mut write_ctx = IpcWriteContext::default();
        let (encoded_dicts, _) = generator
            .encode(&dict_batch, &mut dict_tracker, &write_opts, &mut write_ctx)
            .unwrap();
        assert_eq!(encoded_dicts.len(), 1);
        let dict_frame = FlightData::from(encoded_dicts.into_iter().next().unwrap());
        let err = decode_ingest_flight_data(
            &[frames[0].clone(), dict_frame],
            DEFAULT_MAX_INGEST_BATCH_BYTES,
        )
        .unwrap_err();
        assert!(matches!(err, IngestError::InvalidRequest(_)), "got {err:?}");
    }

    async fn spawn_ingest_server(
        service: IngestFlightService<RecordingSink>,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = tokio_stream_from_listener(listener);
        let handle = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(service.into_server())
                .serve_with_incoming(incoming)
                .await;
        });
        (addr, handle)
    }

    fn tokio_stream_from_listener(
        listener: tokio::net::TcpListener,
    ) -> impl Stream<Item = Result<tokio::net::TcpStream, std::io::Error>> {
        futures_util::stream::unfold(listener, |l| async move {
            let res = l.accept().await.map(|(s, _)| s);
            Some((res, l))
        })
    }

    #[tokio::test]
    async fn flight_do_put_streams_ingest_requests_and_propagates_backpressure() {
        let cfg = SchemaConfig::default();
        let sink = Arc::new(RecordingSink::new());
        let service = IngestFlightService::new(Arc::clone(&sink)).with_expected_schema(&cfg);
        let (addr, server) = spawn_ingest_server(service).await;

        let endpoint = format!("http://{addr}");
        let mut client = connect_ingest_client(endpoint).await.unwrap();

        let batch = sample_prom_batch(&cfg, 3);
        let written = send_ingest_batch(&mut client, "tenant-prod", &batch)
            .await
            .unwrap();
        assert_eq!(written, 30);

        {
            let recorded = sink.batches.lock().unwrap();
            assert_eq!(recorded.len(), 1);
            assert_eq!(recorded[0].tenant_id, "tenant-prod");
            assert_eq!(recorded[0].sample_count, 30);
        }

        // Schema mismatch rejected with InvalidArgument -> InvalidRequest.
        let other_cfg = SchemaConfig::new(["job"]).unwrap();
        let wrong_batch = sample_prom_batch(&other_cfg, 1);
        let err = send_ingest_batch(&mut client, "tenant-prod", &wrong_batch)
            .await
            .unwrap_err();
        assert!(matches!(err, IngestError::InvalidRequest(_)), "got {err:?}");
        server.abort();

        // Rate-limited sink propagates ResourceExhausted -> RateLimited.
        let rl_sink = Arc::new(RecordingSink::failing(|| {
            IngestError::RateLimited("disk 85% full".to_owned())
        }));
        let (rl_addr, rl_server) = spawn_ingest_server(IngestFlightService::new(rl_sink)).await;
        let mut rl_client = connect_ingest_client(format!("http://{rl_addr}"))
            .await
            .unwrap();
        let err = send_ingest_batch(&mut rl_client, "tenant-prod", &batch)
            .await
            .unwrap_err();
        assert!(matches!(err, IngestError::RateLimited(_)), "got {err:?}");
        rl_server.abort();

        // Unavailable sink propagates Unavailable.
        let unavail_sink = Arc::new(RecordingSink::failing(|| {
            IngestError::Unavailable("draining".to_owned())
        }));
        let (u_addr, u_server) = spawn_ingest_server(IngestFlightService::new(unavail_sink)).await;
        let mut u_client = connect_ingest_client(format!("http://{u_addr}"))
            .await
            .unwrap();
        let err = send_ingest_batch(&mut u_client, "tenant-prod", &batch)
            .await
            .unwrap_err();
        assert!(matches!(err, IngestError::Unavailable(_)), "got {err:?}");
        u_server.abort();
    }

    #[test]
    fn parse_tenant_header_rejects_empty_non_ascii_and_duplicate_values() {
        use tonic::Code;
        use tonic::metadata::MetadataMap;

        assert_eq!(parse_tenant_header(&MetadataMap::new()).unwrap(), None);

        let mut valid = MetadataMap::new();
        valid.insert(TENANT_HEADER, "tenant-a".parse().unwrap());
        assert_eq!(
            parse_tenant_header(&valid).unwrap().as_deref(),
            Some("tenant-a")
        );

        let mut empty = MetadataMap::new();
        empty.insert(TENANT_HEADER, "".parse().unwrap());
        assert_eq!(
            parse_tenant_header(&empty).unwrap_err().code(),
            Code::InvalidArgument
        );

        let mut dup = MetadataMap::new();
        dup.append(TENANT_HEADER, "tenant-a".parse().unwrap());
        dup.append(TENANT_HEADER, "tenant-b".parse().unwrap());
        assert_eq!(
            parse_tenant_header(&dup).unwrap_err().code(),
            Code::InvalidArgument
        );

        // Path traversal, separator, and whitespace tenants must be rejected in headers too.
        for bad in [".", "..", "../x", "a/b", "a\\b", "tenant a"] {
            let mut bad_hdr = MetadataMap::new();
            bad_hdr.insert(TENANT_HEADER, bad.parse().unwrap());
            assert_eq!(
                parse_tenant_header(&bad_hdr).unwrap_err().code(),
                Code::InvalidArgument,
                "expected InvalidArgument for header tenant {bad:?}"
            );
        }

        // Simulate raw HTTP/2 obs-text bytes (for example `équipe`) arriving without silent fallback.
        let mut raw_headers = MetadataMap::new().into_headers();
        raw_headers.insert(
            TENANT_HEADER,
            tonic::codegen::http::HeaderValue::from_bytes("équipe".as_bytes()).unwrap(),
        );
        let non_ascii = MetadataMap::from_headers(raw_headers);
        assert_eq!(
            parse_tenant_header(&non_ascii).unwrap_err().code(),
            Code::InvalidArgument
        );
    }

    #[test]
    fn stream_decoder_rejects_invalid_tenants() {
        for tenant in ["", ".", "..", "a/b", "a b"] {
            assert!(
                matches!(
                    IngestStreamDecoder::new(1024, None, Some(tenant.to_owned())),
                    Err(IngestError::InvalidRequest(_))
                ),
                "header tenant {tenant:?}"
            );
            let decoder = IngestStreamDecoder::new(1024, None, None).unwrap();
            assert!(
                matches!(
                    decoder.with_default_tenant(tenant),
                    Err(IngestError::InvalidConfig(_))
                ),
                "default tenant {tenant:?}"
            );
        }
        let decoder = IngestStreamDecoder::new(1024, None, Some("tenant-a".to_owned()))
            .unwrap()
            .with_default_tenant("tenant-b")
            .unwrap();
        assert_eq!(decoder.max_batch_bytes(), 1024);
    }

    #[test]
    fn resolve_tenant_rejects_header_and_descriptor_mismatch() {
        let path_only = FlightDescriptor {
            r#type: DescriptorType::Path as i32,
            cmd: Vec::new().into(),
            path: vec![INGEST_API_PATH.to_owned()],
        };
        let desc = |tenant: &str| FlightDescriptor {
            r#type: DescriptorType::Path as i32,
            cmd: Vec::new().into(),
            path: vec![INGEST_API_PATH.to_owned(), tenant.to_owned()],
        };

        assert_eq!(
            resolve_tenant(Some(&path_only), None, DEFAULT_TENANT_ID).unwrap(),
            DEFAULT_TENANT_ID
        );
        // A stream that names no tenant gets the default the receiver set, and only it.
        assert_eq!(
            resolve_tenant(Some(&path_only), None, "team-z").unwrap(),
            "team-z"
        );
        assert_eq!(
            resolve_tenant(Some(&desc("tenant-b")), None, "team-z").unwrap(),
            "tenant-b"
        );
        assert_eq!(
            resolve_tenant(Some(&path_only), Some("tenant-a"), "team-z").unwrap(),
            "tenant-a"
        );
        assert_eq!(
            resolve_tenant(Some(&path_only), Some("tenant-a"), DEFAULT_TENANT_ID).unwrap(),
            "tenant-a"
        );
        assert_eq!(
            resolve_tenant(Some(&desc("tenant-b")), None, DEFAULT_TENANT_ID).unwrap(),
            "tenant-b"
        );
        assert_eq!(
            resolve_tenant(Some(&desc("tenant-a")), Some("tenant-a"), DEFAULT_TENANT_ID).unwrap(),
            "tenant-a"
        );
        assert!(matches!(
            resolve_tenant(None, None, DEFAULT_TENANT_ID),
            Err(IngestError::InvalidRequest(_))
        ));
        assert!(matches!(
            resolve_tenant(None, Some("tenant-a"), DEFAULT_TENANT_ID),
            Err(IngestError::InvalidRequest(_))
        ));
        let cmd_desc = FlightDescriptor {
            r#type: DescriptorType::Cmd as i32,
            cmd: b"prometheus.ingest.v2".to_vec().into(),
            path: Vec::new(),
        };
        assert!(matches!(
            resolve_tenant(Some(&cmd_desc), None, DEFAULT_TENANT_ID),
            Err(IngestError::InvalidRequest(_))
        ));
        let empty_path = FlightDescriptor {
            r#type: DescriptorType::Path as i32,
            cmd: Vec::new().into(),
            path: Vec::new(),
        };
        assert!(matches!(
            resolve_tenant(Some(&empty_path), None, DEFAULT_TENANT_ID),
            Err(IngestError::InvalidRequest(_))
        ));
        let extra_segments = FlightDescriptor {
            r#type: DescriptorType::Path as i32,
            cmd: Vec::new().into(),
            path: vec![
                INGEST_API_PATH.to_owned(),
                "tenant-a".to_owned(),
                "extra".to_owned(),
            ],
        };
        assert!(matches!(
            resolve_tenant(Some(&extra_segments), None, DEFAULT_TENANT_ID),
            Err(IngestError::InvalidRequest(_))
        ));
        assert!(matches!(
            resolve_tenant(Some(&desc("tenant-b")), Some("tenant-a"), DEFAULT_TENANT_ID),
            Err(IngestError::InvalidRequest(_))
        ));
        assert!(matches!(
            resolve_tenant(
                Some(&desc("tenant-b")),
                Some(DEFAULT_TENANT_ID),
                DEFAULT_TENANT_ID
            ),
            Err(IngestError::InvalidRequest(_))
        ));
        for bad in [
            "", ".", "..", "../x", "a/b", "a\\b", "a b", "a\x07b", "équipe",
        ] {
            assert!(
                matches!(
                    resolve_tenant(Some(&desc(bad)), None, DEFAULT_TENANT_ID),
                    Err(IngestError::InvalidRequest(_))
                ),
                "expected InvalidRequest for descriptor tenant {bad:?}"
            );
        }
        assert_eq!(
            resolve_tenant(Some(&desc("team.prod_1:a")), None, DEFAULT_TENANT_ID).unwrap(),
            "team.prod_1:a"
        );
    }

    #[test]
    fn decoder_locks_stream_tenant_on_first_schema_frame() {
        let cfg = SchemaConfig::default();
        let batch = sample_prom_batch(&cfg, 1);
        let frames_a = encode_ingest_flight_data("tenant-a", &batch).unwrap();
        let frames_b = encode_ingest_flight_data("tenant-b", &batch).unwrap();

        let mut frames_anon = encode_ingest_flight_data("tenant-a", &batch).unwrap();
        frames_anon[0].flight_descriptor = Some(FlightDescriptor {
            r#type: DescriptorType::Path as i32,
            cmd: Vec::new().into(),
            path: vec![INGEST_API_PATH.to_owned()],
        });

        // Repeated Schema frame for the same tenant succeeds.
        let same_tenant: Vec<FlightData> =
            frames_a.iter().chain(frames_a.iter()).cloned().collect();
        let decoded =
            decode_ingest_flight_data(&same_tenant, DEFAULT_MAX_INGEST_BATCH_BYTES).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].tenant_id, "tenant-a");
        assert_eq!(decoded[1].tenant_id, "tenant-a");

        // Switching to a different tenant, dropping tenant to `anonymous`, or elevating from
        // `anonymous` mid-stream must all fail with `InvalidRequest`.
        for (case, stream) in [
            (
                "tenant_a_to_b",
                frames_a
                    .iter()
                    .chain(frames_b.iter())
                    .cloned()
                    .collect::<Vec<_>>(),
            ),
            (
                "tenant_a_to_anonymous",
                frames_a
                    .iter()
                    .chain(frames_anon.iter())
                    .cloned()
                    .collect::<Vec<_>>(),
            ),
            (
                "anonymous_to_tenant_a",
                frames_anon
                    .iter()
                    .chain(frames_a.iter())
                    .cloned()
                    .collect::<Vec<_>>(),
            ),
        ] {
            let err =
                decode_ingest_flight_data(&stream, DEFAULT_MAX_INGEST_BATCH_BYTES).unwrap_err();
            assert!(
                matches!(err, IngestError::InvalidRequest(_)),
                "case={case}: expected InvalidRequest, got {err:?}"
            );
        }
    }

    #[test]
    fn decoder_rejects_unexpected_columns_and_overlapping_ipc_buffers() {
        let cfg = SchemaConfig::default();
        let base = hot_variant_schema(&cfg);
        let mut extra_fields: Vec<arrow_schema::Field> =
            base.fields().iter().map(|f| f.as_ref().clone()).collect();
        extra_fields.push(arrow_schema::Field::new(
            "extra_col",
            DataType::Int64,
            false,
        ));
        let extended = Schema::new_with_metadata(extra_fields, base.metadata().clone());
        let mut dict_tracker = DictionaryTracker::new(false);
        let mut extended_frame = FlightData::from(
            IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
                &extended,
                &mut dict_tracker,
                &IpcWriteOptions::default(),
            ),
        );
        extended_frame.flight_descriptor = Some(FlightDescriptor {
            r#type: DescriptorType::Path as i32,
            cmd: Vec::new().into(),
            path: vec![INGEST_API_PATH.to_owned(), "tenant-a".to_owned()],
        });
        assert!(matches!(
            decode_ingest_flight_data(&[extended_frame], DEFAULT_MAX_INGEST_BATCH_BYTES),
            Err(IngestError::InvalidRequest(_))
        ));

        // Bogus or missing schema metadata (`prom.schema.version`, `prom.layout`, `prom.hot_labels`)
        // must also be rejected when no `expected_schema` is configured.
        let base_fields: Vec<arrow_schema::Field> =
            base.fields().iter().map(|f| f.as_ref().clone()).collect();
        let mut bogus_meta = base.metadata().clone();
        bogus_meta.insert(
            prometheus_schema::META_SCHEMA_VERSION.to_owned(),
            "bogus".to_owned(),
        );
        bogus_meta.insert(
            prometheus_schema::META_LAYOUT.to_owned(),
            "bogus".to_owned(),
        );
        let mut bad_hot_meta = base.metadata().clone();
        bad_hot_meta.insert(
            prometheus_schema::META_HOT_LABELS.to_owned(),
            "other".to_owned(),
        );
        for (case, meta) in [
            ("bogus_version_and_layout", bogus_meta),
            ("missing_metadata", Default::default()),
            ("mismatched_hot_labels", bad_hot_meta),
        ] {
            let bad_schema = Schema::new_with_metadata(base_fields.clone(), meta);
            let mut tracker = DictionaryTracker::new(false);
            let mut frame = FlightData::from(
                IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
                    &bad_schema,
                    &mut tracker,
                    &IpcWriteOptions::default(),
                ),
            );
            frame.flight_descriptor = Some(FlightDescriptor {
                r#type: DescriptorType::Path as i32,
                cmd: Vec::new().into(),
                path: vec![INGEST_API_PATH.to_owned(), "tenant-a".to_owned()],
            });
            assert!(
                matches!(
                    decode_ingest_flight_data(&[frame], DEFAULT_MAX_INGEST_BATCH_BYTES),
                    Err(IngestError::InvalidRequest(_))
                ),
                "expected InvalidRequest for case={case}"
            );
        }

        // Custom canonical hot-label sets remain accepted when no expected schema is pinned.
        let custom_cfg = SchemaConfig::new(["job"]).unwrap();
        let custom_batch = sample_prom_batch(&custom_cfg, 2);
        let custom_frames = encode_ingest_flight_data("tenant-a", &custom_batch).unwrap();
        assert_eq!(
            decode_ingest_flight_data(&custom_frames, DEFAULT_MAX_INGEST_BATCH_BYTES)
                .unwrap()
                .len(),
            1
        );

        // Aliasing multiple misaligned buffer descriptors onto the largest body slice must fail
        // before decoding when summed buffer lengths exceed `data_body.len()`.
        let batch = sample_prom_batch(&cfg, 10);
        let mut frames = encode_ingest_flight_data("tenant-a", &batch).unwrap();
        let body_len = frames[1].data_body.len();
        let mut header = frames[1].data_header.to_vec();
        let (largest_offset, largest_len, buf_bytes) = {
            let msg = arrow_ipc::root_as_message(&header).unwrap();
            let rb = msg.header_as_record_batch().unwrap();
            let raw: Vec<u8> = rb.buffers().unwrap().iter().flat_map(|b| b.0).collect();
            let largest = rb
                .buffers()
                .unwrap()
                .iter()
                .max_by_key(|b| b.length())
                .unwrap();
            (largest.offset(), largest.length(), raw)
        };
        let vec_start = header
            .windows(buf_bytes.len())
            .position(|w| w == buf_bytes.as_slice())
            .expect("buffers vector bytes must appear contiguously in IPC header");
        assert!(largest_len > 2);
        let mut aliased = [0u8; 16];
        aliased[..8].copy_from_slice(&(largest_offset + 1).to_le_bytes());
        aliased[8..].copy_from_slice(&(largest_len - 1).to_le_bytes());
        let mut rewritten = 0usize;
        for chunk in header[vec_start..vec_start + buf_bytes.len()]
            .as_chunks_mut::<16>()
            .0
        {
            *chunk = aliased;
            rewritten += 1;
            if rewritten * (largest_len as usize - 1) > body_len {
                break;
            }
        }
        assert!(
            rewritten * (largest_len as usize - 1) > body_len,
            "expected rewritten buffer sum to exceed body_len={body_len}"
        );
        frames[1].data_header = header.into();
        let err = decode_ingest_flight_data(&frames, DEFAULT_MAX_INGEST_BATCH_BYTES).unwrap_err();
        assert!(matches!(err, IngestError::InvalidRequest(_)), "got {err:?}");
        assert!(
            err.to_string().contains("exceed"),
            "expected buffer-length error, got {err}"
        );
    }

    #[test]
    fn ingest_error_from_status_distinguishes_size_limit_permanent_and_transient_codes() {
        use tonic::Code;

        assert!(matches!(
            ingest_error_from_status(IngestError::PayloadTooLarge { limit: 4096 }.grpc_status()),
            IngestError::PayloadTooLarge { limit: 4096 }
        ));
        assert!(matches!(
            ingest_error_from_status(Status::resource_exhausted("busy")),
            IngestError::RateLimited(_)
        ));
        for code in [
            Code::Unavailable,
            Code::DeadlineExceeded,
            Code::Aborted,
            Code::Cancelled,
        ] {
            assert!(
                matches!(
                    ingest_error_from_status(Status::new(code, "retry")),
                    IngestError::Unavailable(_)
                ),
                "expected Unavailable for {code:?}"
            );
        }
        // Tonic-originated transport errors carry a source error on `Code::Unknown` and are transient.
        let transport_unknown = Status::from_error(Box::new(std::io::Error::other("transport")));
        assert_eq!(transport_unknown.code(), Code::Unknown);
        assert!(matches!(
            ingest_error_from_status(transport_unknown),
            IngestError::Unavailable(_)
        ));
        for code in [
            Code::InvalidArgument,
            Code::OutOfRange,
            Code::FailedPrecondition,
            Code::AlreadyExists,
            Code::NotFound,
        ] {
            assert!(
                matches!(
                    ingest_error_from_status(Status::new(code, "bad")),
                    IngestError::InvalidRequest(_)
                ),
                "expected InvalidRequest for {code:?}"
            );
        }
        for code in [
            Code::Unimplemented,
            Code::PermissionDenied,
            Code::Unauthenticated,
            Code::Internal,
            Code::DataLoss,
            Code::Unknown,
        ] {
            assert!(
                matches!(
                    ingest_error_from_status(Status::new(code, "perm")),
                    IngestError::Internal(_)
                ),
                "expected Internal for {code:?}"
            );
        }
    }

    #[tokio::test]
    async fn flight_server_enforces_exact_max_batch_bytes_with_framing_headroom() {
        let cfg = SchemaConfig::default();
        let batch = sample_prom_batch(&cfg, 2);
        let frames = encode_ingest_flight_data("tenant-a", &batch).unwrap();
        let exact_bytes: usize = frames
            .iter()
            .map(|f| f.data_header.len() + f.data_body.len())
            .sum();

        // Exact IPC payload size succeeds despite protobuf framing and descriptor overhead.
        let ok_service = IngestFlightService::new(Arc::new(RecordingSink::new()))
            .with_max_batch_bytes(exact_bytes)
            .unwrap();
        let (ok_addr, ok_server) = spawn_ingest_server(ok_service).await;
        let mut ok_client = connect_ingest_client(format!("http://{ok_addr}"))
            .await
            .unwrap();
        assert_eq!(
            send_ingest_batch(&mut ok_client, "tenant-a", &batch)
                .await
                .unwrap(),
            20
        );
        ok_server.abort();

        // One byte over returns `PayloadTooLarge` (not tonic `OutOfRange`).
        let limit = exact_bytes - 1;
        let err_service = IngestFlightService::new(Arc::new(RecordingSink::new()))
            .with_max_batch_bytes(limit)
            .unwrap();
        let (err_addr, err_server) = spawn_ingest_server(err_service).await;
        let mut err_client = connect_ingest_client(format!("http://{err_addr}"))
            .await
            .unwrap();
        let err = send_ingest_batch(&mut err_client, "tenant-a", &batch)
            .await
            .unwrap_err();
        assert!(
            matches!(err, IngestError::PayloadTooLarge { limit: got } if got == limit),
            "expected PayloadTooLarge {{ limit: {limit} }}, got {err:?}"
        );
        err_server.abort();

        // Well over the limit (> 64 KiB past `max_batch_bytes`) hits tonic's decode cap and must
        // still return `PayloadTooLarge` (413), not `InvalidRequest` (400).
        let huge_batch = sample_prom_batch(&cfg, 500);
        let huge_frames = encode_ingest_flight_data("tenant-a", &huge_batch).unwrap();
        let huge_frame_bytes = huge_frames
            .iter()
            .map(|f| f.data_header.len() + f.data_body.len())
            .max()
            .unwrap();
        let small_limit = 16 * 1024usize;
        assert!(
            huge_frame_bytes > small_limit + 64 * 1024,
            "test fixture must exceed tonic's 64 KiB framing headroom (frame={huge_frame_bytes})"
        );
        let huge_service = IngestFlightService::new(Arc::new(RecordingSink::new()))
            .with_max_batch_bytes(small_limit)
            .unwrap();
        let (huge_addr, huge_server) = spawn_ingest_server(huge_service).await;
        let mut huge_client = connect_ingest_client(format!("http://{huge_addr}"))
            .await
            .unwrap();
        let err = send_ingest_batch(&mut huge_client, "tenant-a", &huge_batch)
            .await
            .unwrap_err();
        assert!(
            matches!(err, IngestError::PayloadTooLarge { limit: got } if got == small_limit),
            "expected PayloadTooLarge {{ limit: {small_limit} }}, got {err:?}"
        );
        huge_server.abort();
    }

    #[tokio::test]
    async fn single_stream_multiple_batches_reset_per_batch_byte_accounting() {
        let cfg = SchemaConfig::default();
        let batch1 = sample_prom_batch(&cfg, 2);
        let batch2 = sample_prom_batch(&cfg, 3);
        let frames1 = encode_ingest_flight_data("tenant-a", &batch1).unwrap();
        let frames2 = encode_ingest_flight_data("tenant-a", &batch2).unwrap();

        let frame_bytes = |f: &FlightData| f.data_header.len() + f.data_body.len();
        let first_batch_bytes = frame_bytes(&frames1[0]) + frame_bytes(&frames1[1]);
        let second_batch_bytes = frame_bytes(&frames2[1]);
        let limit = first_batch_bytes.max(second_batch_bytes);
        assert!(
            first_batch_bytes + second_batch_bytes > limit,
            "combined stream bytes must exceed per-batch limit so removing buffered_bytes reset fails"
        );

        let stream_frames = vec![frames1[0].clone(), frames1[1].clone(), frames2[1].clone()];

        // Pure decoder path: both batches decode under the per-batch limit.
        let decoded = decode_ingest_flight_data(&stream_frames, limit).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].tenant_id, "tenant-a");
        assert_eq!(decoded[0].sample_count, 20);
        assert_eq!(decoded[0].batch, batch1);
        assert_eq!(decoded[1].tenant_id, "tenant-a");
        assert_eq!(decoded[1].sample_count, 30);
        assert_eq!(decoded[1].batch, batch2);

        // Live Flight `do_put` path: both batches are ingested and acknowledged in order.
        let sink = Arc::new(RecordingSink::new());
        let service = IngestFlightService::new(Arc::clone(&sink))
            .with_max_batch_bytes(limit)
            .unwrap();
        let (addr, server) = spawn_ingest_server(service).await;
        let mut client = connect_ingest_client(format!("http://{addr}"))
            .await
            .unwrap();
        let mut acks = client
            .do_put(Request::new(futures_util::stream::iter(stream_frames)))
            .await
            .unwrap()
            .into_inner();
        let ack1 = acks.message().await.unwrap().expect("first batch ack");
        let ack2 = acks.message().await.unwrap().expect("second batch ack");
        assert!(acks.message().await.unwrap().is_none());
        assert_eq!(
            u64::from_le_bytes(ack1.app_metadata.as_ref().try_into().unwrap()),
            20
        );
        assert_eq!(
            u64::from_le_bytes(ack2.app_metadata.as_ref().try_into().unwrap()),
            30
        );
        let recorded = sink.batches.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        assert_eq!(recorded[0].batch, batch1);
        assert_eq!(recorded[1].batch, batch2);
        server.abort();
    }

    #[derive(serde::Deserialize)]
    struct WireFixtureFrame {
        descriptor_type: Option<i32>,
        descriptor_path: Vec<String>,
        data_header_hex: String,
        data_body_hex: String,
        app_metadata_hex: String,
    }

    #[derive(serde::Deserialize)]
    struct WireFixture {
        tenant_id: String,
        sample_count: u64,
        ack_le_hex: String,
        frames: Vec<WireFixtureFrame>,
    }

    fn decode_hex(hex: &str) -> Vec<u8> {
        let (pairs, rem) = hex.as_bytes().as_chunks::<2>();
        assert!(rem.is_empty(), "odd hex length");
        pairs
            .iter()
            .map(|pair| {
                let s = std::str::from_utf8(pair).unwrap();
                u8::from_str_radix(s, 16).unwrap()
            })
            .collect()
    }

    struct FixedAckSink(u64);

    impl IngestSink for FixedAckSink {
        fn ingest(
            &self,
            _request: IngestRequest,
        ) -> Pin<Box<dyn Future<Output = Result<u64, IngestError>> + Send + '_>> {
            let written = self.0;
            Box::pin(async move { Ok(written) })
        }
    }

    #[tokio::test]
    async fn decodes_frozen_ingest_api_v1_wire_and_ack_fixture() {
        let fixture: WireFixture =
            serde_json::from_str(include_str!("../tests/fixtures/ingest_api_v1.json")).unwrap();
        let fixture_frames: Vec<FlightData> = fixture
            .frames
            .iter()
            .map(|f| FlightData {
                flight_descriptor: f.descriptor_type.map(|r#type| FlightDescriptor {
                    r#type,
                    cmd: Vec::new().into(),
                    path: f.descriptor_path.clone(),
                }),
                data_header: decode_hex(&f.data_header_hex).into(),
                data_body: decode_hex(&f.data_body_hex).into(),
                app_metadata: decode_hex(&f.app_metadata_hex).into(),
            })
            .collect();
        let expected_ack = decode_hex(&fixture.ack_le_hex);

        // Build the expected batch independently without calling `encode_ingest_flight_data`.
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        builder
            .push_series(
                "http_requests_total",
                [("job", "api"), ("namespace", "prod"), ("extra", "v1")],
                [
                    Sample::new(1_700_000_000_000, 42.5),
                    Sample::new(1_700_000_015_000, STALE_NAN),
                ],
            )
            .unwrap();
        let expected_batch = builder.finish().unwrap().batch;

        // Decode the checked-in v1 wire stream directly.
        let decoded =
            decode_ingest_flight_data(&fixture_frames, DEFAULT_MAX_INGEST_BATCH_BYTES).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].tenant_id, fixture.tenant_id);
        assert_eq!(decoded[0].sample_count, fixture.sample_count);
        assert_eq!(decoded[0].batch, expected_batch);
        let values = decoded[0]
            .batch
            .column_by_name(COL_SAMPLES)
            .unwrap()
            .as_list::<i32>()
            .values()
            .as_struct()
            .column(1)
            .as_primitive::<arrow_array::types::Float64Type>()
            .values();
        assert_eq!(values[0], 42.5);
        assert_eq!(values[1].to_bits(), STALE_NAN_BITS);

        // Stream the frozen v1 frames to a live server and check the exact wire ack bytes.
        let sink = Arc::new(RecordingSink::new());
        let (addr, server) = spawn_ingest_server(IngestFlightService::new(Arc::clone(&sink))).await;
        let mut client = connect_ingest_client(format!("http://{addr}"))
            .await
            .unwrap();
        let mut acks = client
            .do_put(Request::new(futures_util::stream::iter(
                fixture_frames.clone(),
            )))
            .await
            .unwrap()
            .into_inner();
        let ack = acks.message().await.unwrap().expect("fixture ack");
        assert!(acks.message().await.unwrap().is_none());
        assert_eq!(ack.app_metadata.as_ref(), expected_ack.as_slice());
        server.abort();

        // Catch symmetric ack endianness flips by verifying a multi-byte LE value independently on
        // the server encoder and client decoder.
        const MULTI_BYTE_COUNT: u64 = 0x0102_0304_0506_0708;
        const MULTI_BYTE_LE: [u8; 8] = [0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01];

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fixed_addr = listener.local_addr().unwrap();
        let fixed_server = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(
                    IngestFlightService::new(Arc::new(FixedAckSink(MULTI_BYTE_COUNT)))
                        .into_server(),
                )
                .serve_with_incoming(tokio_stream_from_listener(listener))
                .await;
        });
        let mut fixed_client = connect_ingest_client(format!("http://{fixed_addr}"))
            .await
            .unwrap();
        let mut fixed_acks = fixed_client
            .do_put(Request::new(futures_util::stream::iter(fixture_frames)))
            .await
            .unwrap()
            .into_inner();
        let fixed_ack = fixed_acks.message().await.unwrap().expect("fixed ack");
        assert_eq!(fixed_ack.app_metadata.as_ref(), &MULTI_BYTE_LE);
        fixed_server.abort();

        let mock_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock_listener.local_addr().unwrap();
        let mock_server = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(FlightServiceServer::new(MockFlightService {
                    do_put: MockDoPut::StaticAcks(vec![MULTI_BYTE_LE.to_vec()]),
                }))
                .serve_with_incoming(tokio_stream_from_listener(mock_listener))
                .await;
        });
        let mut mock_client = connect_ingest_client(format!("http://{mock_addr}"))
            .await
            .unwrap();
        let decoded_count = send_ingest_batch(&mut mock_client, "team-fixture", &expected_batch)
            .await
            .unwrap();
        assert_eq!(decoded_count, MULTI_BYTE_COUNT);
        mock_server.abort();
    }

    enum MockDoPut {
        StaticAcks(Vec<Vec<u8>>),
        NeverReturn,
        ReturnError(Status),
    }

    struct MockFlightService {
        do_put: MockDoPut,
    }

    #[tonic::async_trait]
    impl FlightService for MockFlightService {
        type HandshakeStream = BoxedStream<HandshakeResponse>;
        type ListFlightsStream = BoxedStream<FlightInfo>;
        type DoGetStream = BoxedStream<FlightData>;
        type DoPutStream = BoxedStream<PutResult>;
        type DoActionStream = BoxedStream<arrow_flight::Result>;
        type ListActionsStream = BoxedStream<ActionType>;
        type DoExchangeStream = BoxedStream<FlightData>;

        async fn handshake(
            &self,
            _: Request<Streaming<HandshakeRequest>>,
        ) -> Result<Response<Self::HandshakeStream>, Status> {
            unimplemented!()
        }
        async fn list_flights(
            &self,
            _: Request<Criteria>,
        ) -> Result<Response<Self::ListFlightsStream>, Status> {
            unimplemented!()
        }
        async fn get_flight_info(
            &self,
            _: Request<FlightDescriptor>,
        ) -> Result<Response<FlightInfo>, Status> {
            unimplemented!()
        }
        async fn poll_flight_info(
            &self,
            _: Request<FlightDescriptor>,
        ) -> Result<Response<PollInfo>, Status> {
            unimplemented!()
        }
        async fn get_schema(
            &self,
            _: Request<FlightDescriptor>,
        ) -> Result<Response<SchemaResult>, Status> {
            unimplemented!()
        }
        async fn do_get(&self, _: Request<Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
            unimplemented!()
        }
        async fn do_put(
            &self,
            request: Request<Streaming<FlightData>>,
        ) -> Result<Response<Self::DoPutStream>, Status> {
            match &self.do_put {
                MockDoPut::NeverReturn => std::future::pending().await,
                MockDoPut::ReturnError(status) => Err(status.clone()),
                MockDoPut::StaticAcks(acks) => {
                    let incoming = request.into_inner();
                    let acks = std::collections::VecDeque::from(acks.clone());
                    let out: Self::DoPutStream = Box::pin(futures_util::stream::unfold(
                        (incoming, acks, false),
                        |(mut incoming, mut pending, mut drained)| async move {
                            if !drained {
                                while matches!(incoming.next().await, Some(Ok(_))) {}
                                drained = true;
                            }
                            let next = pending.pop_front()?;
                            Some((
                                Ok(PutResult {
                                    app_metadata: next.into(),
                                }),
                                (incoming, pending, drained),
                            ))
                        },
                    ));
                    Ok(Response::new(out))
                }
            }
        }
        async fn do_exchange(
            &self,
            _: Request<Streaming<FlightData>>,
        ) -> Result<Response<Self::DoExchangeStream>, Status> {
            unimplemented!()
        }
        async fn do_action(
            &self,
            _: Request<Action>,
        ) -> Result<Response<Self::DoActionStream>, Status> {
            unimplemented!()
        }
        async fn list_actions(
            &self,
            _: Request<Empty>,
        ) -> Result<Response<Self::ListActionsStream>, Status> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn send_ingest_batch_requires_exactly_one_eight_byte_ack() {
        let cfg = SchemaConfig::default();
        let batch = sample_prom_batch(&cfg, 1);
        let one = 10u64.to_le_bytes().to_vec();

        let cases: Vec<(&str, Vec<Vec<u8>>, bool)> = vec![
            ("missing_ack", vec![], true),
            ("short_ack", vec![vec![1, 2, 3, 4]], false),
            ("long_ack", vec![vec![0; 9]], false),
            ("duplicate_ack", vec![one.clone(), one], false),
        ];

        for (name, acks, expect_unavailable) in cases {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let incoming = tokio_stream_from_listener(listener);
            let server = tokio::spawn(async move {
                let _ = Server::builder()
                    .add_service(FlightServiceServer::new(MockFlightService {
                        do_put: MockDoPut::StaticAcks(acks),
                    }))
                    .serve_with_incoming(incoming)
                    .await;
            });
            let mut client = connect_ingest_client(format!("http://{addr}"))
                .await
                .unwrap();
            let err = send_ingest_batch(&mut client, "tenant-a", &batch)
                .await
                .unwrap_err();
            if expect_unavailable {
                assert!(
                    matches!(err, IngestError::Unavailable(_)),
                    "case={name}: expected Unavailable, got {err:?}"
                );
            } else {
                assert!(
                    matches!(err, IngestError::Internal(_)),
                    "case={name}: expected Internal, got {err:?}"
                );
            }
            server.abort();
        }
    }

    struct HangingSink;

    impl IngestSink for HangingSink {
        fn ingest(
            &self,
            _batch: IngestRequest,
        ) -> Pin<Box<dyn Future<Output = Result<u64, IngestError>> + Send + '_>> {
            Box::pin(std::future::pending())
        }
    }

    #[tokio::test]
    async fn send_ingest_batch_with_timeout_bounds_stalled_ack_and_rejects_zero() {
        let cfg = SchemaConfig::default();
        let batch = sample_prom_batch(&cfg, 1);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = tokio_stream_from_listener(listener);
        let service = IngestFlightService::new(Arc::new(HangingSink));
        let server = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(service.into_server())
                .serve_with_incoming(incoming)
                .await;
        });
        let mut client = connect_ingest_client(format!("http://{addr}"))
            .await
            .unwrap();

        assert!(matches!(
            send_ingest_batch_with_timeout(&mut client, "tenant-a", &batch, Duration::ZERO).await,
            Err(IngestError::InvalidConfig(_))
        ));

        let err = send_ingest_batch_with_timeout(
            &mut client,
            "tenant-a",
            &batch,
            Duration::from_millis(50),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, IngestError::Unavailable(_)), "got {err:?}");
        server.abort();
    }

    #[tokio::test]
    async fn send_ingest_batch_maps_header_timeout_and_dropped_socket_to_unavailable() {
        let cfg = SchemaConfig::default();
        let batch = sample_prom_batch(&cfg, 1);

        // Case 1: server whose `do_put` never sends response headers triggers tonic's client-side
        // request timeout (`Code::Cancelled` / "Timeout expired"). Pin a shorter `Endpoint`
        // timeout than the outer `tokio::time::timeout` so tonic's timeout fires deterministically.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = tokio_stream_from_listener(listener);
        let server = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(FlightServiceServer::new(MockFlightService {
                    do_put: MockDoPut::NeverReturn,
                }))
                .serve_with_incoming(incoming)
                .await;
        });
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .timeout(Duration::from_millis(50))
            .connect()
            .await
            .unwrap();
        let mut client = FlightServiceClient::new(channel);
        let err =
            send_ingest_batch_with_timeout(&mut client, "tenant-a", &batch, Duration::from_secs(5))
                .await
                .unwrap_err();
        assert!(
            matches!(&err, IngestError::Unavailable(msg) if !msg.contains("IngestAPI send timed out")),
            "expected tonic Cancelled timeout to map to Unavailable, got {err:?}"
        );
        server.abort();

        // Case 2: peer that accepts the HTTP/2 connection and drops the TCP socket mid-request
        // triggers tonic's transport error (`Code::Unknown` / "transport error").
        let drop_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let drop_addr = drop_listener.local_addr().unwrap();
        let drop_peer = tokio::spawn(async move {
            let (stream, _) = drop_listener.accept().await.unwrap();
            // Send an empty HTTP/2 server SETTINGS frame so the client completes the handshake
            // and writes the `do_put` request before we drop the socket.
            let server_settings: [u8; 9] = [0, 0, 0, 4, 0, 0, 0, 0, 0];
            let mut written = 0;
            while written < server_settings.len() {
                stream.writable().await.unwrap();
                match stream.try_write(&server_settings[written..]) {
                    Ok(n) => written += n,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                    Err(_) => return,
                }
            }
            let mut total_read = 0usize;
            let mut buf = [0u8; 512];
            while total_read <= 256 {
                stream.readable().await.unwrap();
                match stream.try_read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => total_read += n,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                    Err(_) => break,
                }
            }
            drop(stream);
        });
        let mut drop_client = connect_ingest_client(format!("http://{drop_addr}"))
            .await
            .unwrap();
        let err = send_ingest_batch_with_timeout(
            &mut drop_client,
            "tenant-a",
            &batch,
            Duration::from_secs(5),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(
                &err,
                IngestError::Unavailable(msg)
                    if !msg.is_empty()
                        && !msg.contains("IngestAPI send timed out")
                        && !msg.contains("without an acknowledgment")
            ),
            "expected dropped-socket transport error to map to Unavailable, got {err:?}"
        );
        drop_peer.await.unwrap();

        // Case 3: a remote server returning `Code::Unknown` over the wire has no local source
        // error and must map to permanent `Internal`, not retryable `Unavailable`.
        let unk_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let unk_addr = unk_listener.local_addr().unwrap();
        let unk_incoming = tokio_stream_from_listener(unk_listener);
        let unk_server = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(FlightServiceServer::new(MockFlightService {
                    do_put: MockDoPut::ReturnError(Status::unknown("unexpected handler panic")),
                }))
                .serve_with_incoming(unk_incoming)
                .await;
        });
        let mut unk_client = connect_ingest_client(format!("http://{unk_addr}"))
            .await
            .unwrap();
        let err = send_ingest_batch(&mut unk_client, "tenant-a", &batch)
            .await
            .unwrap_err();
        assert!(
            matches!(err, IngestError::Internal(_)),
            "expected remote Code::Unknown to map to Internal, got {err:?}"
        );
        unk_server.abort();
    }
}
