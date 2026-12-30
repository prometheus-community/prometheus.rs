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

//! Arrow Flight `do_put` server handler for streaming OTAP metric batches.
//!
//! Enabled via the optional `flight` feature so core builds without gRPC stay lean.
//! Uses standard Arrow Flight `do_put` IPC framing (`FlightDescriptor::cmd` or `otap.payload_type`
//! schema metadata to identify each [`OtapPayloadType`], and [`OTAP_FLUSH_APP_METADATA`] to delimit
//! multi-batch flushes on one stream) rather than `otel-arrow`'s protobuf `BatchArrowRecords` RPC.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions};
use arrow_schema::Schema;
use futures_util::{Stream, StreamExt};
use prometheus_schema::PromBatch;
use tonic::codec::CompressionEncoding;
use tonic::{Request, Response, Status, Streaming};

use crate::error::IngestError;
use crate::ingest_api::validate_ipc_buffers;
use crate::otap::{OtapConfig, OtapMetricBatch, OtapNormalizer, OtapPayloadType};
use crate::schema::IngestStats;

/// Schema metadata key identifying the [`OtapPayloadType`] discriminant on a `FlightData` schema.
pub const OTAP_PAYLOAD_TYPE_METADATA_KEY: &str = "otap.payload_type";

/// `FlightData.app_metadata` marker requesting immediate normalization and flush of buffered tables.
pub const OTAP_FLUSH_APP_METADATA: &[u8] = b"flush";

/// Caller-supplied async sink receiving normalized canonical [`PromBatch`]es from Arrow Flight.
pub trait OtapBatchSink: Send + Sync + 'static {
    /// Handles a normalized canonical [`PromBatch`] and its [`IngestStats`].
    fn ingest(
        &self,
        batch: PromBatch,
        stats: IngestStats,
    ) -> Pin<Box<dyn Future<Output = Result<(), IngestError>> + Send + '_>>;
}

fn payload_descriptor(kind: OtapPayloadType) -> FlightDescriptor {
    FlightDescriptor {
        r#type: DescriptorType::Cmd as i32,
        cmd: kind.as_i32().to_string().into_bytes().into(),
        path: Vec::new(),
    }
}

struct EncodedTableState {
    schema: Arc<Schema>,
    dict_tracker: DictionaryTracker,
}

/// Stateful per-stream encoder emitting `Schema` and `DictionaryBatch` frames once per table and
/// only `RecordBatch` frames on subsequent batches while schemas and dictionaries remain unchanged.
///
/// Replacement `DictionaryBatch` frames (non-delta) are emitted when dictionary values change, and
/// a fresh `Schema` resets a table's tracker when its schema changes. Every frame carries
/// `FlightDescriptor::cmd` set to its decimal [`OtapPayloadType`] discriminant when routing a table
/// without an immediately preceding `Schema`.
#[derive(Default)]
pub struct OtapFlightStreamEncoder {
    write_options: IpcWriteOptions,
    generator: IpcDataGenerator,
    tables: HashMap<OtapPayloadType, EncodedTableState>,
}

impl OtapFlightStreamEncoder {
    /// Creates an empty stateful encoder with no cached schemas or dictionaries.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Encodes all non-empty tables of `otap` into `FlightData` messages on this stream.
    pub fn encode(&mut self, otap: &OtapMetricBatch) -> Result<Vec<FlightData>, IngestError> {
        let mut out = Vec::new();
        for (kind, batch) in otap.iter_tables() {
            if batch.num_rows() == 0 {
                continue;
            }
            let schema_changed = self
                .tables
                .get(&kind)
                .is_none_or(|st| st.schema.as_ref() != batch.schema().as_ref());
            let entry = if schema_changed {
                let mut dict_tracker = DictionaryTracker::new(false);
                let schema_ipc = self.generator.schema_to_bytes_with_dictionary_tracker(
                    batch.schema().as_ref(),
                    &mut dict_tracker,
                    &self.write_options,
                );
                let mut schema_flight = FlightData::from(schema_ipc);
                schema_flight.flight_descriptor = Some(payload_descriptor(kind));
                out.push(schema_flight);
                self.tables.insert(
                    kind,
                    EncodedTableState {
                        schema: batch.schema(),
                        dict_tracker,
                    },
                );
                self.tables.get_mut(&kind).expect("just inserted")
            } else {
                self.tables.get_mut(&kind).expect("checked present")
            };

            let mut write_context = IpcWriteContext::default();
            let (encoded_dicts, encoded_batch) = self
                .generator
                .encode(
                    batch,
                    &mut entry.dict_tracker,
                    &self.write_options,
                    &mut write_context,
                )
                .map_err(|e| IngestError::Schema(e.into()))?;
            let mut need_descriptor = !schema_changed;
            for dict in encoded_dicts {
                let mut frame = FlightData::from(dict);
                if need_descriptor {
                    frame.flight_descriptor = Some(payload_descriptor(kind));
                    need_descriptor = false;
                }
                out.push(frame);
            }
            let mut batch_frame = FlightData::from(encoded_batch);
            if need_descriptor {
                batch_frame.flight_descriptor = Some(payload_descriptor(kind));
            }
            out.push(batch_frame);
        }
        Ok(out)
    }
}

/// Encodes all non-empty tables of an [`OtapMetricBatch`] into stateless Arrow Flight `FlightData`
/// messages (one `Schema` plus any dictionaries and `RecordBatch` per table).
pub fn encode_otap_flight_data(otap: &OtapMetricBatch) -> Result<Vec<FlightData>, IngestError> {
    OtapFlightStreamEncoder::new().encode(otap)
}

fn parse_descriptor_cmd(
    descriptor: Option<&FlightDescriptor>,
) -> Result<Option<OtapPayloadType>, IngestError> {
    let Some(desc) = descriptor.filter(|d| !d.cmd.is_empty()) else {
        return Ok(None);
    };
    let raw = std::str::from_utf8(&desc.cmd).map_err(|e| {
        IngestError::InvalidRequest(format!("invalid UTF-8 in FlightDescriptor.cmd: {e}"))
    })?;
    let code: i32 = raw.trim().parse().map_err(|e| {
        IngestError::InvalidRequest(format!(
            "invalid OTAP payload type in FlightDescriptor.cmd {raw:?}: {e}"
        ))
    })?;
    let kind = OtapPayloadType::from_i32(code).ok_or_else(|| {
        IngestError::InvalidRequest(format!("unsupported OTAP payload type {code}"))
    })?;
    Ok(Some(kind))
}

/// Parses an [`OtapPayloadType`] from a `FlightDescriptor::cmd` or Arrow `Schema` metadata.
fn resolve_payload_type(
    descriptor: Option<&FlightDescriptor>,
    schema: &Schema,
) -> Result<OtapPayloadType, IngestError> {
    if let Some(kind) = parse_descriptor_cmd(descriptor)? {
        return Ok(kind);
    }

    if let Some(raw) = schema.metadata().get(OTAP_PAYLOAD_TYPE_METADATA_KEY) {
        let code: i32 = raw.trim().parse().map_err(|e| {
            IngestError::InvalidRequest(format!(
                "invalid OTAP payload type in schema metadata {raw:?}: {e}"
            ))
        })?;
        return OtapPayloadType::from_i32(code).ok_or_else(|| {
            IngestError::InvalidRequest(format!("unsupported OTAP payload type {code}"))
        });
    }

    Err(IngestError::InvalidRequest(format!(
        "OTAP Flight stream missing payload type in FlightDescriptor.cmd or schema metadata `{OTAP_PAYLOAD_TYPE_METADATA_KEY}`"
    )))
}

/// Arrow Flight `do_put` receiver normalizing incoming OTAP tables into canonical [`PromBatch`]es
/// and forwarding them to `S`.
pub struct OtapFlightService<S> {
    config: OtapConfig,
    sink: Arc<S>,
}

impl<S: OtapBatchSink> OtapFlightService<S> {
    /// Creates a new Arrow Flight service backed by `sink`.
    #[must_use]
    pub fn new(config: OtapConfig, sink: Arc<S>) -> Self {
        Self { config, sink }
    }

    /// Wraps this service into a tonic [`FlightServiceServer`] with Zstd transport compression and
    /// decoding message limits aligned to [`OtapConfig::max_batch_bytes`].
    #[must_use]
    pub fn into_server(self) -> FlightServiceServer<Self> {
        let max_msg_bytes = self.config.max_batch_bytes();
        // tonic enforces `max_decoding_message_size` on decompressed bytes, bounding Zstd bombs.
        FlightServiceServer::new(self)
            .max_decoding_message_size(max_msg_bytes)
            .accept_compressed(CompressionEncoding::Zstd)
            .send_compressed(CompressionEncoding::Zstd)
    }
}

type BoxedStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// Cached per-table Arrow IPC schema and dictionaries retained across flushes on one stream.
struct ActiveTableDecoder {
    payload_type: OtapPayloadType,
    schema: Arc<Schema>,
    dictionaries_by_id: HashMap<i64, ArrayRef>,
    dict_bytes_by_id: HashMap<i64, usize>,
    dict_bytes: usize,
    seen_dicts_in_batch: HashSet<i64>,
}

impl ActiveTableDecoder {
    fn from_schema_msg(msg: &FlightData) -> Result<Self, IngestError> {
        let schema = Arc::new(
            Schema::try_from(msg)
                .map_err(|e| IngestError::InvalidRequest(format!("invalid Flight schema: {e}")))?,
        );
        let payload_type = resolve_payload_type(msg.flight_descriptor.as_ref(), &schema)?;
        Ok(Self {
            payload_type,
            schema,
            dictionaries_by_id: HashMap::new(),
            dict_bytes_by_id: HashMap::new(),
            dict_bytes: 0,
            seen_dicts_in_batch: HashSet::new(),
        })
    }

    fn decode_message(
        &mut self,
        msg: &FlightData,
        message: arrow_ipc::Message<'_>,
        buffered_bytes: &mut usize,
        cached_dict_bytes: &mut usize,
        max_batch_bytes: usize,
    ) -> Result<Option<RecordBatch>, IngestError> {
        let meta_bytes = msg.data_header.len().saturating_add(msg.app_metadata.len());
        let body_bytes = msg.data_body.len();
        // Compressed IPC is rejected below, so uncompressed `data_body` bounds decoded buffer size;
        // counting wire bytes once (dictionary bodies in `cached_dict_bytes`, everything else in
        // `buffered_bytes`) avoids double-counting wire and decoded Arrow memory.
        match message.header_type() {
            arrow_ipc::MessageHeader::DictionaryBatch => {
                let dict_batch = message.header_as_dictionary_batch().ok_or_else(|| {
                    IngestError::InvalidRequest("missing IPC dictionary batch header".to_owned())
                })?;
                if dict_batch.isDelta() {
                    return Err(IngestError::InvalidRequest(
                        "delta IPC dictionary batches are not supported".to_owned(),
                    ));
                }
                if dict_batch.data().and_then(|d| d.compression()).is_some() {
                    return Err(IngestError::InvalidRequest(
                        "compressed IPC dictionary batches are not supported".to_owned(),
                    ));
                }
                let dict_id = dict_batch.id();
                if !self.seen_dicts_in_batch.insert(dict_id) {
                    return Err(IngestError::InvalidRequest(format!(
                        "duplicate IPC dictionary id {dict_id} for table {:?}",
                        self.payload_type
                    )));
                }
                let prev_bytes = self.dict_bytes_by_id.get(&dict_id).copied().unwrap_or(0);
                let next_cached = cached_dict_bytes
                    .saturating_sub(prev_bytes)
                    .saturating_add(body_bytes);
                let next_buffered = buffered_bytes.saturating_add(meta_bytes);
                if next_cached.saturating_add(next_buffered) > max_batch_bytes {
                    return Err(IngestError::PayloadTooLarge {
                        limit: max_batch_bytes,
                    });
                }
                if let Some(data) = dict_batch.data() {
                    validate_ipc_buffers(data, body_bytes)?;
                }
                // `FlightData.data_body` is a `bytes::Bytes`; cloning it hands ownership to Arrow
                // with an O(1) refcount bump instead of copying the IPC body buffer.
                let body = arrow_buffer::Buffer::from(msg.data_body.clone());
                arrow_ipc::reader::read_dictionary(
                    &body,
                    dict_batch,
                    &self.schema,
                    &mut self.dictionaries_by_id,
                    &message.version(),
                )
                .map_err(|e| {
                    IngestError::InvalidRequest(format!("invalid IPC dictionary batch: {e}"))
                })?;
                self.dict_bytes_by_id.insert(dict_id, body_bytes);
                self.dict_bytes = self
                    .dict_bytes
                    .saturating_sub(prev_bytes)
                    .saturating_add(body_bytes);
                *cached_dict_bytes = next_cached;
                *buffered_bytes = next_buffered;
                Ok(None)
            }
            arrow_ipc::MessageHeader::RecordBatch => {
                let record_batch = message.header_as_record_batch().ok_or_else(|| {
                    IngestError::InvalidRequest("missing IPC record batch header".to_owned())
                })?;
                if record_batch.compression().is_some() {
                    return Err(IngestError::InvalidRequest(
                        "compressed IPC record batches are not supported".to_owned(),
                    ));
                }
                let next_buffered = buffered_bytes
                    .saturating_add(meta_bytes)
                    .saturating_add(body_bytes);
                if cached_dict_bytes.saturating_add(next_buffered) > max_batch_bytes {
                    return Err(IngestError::PayloadTooLarge {
                        limit: max_batch_bytes,
                    });
                }
                validate_ipc_buffers(record_batch, body_bytes)?;
                let body = arrow_buffer::Buffer::from(msg.data_body.clone());
                let batch = arrow_ipc::reader::read_record_batch(
                    &body,
                    record_batch,
                    Arc::clone(&self.schema),
                    &self.dictionaries_by_id,
                    None,
                    &message.version(),
                )
                .map_err(|e| {
                    IngestError::InvalidRequest(format!("invalid IPC record batch: {e}"))
                })?;
                *buffered_bytes = next_buffered;
                Ok(Some(batch))
            }
            other => Err(IngestError::InvalidRequest(format!(
                "unexpected IPC message header in OTAP Flight stream: {other:?}"
            ))),
        }
    }
}

/// Stateful, bounded decoder accumulating Arrow Flight IPC frames into [`OtapMetricBatch`]es while
/// retaining each table's Arrow schema and dictionaries across flushes on the same stream.
pub struct OtapFlightStreamDecoder {
    decoders: HashMap<OtapPayloadType, ActiveTableDecoder>,
    active_type: Option<OtapPayloadType>,
    pending_batch: OtapMetricBatch,
    buffered_bytes: usize,
    cached_dict_bytes: usize,
    max_batch_bytes: usize,
}

impl OtapFlightStreamDecoder {
    /// Creates a stateful decoder enforcing `max_batch_bytes` across cached dictionaries plus
    /// buffered bytes in the active batch.
    pub fn new(max_batch_bytes: usize) -> Result<Self, IngestError> {
        if max_batch_bytes == 0 {
            return Err(IngestError::InvalidConfig(
                "max_batch_bytes must be greater than zero".to_owned(),
            ));
        }
        Ok(Self {
            decoders: HashMap::new(),
            active_type: None,
            pending_batch: OtapMetricBatch::default(),
            buffered_bytes: 0,
            cached_dict_bytes: 0,
            max_batch_bytes,
        })
    }

    /// Feeds one `FlightData` frame into the stream decoder.
    pub fn push_frame(&mut self, msg: &FlightData) -> Result<(), IngestError> {
        let frame_bytes = msg
            .data_header
            .len()
            .saturating_add(msg.data_body.len())
            .saturating_add(msg.app_metadata.len());

        if msg.data_header.is_empty() {
            if !msg.data_body.is_empty() {
                return Err(IngestError::InvalidRequest(
                    "FlightData frame with empty data_header cannot carry non-empty data_body"
                        .to_owned(),
                ));
            }
            self.buffered_bytes = self.buffered_bytes.saturating_add(frame_bytes);
            if self.cached_dict_bytes.saturating_add(self.buffered_bytes) > self.max_batch_bytes {
                return Err(IngestError::PayloadTooLarge {
                    limit: self.max_batch_bytes,
                });
            }
            return Ok(());
        }

        let message = arrow_ipc::root_as_message(&msg.data_header[..])
            .map_err(|e| IngestError::InvalidRequest(format!("invalid IPC message header: {e}")))?;

        if message.header_type() == arrow_ipc::MessageHeader::Schema {
            let next_buffered = self.buffered_bytes.saturating_add(frame_bytes);
            if next_buffered > self.max_batch_bytes {
                return Err(IngestError::PayloadTooLarge {
                    limit: self.max_batch_bytes,
                });
            }
            let dec = ActiveTableDecoder::from_schema_msg(msg)?;
            let kind = dec.payload_type;
            if self.pending_batch.has_table(kind) {
                return Err(IngestError::InvalidRequest(format!(
                    "duplicate OTAP table {kind:?} received before flush"
                )));
            }
            let prev_dict_bytes = self.decoders.get(&kind).map_or(0, |old| old.dict_bytes);
            let next_cached = self.cached_dict_bytes.saturating_sub(prev_dict_bytes);
            if next_cached.saturating_add(next_buffered) > self.max_batch_bytes {
                return Err(IngestError::PayloadTooLarge {
                    limit: self.max_batch_bytes,
                });
            }
            self.cached_dict_bytes = next_cached;
            self.buffered_bytes = next_buffered;
            self.decoders.insert(kind, dec);
            self.active_type = Some(kind);
            return Ok(());
        }

        let target_type = match parse_descriptor_cmd(msg.flight_descriptor.as_ref())? {
            Some(kind) => {
                self.active_type = Some(kind);
                kind
            }
            None => self.active_type.ok_or_else(|| {
                IngestError::InvalidRequest(
                    "received Flight data frame before schema header".to_owned(),
                )
            })?,
        };
        let dec = self.decoders.get_mut(&target_type).ok_or_else(|| {
            IngestError::InvalidRequest(format!(
                "received Flight data frame for {target_type:?} before schema header"
            ))
        })?;
        if let Some(batch) = dec.decode_message(
            msg,
            message,
            &mut self.buffered_bytes,
            &mut self.cached_dict_bytes,
            self.max_batch_bytes,
        )? {
            if self.pending_batch.has_table(target_type) {
                return Err(IngestError::InvalidRequest(format!(
                    "duplicate OTAP table {target_type:?} received before flush"
                )));
            }
            self.pending_batch.set_table(target_type, batch);
        }
        Ok(())
    }

    /// Drains all pending tables for the current flush while retaining cached schemas and
    /// dictionaries for subsequent batches on the stream.
    pub fn take_batch(&mut self) -> OtapMetricBatch {
        self.active_type = None;
        self.buffered_bytes = 0;
        for dec in self.decoders.values_mut() {
            dec.seen_dicts_in_batch.clear();
        }
        std::mem::take(&mut self.pending_batch)
    }

    /// Convenience helper decoding a complete batch's frames and draining the resulting batch.
    pub fn decode_batch(&mut self, frames: &[FlightData]) -> Result<OtapMetricBatch, IngestError> {
        for frame in frames {
            self.push_frame(frame)?;
        }
        Ok(self.take_batch())
    }
}

/// Decodes a single stateless batch of Arrow Flight `FlightData` frames (as emitted by
/// [`encode_otap_flight_data`]) into an [`OtapMetricBatch`], enforcing `max_batch_bytes`.
pub fn decode_otap_flight_data(
    frames: &[FlightData],
    max_batch_bytes: usize,
) -> Result<OtapMetricBatch, IngestError> {
    OtapFlightStreamDecoder::new(max_batch_bytes)?.decode_batch(frames)
}

#[tonic::async_trait]
impl<S: OtapBatchSink> FlightService for OtapFlightService<S> {
    type HandshakeStream = BoxedStream<HandshakeResponse>;
    type ListFlightsStream = BoxedStream<FlightInfo>;
    type DoGetStream = BoxedStream<FlightData>;
    type DoPutStream = BoxedStream<PutResult>;
    type DoExchangeStream = BoxedStream<FlightData>;
    type DoActionStream = BoxedStream<arrow_flight::Result>;
    type ListActionsStream = BoxedStream<ActionType>;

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
        struct DoPutState<S> {
            stream: Streaming<FlightData>,
            assembler: OtapFlightStreamDecoder,
            normalizer: OtapNormalizer,
            sink: Arc<S>,
            done: bool,
        }

        let assembler = match OtapFlightStreamDecoder::new(self.config.max_batch_bytes()) {
            Ok(a) => a,
            Err(e) => return Err(e.grpc_status()),
        };
        let state = DoPutState {
            stream: request.into_inner(),
            assembler,
            normalizer: OtapNormalizer::new(self.config.clone()),
            sink: Arc::clone(&self.sink),
            done: false,
        };

        // Drive incoming frames and flush acks incrementally so bidirectional Flight clients can
        // await each `PutResult` without deadlocking or buffering unbounded acks until stream EOF.
        let out_stream: Self::DoPutStream =
            Box::pin(futures_util::stream::unfold(state, |mut st| async move {
                if st.done {
                    return None;
                }

                loop {
                    match st.stream.next().await {
                        Some(Err(status)) => {
                            st.done = true;
                            return Some((Err(status), st));
                        }
                        Some(Ok(msg)) => {
                            let flush_requested =
                                msg.app_metadata.as_ref() == OTAP_FLUSH_APP_METADATA;

                            if let Err(e) = st.assembler.push_frame(&msg) {
                                st.done = true;
                                return Some((Err(e.grpc_status()), st));
                            }

                            if flush_requested {
                                // Unconditionally drain the assembler on flush so orphan
                                // attribute-only tables can never leak into the next batch, and
                                // always ack so clients awaiting one PutResult per flush never hang.
                                let batch_to_flush = st.assembler.take_batch();
                                let written = if batch_to_flush.is_empty() {
                                    0u64
                                } else {
                                    let (normalized, stats) =
                                        match st.normalizer.normalize(&batch_to_flush) {
                                            Ok(n) => n,
                                            Err(e) => {
                                                st.done = true;
                                                return Some((Err(e.grpc_status()), st));
                                            }
                                        };
                                    let written = stats.written_samples;
                                    if let Err(e) = st.sink.ingest(normalized, stats).await {
                                        st.done = true;
                                        return Some((Err(e.grpc_status()), st));
                                    }
                                    written
                                };
                                return Some((
                                    Ok(PutResult {
                                        app_metadata: written.to_le_bytes().to_vec().into(),
                                    }),
                                    st,
                                ));
                            }
                        }
                        None => {
                            st.done = true;
                            let batch_to_flush = st.assembler.take_batch();
                            if batch_to_flush.is_empty() {
                                return None;
                            }
                            let (normalized, stats) = match st.normalizer.normalize(&batch_to_flush)
                            {
                                Ok(n) => n,
                                Err(e) => return Some((Err(e.grpc_status()), st)),
                            };
                            let written = stats.written_samples;
                            if let Err(e) = st.sink.ingest(normalized, stats).await {
                                return Some((Err(e.grpc_status()), st));
                            }
                            return Some((
                                Ok(PutResult {
                                    app_metadata: written.to_le_bytes().to_vec().into(),
                                }),
                                st,
                            ));
                        }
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
    use std::collections::HashMap;
    use std::sync::Mutex;

    use arrow_array::{
        Array, DictionaryArray, Float64Array, Int8Array, Int64Array, StringArray, StructArray,
        TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array,
    };
    use arrow_flight::flight_service_client::FlightServiceClient;
    use arrow_schema::{DataType, Field, Fields, TimeUnit};
    use tokio::net::TcpListener;
    use tonic::transport::Server;

    use super::*;

    struct CollectingSink {
        batches: Mutex<Vec<(PromBatch, IngestStats)>>,
    }

    impl OtapBatchSink for CollectingSink {
        fn ingest(
            &self,
            batch: PromBatch,
            stats: IngestStats,
        ) -> Pin<Box<dyn Future<Output = Result<(), IngestError>> + Send + '_>> {
            self.batches.lock().unwrap().push((batch, stats));
            Box::pin(async { Ok(()) })
        }
    }

    fn sample_otap_batch() -> OtapMetricBatch {
        let plain = HashMap::from([("encoding".to_owned(), "plain".to_owned())]);
        let res_fields = Fields::from(vec![
            Field::new("id", DataType::UInt16, false).with_metadata(plain.clone()),
        ]);
        let res_struct = StructArray::new(
            res_fields.clone(),
            vec![Arc::new(UInt16Array::from(vec![0u16])) as arrow_array::ArrayRef],
            None,
        );
        let metrics = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt16, false).with_metadata(plain.clone()),
                Field::new("resource", DataType::Struct(res_fields), false),
                Field::new("metric_type", DataType::UInt8, false),
                Field::new("name", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(res_struct),
                Arc::new(UInt8Array::from(vec![2u8])),
                Arc::new(StringArray::from(vec!["up"])),
            ],
        )
        .unwrap();

        let dp = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, false).with_metadata(plain.clone()),
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain.clone()),
                Field::new(
                    "time_unix_nano",
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                    false,
                ),
                Field::new("double_value", DataType::Float64, false),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32])),
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(
                    TimestampNanosecondArray::from(vec![1_700_000_000_000_000_000i64])
                        .with_timezone("UTC"),
                ),
                Arc::new(Float64Array::from(vec![1.0])),
            ],
        )
        .unwrap();

        let dp_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32])),
                Arc::new(StringArray::from(vec!["job"])),
                Arc::new(UInt8Array::from(vec![1u8])),
                Arc::new(StringArray::from(vec![Some("api")])),
            ],
        )
        .unwrap();

        OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, metrics)
            .with_table(OtapPayloadType::NumberDataPoints, dp)
            .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs)
    }

    #[tokio::test]
    async fn flight_do_put_streams_and_normalizes_otap_batch() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let sink = Arc::new(CollectingSink {
            batches: Mutex::new(Vec::new()),
        });
        let svc = OtapFlightService::new(OtapConfig::default(), Arc::clone(&sink));

        let server_task = tokio::spawn(async move {
            let incoming = futures_util::stream::unfold(listener, |l| async move {
                match l.accept().await {
                    Ok((stream, _)) => Some((Ok::<_, std::io::Error>(stream), l)),
                    Err(e) => Some((Err(e), l)),
                }
            });
            let _ = Server::builder()
                .add_service(svc.into_server())
                .serve_with_incoming(incoming)
                .await;
        });

        let endpoint = format!("http://{addr}");
        let channel = tonic::transport::Endpoint::from_shared(endpoint)
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = FlightServiceClient::new(channel);
        let frames = encode_otap_flight_data(&sample_otap_batch()).unwrap();

        let resp = client
            .do_put(futures_util::stream::iter(frames))
            .await
            .unwrap();
        let mut acks = resp.into_inner();
        let ack = acks.message().await.unwrap().unwrap();
        let written = u64::from_le_bytes(ack.app_metadata.as_ref().try_into().unwrap());
        assert_eq!(written, 1);

        let received = sink.batches.lock().unwrap();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].0.batch.num_rows(), 1);
        assert_eq!(received[0].1.written_samples, 1);

        server_task.abort();
    }

    /// Minimal single-producer async queue for testing incremental bidirectional Flight streaming
    /// without enabling `tokio/sync`.
    struct TestChannelState<T> {
        queue: std::collections::VecDeque<T>,
        closed: bool,
        waker: Option<std::task::Waker>,
    }

    struct TestSender<T>(Arc<Mutex<TestChannelState<T>>>);
    struct TestReceiver<T>(Arc<Mutex<TestChannelState<T>>>);

    fn test_channel<T>() -> (TestSender<T>, TestReceiver<T>) {
        let state = Arc::new(Mutex::new(TestChannelState {
            queue: std::collections::VecDeque::new(),
            closed: false,
            waker: None,
        }));
        (TestSender(Arc::clone(&state)), TestReceiver(state))
    }

    impl<T> TestSender<T> {
        fn send(&self, item: T) {
            let mut st = self.0.lock().unwrap();
            st.queue.push_back(item);
            if let Some(w) = st.waker.take() {
                w.wake();
            }
        }

        fn close(&self) {
            let mut st = self.0.lock().unwrap();
            st.closed = true;
            if let Some(w) = st.waker.take() {
                w.wake();
            }
        }
    }

    impl<T: Unpin> Stream for TestReceiver<T> {
        type Item = T;

        fn poll_next(
            self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            let mut st = self.0.lock().unwrap();
            if let Some(item) = st.queue.pop_front() {
                return std::task::Poll::Ready(Some(item));
            }
            if st.closed {
                return std::task::Poll::Ready(None);
            }
            st.waker = Some(cx.waker().clone());
            std::task::Poll::Pending
        }
    }

    async fn spawn_flight_server<S: OtapBatchSink>(
        config: OtapConfig,
        sink: Arc<S>,
    ) -> (
        FlightServiceClient<tonic::transport::Channel>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let svc = OtapFlightService::new(config, sink);
        let server_task = tokio::spawn(async move {
            let incoming = futures_util::stream::unfold(listener, |l| async move {
                match l.accept().await {
                    Ok((stream, _)) => Some((Ok::<_, std::io::Error>(stream), l)),
                    Err(e) => Some((Err(e), l)),
                }
            });
            let _ = Server::builder()
                .add_service(svc.into_server())
                .serve_with_incoming(incoming)
                .await;
        });
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        (FlightServiceClient::new(channel), server_task)
    }

    fn dict_otap_batch_with_resource(svc_name: &str) -> OtapMetricBatch {
        use arrow_array::DictionaryArray;
        use arrow_array::types::{UInt8Type, UInt16Type};

        let plain = HashMap::from([("encoding".to_owned(), "plain".to_owned())]);
        let res_fields = Fields::from(vec![
            Field::new("id", DataType::UInt16, false).with_metadata(plain.clone()),
        ]);
        let metrics = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt16, false).with_metadata(plain.clone()),
                Field::new("resource", DataType::Struct(res_fields.clone()), false),
                Field::new("name", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(StructArray::new(
                    res_fields,
                    vec![Arc::new(UInt16Array::from(vec![0u16])) as arrow_array::ArrayRef],
                    None,
                )),
                Arc::new(StringArray::from(vec!["requests_total"])),
            ],
        )
        .unwrap();

        let dp = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, false).with_metadata(plain.clone()),
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain.clone()),
                Field::new("time_unix_nano", DataType::Int64, false),
                Field::new("double_value", DataType::Float64, false),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32])),
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(Int64Array::from(vec![1_700_000_000_000_000_000i64])),
                Arc::new(Float64Array::from(vec![7.0])),
            ],
        )
        .unwrap();

        let key_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8]),
            Arc::new(StringArray::from(vec!["method"])),
        )
        .unwrap();
        let val_dict = DictionaryArray::<UInt16Type>::try_new(
            UInt16Array::from(vec![0u16]),
            Arc::new(StringArray::from(vec!["POST"])),
        )
        .unwrap();
        let dp_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt32, false).with_metadata(plain.clone()),
                Field::new("key", key_dict.data_type().clone(), false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", val_dict.data_type().clone(), true),
            ])),
            vec![
                Arc::new(UInt32Array::from(vec![0u32])),
                Arc::new(key_dict),
                Arc::new(UInt8Array::from(vec![1u8])),
                Arc::new(val_dict),
            ],
        )
        .unwrap();

        let res_attrs = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_id", DataType::UInt16, false).with_metadata(plain),
                Field::new("key", DataType::Utf8, false),
                Field::new("type", DataType::UInt8, false),
                Field::new("str", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(UInt16Array::from(vec![0u16])),
                Arc::new(StringArray::from(vec!["service.name"])),
                Arc::new(UInt8Array::from(vec![1u8])),
                Arc::new(StringArray::from(vec![Some(svc_name)])),
            ],
        )
        .unwrap();

        OtapMetricBatch::default()
            .with_table(OtapPayloadType::UnivariateMetrics, metrics)
            .with_table(OtapPayloadType::NumberDataPoints, dp)
            .with_table(OtapPayloadType::NumberDpAttrs, dp_attrs)
            .with_table(OtapPayloadType::ResourceAttrs, res_attrs)
    }

    #[tokio::test]
    async fn flight_do_put_handles_dict_batches_incremental_multi_flush_and_stale_attr_isolation() {
        let sink = Arc::new(CollectingSink {
            batches: Mutex::new(Vec::new()),
        });
        let (mut client, server_task) =
            spawn_flight_server(OtapConfig::default(), Arc::clone(&sink)).await;

        let (tx, rx) = test_channel::<FlightData>();
        let resp = client.do_put(rx).await.unwrap();
        let mut acks = resp.into_inner();

        // Batch 1: dictionary-encoded NumberDpAttrs + ResourceAttrs, flushed before stream EOF.
        let batch1 = dict_otap_batch_with_resource("tenant-a");
        let mut frames1 = encode_otap_flight_data(&batch1).unwrap();
        frames1.last_mut().unwrap().app_metadata = OTAP_FLUSH_APP_METADATA.to_vec().into();
        for f in frames1 {
            tx.send(f);
        }
        // Awaiting ack before sending batch 2 proves incremental streaming does not deadlock.
        let ack1 = acks.message().await.unwrap().unwrap();
        assert_eq!(
            u64::from_le_bytes(ack1.app_metadata.as_ref().try_into().unwrap()),
            1
        );

        // Orphan attribute-only flush: must drain pending attributes so they do not poison batch 2
        // and still emit a `written = 0` ack so clients awaiting one ack per flush do not hang.
        let orphan = OtapMetricBatch::default().with_table(
            OtapPayloadType::ResourceAttrs,
            batch1.resource_attrs.clone().unwrap(),
        );
        let mut orphan_frames = encode_otap_flight_data(&orphan).unwrap();
        orphan_frames.last_mut().unwrap().app_metadata = OTAP_FLUSH_APP_METADATA.to_vec().into();
        for f in orphan_frames {
            tx.send(f);
        }
        let orphan_ack = acks.message().await.unwrap().unwrap();
        assert_eq!(
            u64::from_le_bytes(orphan_ack.app_metadata.as_ref().try_into().unwrap()),
            0
        );

        // Standalone empty flush frame (e.g. empty scrape) must also ack with `written = 0`.
        tx.send(FlightData {
            app_metadata: OTAP_FLUSH_APP_METADATA.to_vec().into(),
            ..Default::default()
        });
        let empty_ack = acks.message().await.unwrap().unwrap();
        assert_eq!(
            u64::from_le_bytes(empty_ack.app_metadata.as_ref().try_into().unwrap()),
            0
        );

        // Batch 2: uses `otap.payload_type` schema metadata (no FlightDescriptor.cmd) and no
        // ResourceAttrs; verifies metadata fallback AND no leaked `job="tenant-a"` from orphan.
        let batch2 = sample_otap_batch();
        let write_options = IpcWriteOptions::default();
        let generator = IpcDataGenerator::default();
        for (kind, tbl) in batch2.iter_tables() {
            let mut meta = tbl.schema().metadata().clone();
            meta.insert(
                OTAP_PAYLOAD_TYPE_METADATA_KEY.to_owned(),
                kind.as_i32().to_string(),
            );
            let tagged_schema = Schema::new_with_metadata(tbl.schema().fields().clone(), meta);
            let tagged_batch =
                RecordBatch::try_new(Arc::new(tagged_schema), tbl.columns().to_vec()).unwrap();
            let mut tracker = DictionaryTracker::new(false);
            let schema_ipc = generator.schema_to_bytes_with_dictionary_tracker(
                tagged_batch.schema().as_ref(),
                &mut tracker,
                &write_options,
            );
            tx.send(FlightData::from(schema_ipc));
            let mut ctx = IpcWriteContext::default();
            let (dicts, encoded) = generator
                .encode(&tagged_batch, &mut tracker, &write_options, &mut ctx)
                .unwrap();
            for d in dicts {
                tx.send(FlightData::from(d));
            }
            tx.send(FlightData::from(encoded));
        }
        // Standalone flush frame with empty data_header.
        tx.send(FlightData {
            app_metadata: OTAP_FLUSH_APP_METADATA.to_vec().into(),
            ..Default::default()
        });
        let ack2 = acks.message().await.unwrap().unwrap();
        assert_eq!(
            u64::from_le_bytes(ack2.app_metadata.as_ref().try_into().unwrap()),
            1
        );

        tx.close();
        assert!(acks.message().await.unwrap().is_none());

        let (expected1, _) = OtapNormalizer::default().normalize(&batch1).unwrap();
        let (expected2, _) = OtapNormalizer::default().normalize(&batch2).unwrap();
        let received = sink.batches.lock().unwrap();
        assert_eq!(received.len(), 2);
        assert_eq!(received[0].0.batch, expected1.batch);
        assert_eq!(received[1].0.batch, expected2.batch);

        // Verify direct `decode_otap_flight_data` round-trip too.
        let encoded = encode_otap_flight_data(&batch1).unwrap();
        let decoded = decode_otap_flight_data(&encoded, 1024 * 1024).unwrap();
        let (renormalized, _) = OtapNormalizer::default().normalize(&decoded).unwrap();
        assert_eq!(renormalized.batch, expected1.batch);

        server_task.abort();
    }

    struct FailingSink {
        err_kind: &'static str,
    }

    impl OtapBatchSink for FailingSink {
        fn ingest(
            &self,
            _batch: PromBatch,
            _stats: IngestStats,
        ) -> Pin<Box<dyn Future<Output = Result<(), IngestError>> + Send + '_>> {
            let err = match self.err_kind {
                "invalid" => IngestError::InvalidRequest("rejected by sink".into()),
                "large" => IngestError::PayloadTooLarge { limit: 16 },
                _ => IngestError::InvalidConfig("broken sink".into()),
            };
            Box::pin(async move { Err(err) })
        }
    }

    #[test]
    fn decoder_rejects_overlapping_ipc_buffers() {
        const ROWS: usize = 64;
        const COLUMN_BYTES: usize = ROWS * size_of::<i64>();

        let column: ArrayRef = Arc::new(Int64Array::from(vec![7; ROWS]));
        let columns = || ["a", "b", "c", "d"].map(|name| (name, Arc::clone(&column)));
        let dict_values = StructArray::from(RecordBatch::try_from_iter(columns()).unwrap());
        let dict: ArrayRef = Arc::new(DictionaryArray::new(
            Int8Array::from(vec![0; ROWS]),
            Arc::new(dict_values),
        ));
        let table =
            RecordBatch::try_from_iter(columns().into_iter().chain([("dict", dict)])).unwrap();
        let frames = encode_otap_flight_data(
            &OtapMetricBatch::default().with_table(OtapPayloadType::NumberDataPoints, table),
        )
        .unwrap();
        assert_eq!(frames.len(), 3, "schema, dictionary, and record batch");
        decode_otap_flight_data(&frames, usize::MAX).unwrap();

        // Point all `Int64` buffers at the same misaligned range of a body that holds only one.
        for frame in [1, 2] {
            let mut frames = frames.clone();
            let mut header = frames[frame].data_header.to_vec();
            let message = arrow_ipc::root_as_message(&header).unwrap();
            let batch = message
                .header_as_dictionary_batch()
                .and_then(|dict| dict.data())
                .or_else(|| message.header_as_record_batch())
                .unwrap();
            let descriptors: Vec<u8> = batch.buffers().unwrap().iter().flat_map(|b| b.0).collect();
            let start = header
                .windows(descriptors.len())
                .position(|w| w == descriptors)
                .unwrap();
            for descriptor in header[start..start + descriptors.len()]
                .as_chunks_mut::<16>()
                .0
            {
                let len = i64::from_le_bytes(descriptor[8..].try_into().unwrap());
                let offset = i64::from(len == COLUMN_BYTES as i64);
                descriptor[..8].copy_from_slice(&offset.to_le_bytes());
            }
            frames[frame].data_header = header.into();
            frames[frame].data_body = vec![0; COLUMN_BYTES + 1].into();

            let err = decode_otap_flight_data(&frames, usize::MAX).unwrap_err();
            assert!(
                matches!(&err, IngestError::InvalidRequest(msg) if msg.contains("lengths exceed")),
                "frame {frame}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn flight_do_put_rejects_malformed_duplicate_oversized_and_failing_sink_streams() {
        use tonic::Code;

        let sink = Arc::new(CollectingSink {
            batches: Mutex::new(Vec::new()),
        });
        let (mut client, server_task) =
            spawn_flight_server(OtapConfig::default(), Arc::clone(&sink)).await;

        let valid_frames = encode_otap_flight_data(&sample_otap_batch()).unwrap();

        // 1. Data frame before schema header -> InvalidArgument.
        let err = client
            .do_put(futures_util::stream::iter(vec![valid_frames[1].clone()]))
            .await
            .unwrap()
            .into_inner()
            .message()
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);

        // 2. Empty data_header with non-empty data_body -> InvalidArgument.
        let err = client
            .do_put(futures_util::stream::iter(vec![FlightData {
                data_body: vec![1, 2, 3].into(),
                ..Default::default()
            }]))
            .await
            .unwrap()
            .into_inner()
            .message()
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);

        // 3. Duplicate table sent twice before flush -> InvalidArgument.
        let mut dup_frames = valid_frames.clone();
        dup_frames.extend(valid_frames.iter().cloned());
        let err = client
            .do_put(futures_util::stream::iter(dup_frames))
            .await
            .unwrap()
            .into_inner()
            .message()
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);

        // 4. Unknown payload type in FlightDescriptor.cmd -> InvalidArgument.
        let mut bad_type = valid_frames[0].clone();
        bad_type.flight_descriptor = Some(FlightDescriptor {
            r#type: DescriptorType::Cmd as i32,
            cmd: b"999".to_vec().into(),
            path: Vec::new(),
        });
        let err = client
            .do_put(futures_util::stream::iter(vec![bad_type]))
            .await
            .unwrap()
            .into_inner()
            .message()
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);

        // 5. Exceeding max_batch_bytes -> ResourceExhausted.
        let small_cfg = OtapConfig::default().with_max_batch_bytes(64).unwrap();
        assert_eq!(
            decode_otap_flight_data(&valid_frames, 64)
                .unwrap_err()
                .grpc_status()
                .code(),
            Code::ResourceExhausted
        );
        let (mut small_client, small_server) =
            spawn_flight_server(small_cfg, Arc::clone(&sink)).await;
        let err = match small_client
            .do_put(futures_util::stream::iter(valid_frames.clone()))
            .await
        {
            Ok(resp) => resp.into_inner().message().await.unwrap_err(),
            Err(e) => e,
        };
        assert!(
            matches!(err.code(), Code::ResourceExhausted | Code::OutOfRange),
            "unexpected status: {err}"
        );
        small_server.abort();

        // 6. Sink error mapping preserves client vs size vs internal status codes.
        for (kind, expected) in [
            ("invalid", Code::InvalidArgument),
            ("large", Code::ResourceExhausted),
            ("internal", Code::Internal),
        ] {
            let (mut c, srv) = spawn_flight_server(
                OtapConfig::default(),
                Arc::new(FailingSink { err_kind: kind }),
            )
            .await;
            let err = c
                .do_put(futures_util::stream::iter(valid_frames.clone()))
                .await
                .unwrap()
                .into_inner()
                .message()
                .await
                .unwrap_err();
            assert_eq!(err.code(), expected, "sink kind={kind}");
            srv.abort();
        }

        // 7. Unsupported Flight RPCs return Unimplemented.
        assert_eq!(
            client
                .handshake(futures_util::stream::empty())
                .await
                .unwrap_err()
                .code(),
            Code::Unimplemented
        );
        assert_eq!(
            client
                .list_flights(Criteria::default())
                .await
                .unwrap_err()
                .code(),
            Code::Unimplemented
        );
        assert_eq!(
            client
                .get_flight_info(FlightDescriptor::default())
                .await
                .unwrap_err()
                .code(),
            Code::Unimplemented
        );
        assert_eq!(
            client
                .poll_flight_info(FlightDescriptor::default())
                .await
                .unwrap_err()
                .code(),
            Code::Unimplemented
        );
        assert_eq!(
            client
                .get_schema(FlightDescriptor::default())
                .await
                .unwrap_err()
                .code(),
            Code::Unimplemented
        );
        assert_eq!(
            client.do_get(Ticket::default()).await.unwrap_err().code(),
            Code::Unimplemented
        );
        assert_eq!(
            client
                .do_exchange(futures_util::stream::empty())
                .await
                .unwrap_err()
                .code(),
            Code::Unimplemented
        );
        assert_eq!(
            client
                .do_action(Action::default())
                .await
                .unwrap_err()
                .code(),
            Code::Unimplemented
        );
        assert_eq!(
            client.list_actions(Empty {}).await.unwrap_err().code(),
            Code::Unimplemented
        );

        server_task.abort();
    }

    #[tokio::test]
    async fn flight_do_put_supports_stateful_dictionary_reuse_replacement_and_zstd() {
        let sink = Arc::new(CollectingSink {
            batches: Mutex::new(Vec::new()),
        });
        let (client, server_task) =
            spawn_flight_server(OtapConfig::default(), Arc::clone(&sink)).await;
        let mut client = client
            .send_compressed(CompressionEncoding::Zstd)
            .accept_compressed(CompressionEncoding::Zstd);

        let (tx, rx) = test_channel();
        let mut acks = client.do_put(rx).await.unwrap().into_inner();
        let mut encoder = OtapFlightStreamEncoder::new();

        // Batch 1: emits Schema + DictionaryBatch + RecordBatch frames.
        let batch1 = dict_otap_batch_with_resource("tenant-a");
        let mut frames1 = encoder.encode(&batch1).unwrap();
        frames1.last_mut().unwrap().app_metadata = OTAP_FLUSH_APP_METADATA.to_vec().into();
        for f in frames1 {
            tx.send(f);
        }
        let ack1 = acks.message().await.unwrap().unwrap();
        assert_eq!(ack1.app_metadata.as_ref(), 1u64.to_le_bytes());

        // Batch 2: identical schema and dictionaries -> RecordBatch frames only.
        let mut frames2 = encoder.encode(&batch1).unwrap();
        assert!(
            frames2.iter().all(|f| {
                arrow_ipc::root_as_message(&f.data_header)
                    .unwrap()
                    .header_type()
                    == arrow_ipc::MessageHeader::RecordBatch
            }),
            "expected RecordBatch-only frames on steady-state batch, got {} frames",
            frames2.len()
        );
        frames2.last_mut().unwrap().app_metadata = OTAP_FLUSH_APP_METADATA.to_vec().into();
        for f in frames2 {
            tx.send(f);
        }
        let ack2 = acks.message().await.unwrap().unwrap();
        assert_eq!(ack2.app_metadata.as_ref(), 1u64.to_le_bytes());

        // Batch 3: changed dictionary value -> replacement DictionaryBatch updates label value.
        let batch3 = dict_otap_batch_with_resource("tenant-b");
        let mut frames3 = encoder.encode(&batch3).unwrap();
        frames3.last_mut().unwrap().app_metadata = OTAP_FLUSH_APP_METADATA.to_vec().into();
        for f in frames3 {
            tx.send(f);
        }
        let ack3 = acks.message().await.unwrap().unwrap();
        assert_eq!(ack3.app_metadata.as_ref(), 1u64.to_le_bytes());
        tx.close();
        assert!(acks.message().await.unwrap().is_none());

        {
            let batches = sink.batches.lock().unwrap();
            assert_eq!(batches.len(), 3);
            assert_eq!(batches[0].0.batch, batches[1].0.batch);
            assert_ne!(batches[1].0.batch, batches[2].0.batch);
            let mut expected_b3 = OtapNormalizer::new(OtapConfig::default());
            assert_eq!(
                batches[2].0.batch,
                expected_b3.normalize(&batch3).unwrap().0.batch
            );
        }

        // Cached dictionaries count against max_batch_bytes on subsequent batches,
        // without double-counting wire and decoded bytes on the initial or steady-state batch.
        let mut dec = OtapFlightStreamDecoder::new(1024 * 1024).unwrap();
        let full = encode_otap_flight_data(&batch1).unwrap();
        let total_wire: usize = full
            .iter()
            .map(|f| f.data_header.len() + f.data_body.len() + f.app_metadata.len())
            .sum();
        dec.decode_batch(&full).unwrap();
        let cached = dec.cached_dict_bytes;
        assert!(cached > 0);
        // Exact wire budget must succeed (previously failed below ~2x wire due to double-counting).
        decode_otap_flight_data(&full, total_wire).unwrap();
        // One byte under exact wire budget must fail with PayloadTooLarge.
        assert!(matches!(
            decode_otap_flight_data(&full, total_wire - 1),
            Err(IngestError::PayloadTooLarge { .. })
        ));
        let mut tight = OtapFlightStreamDecoder::new(cached).unwrap();
        assert!(matches!(
            tight.decode_batch(&full),
            Err(IngestError::PayloadTooLarge { .. })
        ));

        // Large single RecordBatch over half of max_batch_bytes must pass both tonic and decoder.
        let big_n = 2_048usize;
        let big_dp = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, false)
                    .with_metadata(HashMap::from([("encoding".to_owned(), "plain".to_owned())])),
                Field::new("parent_id", DataType::UInt16, false)
                    .with_metadata(HashMap::from([("encoding".to_owned(), "plain".to_owned())])),
                Field::new("time_unix_nano", DataType::Int64, false),
                Field::new("double_value", DataType::Float64, false),
            ])),
            vec![
                Arc::new(UInt32Array::from((0..big_n as u32).collect::<Vec<_>>())),
                Arc::new(UInt16Array::from(vec![0u16; big_n])),
                Arc::new(Int64Array::from(
                    (0..big_n as i64)
                        .map(|i| 1_700_000_000_000_000_000 + i * 1_000_000)
                        .collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(vec![1.0; big_n])),
            ],
        )
        .unwrap();
        let big_batch = OtapMetricBatch::default()
            .with_table(
                OtapPayloadType::UnivariateMetrics,
                sample_otap_batch().univariate_metrics.unwrap(),
            )
            .with_table(OtapPayloadType::NumberDataPoints, big_dp);
        let big_frames = encode_otap_flight_data(&big_batch).unwrap();
        let big_wire: usize = big_frames
            .iter()
            .map(|f| f.data_header.len() + f.data_body.len() + f.app_metadata.len())
            .sum();
        // Set limit to ~1.25x wire (so the batch is ~80% of budget, well over half).
        let budget = big_wire + big_wire / 4;
        let big_sink = Arc::new(CollectingSink {
            batches: Mutex::new(Vec::new()),
        });
        let (mut big_client, big_srv) = spawn_flight_server(
            OtapConfig::default().with_max_batch_bytes(budget).unwrap(),
            Arc::clone(&big_sink),
        )
        .await;
        let mut big_acks = big_client
            .do_put(futures_util::stream::iter(big_frames))
            .await
            .unwrap()
            .into_inner();
        let big_ack = big_acks.message().await.unwrap().unwrap();
        assert_eq!(
            u64::from_le_bytes(big_ack.app_metadata.as_ref().try_into().unwrap()),
            big_n as u64
        );
        big_srv.abort();

        server_task.abort();
    }
}
