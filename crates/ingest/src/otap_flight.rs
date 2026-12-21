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

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions};
use arrow_schema::Schema;
use futures_util::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};

use crate::error::IngestError;
use crate::otap::{OtapConfig, OtapMetricBatch, OtapNormalizer, OtapPayloadType};
use crate::schema::IngestBatch;

/// Schema metadata key identifying the [`OtapPayloadType`] discriminant on a `FlightData` schema.
pub const OTAP_PAYLOAD_TYPE_METADATA_KEY: &str = "otap.payload_type";

/// `FlightData.app_metadata` marker requesting immediate normalization and flush of buffered tables.
pub const OTAP_FLUSH_APP_METADATA: &[u8] = b"flush";

/// Caller-supplied async sink receiving normalized canonical [`IngestBatch`]es from Arrow Flight.
pub trait OtapBatchSink: Send + Sync + 'static {
    /// Handles a normalized canonical [`IngestBatch`].
    fn ingest(
        &self,
        batch: IngestBatch,
    ) -> Pin<Box<dyn Future<Output = Result<(), IngestError>> + Send + '_>>;
}

/// Encodes all non-empty tables of an [`OtapMetricBatch`] into Arrow Flight `FlightData` messages.
///
/// Each table starts with an IPC schema `FlightData` carrying a `FlightDescriptor::cmd` set to its
/// decimal [`OtapPayloadType`] discriminant followed by its dictionary and record-batch IPC frames.
pub fn encode_otap_flight_data(otap: &OtapMetricBatch) -> Result<Vec<FlightData>, IngestError> {
    let write_options = IpcWriteOptions::default();
    let generator = IpcDataGenerator::default();
    let mut out = Vec::new();

    for (kind, batch) in otap.iter_tables() {
        if batch.num_rows() == 0 {
            continue;
        }

        let mut dict_tracker = DictionaryTracker::new(false);
        let schema_ipc = generator.schema_to_bytes_with_dictionary_tracker(
            batch.schema().as_ref(),
            &mut dict_tracker,
            &write_options,
        );
        let mut schema_flight = FlightData::from(schema_ipc);
        schema_flight.flight_descriptor = Some(FlightDescriptor {
            r#type: DescriptorType::Cmd as i32,
            cmd: kind.as_i32().to_string().into_bytes().into(),
            path: Vec::new(),
        });
        out.push(schema_flight);

        let mut write_context = IpcWriteContext::default();
        let (encoded_dicts, encoded_batch) = generator
            .encode(batch, &mut dict_tracker, &write_options, &mut write_context)
            .map_err(|e| IngestError::Schema(e.into()))?;
        for dict in encoded_dicts {
            out.push(FlightData::from(dict));
        }
        out.push(FlightData::from(encoded_batch));
    }

    Ok(out)
}

/// Parses an [`OtapPayloadType`] from a `FlightDescriptor::cmd` or Arrow `Schema` metadata.
fn resolve_payload_type(
    descriptor: Option<&FlightDescriptor>,
    schema: &Schema,
) -> Result<OtapPayloadType, IngestError> {
    if let Some(desc) = descriptor
        && !desc.cmd.is_empty()
    {
        let raw = std::str::from_utf8(&desc.cmd).map_err(|e| {
            IngestError::InvalidRequest(format!("invalid UTF-8 in FlightDescriptor.cmd: {e}"))
        })?;
        let code: i32 = raw.trim().parse().map_err(|e| {
            IngestError::InvalidRequest(format!(
                "invalid OTAP payload type in FlightDescriptor.cmd {raw:?}: {e}"
            ))
        })?;
        return OtapPayloadType::from_i32(code).ok_or_else(|| {
            IngestError::InvalidRequest(format!("unsupported OTAP payload type {code}"))
        });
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

/// Arrow Flight `do_put` receiver normalizing incoming OTAP tables into canonical [`IngestBatch`]es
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

    /// Wraps this service into a tonic [`FlightServiceServer`] with decoding message limits
    /// aligned to [`OtapConfig::max_batch_bytes`].
    #[must_use]
    pub fn into_server(self) -> FlightServiceServer<Self> {
        let max_msg_bytes = self.config.max_batch_bytes();
        FlightServiceServer::new(self).max_decoding_message_size(max_msg_bytes)
    }
}

type BoxedStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// Decodes one `FlightData` message sequence for a single table (schema + optional dicts + batch).
struct ActiveTableDecoder {
    payload_type: OtapPayloadType,
    schema: Arc<Schema>,
    dictionaries_by_id: std::collections::HashMap<i64, arrow_array::ArrayRef>,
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
            dictionaries_by_id: std::collections::HashMap::new(),
        })
    }

    fn decode_message(
        &mut self,
        msg: &FlightData,
        buffered_bytes: &mut usize,
        max_batch_bytes: usize,
    ) -> Result<Option<RecordBatch>, IngestError> {
        let message = arrow_ipc::root_as_message(&msg.data_header[..])
            .map_err(|e| IngestError::InvalidRequest(format!("invalid IPC message header: {e}")))?;
        let body = arrow_buffer::Buffer::from(msg.data_body.as_ref());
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
                if self.dictionaries_by_id.contains_key(&dict_id) {
                    return Err(IngestError::InvalidRequest(format!(
                        "duplicate IPC dictionary id {dict_id} for table {:?}",
                        self.payload_type
                    )));
                }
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
                if let Some(arr) = self.dictionaries_by_id.get(&dict_id) {
                    *buffered_bytes = buffered_bytes.saturating_add(arr.get_array_memory_size());
                    if *buffered_bytes > max_batch_bytes {
                        return Err(IngestError::PayloadTooLarge {
                            limit: max_batch_bytes,
                        });
                    }
                }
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
                *buffered_bytes = buffered_bytes.saturating_add(batch.get_array_memory_size());
                if *buffered_bytes > max_batch_bytes {
                    return Err(IngestError::PayloadTooLarge {
                        limit: max_batch_bytes,
                    });
                }
                Ok(Some(batch))
            }
            other => Err(IngestError::InvalidRequest(format!(
                "unexpected IPC message header in OTAP Flight stream: {other:?}"
            ))),
        }
    }
}

/// Bounded assembler accumulating Arrow Flight IPC frames into one [`OtapMetricBatch`].
struct FlightBatchAssembler {
    active: Option<ActiveTableDecoder>,
    pending_batch: OtapMetricBatch,
    buffered_bytes: usize,
    max_batch_bytes: usize,
}

impl FlightBatchAssembler {
    fn new(max_batch_bytes: usize) -> Self {
        Self {
            active: None,
            pending_batch: OtapMetricBatch::default(),
            buffered_bytes: 0,
            max_batch_bytes,
        }
    }

    fn push_frame(&mut self, msg: &FlightData) -> Result<(), IngestError> {
        let frame_bytes = msg
            .data_header
            .len()
            .saturating_add(msg.data_body.len())
            .saturating_add(msg.app_metadata.len());
        self.buffered_bytes = self.buffered_bytes.saturating_add(frame_bytes);
        if self.buffered_bytes > self.max_batch_bytes {
            return Err(IngestError::PayloadTooLarge {
                limit: self.max_batch_bytes,
            });
        }

        if msg.data_header.is_empty() {
            if !msg.data_body.is_empty() {
                return Err(IngestError::InvalidRequest(
                    "FlightData frame with empty data_header cannot carry non-empty data_body"
                        .to_owned(),
                ));
            }
            return Ok(());
        }

        if is_schema_flight_message(msg)? {
            let dec = ActiveTableDecoder::from_schema_msg(msg)?;
            if self.pending_batch.has_table(dec.payload_type) {
                return Err(IngestError::InvalidRequest(format!(
                    "duplicate OTAP table {:?} received before flush",
                    dec.payload_type
                )));
            }
            self.active = Some(dec);
            return Ok(());
        }

        let dec = self.active.as_mut().ok_or_else(|| {
            IngestError::InvalidRequest(
                "received Flight data frame before schema header".to_owned(),
            )
        })?;
        if let Some(batch) =
            dec.decode_message(msg, &mut self.buffered_bytes, self.max_batch_bytes)?
        {
            if self.pending_batch.has_table(dec.payload_type) {
                return Err(IngestError::InvalidRequest(format!(
                    "duplicate OTAP table {:?} received before flush",
                    dec.payload_type
                )));
            }
            self.pending_batch.set_table(dec.payload_type, batch);
        }
        Ok(())
    }

    fn take_batch(&mut self) -> OtapMetricBatch {
        self.active = None;
        self.buffered_bytes = 0;
        std::mem::take(&mut self.pending_batch)
    }
}

/// Decodes a single batch of Arrow Flight `FlightData` frames (as emitted by
/// [`encode_otap_flight_data`]) into an [`OtapMetricBatch`], enforcing `max_batch_bytes`.
pub fn decode_otap_flight_data(
    frames: &[FlightData],
    max_batch_bytes: usize,
) -> Result<OtapMetricBatch, IngestError> {
    if max_batch_bytes == 0 {
        return Err(IngestError::InvalidConfig(
            "max_batch_bytes must be greater than zero".to_owned(),
        ));
    }
    let mut assembler = FlightBatchAssembler::new(max_batch_bytes);
    for frame in frames {
        assembler.push_frame(frame)?;
    }
    Ok(assembler.take_batch())
}

fn is_schema_flight_message(msg: &FlightData) -> Result<bool, IngestError> {
    if msg.data_header.is_empty() {
        return Ok(false);
    }
    let message = arrow_ipc::root_as_message(&msg.data_header[..])
        .map_err(|e| IngestError::InvalidRequest(format!("invalid IPC message header: {e}")))?;
    Ok(message.header_type() == arrow_ipc::MessageHeader::Schema)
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
            assembler: FlightBatchAssembler,
            normalizer: OtapNormalizer,
            sink: Arc<S>,
            done: bool,
        }

        let state = DoPutState {
            stream: request.into_inner(),
            assembler: FlightBatchAssembler::new(self.config.max_batch_bytes()),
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
                                // attribute-only tables can never leak into the next batch.
                                let batch_to_flush = st.assembler.take_batch();
                                if !batch_to_flush.is_empty() {
                                    let normalized = match st.normalizer.normalize(&batch_to_flush)
                                    {
                                        Ok(n) => n,
                                        Err(e) => {
                                            st.done = true;
                                            return Some((Err(e.grpc_status()), st));
                                        }
                                    };
                                    let written = normalized.stats.written_samples;
                                    if let Err(e) = st.sink.ingest(normalized).await {
                                        st.done = true;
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
                        None => {
                            st.done = true;
                            let batch_to_flush = st.assembler.take_batch();
                            if batch_to_flush.is_empty() {
                                return None;
                            }
                            let normalized = match st.normalizer.normalize(&batch_to_flush) {
                                Ok(n) => n,
                                Err(e) => return Some((Err(e.grpc_status()), st)),
                            };
                            let written = normalized.stats.written_samples;
                            if let Err(e) = st.sink.ingest(normalized).await {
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
        Float64Array, StringArray, StructArray, TimestampNanosecondArray, UInt8Array, UInt16Array,
        UInt32Array,
    };
    use arrow_flight::flight_service_client::FlightServiceClient;
    use arrow_schema::{DataType, Field, Fields, TimeUnit};
    use tokio::net::TcpListener;
    use tonic::transport::Server;

    use super::*;

    struct CollectingSink {
        batches: Mutex<Vec<IngestBatch>>,
    }

    impl OtapBatchSink for CollectingSink {
        fn ingest(
            &self,
            batch: IngestBatch,
        ) -> Pin<Box<dyn Future<Output = Result<(), IngestError>> + Send + '_>> {
            self.batches.lock().unwrap().push(batch);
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
        assert_eq!(received[0].batch.num_rows(), 1);
        assert_eq!(received[0].stats.written_samples, 1);

        server_task.abort();
    }
}
