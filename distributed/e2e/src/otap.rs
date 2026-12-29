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

//! OTAP (OpenTelemetry Arrow Protocol) gauge batches and the Arrow Flight client that sends them.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UInt8Array, UInt16Array,
    UInt32Array,
};
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_schema::{DataType, Field, Schema};
use prometheus_ingest::{OtapMetricBatch, OtapPayloadType, TENANT_HEADER, encode_otap_flight_data};
use tonic::metadata::MetadataValue;
use tonic::transport::Endpoint;

use crate::Result;
use crate::cluster::REQUEST_TIMEOUT;
use crate::write::Series;

/// OTAP `AttributeValueType` of string attributes.
const ATTR_TYPE_STR: u8 = 1;
/// Field metadata key that says how an OTAP ID column is encoded.
const ENCODING_KEY: &str = "encoding";

/// Converts float [`Series`] into an OTAP batch of gauges, one data point per sample.
///
/// Every label but `__name__` becomes a data-point attribute, so the series read back carry the
/// same labels. Label names must already be valid Prometheus label names, because attribute keys
/// are translated to them.
pub fn gauges(series: &[Series]) -> Result<OtapMetricBatch> {
    let mut names: Vec<&str> = Vec::new();
    let mut metric_ids: HashMap<&str, u16> = HashMap::new();
    let (mut dp_ids, mut dp_parents, mut dp_times, mut dp_values) =
        (vec![], vec![], vec![], vec![]);
    let (mut attr_parents, mut attr_keys, mut attr_values) = (vec![], vec![], vec![]);
    for s in series {
        let next = u16::try_from(names.len())?;
        let metric_id = *metric_ids.entry(s.name()).or_insert_with(|| {
            names.push(s.name());
            next
        });
        for &(timestamp_ms, value) in s.sample_pairs() {
            let dp_id = u32::try_from(dp_ids.len())?;
            dp_ids.push(dp_id);
            dp_parents.push(metric_id);
            dp_times.push(timestamp_ms * 1_000_000);
            dp_values.push(value);
            for (key, value) in s.labels().iter().filter(|(k, _)| *k != "__name__") {
                attr_parents.push(dp_id);
                attr_keys.push(key.as_str());
                attr_values.push(Some(value.as_str()));
            }
        }
    }

    let metrics = batch([
        (
            plain("id", DataType::UInt16),
            column(UInt16Array::from_iter_values(0..names.len() as u16)),
        ),
        (
            field("name", DataType::Utf8),
            column(StringArray::from(names)),
        ),
    ])?;
    let attr_types = UInt8Array::from(vec![ATTR_TYPE_STR; attr_keys.len()]);
    let attrs = batch([
        (
            plain("parent_id", DataType::UInt32),
            column(UInt32Array::from(attr_parents)),
        ),
        (
            field("key", DataType::Utf8),
            column(StringArray::from(attr_keys)),
        ),
        (field("type", DataType::UInt8), column(attr_types)),
        (
            Field::new("str", DataType::Utf8, true),
            column(StringArray::from(attr_values)),
        ),
    ])?;
    let points = batch([
        (
            plain("id", DataType::UInt32),
            column(UInt32Array::from(dp_ids)),
        ),
        (
            plain("parent_id", DataType::UInt16),
            column(UInt16Array::from(dp_parents)),
        ),
        (
            field("time_unix_nano", DataType::Int64),
            column(Int64Array::from(dp_times)),
        ),
        (
            field("double_value", DataType::Float64),
            column(Float64Array::from(dp_values)),
        ),
    ])?;
    Ok(OtapMetricBatch::default()
        .with_table(OtapPayloadType::UnivariateMetrics, metrics)
        .with_table(OtapPayloadType::NumberDataPoints, points)
        .with_table(OtapPayloadType::NumberDpAttrs, attrs))
}

fn column(array: impl arrow_array::Array + 'static) -> ArrayRef {
    Arc::new(array)
}

fn field(name: &str, data_type: DataType) -> Field {
    Field::new(name, data_type, false)
}

/// An ID column whose values are the IDs themselves, not deltas from the previous row.
fn plain(name: &str, data_type: DataType) -> Field {
    field(name, data_type).with_metadata(HashMap::from([(
        ENCODING_KEY.to_owned(),
        "plain".to_owned(),
    )]))
}

fn batch<const N: usize>(columns: [(Field, ArrayRef); N]) -> Result<RecordBatch> {
    let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
}

/// Sends `batch` with Arrow Flight `do_put` to `endpoint`, as `tenant` if given, and returns
/// the samples the first acknowledgement says were written.
pub async fn send(endpoint: &str, tenant: Option<&str>, batch: &OtapMetricBatch) -> Result<u64> {
    let channel = Endpoint::from_shared(endpoint.to_owned())?
        .connect_timeout(REQUEST_TIMEOUT)
        .timeout(REQUEST_TIMEOUT)
        .connect()
        .await?;
    let mut client = FlightServiceClient::new(channel);
    let frames = encode_otap_flight_data(batch)?;
    let mut request = tonic::Request::new(futures_util::stream::iter(frames));
    if let Some(tenant) = tenant {
        request
            .metadata_mut()
            .insert(TENANT_HEADER, MetadataValue::try_from(tenant)?);
    }
    let mut acks = client.do_put(request).await?.into_inner();
    let ack = acks
        .message()
        .await?
        .ok_or("do_put ended without an acknowledgement")?;
    let written: [u8; 8] = ack.app_metadata.as_ref().try_into()?;
    Ok(u64::from_le_bytes(written))
}

#[cfg(test)]
mod tests {
    use prometheus_ingest::{OtapConfig, OtapNormalizer};

    use super::*;

    #[test]
    fn gauges_normalize_to_the_series_they_came_from() {
        let series = [
            Series::new("temperature", [("room", "a")]).samples([(1_000, 20.5), (2_000, 21.0)]),
            Series::new("temperature", [("room", "b")]).sample(1_000, 19.0),
            Series::new("humidity", [("room", "a")]).sample(1_000, 40.0),
        ];
        let batch = gauges(&series).unwrap();
        let normalized = OtapNormalizer::new(OtapConfig::default())
            .normalize(&batch)
            .unwrap();
        assert_eq!(normalized.0.meta.sample_count, 4);
        assert_eq!(normalized.0.batch.num_rows(), 3);
    }
}
