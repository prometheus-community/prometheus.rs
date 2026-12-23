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

//! Tests that writing Remote Write 2.0 requests straight into a `MemTable` builds the same batches
//! as appending the decoder's `PromBatch`.

use std::path::PathBuf;
use std::time::Duration;

use prometheus_ingest::{IngestConfig, Rw2Config, Rw2Decoder};
use prometheus_schema::{PromBatch, STALE_NAN_BITS, SchemaConfig};
use prometheus_storage::{Error, Limits, MemTable};

fn limits() -> Limits {
    Limits::new(4 << 20, 65_536, 4 << 20).with_series_idle_timeout(Duration::from_secs(60))
}

fn decoder() -> Rw2Decoder {
    let ingest = IngestConfig::default()
        .with_replica_labels(["replica"])
        .unwrap();
    Rw2Decoder::new(Rw2Config::default().with_ingest(ingest))
}

fn build(table: &MemTable) -> PromBatch {
    assert!(table.rotate());
    let sealed = table.next_flush().unwrap();
    let built = sealed.build().unwrap();
    sealed.finish();
    built
}

/// Commits each request to a table both ways and checks that the tables build the same batch.
fn assert_same_batches(requests: &[&[u8]]) -> PromBatch {
    let mut decoder = decoder();
    let schema = decoder.config().ingest().schema().clone();
    let via_batch = MemTable::new(schema.clone(), limits());
    let direct = MemTable::new(schema, limits());
    for request in requests {
        let (batch, stats) = decoder.decode_protobuf(request).unwrap();
        let mut appender = via_batch.appender();
        let appended = appender.append_chunk_batch(&batch.batch).unwrap();
        appender.commit();
        assert_eq!(appended as u64, stats.written_samples);

        let decoded = decoder.decode_protobuf_series(request).unwrap();
        assert_eq!(decoded.stats(), stats);
        let mut appender = direct.appender();
        decoded.write_to(&mut appender).unwrap();
        assert_eq!(appender.len() as u64, stats.written_samples);
        appender.commit();
    }
    let expected = build(&via_batch);
    let built = build(&direct);
    assert_eq!(built.batch, expected.batch);
    assert_eq!(built.meta, expected.meta);
    built
}

#[test]
fn go_fixture_builds_the_same_batch_without_a_prom_batch() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/ingest/rw2/basic.pb");
    let request = std::fs::read(path).unwrap();
    let built = assert_same_batches(&[&request]);
    // The HA replica pair is one series once the replica label is stripped, and both replicas
    // have the same sample at one timestamp.
    assert_eq!(built.batch.num_rows(), 2);
    assert_eq!(built.meta.sample_count, 5);

    // Committing the same request again keeps the later samples, which are the same.
    let built_twice = assert_same_batches(&[&request, &request]);
    assert_eq!(built_twice.batch, built.batch);
}

fn varint(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push((v as u8) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

fn len_field(buf: &mut Vec<u8>, field: u64, bytes: &[u8]) {
    varint(buf, (field << 3) | 2);
    varint(buf, bytes.len() as u64);
    buf.extend_from_slice(bytes);
}

/// One `TimeSeries`: label symbol references and `(timestamp, value)` samples.
type Entry<'a> = (&'a [u32], &'a [(i64, f64)]);

/// Encodes a request whose entries refer to `symbols`.
fn request(symbols: &[&str], entries: &[Entry<'_>]) -> Vec<u8> {
    let mut raw = Vec::new();
    for s in symbols {
        len_field(&mut raw, 4, s.as_bytes());
    }
    for (labels, samples) in entries {
        let mut series = Vec::new();
        let mut refs = Vec::new();
        for &r in *labels {
            varint(&mut refs, u64::from(r));
        }
        len_field(&mut series, 1, &refs);
        for &(ts, value) in *samples {
            let mut sample = Vec::new();
            varint(&mut sample, (1 << 3) | 1);
            sample.extend_from_slice(&value.to_bits().to_le_bytes());
            varint(&mut sample, 2 << 3);
            varint(&mut sample, ts as u64);
            len_field(&mut series, 2, &sample);
        }
        len_field(&mut raw, 5, &series);
    }
    raw
}

#[test]
fn replicas_duplicates_and_stale_markers_build_the_same_batch() {
    let symbols = [
        "", "__name__", "up", "job", "api", "replica", "a", "b", "zone", "z1", "empty",
    ];
    let stale = f64::from_bits(STALE_NAN_BITS);
    // Replicas a and b of one series, unsorted labels, an empty value, out-of-order and repeated
    // timestamps within and across entries, and a stale marker.
    let first = request(
        &symbols,
        &[
            (
                &[1, 2, 3, 4, 5, 6],
                &[(3_000, 3.0), (1_000, 1.0), (1_000, 1.5)],
            ),
            (&[5, 7, 1, 2, 3, 4], &[(2_000, 2.0), (3_000, 30.0)]),
            (&[8, 9, 1, 2, 10, 0], &[(1_000, stale)]),
        ],
    );
    let second = request(
        &symbols,
        &[
            (&[1, 2, 3, 4, 5, 7], &[(3_000, 300.0), (4_000, 4.0)]),
            (&[1, 2, 8, 9], &[(1_000, 5.0)]),
        ],
    );
    let built = assert_same_batches(&[&first, &second]);
    assert_eq!(built.batch.num_rows(), 2);
    assert_eq!(built.meta.sample_count, 5);
}

#[test]
fn requests_that_do_not_fit_stage_no_samples() {
    let symbols = ["", "__name__", "up", "job", "api", "web"];
    let samples: Vec<_> = (0..2_000).map(|ts| (ts, 1.0)).collect();
    // The first series fits on its own. The second needs a second segment, for which there is no
    // room.
    let request = request(
        &symbols,
        &[(&[1, 2, 3, 5], &[(1, 1.0)]), (&[1, 2, 3, 4], &samples)],
    );
    let table = MemTable::new(
        SchemaConfig::default(),
        Limits::new(30_000, 65_536, 4 << 20),
    );
    let mut decoder = decoder();
    let decoded = decoder.decode_protobuf_series(&request).unwrap();
    let mut appender = table.appender();
    assert!(matches!(
        decoded.write_to(&mut appender),
        Err(Error::SamplesFull)
    ));
    assert!(appender.is_empty());
    assert_eq!(table.sample_bytes(), 0);
    // As with `MemTable::register` and `Appender::append_columns`, the series stays registered.
    assert_ne!(table.series_bytes(), 0);
}

/// Returns the values of the only row of `built`.
fn values(built: &PromBatch) -> Vec<f64> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::Float64Type;

    assert_eq!(built.batch.num_rows(), 1);
    let samples = built
        .batch
        .column_by_name("samples")
        .unwrap()
        .as_list::<i32>();
    let values = samples.values().as_struct().column(1);
    values.as_primitive::<Float64Type>().values().to_vec()
}

#[test]
fn later_entries_of_a_series_win_in_request_order() {
    let symbols = ["", "__name__", "up", "replica", "a", "b"];
    // Replica b comes later but starts earlier, so its row sorts first in the `PromBatch`.
    let request = request(
        &symbols,
        &[
            (&[1, 2, 3, 4], &[(2_000, 2.0)]),
            (&[1, 2, 3, 5], &[(1_000, 1.0), (2_000, 20.0)]),
        ],
    );
    let mut decoder = decoder();
    let schema = decoder.config().ingest().schema().clone();

    let direct = MemTable::new(schema.clone(), limits());
    let mut appender = direct.appender();
    let decoded = decoder.decode_protobuf_series(&request).unwrap();
    decoded.write_to(&mut appender).unwrap();
    drop(decoded);
    appender.commit();
    assert_eq!(values(&build(&direct)), [1.0, 20.0]);

    // Through a `PromBatch`, the row with the later `min_ts` wins instead.
    let via_batch = MemTable::new(schema, limits());
    let (batch, _) = decoder.decode_protobuf(&request).unwrap();
    let mut appender = via_batch.appender();
    appender.append_chunk_batch(&batch.batch).unwrap();
    appender.commit();
    assert_eq!(values(&build(&via_batch)), [1.0, 2.0]);
}
