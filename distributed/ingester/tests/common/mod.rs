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

//! Helpers shared by the ingester integration tests.

#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMillisecondType};
use prometheus_ingester::Part;
use prometheus_schema::{COL_NAME, COL_SAMPLES, SchemaConfig, hot_variant_schema};
use prometheus_vortex::{default_session, open_vortex_file, read_all_batches};

/// A directory under the system temp directory that is removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new(name: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "prom-ingester-{name}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// One series of a Remote Write 2.0 request: label pairs and `(timestamp_ms, value)` samples.
pub struct Series<'a> {
    pub labels: &'a [(&'a str, &'a str)],
    pub samples: &'a [(i64, f64)],
}

/// Encodes an uncompressed `io.prometheus.write.v2.Request`.
pub fn rw2_request(series: &[Series<'_>]) -> Vec<u8> {
    // The symbol table must start with the empty string.
    let mut symbols: Vec<String> = vec![String::new()];
    let mut symbol = |s: &str| -> u64 {
        if let Some(i) = symbols.iter().position(|x| x == s) {
            return i as u64;
        }
        symbols.push(s.to_owned());
        (symbols.len() - 1) as u64
    };
    let mut timeseries = Vec::new();
    for s in series {
        let mut refs = Vec::new();
        for (name, value) in s.labels {
            let name = symbol(name);
            let value = symbol(value);
            varint(&mut refs, name);
            varint(&mut refs, value);
        }
        let mut ts = Vec::new();
        len_field(&mut ts, 1, &refs);
        for (timestamp, value) in s.samples {
            let mut sample = Vec::new();
            varint(&mut sample, (1 << 3) | 1);
            sample.extend_from_slice(&value.to_bits().to_le_bytes());
            varint(&mut sample, 2 << 3);
            varint(&mut sample, *timestamp as u64);
            len_field(&mut ts, 2, &sample);
        }
        timeseries.push(ts);
    }

    let mut request = Vec::new();
    for s in &symbols {
        len_field(&mut request, 4, s.as_bytes());
    }
    for ts in &timeseries {
        len_field(&mut request, 5, ts);
    }
    request
}

/// Encodes and Snappy-compresses a Remote Write 2.0 request, as senders put it in the HTTP body.
pub fn rw2_body(series: &[Series<'_>]) -> Vec<u8> {
    snap::raw::Encoder::new()
        .compress_vec(&rw2_request(series))
        .unwrap()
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

/// Reads a part back and returns its chunk rows and samples.
pub async fn read_part(part: &Part) -> (usize, usize) {
    let session = default_session();
    let file = open_vortex_file(&session, &part.path).await.unwrap();
    let schema = hot_variant_schema(&SchemaConfig::default());
    let batches = read_all_batches(&file, &schema).await.unwrap();
    let rows = batches.iter().map(|b| b.num_rows()).sum();
    let samples = batches
        .iter()
        .map(|b| {
            b.column_by_name(COL_SAMPLES)
                .unwrap()
                .as_list::<i32>()
                .values()
                .len()
        })
        .sum();
    (rows, samples)
}

/// One chunk row of a part: metric name and `(timestamp_ms, value bits)` samples.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub name: String,
    pub series_id: u64,
    pub samples: Vec<(i64, u64)>,
}

/// Reads a part back into rows, in the part's sort order.
pub async fn read_rows(part: &Part) -> Vec<Row> {
    let session = default_session();
    let file = open_vortex_file(&session, &part.path).await.unwrap();
    let schema = hot_variant_schema(&SchemaConfig::default());
    let mut rows = Vec::new();
    for batch in read_all_batches(&file, &schema).await.unwrap() {
        let names = batch.column_by_name(COL_NAME).unwrap().as_string_view();
        let samples = batch.column_by_name(COL_SAMPLES).unwrap().as_list::<i32>();
        let ids = batch
            .column_by_name(prometheus_schema::COL_SERIES_ID)
            .unwrap()
            .as_primitive::<arrow_array::types::UInt64Type>();
        for i in 0..batch.num_rows() {
            let row = samples.value(i);
            let row = row.as_struct();
            let ts = row.column(0).as_primitive::<TimestampMillisecondType>();
            let values = row.column(1).as_primitive::<Float64Type>();
            rows.push(Row {
                name: names.value(i).to_owned(),
                series_id: ids.value(i),
                samples: (0..row.len())
                    .map(|j| (ts.value(j), values.value(j).to_bits()))
                    .collect(),
            });
        }
    }
    rows
}
