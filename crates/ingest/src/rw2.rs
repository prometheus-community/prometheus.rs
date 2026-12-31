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

//! Direct-to-Arrow decoder for Prometheus Remote Write `2.0-rc.7` (`io.prometheus.write.v2.Request`).

use prometheus_schema::{COL_NAME, ChunkBatchBuilder, PromBatch, Sample};

use crate::decompress::{
    Compression, DEFAULT_MAX_BODY_BYTES, DEFAULT_MAX_ZSTD_WINDOW_BYTES, Decompressor,
    parse_content_encoding, parse_rw2_content_type,
};
use crate::error::IngestError;
use crate::schema::{IngestConfig, IngestStats};
use crate::wire::{self, SeriesError};

/// HTTP response header reporting written float samples per Remote Write 2.0.
pub const HEADER_WRITTEN_SAMPLES: &str = "X-Prometheus-Remote-Write-Samples-Written";
/// HTTP response header reporting written native histograms per Remote Write 2.0.
pub const HEADER_WRITTEN_HISTOGRAMS: &str = "X-Prometheus-Remote-Write-Histograms-Written";
/// HTTP response header reporting written exemplars per Remote Write 2.0.
pub const HEADER_WRITTEN_EXEMPLARS: &str = "X-Prometheus-Remote-Write-Exemplars-Written";

/// Maximum symbol classification cache and offset capacity retained between calls on [`Rw2Decoder`].
const MAX_RETAINED_SYMBOLS: usize = 4096;
/// Maximum UTF-8 symbol arena byte capacity retained between calls on [`Rw2Decoder`] (64 KiB).
const MAX_RETAINED_SYMBOL_BYTES: usize = 64 * 1024;
/// Maximum `TimeSeries` span `Vec` capacity retained between calls on [`Rw2Decoder`].
const MAX_RETAINED_SERIES: usize = 4096;
/// Maximum per-series label scratch capacity retained between calls on [`Rw2Decoder`].
const MAX_RETAINED_LABELS: usize = 128;
/// Maximum per-series sample scratch capacity retained between calls on [`Rw2Decoder`].
const MAX_RETAINED_SAMPLES: usize = 4096;

const SYM_UNCLASSIFIED: u8 = 0;
const SYM_NORMAL: u8 = 1;
const SYM_NAME: u8 = 2;
const SYM_REPLICA: u8 = 3;
const SYM_EMPTY: u8 = 4;
/// Symbol is not valid UTF-8.
const SYM_INVALID_UTF8: u8 = 5;

/// Standard Remote Write 2.0 response accounting headers derived from [`IngestStats`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Rw2ResponseHeaders {
    /// Count written to `X-Prometheus-Remote-Write-Samples-Written`.
    pub written_samples: u64,
    /// Count written to `X-Prometheus-Remote-Write-Histograms-Written`.
    pub written_histograms: u64,
    /// Count written to `X-Prometheus-Remote-Write-Exemplars-Written`.
    pub written_exemplars: u64,
}

// PLACEHOLDER(#58): reports 0 written histograms and exemplars until native histogram and exemplar
// Arrow materialization lands.
impl From<IngestStats> for Rw2ResponseHeaders {
    fn from(stats: IngestStats) -> Self {
        Self {
            written_samples: stats.written_samples,
            written_histograms: 0,
            written_exemplars: 0,
        }
    }
}

impl Rw2ResponseHeaders {
    /// Returns the three RW 2.0 response header `(name, value)` pairs.
    #[must_use]
    pub fn header_pairs(self) -> [(&'static str, String); 3] {
        [
            (HEADER_WRITTEN_SAMPLES, self.written_samples.to_string()),
            (
                HEADER_WRITTEN_HISTOGRAMS,
                self.written_histograms.to_string(),
            ),
            (HEADER_WRITTEN_EXEMPLARS, self.written_exemplars.to_string()),
        ]
    }
}

/// Errors of invalid series spelled out in the error of one request; the others are only counted.
const MAX_REPORTED_ERRORS: usize = 10;

/// Result of [`Rw2Decoder::decode_http_partial`]: the valid series of a request, and what was wrong
/// with the others.
#[derive(Debug)]
#[non_exhaustive]
pub struct Rw2PartialBatch {
    /// Series that passed validation. Has no rows if none did.
    pub batch: PromBatch,
    /// Accounting of the request. Only [`IngestStats::series`] includes the rejected series.
    pub stats: IngestStats,
    /// Number of series left out of `batch` because they are invalid.
    pub rejected_series: u64,
    /// What was invalid, or `None` if the whole request was valid.
    ///
    /// Can be set when `rejected_series` is 0: an invalid exemplar does not reject the samples of
    /// its series.
    pub error: Option<IngestError>,
}

/// What to do with an invalid series.
#[derive(Clone, Copy, PartialEq, Eq)]
enum OnInvalidSeries {
    /// Fail the request with the error of the first one.
    Fail,
    /// Leave it out and report it in [`Rw2PartialBatch::error`].
    Skip,
}

/// Collects the errors of one request, formatting only the first [`MAX_REPORTED_ERRORS`].
#[derive(Default)]
struct RequestErrors {
    count: usize,
    message: String,
}

impl RequestErrors {
    fn record(&mut self, ts_idx: usize, err: SeriesError, symbols: &wire::SymbolArena) {
        self.count += 1;
        if self.count > MAX_REPORTED_ERRORS {
            return;
        }
        if !self.message.is_empty() {
            self.message.push_str("; ");
        }
        self.message.push_str(&err.describe(ts_idx, symbols));
    }

    fn into_error(mut self) -> Option<IngestError> {
        if self.count == 0 {
            return None;
        }
        if self.count > MAX_REPORTED_ERRORS {
            let more = self.count - MAX_REPORTED_ERRORS;
            self.message.push_str(&format!("; and {more} more"));
        }
        Some(IngestError::InvalidRequest(self.message))
    }
}

/// Minimum valid Zstandard window size per RFC 8878 §3.1.1.1.2 (1 KiB).
const MIN_ZSTD_WINDOW_BYTES: u64 = 1024;
/// Default upper bound on total expanded label bytes across all materialized chunks in a single
/// Remote Write 2.0 request (128 MiB), preventing quadratic memory amplification via symbol-table
/// fan-out.
pub const DEFAULT_MAX_EXPANDED_LABEL_BYTES: usize = 4 * DEFAULT_MAX_BODY_BYTES;

/// Configuration for [`Rw2Decoder`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rw2Config {
    /// Shared canonical schema and HA replica label settings.
    ingest: IngestConfig,
    /// Maximum allowed compressed HTTP request body size in bytes.
    max_compressed_bytes: usize,
    /// Maximum allowed decompressed protobuf payload size in bytes.
    max_decoded_bytes: usize,
    /// Maximum allowed zstd decoder window size in bytes.
    max_zstd_window_bytes: u64,
    /// Maximum total expanded label bytes across all emitted chunks in a single request, and
    /// separately, maximum total label name bytes compared while validating its series.
    max_expanded_label_bytes: usize,
}

impl Default for Rw2Config {
    fn default() -> Self {
        Self {
            ingest: IngestConfig::default(),
            max_compressed_bytes: DEFAULT_MAX_BODY_BYTES,
            max_decoded_bytes: DEFAULT_MAX_BODY_BYTES,
            max_zstd_window_bytes: DEFAULT_MAX_ZSTD_WINDOW_BYTES,
            max_expanded_label_bytes: DEFAULT_MAX_EXPANDED_LABEL_BYTES,
        }
    }
}

impl Rw2Config {
    /// Returns the shared [`IngestConfig`].
    #[inline]
    #[must_use]
    pub const fn ingest(&self) -> &IngestConfig {
        &self.ingest
    }

    /// Returns the maximum allowed compressed HTTP request body size in bytes.
    #[inline]
    #[must_use]
    pub const fn max_compressed_bytes(&self) -> usize {
        self.max_compressed_bytes
    }

    /// Returns the maximum allowed decompressed protobuf payload size in bytes.
    #[inline]
    #[must_use]
    pub const fn max_decoded_bytes(&self) -> usize {
        self.max_decoded_bytes
    }

    /// Returns the maximum allowed zstd decoder window size in bytes.
    #[inline]
    #[must_use]
    pub const fn max_zstd_window_bytes(&self) -> u64 {
        self.max_zstd_window_bytes
    }

    /// Returns the maximum allowed total expanded label bytes per request.
    #[inline]
    #[must_use]
    pub const fn max_expanded_label_bytes(&self) -> usize {
        self.max_expanded_label_bytes
    }

    /// Sets the shared [`IngestConfig`].
    #[must_use]
    pub fn with_ingest(mut self, ingest: IngestConfig) -> Self {
        self.ingest = ingest;
        self
    }

    /// Sets the maximum allowed compressed HTTP request body size in bytes.
    pub fn with_max_compressed_bytes(mut self, max_bytes: usize) -> Result<Self, IngestError> {
        if max_bytes == 0 {
            return Err(IngestError::InvalidConfig(
                "max_compressed_bytes must be greater than zero".to_owned(),
            ));
        }
        self.max_compressed_bytes = max_bytes;
        Ok(self)
    }

    /// Sets the maximum allowed decompressed protobuf payload size in bytes.
    pub fn with_max_decoded_bytes(mut self, max_bytes: usize) -> Result<Self, IngestError> {
        if max_bytes == 0 {
            return Err(IngestError::InvalidConfig(
                "max_decoded_bytes must be greater than zero".to_owned(),
            ));
        }
        self.max_decoded_bytes = max_bytes;
        Ok(self)
    }

    /// Sets both compressed and decoded byte limits.
    pub fn with_max_body_bytes(mut self, max_bytes: usize) -> Result<Self, IngestError> {
        if max_bytes == 0 {
            return Err(IngestError::InvalidConfig(
                "max_body_bytes must be greater than zero".to_owned(),
            ));
        }
        self.max_compressed_bytes = max_bytes;
        self.max_decoded_bytes = max_bytes;
        Ok(self)
    }

    /// Sets the maximum allowed zstd decoder window size in bytes (at least 1 KiB per RFC 8878).
    pub fn with_max_zstd_window_bytes(mut self, max_bytes: u64) -> Result<Self, IngestError> {
        if max_bytes < MIN_ZSTD_WINDOW_BYTES {
            return Err(IngestError::InvalidConfig(format!(
                "max_zstd_window_bytes must be at least {MIN_ZSTD_WINDOW_BYTES}"
            )));
        }
        self.max_zstd_window_bytes = max_bytes;
        Ok(self)
    }

    /// Sets the maximum allowed total expanded label bytes across emitted chunks in one request.
    ///
    /// The label names compared while validating the series have a separate limit of the same size.
    pub fn with_max_expanded_label_bytes(mut self, max_bytes: usize) -> Result<Self, IngestError> {
        if max_bytes == 0 {
            return Err(IngestError::InvalidConfig(
                "max_expanded_label_bytes must be greater than zero".to_owned(),
            ));
        }
        self.max_expanded_label_bytes = max_bytes;
        Ok(self)
    }
}

/// Reusable scratch buffers kept separate from [`Decompressor`] so wire bytes can be scanned
/// directly from the decompressed buffer without intermediate per-series allocations.
#[derive(Default)]
struct Rw2Scratch {
    symbols: wire::SymbolArena,
    ts_spans: Vec<(usize, usize)>,
    raw_label_refs: Vec<u32>,
    label_pairs: Vec<(u32, u32)>,
    unsorted_keys: Vec<u32>,
    samples: Vec<Sample>,
    /// Lazy per-symbol key classification (`SYM_*`) reset once per request.
    sym_class: Vec<u8>,
}

impl Rw2Scratch {
    fn reset(&mut self) {
        self.symbols
            .reset(MAX_RETAINED_SYMBOL_BYTES, MAX_RETAINED_SYMBOLS);
        self.ts_spans.clear();
        if self.ts_spans.capacity() > MAX_RETAINED_SERIES {
            self.ts_spans.shrink_to(MAX_RETAINED_SERIES);
        }
        self.raw_label_refs.clear();
        if self.raw_label_refs.capacity() > MAX_RETAINED_LABELS * 2 {
            self.raw_label_refs.shrink_to(MAX_RETAINED_LABELS * 2);
        }
        self.label_pairs.clear();
        if self.label_pairs.capacity() > MAX_RETAINED_LABELS {
            self.label_pairs.shrink_to(MAX_RETAINED_LABELS);
        }
        self.unsorted_keys.clear();
        if self.unsorted_keys.capacity() > MAX_RETAINED_LABELS {
            self.unsorted_keys.shrink_to(MAX_RETAINED_LABELS);
        }
        self.samples.clear();
        if self.samples.capacity() > MAX_RETAINED_SAMPLES {
            self.samples.shrink_to(MAX_RETAINED_SAMPLES);
        }
        self.sym_class.clear();
        if self.sym_class.capacity() > MAX_RETAINED_SYMBOLS {
            self.sym_class.shrink_to(MAX_RETAINED_SYMBOLS);
        }
    }

    fn decode_protobuf_bytes(
        &mut self,
        ingest: &IngestConfig,
        max_expanded_label_bytes: usize,
        on_invalid: OnInvalidSeries,
        raw: &[u8],
    ) -> Result<Rw2PartialBatch, IngestError> {
        self.symbols.prepare();
        self.ts_spans.clear();
        wire::scan_request(raw, &mut self.symbols, &mut self.ts_spans)?;

        if on_invalid == OnInvalidSeries::Fail
            && let Some(sym) = self.symbols.invalid().first()
        {
            return Err(IngestError::ProtoDecode(format!(
                "invalid UTF-8 in symbols[{sym}]"
            )));
        }

        if !self.symbols.is_empty() && !self.symbols.get(0).is_empty() {
            return Err(IngestError::InvalidRequest(
                "symbols[0] must be the empty string per RW 2.0 specification".to_owned(),
            ));
        }

        let sym_len = self.symbols.len();
        self.sym_class.clear();
        self.sym_class.resize(sym_len, SYM_UNCLASSIFIED);
        // Go does not check UTF-8 when it unmarshals the request, only in the labels of each
        // series.
        for &sym in self.symbols.invalid() {
            self.sym_class[sym as usize] = SYM_INVALID_UTF8;
        }

        let mut stats = IngestStats {
            series: self.ts_spans.len() as u64,
            ..IngestStats::default()
        };
        let mut builder = ChunkBatchBuilder::new(ingest.schema().clone());
        let chunk_cap = ingest.schema().max_samples_per_chunk();
        let mut expanded_label_bytes = 0usize;
        // Validation compares the label names of every series, also of those that are not written.
        // They have their own budget, so that they do not use up the one of the written labels.
        let mut name_budget = max_expanded_label_bytes;
        let mut rejected_series = 0u64;
        let mut errors = RequestErrors::default();

        for ts_idx in 0..self.ts_spans.len() {
            let (start, end) = self.ts_spans[ts_idx];
            let parsed = wire::parse_timeseries(
                &raw[start..end],
                sym_len,
                &mut self.raw_label_refs,
                &mut self.samples,
            )?;

            let valid = self.validate_series(ingest, &parsed, &mut name_budget);
            if matches!(valid, Err(SeriesError::LabelNamesTooLong)) {
                return Err(IngestError::PayloadTooLarge {
                    limit: max_expanded_label_bytes,
                });
            }
            if let Some(err) = valid.as_ref().err().copied().or(parsed.exemplar_err) {
                if on_invalid == OnInvalidSeries::Fail {
                    return Err(IngestError::InvalidRequest(
                        err.describe(ts_idx, &self.symbols),
                    ));
                }
                errors.record(ts_idx, err, &self.symbols);
            }
            // Mirror Go storage/remote/write_handler.go: leave out an invalid series and keep the
            // rest of the request, because senders do not retry a 400. An invalid exemplar does
            // not reject the samples of its series.
            let (name_sym, series_label_bytes) = match valid {
                Ok(valid) => valid,
                Err(_) => {
                    rejected_series += 1;
                    continue;
                }
            };
            stats.skipped_histograms += parsed.histograms;
            stats.skipped_exemplars += parsed.exemplars;

            if self.samples.is_empty() {
                continue;
            }

            // Guard against quadratic symbol-table fan-out where one large symbol is referenced by
            // many series (or split across many chunks).
            let chunks = chunk_cap.map_or(1, |cap| self.samples.len().div_ceil(cap));
            expanded_label_bytes =
                expanded_label_bytes.saturating_add(series_label_bytes.saturating_mul(chunks));
            if expanded_label_bytes > max_expanded_label_bytes {
                return Err(IngestError::PayloadTooLarge {
                    limit: max_expanded_label_bytes,
                });
            }

            let name = self.symbols.get(name_sym as usize);
            builder.push_series(
                name,
                self.label_pairs.iter().map(|&(k_sym, v_sym)| {
                    (
                        self.symbols.get(k_sym as usize),
                        self.symbols.get(v_sym as usize),
                    )
                }),
                self.samples.iter().copied(),
            )?;
        }

        let built = builder.finish()?;
        // Derive written_samples from the finalized batch because ChunkBatchBuilder deduplicates
        // identical timestamps within each pushed TimeSeries entry.
        stats.written_samples = built.meta.sample_count;
        Ok(Rw2PartialBatch {
            batch: built,
            stats,
            rejected_series,
            error: errors.into_error(),
        })
    }

    /// Validates the series last parsed into the scratch buffers and returns its
    /// `(name_sym, expanded_label_bytes)`.
    fn validate_series(
        &mut self,
        ingest: &IngestConfig,
        parsed: &wire::ParsedTimeSeries,
        name_budget: &mut usize,
    ) -> Result<(u32, usize), SeriesError> {
        // Exemplar-only series are rejected, while mixed samples + histograms are allowed.
        if self.samples.is_empty() && parsed.histograms == 0 {
            return Err(SeriesError::NoSamples);
        }
        let valid = validate_and_prepare_labels_inner(
            ingest,
            &self.raw_label_refs,
            &self.symbols,
            &mut self.sym_class,
            &mut self.label_pairs,
            &mut self.unsorted_keys,
            name_budget,
        )?;
        if let Some((help_ref, unit_ref)) = parsed.metadata {
            validate_metadata_refs(help_ref, unit_ref, self.symbols.len())?;
        }
        Ok(valid)
    }
}

/// Validates `labels_refs`, checks for duplicate label names and missing `__name__`,
/// strips configured HA replica labels and empty values, writes canonical
/// `(key_sym, val_sym)` pairs (excluding `__name__`) into `label_pairs`, and returns
/// `(name_sym, expanded_label_bytes)`.
///
/// Takes the length of each label name off `name_budget` before comparing it, and fails with
/// [`SeriesError::LabelNamesTooLong`] when there is not enough left.
fn validate_and_prepare_labels_inner(
    ingest: &IngestConfig,
    labels_refs: &[u32],
    symbols: &wire::SymbolArena,
    sym_class: &mut [u8],
    label_pairs: &mut Vec<(u32, u32)>,
    unsorted_keys: &mut Vec<u32>,
    name_budget: &mut usize,
) -> Result<(u32, usize), SeriesError> {
    let (pairs, rem) = labels_refs.as_chunks::<2>();
    if !rem.is_empty() {
        return Err(SeriesError::OddLabelRefs {
            len: labels_refs.len(),
        });
    }
    let sym_len = symbols.len();
    let has_replica_labels = !ingest.replica_labels().is_empty();

    label_pairs.clear();
    let mut prev_raw_key: Option<(u32, &str)> = None;
    let mut name_sym: Option<u32> = None;
    let mut expanded_bytes = 0usize;

    // Validate all symbol indices, empty label names, and detect duplicates even on stripped
    // replica/empty labels.
    let mut seen_all_sorted = true;
    for &[k_sym, v_sym] in pairs {
        let k_idx = k_sym as usize;
        let v_idx = v_sym as usize;
        if k_idx >= sym_len || v_idx >= sym_len {
            return Err(SeriesError::LabelRefOutOfBounds {
                name_ref: k_sym,
                value_ref: v_sym,
            });
        }
        let key = symbols.get(k_idx);
        let mut cls = sym_class[k_idx];
        if cls == SYM_UNCLASSIFIED {
            cls = if key.is_empty() {
                SYM_EMPTY
            } else if key == COL_NAME {
                SYM_NAME
            } else if has_replica_labels && ingest.is_replica_label(key) {
                SYM_REPLICA
            } else {
                SYM_NORMAL
            };
            sym_class[k_idx] = cls;
        }
        if cls == SYM_INVALID_UTF8 || sym_class[v_idx] == SYM_INVALID_UTF8 {
            return Err(SeriesError::InvalidUtf8Label {
                name_ref: k_sym,
                value_ref: v_sym,
            });
        }
        if cls == SYM_EMPTY {
            return Err(SeriesError::EmptyLabelName);
        }
        *name_budget = name_budget
            .checked_sub(key.len())
            .ok_or(SeriesError::LabelNamesTooLong)?;
        if let Some((prev_sym, prev_key)) = prev_raw_key {
            if k_sym == prev_sym {
                return Err(SeriesError::DuplicateLabelName { name_ref: k_sym });
            }
            match key.cmp(prev_key) {
                std::cmp::Ordering::Equal => {
                    return Err(SeriesError::DuplicateLabelName { name_ref: k_sym });
                }
                std::cmp::Ordering::Less => {
                    seen_all_sorted = false;
                }
                std::cmp::Ordering::Greater => {}
            }
        }
        prev_raw_key = Some((k_sym, key));

        if cls == SYM_NAME {
            let val = symbols.get(v_idx);
            if v_sym == 0 || val.is_empty() {
                return Err(SeriesError::EmptyMetricName);
            }
            expanded_bytes = expanded_bytes.saturating_add(val.len());
            name_sym = Some(v_sym);
            continue;
        }

        if cls == SYM_NORMAL && v_sym != 0 {
            let val = symbols.get(v_idx);
            if !val.is_empty() {
                expanded_bytes = expanded_bytes
                    .saturating_add(key.len())
                    .saturating_add(val.len());
                label_pairs.push((k_sym, v_sym));
            }
        }
    }

    // If labels arrived unsorted, sort symbol indices by string key and re-check for duplicates
    // across all pairs (including stripped replica/empty labels) without allocating.
    if !seen_all_sorted {
        unsorted_keys.clear();
        unsorted_keys.extend(pairs.iter().map(|&[k_sym, _]| k_sym));
        unsorted_keys
            .sort_unstable_by(|&a, &b| symbols.get(a as usize).cmp(symbols.get(b as usize)));
        for win in unsorted_keys.windows(2) {
            if win[0] == win[1] || symbols.get(win[0] as usize) == symbols.get(win[1] as usize) {
                return Err(SeriesError::DuplicateLabelName { name_ref: win[0] });
            }
        }
    }

    let name_sym = name_sym.ok_or(SeriesError::MissingMetricName)?;
    Ok((name_sym, expanded_bytes))
}

/// Reusable Prometheus Remote Write decoder converting HTTP/protobuf payloads directly
/// into canonical `chunk_hot_variant_v1` Apache Arrow `RecordBatch`es.
///
/// Targets the experimental
/// [Remote-Write `2.0-rc.7`](https://prometheus.io/docs/specs/prw/remote_write_spec_2_0/)
/// specification
/// ([`prometheus/docs@6d452728`](https://github.com/prometheus/docs/blob/6d4527289f73d3d94e9e4807589b481cb2155f92/docs/specs/prw/remote_write_spec_2_0.md))
/// and the `io.prometheus.write.v2.Request` schema (`Version: v2.0-rc.5` in upstream
/// `types.proto`, unchanged in `rc.6` and `rc.7`), matching `prometheus/prometheus`
/// [`f7088f16`](https://github.com/prometheus/prometheus/commit/f7088f164c024ac947f507fdd0e8a76dc49681da)
/// (`types.proto` is identical in `v3.17.0` / Go module `v0.317.0`). Accepts `none`, `stateless`,
/// and `stateless-st` `Content-Type` modes and `snappy` or `zstd` bodies; RW 1.0
/// `prometheus.WriteRequest` and optional `gzip` return HTTP 415.
///
/// Each `TimeSeries` entry in a request is pushed independently into `ChunkBatchBuilder`. When
/// multiple entries resolve to the same canonical label set (for example repeated series entries
/// or HA replica pairs after stripping [`IngestConfig::replica_labels`]), the emitted
/// [`PromBatch`] can contain multiple rows sharing a `series_id` with overlapping `[min_ts,
/// max_ts]` ranges and duplicate timestamps. Last-write-wins timestamp deduplication runs within
/// each entry; cross-entry and cross-request deduplication is left to downstream storage or
/// compaction layers.
pub struct Rw2Decoder {
    config: Rw2Config,
    decompressor: Decompressor,
    scratch: Rw2Scratch,
}

impl Default for Rw2Decoder {
    fn default() -> Self {
        Self::new(Rw2Config::default())
    }
}

impl Rw2Decoder {
    /// Creates a new decoder with the provided configuration.
    #[must_use]
    pub fn new(config: Rw2Config) -> Self {
        Self {
            config,
            decompressor: Decompressor::new(),
            scratch: Rw2Scratch::default(),
        }
    }

    /// Returns a reference to the decoder configuration.
    #[must_use]
    pub const fn config(&self) -> &Rw2Config {
        &self.config
    }

    /// Validates HTTP framing headers, decompresses `body` with size limits, decodes the
    /// RW 2.0 protobuf message, and emits a canonical [`PromBatch`] with [`IngestStats`].
    ///
    /// Fails if any series is invalid. HTTP receivers should use [`Self::decode_http_partial`]
    /// instead, so that one invalid series does not lose the others.
    pub fn decode_http<'a, I>(
        &mut self,
        content_type: &str,
        content_encodings: I,
        body: &[u8],
    ) -> Result<(PromBatch, IngestStats), IngestError>
    where
        I: IntoIterator<Item = &'a str>,
    {
        let encoding = parse_rw2_framing(content_type, content_encodings)?;
        self.decode_compressed(encoding, body)
    }

    /// Like [`Self::decode_http`], but leaves out invalid series instead of failing.
    ///
    /// As Go Prometheus does, write [`Rw2PartialBatch::batch`] first, then answer with the status
    /// of [`Rw2PartialBatch::error`] if it is set. Framing, decompression and protobuf errors, and
    /// exceeded limits, still fail the whole request.
    pub fn decode_http_partial<'a, I>(
        &mut self,
        content_type: &str,
        content_encodings: I,
        body: &[u8],
    ) -> Result<Rw2PartialBatch, IngestError>
    where
        I: IntoIterator<Item = &'a str>,
    {
        let encoding = parse_rw2_framing(content_type, content_encodings)?;
        self.decompress_and_decode(encoding, body, OnInvalidSeries::Skip)
    }

    /// Decompresses a Snappy- or Zstd-encoded RW 2.0 protobuf body and converts it into Arrow.
    ///
    /// Fails if any series is invalid.
    pub fn decode_compressed(
        &mut self,
        encoding: Compression,
        compressed: &[u8],
    ) -> Result<(PromBatch, IngestStats), IngestError> {
        let out = self.decompress_and_decode(encoding, compressed, OnInvalidSeries::Fail)?;
        Ok((out.batch, out.stats))
    }

    fn decompress_and_decode(
        &mut self,
        encoding: Compression,
        compressed: &[u8],
        on_invalid: OnInvalidSeries,
    ) -> Result<Rw2PartialBatch, IngestError> {
        let raw = self.decompressor.decompress(
            encoding,
            compressed,
            self.config.max_compressed_bytes,
            self.config.max_decoded_bytes,
            self.config.max_zstd_window_bytes,
        )?;
        let result = self.scratch.decode_protobuf_bytes(
            &self.config.ingest,
            self.config.max_expanded_label_bytes,
            on_invalid,
            raw,
        );
        // Release raw wire bytes immediately and trim oversized scratch buffers after spikes.
        self.decompressor.trim_buffers();
        self.scratch.reset();
        result
    }

    /// Decodes an uncompressed protobuf `io.prometheus.write.v2.Request` byte slice.
    ///
    /// Fails if any series is invalid.
    pub fn decode_protobuf(
        &mut self,
        protobuf: &[u8],
    ) -> Result<(PromBatch, IngestStats), IngestError> {
        if protobuf.len() > self.config.max_decoded_bytes {
            return Err(IngestError::PayloadTooLarge {
                limit: self.config.max_decoded_bytes,
            });
        }
        let result = self.scratch.decode_protobuf_bytes(
            &self.config.ingest,
            self.config.max_expanded_label_bytes,
            OnInvalidSeries::Fail,
            protobuf,
        );
        self.scratch.reset();
        result.map(|out| (out.batch, out.stats))
    }
}

/// Checks `Content-Type` before `Content-Encoding`, so that RW 1.0 and unsupported media types fail
/// fast with 415 per RW 2.0.
fn parse_rw2_framing<'a>(
    content_type: &str,
    content_encodings: impl IntoIterator<Item = &'a str>,
) -> Result<Compression, IngestError> {
    parse_rw2_content_type(content_type)?;
    parse_content_encoding(content_encodings)
}

fn validate_metadata_refs(help_ref: u32, unit_ref: u32, sym_len: usize) -> Result<(), SeriesError> {
    if (help_ref as usize) >= sym_len {
        return Err(SeriesError::HelpRefOutOfBounds { help_ref });
    }
    if (unit_ref as usize) >= sym_len {
        return Err(SeriesError::UnitRefOutOfBounds { unit_ref });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float64Type, TimestampMillisecondType, UInt64Type};
    use parquet_variant::Variant;
    use parquet_variant_compute::VariantArray;
    use prometheus_schema::{STALE_NAN, hot_variant_schema, is_stale_nan, validate_schema};

    use super::*;
    use crate::decompress::RW2_CONTENT_TYPE;

    #[derive(Default)]
    struct TestSample {
        value: f64,
        timestamp: i64,
        start_timestamp: i64,
    }

    #[derive(Default)]
    struct TestExemplar {
        labels_refs: Vec<u32>,
        value: f64,
        timestamp: i64,
    }

    #[derive(Default)]
    struct TestMetadata {
        r#type: i32,
        help_ref: u32,
        unit_ref: u32,
    }

    #[derive(Default)]
    struct TestHistogram {
        raw: Vec<u8>,
    }

    #[derive(Default)]
    struct TestTimeSeries {
        labels_refs: Vec<u32>,
        samples: Vec<TestSample>,
        histograms: Vec<TestHistogram>,
        exemplars: Vec<TestExemplar>,
        metadata: Option<TestMetadata>,
    }

    struct TestRequest {
        symbols: Vec<String>,
        timeseries: Vec<TestTimeSeries>,
    }

    fn push_varint(buf: &mut Vec<u8>, mut val: u64) {
        while val >= 0x80 {
            buf.push((val as u8 & 0x7f) | 0x80);
            val >>= 7;
        }
        buf.push(val as u8);
    }

    fn push_len_field(buf: &mut Vec<u8>, tag: u32, data: &[u8]) {
        push_varint(buf, u64::from((tag << 3) | 2));
        push_varint(buf, data.len() as u64);
        buf.extend_from_slice(data);
    }

    fn push_packed_u32(buf: &mut Vec<u8>, tag: u32, vals: &[u32]) {
        if vals.is_empty() {
            return;
        }
        let mut packed = Vec::new();
        for &v in vals {
            push_varint(&mut packed, u64::from(v));
        }
        push_len_field(buf, tag, &packed);
    }

    impl TestRequest {
        fn encode_to_vec(&self) -> Vec<u8> {
            let mut out = Vec::new();
            for s in &self.symbols {
                push_len_field(&mut out, 4, s.as_bytes());
            }
            for ts in &self.timeseries {
                let mut ts_buf = Vec::new();
                push_packed_u32(&mut ts_buf, 1, &ts.labels_refs);
                for s in &ts.samples {
                    let mut sb = Vec::new();
                    if s.value.to_bits() != 0 {
                        sb.push(0x09);
                        sb.extend_from_slice(&s.value.to_le_bytes());
                    }
                    if s.timestamp != 0 {
                        sb.push(0x10);
                        push_varint(&mut sb, s.timestamp as u64);
                    }
                    if s.start_timestamp != 0 {
                        sb.push(0x18);
                        push_varint(&mut sb, s.start_timestamp as u64);
                    }
                    push_len_field(&mut ts_buf, 2, &sb);
                }
                for h in &ts.histograms {
                    push_len_field(&mut ts_buf, 3, &h.raw);
                }
                for ex in &ts.exemplars {
                    let mut eb = Vec::new();
                    push_packed_u32(&mut eb, 1, &ex.labels_refs);
                    if ex.value.to_bits() != 0 {
                        eb.push(0x11);
                        eb.extend_from_slice(&ex.value.to_le_bytes());
                    }
                    if ex.timestamp != 0 {
                        eb.push(0x18);
                        push_varint(&mut eb, ex.timestamp as u64);
                    }
                    push_len_field(&mut ts_buf, 4, &eb);
                }
                if let Some(m) = &ts.metadata {
                    let mut mb = Vec::new();
                    if m.r#type != 0 {
                        mb.push(0x08);
                        push_varint(&mut mb, m.r#type as u64);
                    }
                    if m.help_ref != 0 {
                        mb.push(0x18);
                        push_varint(&mut mb, u64::from(m.help_ref));
                    }
                    if m.unit_ref != 0 {
                        mb.push(0x20);
                        push_varint(&mut mb, u64::from(m.unit_ref));
                    }
                    push_len_field(&mut ts_buf, 5, &mb);
                }
                push_len_field(&mut out, 5, &ts_buf);
            }
            out
        }
    }

    fn make_req(symbols: &[&str], timeseries: Vec<TestTimeSeries>) -> TestRequest {
        TestRequest {
            symbols: symbols.iter().map(|s| (*s).to_owned()).collect(),
            timeseries,
        }
    }

    fn decode_row_labels(
        batch: &arrow_array::RecordBatch,
        hot_labels: &[String],
        row: usize,
    ) -> BTreeMap<String, String> {
        let va = VariantArray::try_new(batch.column(4).as_ref()).unwrap();
        let metadata = va.metadata_column().as_binary_view();
        let residual_val = va.value_column().as_binary_view();
        let mut labels = BTreeMap::new();
        if let Some(typed) = va.typed_value_column() {
            let typed_struct = typed.as_struct();
            if !typed_struct.is_null(row) {
                for key in hot_labels {
                    let hot_struct = typed_struct.column_by_name(key).unwrap().as_struct();
                    let sv = hot_struct
                        .column_by_name("typed_value")
                        .unwrap()
                        .as_string_view();
                    if !hot_struct.is_null(row) && !sv.is_null(row) && !sv.value(row).is_empty() {
                        labels.insert(key.clone(), sv.value(row).to_owned());
                    }
                }
            }
        }
        if !residual_val.is_null(row) {
            let v = Variant::try_new(metadata.value(row), residual_val.value(row)).unwrap();
            if let Some(obj) = v.as_object() {
                for (k, val) in obj.iter() {
                    if let Some(s) = val.as_string()
                        && !s.is_empty()
                    {
                        labels.insert(k.to_owned(), s.to_owned());
                    }
                }
            }
        }
        labels
    }

    #[test]
    fn decodes_symbol_table_stale_nan_and_replica_stripping() {
        let req = make_req(
            &[
                "",
                "__name__",
                "http_requests_total",
                "job",
                "api",
                "handler",
                "/query",
                "replica",
                "a",
                "b",
            ],
            vec![
                TestTimeSeries {
                    labels_refs: vec![1, 2, 3, 4, 5, 6, 7, 8],
                    samples: vec![
                        TestSample {
                            value: 10.0,
                            timestamp: 1_000,
                            start_timestamp: 0,
                        },
                        TestSample {
                            value: STALE_NAN,
                            timestamp: 2_000,
                            start_timestamp: 0,
                        },
                    ],
                    ..Default::default()
                },
                TestTimeSeries {
                    // Unsorted labels + different HA replica -> must match series_id.
                    labels_refs: vec![7, 9, 5, 6, 3, 4, 1, 2],
                    samples: vec![TestSample {
                        value: 10.0,
                        timestamp: 1_000,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
            ],
        );

        let raw = req.encode_to_vec();
        let compressed = snap::raw::Encoder::new().compress_vec(&raw).unwrap();

        let ingest_cfg = IngestConfig::default()
            .with_replica_labels(["replica"])
            .unwrap();
        let cfg = Rw2Config::default().with_ingest(ingest_cfg.clone());
        let mut decoder = Rw2Decoder::new(cfg);
        let (out, stats) = decoder
            .decode_http(RW2_CONTENT_TYPE, ["snappy"], &compressed)
            .unwrap();

        assert_eq!(stats.written_samples, 3);
        assert_eq!(out.batch.num_rows(), 2);
        assert_eq!(out.batch.schema(), hot_variant_schema(ingest_cfg.schema()));
        let hot = validate_schema(out.batch.schema().as_ref()).unwrap();

        let names = out.batch.column(0).as_string_view();
        assert_eq!(names.value(0), "http_requests_total");
        assert_eq!(names.value(1), "http_requests_total");

        let ids = out.batch.column(1).as_primitive::<UInt64Type>();
        assert_eq!(ids.value(0), ids.value(1));

        // Replica label must be stripped; hot `job` and residual `handler` survive.
        let expected_labels = BTreeMap::from([
            ("handler".to_owned(), "/query".to_owned()),
            ("job".to_owned(), "api".to_owned()),
        ]);
        assert_eq!(decode_row_labels(&out.batch, &hot, 0), expected_labels);
        assert_eq!(decode_row_labels(&out.batch, &hot, 1), expected_labels);

        let samples = out.batch.column(5).as_list::<i32>();
        let inner = samples.values().as_struct();
        let ts = inner.column(0).as_primitive::<TimestampMillisecondType>();
        let vals = inner.column(1).as_primitive::<Float64Type>();
        let offs = samples.value_offsets();
        let mut all_pts: Vec<(i64, u64)> = Vec::new();
        for r in 0..out.batch.num_rows() {
            for i in (offs[r] as usize)..(offs[r + 1] as usize) {
                all_pts.push((ts.value(i), vals.value(i).to_bits()));
            }
        }
        assert_eq!(all_pts.len(), 3);
        assert!(
            all_pts
                .iter()
                .any(|&(t, bits)| t == 2_000 && is_stale_nan(f64::from_bits(bits)))
        );

        let hist = out.batch.column(6);
        assert_eq!(hist.logical_null_count(), 2);
    }

    #[test]
    fn rejects_invalid_rw2_requests_with_400() {
        let mut decoder = Rw2Decoder::default();

        let assert_invalid_req = |decoder: &mut Rw2Decoder, req: &TestRequest, needle: &str| {
            let err = decoder.decode_protobuf(&req.encode_to_vec()).unwrap_err();
            assert!(
                matches!(err, IngestError::InvalidRequest(_)),
                "expected InvalidRequest containing {needle:?}, got {err:?}"
            );
            assert_eq!(err.http_status_code(), 400);
            assert!(
                err.to_string().contains(needle),
                "expected error containing {needle:?}, got: {err}"
            );
        };

        // symbols[0] != ""
        let bad_sym0 = make_req(&["not_empty"], vec![]);
        assert_invalid_req(&mut decoder, &bad_sym0, "symbols[0]");

        // Odd labels_refs
        let odd_refs = make_req(
            &["", "__name__", "up"],
            vec![TestTimeSeries {
                labels_refs: vec![1, 2, 1],
                samples: vec![TestSample {
                    value: 1.0,
                    timestamp: 1,
                    start_timestamp: 0,
                }],
                ..Default::default()
            }],
        );
        assert_invalid_req(&mut decoder, &odd_refs, "odd labels_refs");

        // Duplicate label names (even when unsorted)
        let dup_labels = make_req(
            &["", "__name__", "up", "job", "a", "b"],
            vec![TestTimeSeries {
                labels_refs: vec![3, 4, 1, 2, 3, 5],
                samples: vec![TestSample {
                    value: 1.0,
                    timestamp: 1,
                    start_timestamp: 0,
                }],
                ..Default::default()
            }],
        );
        assert_invalid_req(&mut decoder, &dup_labels, "duplicate label name");

        // Missing __name__
        let no_name = make_req(
            &["", "job", "a"],
            vec![TestTimeSeries {
                labels_refs: vec![1, 2],
                samples: vec![TestSample {
                    value: 1.0,
                    timestamp: 1,
                    start_timestamp: 0,
                }],
                ..Default::default()
            }],
        );
        assert_invalid_req(&mut decoder, &no_name, "missing required __name__");

        // Empty TimeSeries and exemplar-only TimeSeries are rejected per Go write_handler.go.
        for bad_ts in [
            TestTimeSeries {
                labels_refs: vec![1, 2],
                ..Default::default()
            },
            TestTimeSeries {
                labels_refs: vec![1, 2],
                exemplars: vec![TestExemplar {
                    labels_refs: vec![],
                    value: 1.0,
                    timestamp: 1,
                }],
                ..Default::default()
            },
        ] {
            let req = make_req(&["", "__name__", "up"], vec![bad_ts]);
            assert_invalid_req(&mut decoder, &req, "at least one sample or histogram");
        }

        // Mixed samples and histograms on the same TimeSeries are accepted per Go write_handler.go.
        let mixed = make_req(
            &["", "__name__", "up"],
            vec![TestTimeSeries {
                labels_refs: vec![1, 2],
                samples: vec![TestSample {
                    value: 1.0,
                    timestamp: 1,
                    start_timestamp: 0,
                }],
                histograms: vec![TestHistogram::default()],
                ..Default::default()
            }],
        );
        let (_, stats) = decoder.decode_protobuf(&mixed.encode_to_vec()).unwrap();
        assert_eq!(stats.written_samples, 1);
        assert_eq!(stats.skipped_histograms, 1);

        // Out-of-bounds metadata refs and invalid exemplar labels_refs are rejected with 400.
        for (bad_ts, needle) in [
            (
                TestTimeSeries {
                    labels_refs: vec![1, 2],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    metadata: Some(TestMetadata {
                        r#type: 1,
                        help_ref: 99,
                        unit_ref: 0,
                    }),
                    ..Default::default()
                },
                "help_ref",
            ),
            (
                TestTimeSeries {
                    labels_refs: vec![1, 2],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    metadata: Some(TestMetadata {
                        r#type: 1,
                        help_ref: 0,
                        unit_ref: 99,
                    }),
                    ..Default::default()
                },
                "unit_ref",
            ),
            (
                TestTimeSeries {
                    labels_refs: vec![1, 2],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    exemplars: vec![
                        TestExemplar {
                            labels_refs: vec![1],
                            value: 1.0,
                            timestamp: 1,
                        },
                        // Second valid exemplar must not overwrite the first exemplar's error.
                        TestExemplar {
                            labels_refs: vec![1, 2],
                            value: 1.0,
                            timestamp: 2,
                        },
                    ],
                    ..Default::default()
                },
                "exemplar[0] has odd labels_refs",
            ),
            (
                TestTimeSeries {
                    labels_refs: vec![1, 2],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    exemplars: vec![TestExemplar {
                        labels_refs: vec![1, 99],
                        value: 1.0,
                        timestamp: 1,
                    }],
                    ..Default::default()
                },
                "exemplar[0] symbol ref 99 out of bounds",
            ),
            (
                // Missing __name__ takes precedence over exemplar semantic errors.
                TestTimeSeries {
                    labels_refs: vec![],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    exemplars: vec![TestExemplar {
                        labels_refs: vec![99],
                        value: 1.0,
                        timestamp: 1,
                    }],
                    ..Default::default()
                },
                "missing required __name__",
            ),
        ] {
            let req = make_req(&["", "__name__", "up"], vec![bad_ts]);
            assert_invalid_req(&mut decoder, &req, needle);
        }

        // Unpacked exemplar labels_refs (wire type 0) + unknown field: valid and OOB cases,
        // plus invalid wire type on exemplar labels_refs returning ProtoDecode.
        let mut wire_prefix = Vec::new();
        for sym in ["", "__name__", "up", "trace_id", "abc"] {
            push_len_field(&mut wire_prefix, 4, sym.as_bytes());
        }
        // Valid unpacked exemplar labels_refs [3, 4] + unknown varint field 9=1.
        let mut ok_ex_ts = vec![0x0a, 0x02, 0x01, 0x02, 0x12, 0x00];
        let ex_valid = [0x08, 0x03, 0x08, 0x04, 0x48, 0x01];
        push_len_field(&mut ok_ex_ts, 4, &ex_valid);
        let mut ok_ex_wire = wire_prefix.clone();
        push_len_field(&mut ok_ex_wire, 5, &ok_ex_ts);
        let (_, stats) = decoder.decode_protobuf(&ok_ex_wire).unwrap();
        assert_eq!(stats.skipped_exemplars, 1);

        // Unpacked exemplar labels_refs with OOB index [3, 99] -> InvalidRequest.
        let mut oob_ex_ts = vec![0x0a, 0x02, 0x01, 0x02, 0x12, 0x00];
        let ex_oob = [0x08, 0x03, 0x08, 0x63];
        push_len_field(&mut oob_ex_ts, 4, &ex_oob);
        let mut oob_ex_wire = wire_prefix.clone();
        push_len_field(&mut oob_ex_wire, 5, &oob_ex_ts);
        let err = decoder.decode_protobuf(&oob_ex_wire).unwrap_err();
        assert!(
            matches!(err, IngestError::InvalidRequest(_)),
            "got: {err:?}"
        );
        assert!(err.to_string().contains("exemplar[0]"), "got: {err}");

        // Invalid wire type (fixed64) on exemplar labels_refs -> ProtoDecode.
        let mut bad_ex_wt_ts = vec![0x0a, 0x02, 0x01, 0x02, 0x12, 0x00];
        let ex_bad_wt = [0x09, 0, 0, 0, 0, 0, 0, 0, 0];
        push_len_field(&mut bad_ex_wt_ts, 4, &ex_bad_wt);
        let mut bad_ex_wt_wire = wire_prefix;
        push_len_field(&mut bad_ex_wt_wire, 5, &bad_ex_wt_ts);
        let err = decoder.decode_protobuf(&bad_ex_wt_wire).unwrap_err();
        assert!(matches!(err, IngestError::ProtoDecode(_)), "got: {err:?}");
    }

    fn up_series(labels_refs: &[u32], timestamp: i64) -> TestTimeSeries {
        TestTimeSeries {
            labels_refs: labels_refs.to_vec(),
            samples: vec![TestSample {
                value: 1.0,
                timestamp,
                start_timestamp: 0,
            }],
            ..Default::default()
        }
    }

    fn decode_partial(
        decoder: &mut Rw2Decoder,
        req: &TestRequest,
    ) -> Result<Rw2PartialBatch, IngestError> {
        let body = snap::raw::Encoder::new()
            .compress_vec(&req.encode_to_vec())
            .unwrap();
        decoder.decode_http_partial(RW2_CONTENT_TYPE, ["snappy"], &body)
    }

    #[test]
    fn partial_decode_leaves_out_only_the_invalid_series() {
        let symbols = ["", "__name__", "up", "job", "a", "b"];
        let invalid: [(&str, TestTimeSeries); 7] = [
            ("odd labels_refs", up_series(&[1, 2, 3], 1)),
            ("out of bounds", up_series(&[1, 2, 3, 99], 1)),
            ("empty label name", up_series(&[0, 4, 1, 2], 1)),
            ("duplicate label name", up_series(&[3, 4, 1, 2, 3, 5], 1)),
            ("missing required __name__", up_series(&[3, 4], 1)),
            (
                "at least one sample or histogram",
                TestTimeSeries {
                    labels_refs: vec![1, 2],
                    ..Default::default()
                },
            ),
            (
                "metadata help_ref",
                TestTimeSeries {
                    metadata: Some(TestMetadata {
                        help_ref: 99,
                        ..Default::default()
                    }),
                    // Not counted as skipped, because the series is rejected.
                    histograms: vec![TestHistogram::default()],
                    exemplars: vec![TestExemplar::default()],
                    ..up_series(&[1, 2], 1)
                },
            ),
        ];
        let mut decoder = Rw2Decoder::default();
        for (needle, bad) in invalid {
            let req = make_req(
                &symbols,
                vec![
                    up_series(&[1, 2, 3, 4], 10),
                    bad,
                    up_series(&[1, 2, 3, 5], 20),
                ],
            );
            let out = decode_partial(&mut decoder, &req).unwrap();
            let err = out.error.unwrap_or_else(|| panic!("no error for {needle}"));
            assert_eq!(err.http_status_code(), 400);
            assert!(err.to_string().contains(needle), "{needle}: {err}");
            assert!(err.to_string().contains("timeseries[1]"), "{needle}: {err}");
            assert_eq!(out.rejected_series, 1, "{needle}");
            assert_eq!(out.batch.batch.num_rows(), 2, "{needle}");
            assert_eq!((out.batch.meta.min_ts, out.batch.meta.max_ts), (10, 20));
            assert_eq!(
                out.stats,
                IngestStats {
                    written_samples: 2,
                    series: 3,
                    ..Default::default()
                },
                "{needle}"
            );
        }
    }

    #[test]
    fn partial_decode_keeps_samples_of_a_series_with_an_invalid_exemplar() {
        let req = make_req(
            &["", "__name__", "up"],
            vec![TestTimeSeries {
                exemplars: vec![TestExemplar {
                    labels_refs: vec![1],
                    ..Default::default()
                }],
                ..up_series(&[1, 2], 1)
            }],
        );
        let out = decode_partial(&mut Rw2Decoder::default(), &req).unwrap();
        assert!(out.error.unwrap().to_string().contains("exemplar[0]"));
        assert_eq!(out.rejected_series, 0);
        assert_eq!(out.stats.written_samples, 1);
    }

    #[test]
    fn partial_decode_leaves_out_only_the_series_with_invalid_utf8() {
        // Symbol 5 is not valid UTF-8. `make_req` only takes strings, so add it by hand.
        let encode = |timeseries| {
            let mut raw = make_req(&["", "__name__", "up", "handler", "a"], vec![]).encode_to_vec();
            push_len_field(&mut raw, 4, b"a\xff");
            raw.extend(make_req(&[], timeseries).encode_to_vec());
            raw
        };
        let ingest = IngestConfig::default()
            .with_replica_labels(["handler"])
            .unwrap();
        for config in [
            Rw2Config::default(),
            Rw2Config::default().with_ingest(ingest),
        ] {
            let mut decoder = Rw2Decoder::new(config);
            // As a label value, a label name, the name of an empty label, and the metric name.
            for bad in [[1, 2, 3, 5], [1, 2, 5, 4], [1, 2, 5, 0], [1, 5, 3, 4]] {
                let raw = encode(vec![
                    up_series(&[1, 2, 3, 4], 10),
                    up_series(&bad, 1),
                    // Go does not check the UTF-8 of metadata and exemplars.
                    TestTimeSeries {
                        metadata: Some(TestMetadata {
                            help_ref: 5,
                            ..Default::default()
                        }),
                        exemplars: vec![TestExemplar {
                            labels_refs: vec![3, 5],
                            ..Default::default()
                        }],
                        ..up_series(&[1, 2, 3, 4], 20)
                    },
                ]);
                let body = snap::raw::Encoder::new().compress_vec(&raw).unwrap();
                let out = decoder
                    .decode_http_partial(RW2_CONTENT_TYPE, ["snappy"], &body)
                    .unwrap();
                let err = out.error.unwrap();
                assert_eq!(err.http_status_code(), 400);
                let msg = err.to_string();
                assert!(msg.contains("timeseries[1]"), "{bad:?}: {msg}");
                assert!(msg.contains("not valid UTF-8"), "{bad:?}: {msg}");
                assert_eq!(out.rejected_series, 1, "{bad:?}");
                assert_eq!(out.stats.written_samples, 2, "{bad:?}");

                let err = decoder.decode_protobuf(&raw).unwrap_err();
                assert!(matches!(err, IngestError::ProtoDecode(_)), "{err:?}");
            }

            // The next request can use the same symbol index.
            let req = make_req(
                &["", "__name__", "up", "handler", "a", "b"],
                vec![up_series(&[1, 2, 3, 5], 1)],
            );
            let out = decode_partial(&mut decoder, &req).unwrap();
            assert!(out.error.is_none());
        }
    }

    #[test]
    fn partial_decode_reports_a_bounded_error() {
        // Two-byte characters after a single-byte one, so that the cut has to move to a character
        // boundary.
        let long_name = format!("x{}", "\u{e9}".repeat(1000));
        let req = make_req(
            &["", "__name__", "up", &long_name],
            (0..MAX_REPORTED_ERRORS + 5)
                .map(|_| up_series(&[1, 2, 3, 2, 3, 2], 1))
                .collect(),
        );
        let out = decode_partial(&mut Rw2Decoder::default(), &req).unwrap();
        assert_eq!(out.rejected_series, MAX_REPORTED_ERRORS as u64 + 5);
        assert_eq!(out.batch.batch.num_rows(), 0);
        let msg = out.error.unwrap().to_string();
        assert!(msg.ends_with("; and 5 more"), "{msg}");
        assert_eq!(msg.matches("timeseries[").count(), MAX_REPORTED_ERRORS);
        assert!(msg.contains("\u{e9}\"..."), "{msg}");
        assert!(msg.len() < MAX_REPORTED_ERRORS * 400, "{} bytes", msg.len());
    }

    #[test]
    fn strict_decode_stops_at_the_first_invalid_series() {
        // The second series exceeds the label limit, which must not replace the first error.
        let req = make_req(
            &["", "__name__", "up", "job"],
            vec![up_series(&[3, 2], 1), up_series(&[1, 2, 3, 2], 1)],
        );
        let config = Rw2Config::default()
            .with_max_expanded_label_bytes(4)
            .unwrap();
        let mut decoder = Rw2Decoder::new(config);
        let err = decoder.decode_protobuf(&req.encode_to_vec()).unwrap_err();
        assert!(err.to_string().contains("missing required"), "{err}");
        let err = decode_partial(&mut decoder, &req).unwrap_err();
        assert_eq!(err.http_status_code(), 413);
    }

    #[test]
    fn partial_decode_counts_rejected_series_towards_the_label_limit() {
        let long_name = "x".repeat(1024);
        let req = make_req(
            &["", "__name__", "up", &long_name],
            // No `__name__`.
            (0..100).map(|_| up_series(&[3, 2], 1)).collect(),
        );
        let config = Rw2Config::default()
            .with_max_expanded_label_bytes(50 * 1024)
            .unwrap();
        let mut decoder = Rw2Decoder::new(config);
        let err = decode_partial(&mut decoder, &req).unwrap_err();
        assert_eq!(err.http_status_code(), 413);

        // The labels of series without samples are not looked at.
        let mut series = vec![up_series(&[1, 2], 1)];
        series.extend((0..100).map(|_| TestTimeSeries {
            labels_refs: vec![3, 2],
            ..Default::default()
        }));
        let req = make_req(&["", "__name__", "up", &long_name], series);
        let out = decode_partial(&mut decoder, &req).unwrap();
        assert_eq!((out.stats.written_samples, out.rejected_series), (1, 100));

        // Neither are those of series with an odd number of label refs.
        let mut series = vec![up_series(&[1, 2], 1)];
        series.extend((0..100).map(|_| up_series(&[3, 2, 3], 1)));
        let req = make_req(&["", "__name__", "up", &long_name], series);
        let out = decode_partial(&mut decoder, &req).unwrap();
        assert_eq!((out.stats.written_samples, out.rejected_series), (1, 100));
    }

    #[test]
    fn compared_label_names_count_towards_the_label_limit() {
        let (name_a, name_b) = ("x".repeat(1023) + "a", "x".repeat(1023) + "b");
        let symbols = ["", "__name__", "up", &name_a, &name_b];
        let config = Rw2Config::default()
            .with_max_expanded_label_bytes(50 * 1024)
            .unwrap();
        let mut decoder = Rw2Decoder::new(config);

        let histogram_only = |labels_refs: &[u32]| TestTimeSeries {
            labels_refs: labels_refs.to_vec(),
            histograms: vec![TestHistogram::default()],
            ..Default::default()
        };
        // Every series is valid, but none of the long names is written.
        let empty_values = |n| (0..n).map(|_| up_series(&[1, 2, 3, 0, 4, 0], 1)).collect();
        let histograms = |n| {
            (0..n)
                .map(|_| histogram_only(&[1, 2, 3, 2, 4, 2]))
                .collect()
        };
        for series in [empty_values(100), histograms(100)] {
            let req = make_req(&symbols, series);
            let err = decode_partial(&mut decoder, &req).unwrap_err();
            assert_eq!(err.http_status_code(), 413);
        }
        for series in [empty_values(20), histograms(20)] {
            let out = decode_partial(&mut decoder, &make_req(&symbols, series)).unwrap();
            assert!(out.error.is_none());
        }

        // A single series can compare the same names many times. Its duplicates are only found
        // after that, so the limit has to come first. The strict decoder shows which one does.
        let mut labels_refs = vec![1, 2];
        labels_refs.extend([3, 0, 4, 0].repeat(50));
        let req = make_req(&symbols, vec![up_series(&labels_refs, 1)]);
        let err = decoder.decode_protobuf(&req.encode_to_vec()).unwrap_err();
        assert_eq!(err.http_status_code(), 413);

        // Names after the first problem of a series are not compared.
        let mut series = vec![up_series(&[1, 2], 1)];
        series.extend((0..100).map(|_| up_series(&[0, 2, 3, 2], 1)));
        let req = make_req(&symbols, series);
        let out = decode_partial(&mut decoder, &req).unwrap();
        assert_eq!((out.stats.written_samples, out.rejected_series), (1, 100));
    }

    #[test]
    fn compared_label_names_do_not_lower_the_limit_of_written_labels() {
        // Each series writes 27 bytes of labels and compares 22 bytes of label names, including
        // `__name__` and the stripped replica label.
        let req = make_req(
            &[
                "",
                "__name__",
                "http_requests",
                "job",
                "checkout-ap",
                "replica",
                "a",
                "zone",
            ],
            (0..100)
                .map(|i| up_series(&[1, 2, 3, 4, 5, 6, 7, 0], i))
                .collect(),
        );
        let ingest = IngestConfig::default()
            .with_replica_labels(["replica"])
            .unwrap();
        let decode = |limit| {
            let config = Rw2Config::default()
                .with_ingest(ingest.clone())
                .with_max_expanded_label_bytes(limit)
                .unwrap();
            decode_partial(&mut Rw2Decoder::new(config), &req)
        };
        assert_eq!(decode(2700).unwrap().stats.written_samples, 100);
        assert_eq!(decode(2699).unwrap_err().http_status_code(), 413);
    }

    #[test]
    fn series_that_are_not_written_do_not_use_the_limit_of_written_labels() {
        let histogram_only = || TestTimeSeries {
            labels_refs: vec![1, 2, 3, 4],
            histograms: vec![TestHistogram::default()],
            ..Default::default()
        };
        // Rejected for the duplicate, after its label names were compared.
        let rejected = || up_series(&[1, 2, 3, 4, 3, 4], 1);
        let not_written: [&dyn Fn() -> TestTimeSeries; 2] = [&histogram_only, &rejected];
        for other in not_written {
            // The ten written series have 130 bytes of labels. All series together compare at most
            // 152 bytes of label names. Together this is over the limit, but each part is not.
            let mut series: Vec<_> = (0..3).map(|_| other()).collect();
            series.extend((0..10).map(|_| up_series(&[1, 2, 3, 4], 1)));
            let req = make_req(&["", "__name__", "up", "job", "checkout"], series);
            let config = Rw2Config::default()
                .with_max_expanded_label_bytes(155)
                .unwrap();
            let out = decode_partial(&mut Rw2Decoder::new(config), &req).unwrap();
            assert_eq!(out.stats.written_samples, 10);
        }
    }

    #[test]
    fn partial_decode_still_fails_on_malformed_requests() {
        let mut decoder = Rw2Decoder::default();
        let bad_symbols = make_req(&["not_empty"], vec![]);
        let err = decode_partial(&mut decoder, &bad_symbols).unwrap_err();
        assert!(err.to_string().contains("symbols[0]"), "{err}");

        let mut raw = Vec::new();
        push_len_field(&mut raw, 4, b"\xff");
        let body = snap::raw::Encoder::new().compress_vec(&raw).unwrap();
        let err = decoder
            .decode_http_partial(RW2_CONTENT_TYPE, ["snappy"], &body)
            .unwrap_err();
        assert!(err.to_string().contains("symbols[0]"), "{err}");

        // Many invalid symbols do not pin memory in the decoder.
        let mut raw = vec![0x22, 0x00];
        for _ in 0..MAX_RETAINED_SYMBOLS * 3 {
            push_len_field(&mut raw, 4, b"\xff");
        }
        let body = snap::raw::Encoder::new().compress_vec(&raw).unwrap();
        decoder
            .decode_http_partial(RW2_CONTENT_TYPE, ["snappy"], &body)
            .unwrap();
        assert!(decoder.scratch.symbols.invalid_capacity() <= MAX_RETAINED_SYMBOLS);

        // A valid series, then one whose length runs past the end of the message.
        let mut raw =
            make_req(&["", "__name__", "up"], vec![up_series(&[1, 2], 1)]).encode_to_vec();
        raw.extend_from_slice(&[0x2a, 0x7f]);
        let body = snap::raw::Encoder::new().compress_vec(&raw).unwrap();
        let err = decoder
            .decode_http_partial(RW2_CONTENT_TYPE, ["snappy"], &body)
            .unwrap_err();
        assert!(matches!(err, IngestError::ProtoDecode(_)), "{err:?}");
    }

    #[test]
    fn written_samples_matches_deduplicated_sample_count() {
        let req = make_req(
            &["", "__name__", "up", "job", "api"],
            vec![TestTimeSeries {
                labels_refs: vec![1, 2, 3, 4],
                samples: vec![
                    TestSample {
                        value: 1.0,
                        timestamp: 1_000,
                        start_timestamp: 0,
                    },
                    TestSample {
                        value: 2.0,
                        timestamp: 1_000,
                        start_timestamp: 0,
                    },
                ],
                ..Default::default()
            }],
        );
        let mut decoder = Rw2Decoder::default();
        let (out, stats) = decoder.decode_protobuf(&req.encode_to_vec()).unwrap();
        assert_eq!(stats.written_samples, 1);
        assert_eq!(out.meta.sample_count, 1);
        let samples = out.batch.column(5).as_list::<i32>();
        let values = samples
            .values()
            .as_struct()
            .column(1)
            .as_primitive::<Float64Type>();
        assert_eq!(values.values(), &[2.0]);
    }

    #[test]
    fn clears_and_trims_scratch_buffers_after_large_or_failed_requests() {
        let mut decoder = Rw2Decoder::default();

        // Spike ts_spans past 3x MAX_RETAINED_SERIES so Vec doubling would pin >= 16384 capacity
        // if shrink_to were omitted, then fail validation with 400.
        let series_spike = MAX_RETAINED_SERIES * 3;
        let mut spike_pb = Vec::with_capacity(series_spike * 2);
        for _ in 0..series_spike {
            spike_pb.extend_from_slice(&[0x2a, 0x00]);
        }
        assert_eq!(
            decoder
                .decode_protobuf(&spike_pb)
                .unwrap_err()
                .http_status_code(),
            400
        );
        assert!(decoder.scratch.ts_spans.is_empty());
        assert!(decoder.scratch.sym_class.is_empty());
        assert!(decoder.scratch.ts_spans.capacity() <= MAX_RETAINED_SERIES);

        // Spike symbols (> MAX_RETAINED_SYMBOLS and > MAX_RETAINED_SYMBOL_BYTES text), unsorted
        // labels (> MAX_RETAINED_LABELS pairs), and samples (> MAX_RETAINED_SAMPLES) in one valid
        // request so every shrink branch in SymbolArena::reset and Rw2Scratch::reset executes.
        let num_extra_syms = MAX_RETAINED_SYMBOLS + 512;
        let mut symbols = Vec::with_capacity(num_extra_syms + 4);
        symbols.push(String::new());
        symbols.push("__name__".to_owned());
        symbols.push("up".to_owned());
        for i in 0..num_extra_syms {
            // 24 bytes each -> > 110 KiB total symbol text (> MAX_RETAINED_SYMBOL_BYTES = 64 KiB).
            symbols.push(format!("sym_spike_label_{i:08}"));
        }
        // Build 180 unsorted label pairs (> MAX_RETAINED_LABELS = 128) in descending key order.
        let num_labels = MAX_RETAINED_LABELS + 52;
        let mut labels_refs = Vec::with_capacity((num_labels + 1) * 2);
        for i in (0..num_labels).rev() {
            let sym_idx = (3 + i) as u32;
            labels_refs.push(sym_idx);
            labels_refs.push(2);
        }
        labels_refs.push(1);
        labels_refs.push(2);

        let num_samples = MAX_RETAINED_SAMPLES + 512;
        let samples: Vec<TestSample> = (0..num_samples)
            .map(|i| TestSample {
                value: i as f64,
                timestamp: 1_000 + i as i64,
                start_timestamp: 0,
            })
            .collect();
        let big_req = TestRequest {
            symbols,
            timeseries: vec![TestTimeSeries {
                labels_refs,
                samples,
                ..Default::default()
            }],
        };
        let big_pb = big_req.encode_to_vec();
        let (_, stats) = decoder.decode_protobuf(&big_pb).unwrap();
        assert_eq!(stats.written_samples, num_samples as u64);

        assert!(decoder.scratch.symbols.is_empty());
        assert!(decoder.scratch.symbols.text_capacity() <= MAX_RETAINED_SYMBOL_BYTES);
        assert!(decoder.scratch.symbols.offsets_capacity() <= MAX_RETAINED_SYMBOLS + 1);
        assert!(decoder.scratch.ts_spans.is_empty());
        assert!(decoder.scratch.sym_class.is_empty());
        assert!(decoder.scratch.sym_class.capacity() <= MAX_RETAINED_SYMBOLS);
        assert!(decoder.scratch.raw_label_refs.is_empty());
        assert!(decoder.scratch.raw_label_refs.capacity() <= MAX_RETAINED_LABELS * 2);
        assert!(decoder.scratch.label_pairs.is_empty());
        assert!(decoder.scratch.label_pairs.capacity() <= MAX_RETAINED_LABELS);
        assert!(decoder.scratch.unsorted_keys.is_empty());
        assert!(decoder.scratch.unsorted_keys.capacity() <= MAX_RETAINED_LABELS);
        assert!(decoder.scratch.samples.is_empty());
        assert!(decoder.scratch.samples.capacity() <= MAX_RETAINED_SAMPLES);
    }

    #[test]
    fn decodes_wire_edge_cases_out_of_order_unpacked_merged_metadata_and_unknowns() {
        let mut decoder = Rw2Decoder::default();

        // Build a valid wire Request where:
        // - Field 5 (TimeSeries) appears BEFORE field 4 (symbols)
        // - labels_refs are encoded unpacked (wire type 0)
        // - Sample omits fields (defaults to value=0.0, timestamp=0) and has an unknown field
        // - Metadata is split across two field-5 submessages (proto3 merge semantics)
        // - Unknown fields (fixed32 and group) are skipped cleanly
        let mut ts = Vec::new();
        // Unpacked labels_refs: [1, 2, 3, 4] -> __name__=up, job=api
        for sym in [1u8, 2, 3, 4] {
            ts.extend_from_slice(&[0x08, sym]);
        }
        // Empty Sample (defaults to ts=0, val=0.0)
        ts.extend_from_slice(&[0x12, 0x00]);
        // Sample with ts=1000, val=2.5, unknown field 99 (varint=7)
        let mut s2 = Vec::new();
        s2.push(0x09); // tag 1, wire 1 (f64)
        s2.extend_from_slice(&2.5f64.to_le_bytes());
        s2.extend_from_slice(&[0x10, 0xe8, 0x07]); // tag 2, varint 1000
        s2.extend_from_slice(&[0x98, 0x06, 0x07]); // tag 99, wire 0, val 7
        ts.push(0x12);
        ts.push(s2.len() as u8);
        ts.extend_from_slice(&s2);
        // Merged Metadata: first sets help_ref=3, second sets unit_ref=4.
        ts.extend_from_slice(&[0x2a, 0x02, 0x18, 0x03]); // tag 5, len 2, tag 3=3
        ts.extend_from_slice(&[0x2a, 0x02, 0x20, 0x04]); // tag 5, len 2, tag 4=4
        // Unknown fields on TimeSeries: fixed32 (tag 20, wire 5) + group (tag 21, wire 3..4)
        ts.extend_from_slice(&[0xa5, 0x01, 1, 2, 3, 4]);
        ts.extend_from_slice(&[0xab, 0x01, 0x08, 0x01, 0xac, 0x01]);

        let mut req_bytes = Vec::new();
        // Emit TimeSeries BEFORE symbols.
        req_bytes.push(0x2a); // tag 5, wire 2
        req_bytes.push(ts.len() as u8);
        req_bytes.extend_from_slice(&ts);
        for sym in ["", "__name__", "up", "job", "api"] {
            req_bytes.push(0x22); // tag 4, wire 2
            req_bytes.push(sym.len() as u8);
            req_bytes.extend_from_slice(sym.as_bytes());
        }

        let (out, stats) = decoder.decode_protobuf(&req_bytes).unwrap();
        assert_eq!(out.batch.num_rows(), 1);
        assert_eq!(stats.written_samples, 2);
        let samples = out.batch.column(5).as_list::<i32>();
        let ts_col = samples
            .values()
            .as_struct()
            .column(0)
            .as_primitive::<TimestampMillisecondType>();
        let val_col = samples
            .values()
            .as_struct()
            .column(1)
            .as_primitive::<Float64Type>();
        assert_eq!(ts_col.values(), &[0, 1000]);
        assert_eq!(val_col.values(), &[0.0, 2.5]);

        // Merged Metadata whose second submessage sets an out-of-bounds unit_ref must fail with 400.
        let mut bad_meta_ts = vec![0x0a, 0x02, 0x01, 0x02, 0x12, 0x00];
        bad_meta_ts.extend_from_slice(&[0x2a, 0x02, 0x18, 0x01]);
        bad_meta_ts.extend_from_slice(&[0x2a, 0x02, 0x20, 0x63]); // unit_ref = 99
        let mut bad_meta_req = vec![
            0x22, 0x00, 0x22, 0x08, b'_', b'_', b'n', b'a', b'm', b'e', b'_', b'_', 0x22, 0x02,
            b'u', b'p', 0x2a,
        ];
        bad_meta_req.push(bad_meta_ts.len() as u8);
        bad_meta_req.extend_from_slice(&bad_meta_ts);
        let err = decoder.decode_protobuf(&bad_meta_req).unwrap_err();
        assert!(
            matches!(err, IngestError::InvalidRequest(_)),
            "got: {err:?}"
        );
        assert!(err.to_string().contains("unit_ref"), "got: {err}");

        // Duplicate label name via distinct symbol indices must fail on both sorted and unsorted
        // label sequences (including stripped replica labels).
        let mut replica_decoder = Rw2Decoder::new(
            Rw2Config::default().with_ingest(
                IngestConfig::default()
                    .with_replica_labels(["replica"])
                    .unwrap(),
            ),
        );
        for dup_req in [
            make_req(
                &["", "__name__", "up", "job", "a", "job", "b"],
                vec![TestTimeSeries {
                    labels_refs: vec![1, 2, 3, 4, 5, 6],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
            make_req(
                &["", "__name__", "up", "job", "a", "job", "b"],
                vec![TestTimeSeries {
                    // Unsorted: job, __name__, job (distinct symbol indices 3 and 5).
                    labels_refs: vec![3, 4, 1, 2, 5, 6],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
            make_req(
                &["", "__name__", "up", "replica", "a", "replica", "b"],
                vec![TestTimeSeries {
                    // Unsorted stripped replica duplicates via distinct symbol indices 3 and 5.
                    labels_refs: vec![3, 4, 1, 2, 5, 6],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
        ] {
            let err = replica_decoder
                .decode_protobuf(&dup_req.encode_to_vec())
                .unwrap_err();
            assert!(
                matches!(err, IngestError::InvalidRequest(_)),
                "got: {err:?}"
            );
            assert!(
                err.to_string().contains("duplicate label name"),
                "got: {err}"
            );
        }
    }

    #[test]
    fn rejects_malformed_wire_payloads_with_proto_decode_400() {
        let mut decoder = Rw2Decoder::default();
        let valid_prefix = [
            0x22, 0x00, // symbols[0] = ""
            0x22, 0x08, b'_', b'_', b'n', b'a', b'm', b'e', b'_', b'_', // symbols[1]
            0x22, 0x02, b'u', b'p', // symbols[2]
        ];
        let mut invalid_utf8_sym = vec![0x22, 0x02, 0xff, 0xfe];
        let mut wrong_wt_sym = vec![0x20, 0x01]; // tag 4, wire 0
        let mut tag_zero = vec![0x00];
        let mut bad_wire_type = vec![0x26]; // tag 4, wire 6
        let mut truncated_varint = vec![0x80];
        let mut truncated_len = vec![0x22, 0x05, b'a', b'b'];
        let mut unmatched_egroup = vec![0x2c]; // tag 5, wire 4
        let mut unterminated_group = vec![0x53, 0x08, 0x01]; // tag 10, wire 3, no end group
        let mut bad_hist_packed_f64 = valid_prefix.to_vec();
        // TimeSeries with labels [1,2] + Histogram with field 10 (packed f64) of length 3 (not %8).
        bad_hist_packed_f64.extend_from_slice(&[
            0x2a, 0x0b, // tag 5, len 11
            0x0a, 0x02, 0x01, 0x02, // labels_refs
            0x1a, 0x05, 0x52, 0x03, 0x01, 0x02, 0x03, // histogram tag 3 -> field 10 len 3
        ]);
        let mut bad_sample_f64 = valid_prefix.to_vec();
        bad_sample_f64.extend_from_slice(&[
            0x2a, 0x09, 0x0a, 0x02, 0x01, 0x02, 0x12, 0x03, 0x09, 0x01, 0x02, // truncated f64
        ]);

        for bad in [
            &mut invalid_utf8_sym,
            &mut wrong_wt_sym,
            &mut tag_zero,
            &mut bad_wire_type,
            &mut truncated_varint,
            &mut truncated_len,
            &mut unmatched_egroup,
            &mut unterminated_group,
            &mut bad_hist_packed_f64,
            &mut bad_sample_f64,
        ] {
            let err = decoder.decode_protobuf(bad).unwrap_err();
            assert!(
                matches!(err, IngestError::ProtoDecode(_)),
                "expected ProtoDecode for {bad:02x?}, got {err:?}"
            );
            assert_eq!(err.http_status_code(), 400);
        }
    }

    #[test]
    fn default_config_preserves_replica_label_and_distinct_series_ids() {
        let req = make_req(
            &["", "__name__", "up", "replica", "ha-0", "ha-1"],
            vec![
                TestTimeSeries {
                    labels_refs: vec![1, 2, 3, 4],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1_000,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
                TestTimeSeries {
                    labels_refs: vec![1, 2, 3, 5],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1_000,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
            ],
        );
        let mut decoder = Rw2Decoder::default();
        let (out, _) = decoder.decode_protobuf(&req.encode_to_vec()).unwrap();
        assert_eq!(out.batch.num_rows(), 2);

        let hot = validate_schema(out.batch.schema().as_ref()).unwrap();
        let ids = out.batch.column(1).as_primitive::<UInt64Type>();
        assert_ne!(ids.value(0), ids.value(1));
        let lbls: Vec<_> = (0..2)
            .map(|r| decode_row_labels(&out.batch, &hot, r))
            .collect();
        assert!(
            lbls.iter()
                .any(|m| m.get("replica").map(String::as_str) == Some("ha-0"))
        );
        assert!(
            lbls.iter()
                .any(|m| m.get("replica").map(String::as_str) == Some("ha-1"))
        );
    }

    #[test]
    fn covers_protobuf_empty_histogram_only_labels_headers_and_reuse_after_errors() {
        // Response header formatting uses canonical RW 2.0 `*-Written` names.
        let hdrs = Rw2ResponseHeaders {
            written_samples: 7,
            written_histograms: 2,
            written_exemplars: 1,
        };
        assert_eq!(
            hdrs.header_pairs(),
            [
                ("X-Prometheus-Remote-Write-Samples-Written", "7".to_owned()),
                (
                    "X-Prometheus-Remote-Write-Histograms-Written",
                    "2".to_owned()
                ),
                (
                    "X-Prometheus-Remote-Write-Exemplars-Written",
                    "1".to_owned()
                ),
            ]
        );
        assert_eq!(
            Rw2ResponseHeaders::default().header_pairs(),
            [
                ("X-Prometheus-Remote-Write-Samples-Written", "0".to_owned()),
                (
                    "X-Prometheus-Remote-Write-Histograms-Written",
                    "0".to_owned()
                ),
                (
                    "X-Prometheus-Remote-Write-Exemplars-Written",
                    "0".to_owned()
                ),
            ]
        );

        let ingest_cfg = IngestConfig::default()
            .with_replica_labels(["replica"])
            .unwrap();
        let cfg = Rw2Config::default()
            .with_ingest(ingest_cfg)
            .with_max_decoded_bytes(256)
            .unwrap();
        let mut decoder = Rw2Decoder::new(cfg);
        assert_eq!(decoder.config().max_decoded_bytes(), 256);

        // Empty protobuf decodes cleanly to an empty batch.
        let (empty, empty_stats) = decoder.decode_protobuf(&[]).unwrap();
        assert_eq!(empty.batch.num_rows(), 0);
        assert_eq!(empty_stats.series, 0);
        assert_eq!(empty.meta.row_count, 0);
        assert_eq!(empty.meta.min_ts, 0);
        assert_eq!(empty.meta.max_ts, 0);

        // Histogram-only request yields 0 rows while recording skipped_histograms, and still
        // validates labels on histogram-only series.
        let hist_only = make_req(
            &["", "__name__", "rpc_duration_seconds"],
            vec![TestTimeSeries {
                labels_refs: vec![1, 2],
                histograms: vec![TestHistogram::default()],
                ..Default::default()
            }],
        );
        let (hist_out, hist_stats) = decoder.decode_protobuf(&hist_only.encode_to_vec()).unwrap();
        assert_eq!(hist_out.batch.num_rows(), 0);
        assert_eq!(hist_stats.written_samples, 0);
        assert_eq!(hist_stats.skipped_histograms, 1);

        let bad_hist_labels = make_req(
            &["", "job", "api"],
            vec![TestTimeSeries {
                labels_refs: vec![1, 2],
                histograms: vec![TestHistogram::default()],
                ..Default::default()
            }],
        );
        assert_eq!(
            decoder
                .decode_protobuf(&bad_hist_labels.encode_to_vec())
                .unwrap_err()
                .http_status_code(),
            400
        );

        // Additional label validation branches: OOB key/value, empty key, empty __name__,
        // adjacent sorted duplicate, duplicate stripped replica label, duplicate empty-value label.
        for bad_req in [
            make_req(
                &["", "__name__", "up"],
                vec![TestTimeSeries {
                    labels_refs: vec![99, 2],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
            make_req(
                &["", "__name__", "up"],
                vec![TestTimeSeries {
                    labels_refs: vec![1, 99],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
            make_req(
                &["", "__name__", "up"],
                vec![TestTimeSeries {
                    labels_refs: vec![0, 2, 1, 2],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
            make_req(
                &["", "__name__"],
                vec![TestTimeSeries {
                    labels_refs: vec![1, 0],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
            make_req(
                &["", "__name__", "up", "job", "a", "b"],
                vec![TestTimeSeries {
                    labels_refs: vec![1, 2, 3, 4, 3, 5],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
            make_req(
                &["", "__name__", "up", "replica", "a", "b"],
                vec![TestTimeSeries {
                    labels_refs: vec![1, 2, 3, 4, 3, 5],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
            make_req(
                &["", "__name__", "up", "job", "a"],
                vec![TestTimeSeries {
                    labels_refs: vec![1, 2, 3, 0, 3, 4],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                }],
            ),
        ] {
            assert_eq!(
                decoder
                    .decode_protobuf(&bad_req.encode_to_vec())
                    .unwrap_err()
                    .http_status_code(),
                400
            );
        }

        // Reuse the same decoder through 415 -> 413 -> 400 decompress -> 400 corrupt proto ->
        // 400 mid-batch invalid series -> valid decode with empty-value label dropped and
        // multi-series min_ts sorting.
        assert_eq!(
            decoder
                .decode_http("application/json", ["gzip"], &[0xff; 512])
                .unwrap_err()
                .http_status_code(),
            415
        );
        assert_eq!(
            decoder
                .decode_http(RW2_CONTENT_TYPE, ["gzip"], &[0xff; 512])
                .unwrap_err()
                .http_status_code(),
            415
        );
        assert_eq!(
            decoder
                .decode_protobuf(&[0u8; 257])
                .unwrap_err()
                .http_status_code(),
            413
        );
        assert_eq!(
            decoder
                .decode_compressed(Compression::Snappy, &[0xff, 0xff])
                .unwrap_err()
                .http_status_code(),
            400
        );
        let corrupt_pb = [
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
        ];
        assert_eq!(
            decoder
                .decode_protobuf(&corrupt_pb)
                .unwrap_err()
                .http_status_code(),
            400
        );
        let corrupt_snappy = snap::raw::Encoder::new().compress_vec(&corrupt_pb).unwrap();
        assert_eq!(
            decoder
                .decode_compressed(Compression::Snappy, &corrupt_snappy)
                .unwrap_err()
                .http_status_code(),
            400
        );
        let partial_bad = make_req(
            &["", "__name__", "up", "job", "api"],
            vec![
                TestTimeSeries {
                    labels_refs: vec![1, 2, 3, 4],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 100,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
                TestTimeSeries {
                    labels_refs: vec![3, 4], // missing __name__
                    samples: vec![TestSample {
                        value: 2.0,
                        timestamp: 200,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
            ],
        );
        assert_eq!(
            decoder
                .decode_protobuf(&partial_bad.encode_to_vec())
                .unwrap_err()
                .http_status_code(),
            400
        );

        // Final valid decode on the same decoder confirms no stale state leaked across errors.
        let valid_req = make_req(
            &["", "__name__", "up", "job", "api", "empty_lbl"],
            vec![
                TestTimeSeries {
                    labels_refs: vec![1, 2, 3, 4, 5, 0],
                    samples: vec![TestSample {
                        value: 2.0,
                        timestamp: 2_000,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
                TestTimeSeries {
                    labels_refs: vec![1, 2, 3, 4],
                    samples: vec![TestSample {
                        value: 1.0,
                        timestamp: 1_000,
                        start_timestamp: 0,
                    }],
                    ..Default::default()
                },
            ],
        );
        let pb = valid_req.encode_to_vec();
        let (out, _) = decoder.decode_protobuf(&pb).unwrap();
        assert_eq!(out.batch.num_rows(), 2);
        let ids = out.batch.column(1).as_primitive::<UInt64Type>();
        assert_eq!(ids.value(0), ids.value(1));
        let min_ts = out
            .batch
            .column(2)
            .as_primitive::<TimestampMillisecondType>();
        assert_eq!(min_ts.value(0), 1_000);
        assert_eq!(min_ts.value(1), 2_000);
        let hot = validate_schema(out.batch.schema().as_ref()).unwrap();
        let expected_valid = BTreeMap::from([("job".to_owned(), "api".to_owned())]);
        assert_eq!(decode_row_labels(&out.batch, &hot, 0), expected_valid);
        assert_eq!(decode_row_labels(&out.batch, &hot, 1), expected_valid);
    }

    #[test]
    fn isolates_sym_class_across_requests_and_handles_nonzero_empty_symbols() {
        let cfg = Rw2Config::default().with_ingest(
            IngestConfig::default()
                .with_replica_labels(["replica"])
                .unwrap(),
        );
        let mut decoder = Rw2Decoder::new(cfg);

        // Request 1: index 1 = __name__, index 3 = replica, index 5 = job.
        let req1 = make_req(
            &["", "__name__", "m1", "replica", "ha-0", "job", "api1"],
            vec![TestTimeSeries {
                labels_refs: vec![1, 2, 5, 6, 3, 4],
                samples: vec![TestSample {
                    value: 1.0,
                    timestamp: 1_000,
                    start_timestamp: 0,
                }],
                ..Default::default()
            }],
        );
        let (out1, _) = decoder.decode_protobuf(&req1.encode_to_vec()).unwrap();
        let hot = validate_schema(out1.batch.schema().as_ref()).unwrap();
        assert_eq!(out1.batch.column(0).as_string_view().value(0), "m1");
        assert_eq!(
            decode_row_labels(&out1.batch, &hot, 0),
            BTreeMap::from([("job".to_owned(), "api1".to_owned())])
        );

        // Request 2 swaps all key symbol indices (1 = job, 3 = __name__, 5 = replica) and places
        // an empty string at non-zero symbol index 7.
        let req2 = make_req(
            &[
                "", "job", "api2", "__name__", "m2", "replica", "ha-1", "", "dropped",
            ],
            vec![TestTimeSeries {
                labels_refs: vec![3, 4, 8, 7, 1, 2, 5, 6],
                samples: vec![TestSample {
                    value: 2.0,
                    timestamp: 2_000,
                    start_timestamp: 0,
                }],
                ..Default::default()
            }],
        );
        let (out2, _) = decoder.decode_protobuf(&req2.encode_to_vec()).unwrap();
        assert_eq!(out2.batch.column(0).as_string_view().value(0), "m2");
        assert_eq!(
            decode_row_labels(&out2.batch, &hot, 0),
            BTreeMap::from([("job".to_owned(), "api2".to_owned())])
        );

        // Non-zero symbol index holding "" as __name__ value must be rejected with InvalidRequest.
        let empty_name_nonzero = make_req(
            &["", "__name__", "job", ""],
            vec![TestTimeSeries {
                labels_refs: vec![1, 3],
                samples: vec![TestSample {
                    value: 1.0,
                    timestamp: 1,
                    start_timestamp: 0,
                }],
                ..Default::default()
            }],
        );
        let err = decoder
            .decode_protobuf(&empty_name_nonzero.encode_to_vec())
            .unwrap_err();
        assert!(
            matches!(err, IngestError::InvalidRequest(_)),
            "got: {err:?}"
        );
        assert!(err.to_string().contains("empty __name__"), "got: {err}");
    }

    #[test]
    fn rejects_quadratic_symbol_table_label_fanout_with_413() {
        let big_name = "m".repeat(2048);
        let series: Vec<TestTimeSeries> = (0..16)
            .map(|i| TestTimeSeries {
                labels_refs: vec![1, 2],
                samples: vec![TestSample {
                    value: i as f64,
                    timestamp: 1_000 + i,
                    start_timestamp: 0,
                }],
                ..Default::default()
            })
            .collect();
        let wire = make_req(&["", "__name__", &big_name], series).encode_to_vec();
        // Wire payload is ~2.4 KiB while expanded metric names are 32 KiB.
        assert!(wire.len() < 4096);

        let cfg = Rw2Config::default()
            .with_max_expanded_label_bytes(16 * 1024)
            .unwrap();
        let mut decoder = Rw2Decoder::new(cfg);
        let err = decoder.decode_protobuf(&wire).unwrap_err();
        assert!(
            matches!(err, IngestError::PayloadTooLarge { limit: 16384 }),
            "got: {err}"
        );
        assert_eq!(err.http_status_code(), 413);

        // Raising the expanded cap to exact 32 KiB allows the same request through.
        let ok_cfg = Rw2Config::default()
            .with_max_expanded_label_bytes(32 * 1024)
            .unwrap();
        let mut ok_decoder = Rw2Decoder::new(ok_cfg);
        let (ok_decoder_out, _) = ok_decoder.decode_protobuf(&wire).unwrap();
        assert_eq!(ok_decoder_out.batch.num_rows(), 16);
    }

    #[test]
    fn validates_rw2_config_builders_and_accessors() {
        let ingest = IngestConfig::default()
            .with_replica_labels(["replica"])
            .unwrap();
        let cfg = Rw2Config::default()
            .with_ingest(ingest.clone())
            .with_max_body_bytes(4096)
            .unwrap()
            .with_max_compressed_bytes(2048)
            .unwrap()
            .with_max_decoded_bytes(8192)
            .unwrap()
            .with_max_zstd_window_bytes(2048)
            .unwrap()
            .with_max_expanded_label_bytes(16_384)
            .unwrap();
        assert_eq!(cfg.ingest(), &ingest);
        assert_eq!(cfg.max_compressed_bytes(), 2048);
        assert_eq!(cfg.max_decoded_bytes(), 8192);
        assert_eq!(cfg.max_zstd_window_bytes(), 2048);
        assert_eq!(cfg.max_expanded_label_bytes(), 16_384);

        let body_cfg = Rw2Config::default().with_max_body_bytes(1024).unwrap();
        assert_eq!(body_cfg.max_compressed_bytes(), 1024);
        assert_eq!(body_cfg.max_decoded_bytes(), 1024);

        for err in [
            Rw2Config::default().with_max_body_bytes(0).unwrap_err(),
            Rw2Config::default()
                .with_max_compressed_bytes(0)
                .unwrap_err(),
            Rw2Config::default().with_max_decoded_bytes(0).unwrap_err(),
            Rw2Config::default()
                .with_max_zstd_window_bytes(0)
                .unwrap_err(),
            Rw2Config::default()
                .with_max_zstd_window_bytes(MIN_ZSTD_WINDOW_BYTES - 1)
                .unwrap_err(),
            Rw2Config::default()
                .with_max_expanded_label_bytes(0)
                .unwrap_err(),
        ] {
            assert!(matches!(err, IngestError::InvalidConfig(_)), "got: {err:?}");
            assert_eq!(err.http_status_code(), 500);
        }
    }
}
