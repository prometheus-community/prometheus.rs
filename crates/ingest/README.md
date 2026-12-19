# prometheus-ingest

Direct-to-Arrow ingestion decoders for Prometheus.rs (Remote Write 2.0 and OTAP).

Decodes wire metric payloads directly into canonical `prometheus-schema` (`chunk_hot_variant_v1`) Apache Arrow `RecordBatch`es without depending on `distributed/`, `vortex`, `datafusion`, or cloud object-store SDKs.

## Features

- `flight` (optional): enables `OtapFlightService`, an Arrow Flight `do_put` gRPC receiver streaming OTAP batches into any caller-supplied `OtapBatchSink`.

## Verification

```sh
mise run test -p prometheus-ingest
mise run bench -p prometheus-ingest --bench rw2_decode -- -- -benchtime 200ms -count 6
mise run bench -p prometheus-ingest --bench otap_ingest -- -- -benchtime 200ms -count 6
```
