# prometheus-ingester

WAL-less ingester (`prom-ingester`) for Distributed Prometheus.rs (#23, part of #17), run as
`prometheus-distributed ingest` from [`distributed/cli`](../cli).

```text
POST /api/v1/write (RW 2.0) ─▶ Rw2Decoder ─▶ PromBatch ──────────┐
                                                                 ▼
prom-router ─▶ Arrow Flight do_put (IngestAPI) ─▶ IPC batch ─▶ Tenants / MemTable
                                                                 │ every --ingester.part-interval
                                                                 ▼
                                       <storage.path>/parts/<tenant_id>/<seq>.vortex
```

- Remote Write 2.0 bodies are decoded straight into `chunk_hot_variant_v1` Arrow batches and
  committed to one in-memory `MemTable` per tenant (`X-Prom-Tenant`, default `anonymous`).
  Tenant IDs may only hold lowercase ASCII letters, digits, `-`, `_`, and `.`, and must not start
  with `.`, so that they map to distinct directories on case-insensitive filesystems too.
  Native histograms and exemplars are validated but not stored yet: they are counted as 0 written,
  and a request that holds only them still returns 204
  ([#58](https://github.com/prometheus-community/prometheus.rs/issues/58)).
- `prom-router` decodes Remote Write 2.0 and OTAP once, at the edge, and sends each ingester its
  share as `chunk_hot_variant_v1` Arrow batches over Arrow Flight `do_put` on
  `--flight.listen-address` (default `0.0.0.0:9095`, `none` turns it off), in the `IngestAPI`
  format of `prometheus-ingest`. The ingester reads their IPC buffers into Arrow arrays and
  commits them as they are, without decompressing, decoding protobuf, or building a batch, which
  takes about a third of the CPU of a Remote Write request of the same series (see
  Benchmarks). The tenant comes from the `FlightDescriptor` and `x-scope-orgid`, which must
  agree. Each batch is acknowledged with the samples written, and errors map to gRPC the way
  `prom-router` maps them back to HTTP: 429 to `RESOURCE_EXHAUSTED`, 503 to `UNAVAILABLE`, other
  4xx to `INVALID_ARGUMENT`. HA replica labels are not dropped from these batches; whoever builds
  them must drop them.
- Arrow Flight streams share the request memory with HTTP writes, and are admitted the same way:
  - Before reading each frame, a stream reserves enough to read and decode the largest frame it
    accepts, twice `--flight.max-batch-bytes` (default 4MiB) plus 64KiB, so a burst of streams
    never holds more than the request memory, and a stream that holds a frame never waits for
    more. Once the frame arrived it keeps twice the frame while decoding it, then the frame until
    its batch is committed. A frame must arrive within 30s. The first frame is charged to the
    tenant of `x-scope-orgid`, or the default tenant, and later frames to the tenant of the
    `FlightDescriptor`.
  - When memory is short after a batch was acknowledged, a stream checks without waiting whether
    the client ended it, so that the end of a stream whose batches were written is never an
    error.
  - Once the ingester stops being ready for shutdown, open streams refuse further batches with
    `UNAVAILABLE`.
  - A batch whose new series are over the tenant's series limit fails with `INVALID_ARGUMENT`,
    and the `x-prometheus-written-samples` metadata says how many of its samples were written.
  - A larger batch is rejected before it is read, with `RESOURCE_EXHAUSTED` and the
    `x-prometheus-max-batch-bytes` metadata, from which `prom-router` learns the limit and splits
    its batches without failing the write.
  - Batches are committed on blocking threads holding the same decode slots as HTTP writes, so
    committing never occupies the threads that serve connections.
  - Waiting for memory, also for the tenant's half of it, or for a slot ends after 1s with
    `RESOURCE_EXHAUSTED`, which `prom-router` answers with 429.
  - A connection may have `--flight.max-concurrent-streams` (default 64) streams open, and HTTP/2
    flow control lets a peer send at most 8MiB per connection ahead of what streams read, which
    is the only memory a connection holds outside of the request memory. Each stream gets an
    equal share of it (128KiB by default, at least 64KiB, past 128 streams the connection gets
    more), so streams that wait for memory and do not read never fill the connection window and
    stall the streams that hold memory.
    Connections are pinged every 30s and closed after 10s without an answer.
- Every part interval (default 10s), committed samples are cut into an immutable local `.vortex`
  part with `write`, `fsync`, and rename. Samples leave memory only once their part is durable,
  so there is no separate WAL: a crash loses the acknowledged samples that are not cut yet. While
  cuts keep up, that is at most one part interval. If they fail or fall behind, for example on a
  slow or full disk, a tenant whose oldest unwritten sample was committed
  `--ingester.max-unflushed-age` ago (default three part intervals) gets 503 on writes, and `/-/ready` returns 503, so that senders and
  distributors write elsewhere instead of piling up samples a crash would lose.
- Tenants are cut independently. Each tenant's sealed tables are written in order by a task of its
  own, and up to `--ingester.max-concurrent-cuts` (default 2) parts of different tenants are
  written at a time, so one tenant's large part or a slow `fsync` does not hold up the others. A
  cut writes only the tables sealed when it started, so a busy tenant cannot keep it going.
- A part is listed for upload only once it is durable and counted against
  `--ingester.max-local-bytes`.
- Part sequence numbers never repeat, even after parts are removed: `<storage.path>/next_seq`
  holds a high-water mark that is raised, durably, 1024 numbers at a time before they are used.
- On restart, parts left on disk are found again and temporary files of interrupted writes are
  removed. Other files under `parts/` are left alone and logged as warnings. Parts are never
  replayed into memory. On first start, a `--storage.path` that already holds other files, such
  as a Prometheus TSDB, is refused; hidden files and `lost+found` are allowed.
- Memory and local disk are bounded. `--ingester.max-memory-bytes` (default 1GiB) is the memory of
  the whole ingester: a quarter goes to requests being read and decoded, 32 bytes per table sample
  (128MiB) to each part being written, and the rest to samples and series, of which one tenant
  gets half for samples (`--ingester.tenant-samples-percent`) and a quarter for series
  (`--ingester.tenant-series-percent`, at most 1GiB, so that a table's labels always fit in one
  part). Series that get no samples for `--ingester.series-idle-timeout` (default 15m) are
  evicted. Once three quarters of that are used, tenants
  that use more than an equal share are rejected with 429, so that the last quarter stays with
  smaller tenants. Requests are rejected before they are decoded once less than a 32nd of the
  memory of all tenants, or of the tenant's sample memory, is left. Full memory or full local
  parts (`--ingester.max-local-bytes`) return HTTP 429, so senders retry. New series over a
  tenant's series memory are rejected with 400, while the request's other series
  are written and counted in the `X-Prometheus-Remote-Write-*-Written` headers: retrying would not
  help until series go idle, and would stall the sender's queue. `--ingester.max-tenants`
  (default 1000) bounds the number of tenants; a request of another tenant returns 429 before its
  body is read. While local parts are full, `/-/ready` returns 503
  and they are recounted from disk every few seconds, in the background, so that parts deleted by
  hand free room. Tables that fill up between ticks, or tenants at half their memory, are written
  right away instead of at the next tick. Once the samples of all tenants use half of what their
  series and that last 32nd leave of the table memory, the tenants with the most samples are
  written early, only as many as it takes to get below half; series do not count, because writing
  parts does not free them. After a cut fails, early writes wait for the next tick. A request larger than one table
  returns 413.
- Requests are admitted in steps, each of which can reject them before the next costs anything:
  1. Content type and encoding are negotiated first: an unsupported `Content-Type` returns 415
     with `Accept`, an unsupported `Content-Encoding` 415 with `Accept-Encoding`, including values
     that are not visible ASCII. A missing `Content-Encoding` means snappy. Once both are accepted,
     every response carries the `X-Prometheus-Remote-Write-*-Written` headers, zero if nothing was
     written. Then the other headers are checked: a repeated or malformed `X-Prom-Tenant` or a
     malformed `Content-Length` returns 400, a shutting-down ingester 503, and full memory or
     local parts 429, all before the body is read.
  2. The request reserves its body from the request memory as it arrives, in 64KiB steps, up to
     its `Content-Length` and the 32MiB body limit, so a client that trickles its body holds only
     what it sent. A body of several frames without a length is then copied into one buffer,
     freeing each frame as it is copied. One tenant may hold half of the request memory, so a few
     slow or large requests of one tenant cannot block the others. Requests of a tenant that
     holds its half wait for its other requests to return memory, like requests wait for the
     request memory. Memory goes to whichever waiting request fits first, so a large request that
     waits never holds up smaller ones.
  3. The body must arrive within 30s, or the request returns 503 and frees its memory.
  4. The request reserves what decoding is expected to use, estimated from the decompressed size
     its Snappy header declares, or for zstd from its size and what its first frame declares, and
     cut down to what its tenant has left, the estimate of the decoded batch first. A zstd request reserves up front at most half of that for its decompressed bytes, plus
     up to 1MiB of expanded labels, so all of it when the tenant has 2MiB or less left. Then it
     takes a decode slot: there is one per core, but the pooled decoders, 4MiB each, take at most
     a quarter of the request memory, so 16 slots with the default 1GiB of memory.
     The decoder rejects requests whose decompressed bytes or expanded labels outgrow what was
     reserved, and they are decoded again with four times as much reserved, after returning what
     they held beyond their body, at most eight times in all.

  Waiting for memory, also for the tenant's half of it, or for a decode slot ends after 1s with
  429. A request that needs more memory than one tenant may hold returns 413.
- Parts are compressed and written on a runtime of their own (`--ingester.cut-threads`, default a
  quarter of the cores), so that a cut never occupies the threads that accept connections, read
  request bodies, and answer `/-/ready`.
- `--ingester.compression` picks how parts are compressed: `compact` (default, Pco for numbers
  and Zstd for strings) or `default` (Vortex's adaptive compressor).
- `--ingester.replica-label` drops HA replica labels, so that the samples of all replicas of a
  series land in one series and duplicate timestamps are kept once.
- A lock file keeps two ingesters off one data directory.
- On `SIGTERM` or `SIGINT` the ingester stops accepting writes, waits up to `--web.drain-timeout`
  (default 10s) for in-flight ones, and cuts a last part as soon as they finish. Writes still in
  flight then fail with 503 instead of committing samples the last cut would miss. If that cut still
  fails after three attempts, it exits with a non-zero status, because the samples in memory are
  lost. Samples still in memory when the process is killed are lost too, so set Kubernetes'
  `terminationGracePeriodSeconds` to at least the drain timeout, plus the time to build, compress,
  and write the samples in memory, plus 2s for retries. The ingester logs how many bytes the last
  cut starts with; time a shutdown under load to size the grace period, and raise it for slow
  disks, more memory, or many tenants.
- The ingester never serves queries.

## Not done yet

Tracked in #23:

- Merging parts into L0 files, uploading them to object storage, and registering them through
  the catalog (#46). Until then, parts stay on local disk until something removes them
  (`Ingester::remove_part`).
- A disk watermark based on filesystem capacity instead of a byte budget.

## Run

```sh
mise exec -- cargo run -p prometheus-distributed -- ingest --storage.path=data/ \
  --web.listen-address=127.0.0.1:9090 --flight.listen-address=127.0.0.1:9095
mise exec -- cargo run -p prometheus-distributed -- route --ingester.endpoints=http://127.0.0.1:9095 \
  --web.listen-address=127.0.0.1:9091 --flight.listen-address=none
```

Remote Write 2.0 then goes to `prom-router` on `http://127.0.0.1:9091/api/v1/write`, or straight to
the ingester on `http://127.0.0.1:9090/api/v1/write`.

`GET /-/healthy` and `GET /-/ready` follow Prometheus.

## Benchmarks

```sh
mise run bench -p prometheus-ingester --bench push -- -- -benchtime 500ms -count 6 | tee push.txt
```
