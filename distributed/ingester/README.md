# prometheus-ingester

WAL-less ingester (`prom-ingester`) for Distributed Prometheus.rs (#23, part of #17), run as
`prometheus-distributed ingest` from [`distributed/cli`](../cli).

```text
POST /api/v1/write (RW 2.0) ─▶ prom-router HTTP ─▶ Router ─▶ LocalForwarder ─▶ Tenants / MemTable
                              (admission, decode)  (1 shard)  (push_chunk_batch)   │ every
                                                                                  │ --ingester.part-interval
                                                                                  ▼
                                                <storage.path>/parts/<tenant_id>/<seq>.vortex
```

`ingest` has no Remote Write receiver of its own: it serves the `prom-router` HTTP endpoints
(`prometheus_router::http_router`) in the same process, with the ingester as the router's only
shard (`LocalForwarder`, behind this crate's `router` feature). `route` and `ingest` therefore
admit, decode, and answer Remote Write 2.0 the same way, and batches reach the ingester without a
network hop or Arrow Flight encoding.

- Remote Write 2.0 bodies are decoded straight into `chunk_hot_variant_v1` Arrow batches and
  committed to one in-memory `MemTable` per tenant (`X-Scope-OrgID`, or `--ingester.default-tenant`,
  default `anonymous`, without one). Tenant IDs may only hold lowercase ASCII letters, digits, `-`,
  `_`, and `.`, and must not start with `.`, so that they map to distinct directories on
  case-insensitive filesystems too. Native histograms and exemplars are validated but not stored
  yet: they are counted as 0 written, and a request that holds only them still returns 204
  ([#58](https://github.com/prometheus-community/prometheus.rs/issues/58)).
- Every part interval (default 10s), committed samples are cut into an immutable local `.vortex`
  part with `write`, `fsync`, and rename. Samples leave memory only once their part is durable, so
  there is no separate WAL: a crash loses the acknowledged samples that are not cut yet. While cuts
  keep up, that is at most one part interval. If they fail or fall behind, for example on a slow or
  full disk, a tenant whose oldest unwritten sample was committed `--ingester.max-unflushed-age` ago
  (default three part intervals) gets 503 on writes, ahead of the 429s its filling memory would
  cause, and `/-/ready` returns 503, so that senders and distributors write elsewhere instead of
  piling up samples a crash would lose.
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
  (128MiB) to each part being written, and the rest to samples and series, of which one tenant gets
  half for samples (`--ingester.tenant-samples-percent`) and a quarter for series
  (`--ingester.tenant-series-percent`, at most 1GiB, so that a table's labels always fit in one
  part). Series that get no samples for `--ingester.series-idle-timeout` (default 15m) are evicted.
  Once three quarters of that are used, tenants that use more than an equal share are rejected with
  429, so that the last quarter stays with smaller tenants. Requests are rejected before they are
  decoded once less than a 32nd of the memory of all tenants, or of the tenant's sample memory, is
  left. Rejections that pass once cuts or uploads catch up return 503, which Remote Write senders
  must retry: full memory of all tenants, full local parts (`--ingester.max-local-bytes`), and a
  tenant whose samples wait too long for a part. Prometheus retries 429 only with
  `retry_on_http_429`, which is off by default, so 429 is kept for limits that a tenant's own writes
  reach: its sample memory, its share, and `--ingester.max-tenants`, a cap on the tenants of the
  whole ingester that a cut does not lift, because a tenant's slot frees only once its series are
  idle. New series over a tenant's series memory are rejected with 400, while the request's other
  series are written and counted in the `X-Prometheus-Remote-Write-*-Written` headers: retrying
  would not help until series go idle, and would stall the sender's queue. `--ingester.max-tenants`
  (default 1000) bounds the number of tenants; a request of another tenant returns 429 before its
  body is read. While local parts are full, `/-/ready` returns 503 and they are recounted from disk
  every few seconds, in the background, so that parts deleted by hand free room. Tables that fill up
  between ticks, or tenants at half their memory, are written right away instead of at the next
  tick. Once the samples of all tenants use half of what their series and that last 32nd leave of
  the table memory, the tenants with the most samples are written early, only as many as it takes to
  get below half; series do not count, because writing parts does not free them. After a cut fails,
  early writes wait for the next tick. While a tenant is being written, its writes do not ask for
  another early write; the cut asks when it ends if the tenant still needs one. While an early write
  or a tick's cut runs, memory pressure does not ask for another; the last one to end asks if
  pressure asked for a write meanwhile. A request larger than one table returns 413.
- Requests are admitted in steps, each of which can reject them before the next costs anything:
  1. Content type and encoding are negotiated first: an unsupported `Content-Type` returns 415
     with `Accept`, an unsupported `Content-Encoding` 415 with `Accept-Encoding`, including values
     that are not visible ASCII. A missing `Content-Encoding` means snappy. Once both are accepted,
     every response carries the `X-Prometheus-Remote-Write-*-Written` headers, zero if nothing was
     written. Then the other headers are checked: a repeated, malformed, or invalid
     `X-Scope-OrgID` or a malformed `Content-Length` returns 400, and a shutting-down router, a
     closed ingester, full memory of all tenants, or full local parts 503, all before the body is
     read.
  2. The request reserves its body from the request memory as it arrives, in steps of up to
     64KiB, up to its `Content-Length`, the 32MiB body limit, and what one tenant may hold, so a
     client that trickles its body holds only what it sent. The body is then copied into one
     buffer, freeing each piece as it is copied. One tenant may hold half of the request memory,
     so a few slow or large requests of one tenant cannot block the others. Requests of a tenant
     that holds its half wait for its other requests to return memory, like requests wait for the
     request memory. Memory goes to whichever waiting request fits first, so a large request that
     waits never holds up smaller ones.
  3. The body must arrive within 30s, or the request returns 503 and frees its memory.
  4. The request reserves what decoding is expected to use, estimated from the decompressed size
     its Snappy header declares, or for zstd from its size and the content size its first frame
     declares. The estimate is cut down to fit its tenant's half less its body, the room. A
     request reserves at most half of the room, unless its declared decompressed size and up to
     1MiB of expanded labels, at most half of what the declared size leaves, take more; a declared
     size larger than the room returns 413 at once. Without a declared size, a zstd request
     reserves at most half of the room for its decompressed bytes and the decoded batch, plus up to
     1MiB of expanded labels. Widening a limit keeps the decoded batch within half of the room
     too. Then it takes a decode slot, and is decoded on a blocking thread: there is one slot per
     core, but the pooled decoders, 4MiB each, take at most a quarter of the request memory, so 16
     slots with the default 1GiB of memory. The decoded batch is committed on another blocking
     thread, under a decode slot again, so that the slots bound decodes and commits together, and
     holds its memory until it is committed, even if the client went away.
     The decoder rejects requests whose decompressed bytes or expanded labels outgrow what was
     reserved, and they are decoded again with four times as much reserved, after returning what
     they held beyond their body, at most eight times in all.

  Waiting for memory or for a decode slot ends after 1s with 503, and waiting for the tenant's half
  of the memory with 429. A request that needs more memory than one tenant may hold returns 413.
- Parts are compressed and written on a runtime of their own (`--ingester.cut-threads`, default a
  quarter of the cores), so that a cut never occupies the threads that accept connections, read
  request bodies, and answer `/-/ready`. At most `--ingester.cut-threads` tenants without samples
  have their idle series evicted at a time.
- `--ingester.compression` picks how parts are compressed: `compact` (default, Pco for numbers
  and Zstd for strings) or `default` (Vortex's adaptive compressor).
- `--ingester.replica-label` drops HA replica labels, so that the samples of all replicas of a
  series land in one series. Repeated timestamps of a series are kept once, the last committed, only
  within one part: when they fall into different parts, both stay until merging or compaction reads
  the parts in sequence order.
- A lock file keeps two ingesters off one data directory.
- On `SIGTERM` or `SIGINT` the ingester stops accepting writes, waits up to `--web.drain-timeout`
  (default 10s) for in-flight ones, and cuts a last part as soon as they finish, while earlier cuts
  finish, so that a slow tenant does not hold up the others. Writes still in flight then fail with
  503 instead of committing samples the last cut would miss. If that cut still fails after three
  attempts, it exits with a non-zero status, because the samples in memory are lost. Samples still
  in memory when the process is killed are lost too, so set Kubernetes'
  `terminationGracePeriodSeconds` to at least the drain timeout, plus the time to build, compress,
  and write the samples in memory, plus 2s for retries. The ingester logs how many bytes the last
  cut starts with; time a shutdown under load to size the grace period, and raise it for slow disks,
  more memory, or many tenants.
- `Ingester::push_rw2` and `Ingester::push_chunk_batch` do not bound the memory of requests: the
  `prom-router` HTTP handler takes it from `Ingester::requests`, the budget of
  `max_request_bytes`, `max_tenant_request_bytes`, and `max_concurrent_decodes`, and other library
  callers must do the same.
- The ingester never serves queries.

## Not done yet

Tracked in #23:

- Accepting `IngestAPI` batches from `prom-router` over Arrow Flight.
- Merging parts into L0 files, uploading them to object storage, and registering them through
  the catalog (#46). Until then, parts stay on local disk until something removes them
  (`Ingester::remove_part`).
- A disk watermark based on filesystem capacity instead of a byte budget.

## Run

```sh
mise exec -- cargo run -p prometheus-distributed -- ingest --storage.path=data/ \
  --web.listen-address=127.0.0.1:9090
```

Remote Write 2.0 then goes to the ingester on `http://127.0.0.1:9090/api/v1/write`.

`GET /-/healthy` and `GET /-/ready` follow Prometheus.

## Benchmarks

```sh
mise run bench -p prometheus-ingester --bench push -- -- -benchtime 500ms -count 6 | tee push.txt
```
