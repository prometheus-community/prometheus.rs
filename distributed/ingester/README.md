# prometheus-ingester

WAL-less ingester for Distributed Prometheus.rs (#23, part of #17).

```text
Ingester::push_rw2 (RW 2.0 body) ─▶ Rw2Decoder ─▶ PromBatch ─▶ Tenants / MemTable
                                                                 │ every IngesterConfig::part_interval
                                                                 ▼
                                         <data_dir>/parts/<tenant_id>/<seq>.vortex
```

- Remote Write 2.0 bodies are decoded straight into `chunk_hot_variant_v1` Arrow batches and
  committed to one in-memory `MemTable` per tenant.
  Tenant IDs may only hold lowercase ASCII letters, digits, `-`, `_`, and `.`, and must not start
  with `.`, so that they map to distinct directories on case-insensitive filesystems too.
  Native histograms and exemplars are validated but not stored yet: they are counted as 0 written
  ([#58](https://github.com/prometheus-community/prometheus.rs/issues/58)).
- Every part interval (default 10s), `run_ingester_cut` cuts committed samples into an immutable
  local `.vortex` part with `write`, `fsync`, and rename. Samples leave memory only once their part
  is durable, so there is no separate WAL: a crash loses the acknowledged samples that are not cut
  yet. While cuts keep up, that is at most one part interval. If they fail or fall behind, for
  example on a slow or full disk, a tenant whose oldest unwritten sample was committed
  `max_unflushed_age` ago (default three part intervals) gets `Error::FlushBehind` (503) on
  writes, ahead of the 429s its filling memory would cause, and `Ingester::is_flush_behind` returns `true`, so that callers can write elsewhere
  instead of piling up samples a crash would lose.
- Tenants are cut independently. Each tenant's sealed tables are written in order by a task of its
  own, and up to `max_concurrent_cuts` (default 2) parts of different tenants are written at a
  time, so one tenant's large part or a slow `fsync` does not hold up the others. A cut writes
  only the tables sealed when it started, so a busy tenant cannot keep it going.
- A part is listed for upload only once it is durable and counted against `max_local_bytes`.
- Part sequence numbers never repeat, even after parts are removed: `<data_dir>/next_seq` holds a
  high-water mark that is raised, durably, 1024 numbers at a time before they are used.
- On restart, parts left on disk are found again and temporary files of interrupted writes are
  removed. Other files under `parts/` are left alone and logged as warnings. Parts are never
  replayed into memory. On first start, a `data_dir` that already holds other files, such as a
  Prometheus TSDB, is refused; hidden files and `lost+found` are allowed.
- Memory and local disk are bounded. `IngesterConfig::set_memory_bytes` (default 1GiB) splits the
  memory of the whole ingester: a quarter goes to requests being read and decoded, 32 bytes per
  table sample (128MiB) to each part being written, and the rest to samples and series, of which
  one tenant gets half for samples and a quarter for series (`set_tenant_shares`, at most 1GiB of
  series, so that a table's labels always fit in one part). Series that get no samples for 15m are
  evicted. Once three quarters of that are used, tenants that use more than an equal share are
  rejected with 429, so that the last quarter stays with smaller tenants. Requests are rejected
  before they are decoded once less than a 32nd of the memory of all tenants, or of the tenant's
  sample memory, is left. Rejections that pass once cuts or uploads catch up map to 503, which
  Remote Write senders must retry: full memory of all tenants, full local parts
  (`max_local_bytes`), and a tenant whose samples wait too long for a part. Prometheus retries
  429 only with `retry_on_http_429`, which is off by default, so 429 is kept for limits that a
  tenant's own writes reach: its sample memory, its share, and `max_tenants`, a cap on the tenants
  of the whole ingester that a cut does not lift, because a tenant's slot frees only once its
  series are idle. New series over a tenant's series memory are rejected with 400, while the
  request's other series are written and counted: retrying would not help until series go idle,
  and would stall the sender's queue. `TenantLimits::max_tenants` (default 1000) bounds the number
  of tenants. While local parts are full, they are recounted from disk every few seconds, in the
  background, so that parts deleted by hand free room. Tables that fill up between ticks, or
  tenants at half their memory, are written right away instead of at the next tick. Once the
  samples of all tenants use half of what their series and that last 32nd leave of the table
  memory, the tenants with the most samples are written early, only as many as it takes to get
  below half; series do not count, because writing parts does not free them. After a cut fails,
  early writes wait for the next tick. While a tenant is being written, its writes do not ask for
  another early write; the cut asks when it ends if the tenant still needs one. While an early
  write or a tick's cut runs, memory pressure does not ask for another; the last one to end asks
  if pressure asked for a write meanwhile. A request larger than one table maps to 413.
- Parts are compressed and written on a runtime of their own (`cut_threads`, default a quarter of
  the cores), so that a cut never occupies the threads of the caller. At most `cut_threads`
  tenants without samples have their idle series evicted at a time.
- `IngesterConfig::preset` picks how parts are compressed: `compact` (default, Pco for numbers and
  Zstd for strings) or `default` (Vortex's adaptive compressor).
- `Rw2Config` replica labels drop HA replica labels, so that the samples of all replicas of a
  series land in one series. Repeated timestamps of a series are kept once, the last committed,
  only within one part: when they fall into different parts, both stay until merging or
  compaction reads the parts in sequence order.
- A lock file keeps two ingesters off one data directory.
- `Ingester::close` stops accepting writes and waits for pushes that are committing, so that a
  last `cut_parts` writes every acknowledged sample. On shutdown, `run_ingester_cut` runs that
  last cut while earlier cuts finish, so that a slow tenant does not hold up the others.
- `Ingester::push_rw2` does not bound the memory of requests: `max_request_bytes`,
  `max_tenant_request_bytes`, and `max_concurrent_decodes` are enforced by the server that reads
  request bodies, and library callers must enforce them themselves.
- The ingester never serves queries.

## Not done yet

Tracked in #23:

- Serving Remote Write 2.0 over HTTP, admitting requests within their memory, and the
  `prom-ingester` binary.
- Accepting `IngestAPI` batches from `prom-router` over Arrow Flight.
- Merging parts into L0 files, uploading them to object storage, and registering them through
  the catalog (#46). Until then, parts stay on local disk until something removes them
  (`Ingester::remove_part`).
- A disk watermark based on filesystem capacity instead of a byte budget.

## Benchmarks

```sh
mise run bench -p prometheus-ingester --bench push -- -- -benchtime 500ms -count 6 | tee push.txt
```
