# Series-selection hints

`SelectHints` controls optional query behavior independently of `QueryOptions`
resource budgets. `select_with_hints` is available on Block, Store, Tsdb,
head and merge queriers; block handles use `select_series_with_hints`.
Output is always label-sorted; Go's `sortSeries` flag has no counterpart.

`shard: Some(Shard::new(index, count)?)` selects one partition of the stable
Prometheus label hash. Identical labels remain in the same partition across
blocks and head data. Sharding precedes series grouping and output counting.
Like Go's default `EnableSharding=false`, shard hints fail when the head
participates unless `ReplayOptions::enable_head_sharding` is set; `ReadOnlyDb`
never enables it. `Shard::new` rejects zero counts and indexes at or above the
count, which Go treats as unsharded or empty.

## Series-only selection

`series_only: true` implements Go's `SelectHints.Func="series"`. Selection
still applies matchers, time/chunk bounds, tombstones, sharding and merged result
limits. Handles retain labels and source metadata, but both `samples()` and
`float_histogram_samples()` return empty fused iterators. `seek` also returns
nothing. No sample payload is loaded, decoded or CRC-checked, and no sample
quota or chunk-read allowance is consumed. Invalid index metadata still fails
selection. Cancellation and series quotas remain active.

Use `select_series_with_hints` for block handles and `select_with_hints` for
Store/Tsdb handles. Raw `Select` still returns ordinary `Series` metadata;
the hint does not affect subsequent independent calls to `Block::samples` or
`Querier::samples`. It does not change label discovery.

The [series-only oracle](../../../testdata/tsdb/SERIES-ONLY.md) covers 3,168 direct Go
queries, including normal and inert-hint controls. Go's grouping, By, Range and
projection hints do not affect its TSDB results; positive Step enables an
internal head-chunk cache. Rust does not expose inert equivalents.

## Per-selection time bounds

`range: Some(start..end)` replaces selection and sample bounds for that call.
Ranges are half-open milliseconds. `None` uses the querier's constructor range;
non-nil Go hints always replace it, so Go's zero `Start/End` mean `[0,0]`.
Go receives `Start = start` and `End = end - 1`, so `start >= end` is Go's
`Start > End`. Like Go, such ranges are accepted, never errors: chunks with
`min_time < end` and `max_time >= start` straddle the bounds and stay selected,
with empty trimmed iterators or, untrimmed, all their samples. The same holds
for querier constructors. Go's inclusive `End = MaxInt64` has no half-open
equivalent; `i64::MAX` as `end` means Go `MaxInt64 - 1`. The
[empty-range oracle](../../../testdata/tsdb/empty-range/README.md) covers this.
Each returned handle retains its selection range. Later selections, discovery
and direct `Querier::samples` calls keep the original range.

Source readers still use the constructor range. Direct block readers expose
all indexed chunks, so an override can select chunks outside that original
range. Store and Tsdb first choose participating blocks using the original
range; overrides cannot introduce a previously excluded block. The same
original source count determines whether a merged result limit applies.

Head readers expose only physical chunks overlapping their original window.
An override then filters their metadata, including overlapping in-order/OOO
composites. It can widen sample output within an exposed chunk, but cannot
introduce an excluded physical chunk. The newest in-order chunk advertises an
open upper bound, which can preserve a selected series even when its sample
iterator is empty. Active OOO encoded runs enter composite selection together.
Tombstones still apply. With `disable_trimming`, selected chunks yield all
surviving samples; otherwise output is clipped to the override.

The [range oracle](../../../testdata/tsdb/SELECTION-RANGE.md) covers 12,672 queries
per backend, comparing ordered labels, timestamps, full sample fields and
consuming seeks. Go permits arbitrary source choices at duplicate timestamps;
those differences are checked against independently queried eligible sources.
Broader mixed-source histogram reset-hint grouping remains tracked separately.

## Optional sample trimming

`disable_trimming: true` returns complete overlapping chunks. The original range
chooses sources and the effective selection range chooses exposed chunks; tombstones still delete samples. The hint
does not select chunks wholly outside the range. Seek consumes the first
remaining sample at or after its target within the original selected chunks,
including samples beyond the query end. It never expands chunk selection.

For example, a chunk containing timestamps `0, 10, 20` queried over `[10, 11)`
normally yields `10`. Disabling trimming yields all three samples, or `0, 20`
if a tombstone deletes timestamp `10`. An empty `[10, 10)` query selects the
same chunk, because it straddles Go's reversed bounds `[10, 9]`; untrimmed, it
yields all three samples.
Sample quotas count every emitted sample, including those outside the range.

Use `select_series_with_hints` for block handles and `select_with_hints` for
Store/Tsdb handles. Raw index metadata selection does not carry sample settings
into later independent `Querier::samples` calls. Direct sample calls retain
their normal range trimming.

Blocks, persisted head chunks and reconstructed scalar/histogram WAL/WBL
chunks support the hint. OOO chunks retain their replay cap boundaries and
histogram appender cuts. Active OOO runs enter composite formation together,
then range overlap and whole-composite tombstones determine selection.
The [Go oracle](../../../testdata/tsdb/untrimmed/README.md) covers 1,008 queries and
documents permitted duplicate-source values separately from exact checks.
The [scalar replay oracle](../../../testdata/tsdb/scalar-replay/README.md) adds 1,536
exact scalar query cases. The [histogram replay oracle](../../../testdata/tsdb/histogram-replay/README.md)
adds 1,248 exact queries and direct consuming seeks per backend. The
[OOO histogram oracle](../../../testdata/tsdb/ooo-histogram/README.md) adds 3,136
full-field query cases and direct consuming seeks per backend. In-order scalar cuts depend on `ReplayOptions::samples_per_chunk`,
`chunk_range_ms` and `float_chunk_encoding`; match the intended Go reopen settings.

## Merged-output limits

`limit: n` requests at most `n` unique series in lexicographic label order from
a merged query. Zero disables truncation. All sources for the last selected
label set are retained, including their samples. Each selection has its own
result limit. The shared `max_series` resource quota still counts emitted
series and returns an error when exhausted.

The pinned Go implementation applies this hint only when multiple source
queriers participate. A direct block query ignores it. Store applies it when
at least two blocks overlap the query range. Tsdb counts each overlapping block
and, when opened, one combined in-order/out-of-order head querier. An empty
head or a source with no matching series still counts. A head-only query
ignores the hint, even when it contains both in-order and out-of-order data.

Go opens a head querier when the query's inclusive end reaches the global
in-order head minimum, or the query overlaps the global out-of-order bounds.
Rust uses the equivalent half-open comparison. Accepted WBL timestamps and
attached persisted OOO chunks extend those bounds. Later mmap markers or
replay-generation resets do not shrink them. These are source-creation rules,
distinct from label discovery's metadata window and individual series presence.

For example, a database containing only a block covering `[0, 21)` seeds an
empty head at timestamp 21. Querying `[0, 21)` ignores `limit`; `[0, 22)` applies
it because Go creates both block and empty-head queriers. This behavior is
intentional compatibility with the pinned Go implementation.

Selection keeps one current series per source in a heap. The first iteration
initializes each source; subsequent iterations advance only sources consumed
by the previous result. A limit stops before that advancement, so metadata
errors beyond the returned prefix remain unread. Each result retains all
sources with identical labels and owns its memory reservation independently
of the selection. Finishing, cancellation or errors release cursor workspace.

Matcher postings and head reference sets are still materialized when selection
is created. The result limit does not bound that memory or work. Sample
payloads remain lazy. The [metadata-error oracle](../../../testdata/tsdb/LAZY-SELECTION.md)
compares 48 direct Go corruption cases, including first-result failures and
errors suppressed by a merged limit.

The [Go limit oracle](../../../testdata/tsdb/SELECT-LIMITS.md) covers 5,280 cases with
no exceptions. [The reader API audit](reader-api-parity.md) tracks remaining
selection hints and other reader capabilities.
