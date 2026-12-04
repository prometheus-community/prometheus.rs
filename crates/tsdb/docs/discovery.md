# Label discovery

`label_names` and `label_values` return sorted, unique borrowed strings. They
read label metadata without decoding chunks or checking sample presence and
tombstones. This follows the pinned Prometheus Go label APIs. A deleted sample
does not remove its series' labels from discovery.

`Querier` examines the whole block index, even when its query interval falls
outside the block. `StoreQuerier` first chooses blocks whose metadata overlaps
the half-open query range. `TsdbQuerier` additionally includes head metadata
when the query overlaps the overall in-order head bounds. Neither applies
per-series time filtering. Empty and reversed ranges use the same comparisons
as Go with `maxt = end - 1`: a block participates when `max_time > start` and
`min_time < end`, the head when `head_min < end` and `head_max >= start`. So
`a..a` still returns labels from a source spanning `a`, as Go does. A block
querier always exposes its index metadata.

Go seeds head bounds from the last ordinary block's end during database open,
then expands them during WAL replay. The bounds can include gaps, discarded
replay generations and rejected non-increasing samples. Startup garbage
collection removes definitions without chunks or samples. It retains
tombstoned series and series with only out-of-order samples. Go's DB wrapper
delegates label discovery to the in-order head querier: out-of-order-only query
ranges do not widen that metadata window.

## Output limits and resources

Block, Store, Tsdb, head and merge queriers offer `label_names_with_hints` and `label_values_with_hints`.
`LabelHints { limit: n, ..Default::default() }` retains at most the
lexicographically smallest `n` unique results across sources. Zero means
unlimited. The Rust default keeps `limit_smallest: true` for compatibility.
Set `limit_smallest: false` to permit each source to return any bounded subset,
matching Go's `LimitSmallest: false`. Results remain sorted and unique. Label
names always select the smallest names, as Go does in either mode.

Value limits apply within each block/head source, then the source results are
merged, deduplicated and truncated in alphabetical order. Later sources still
participate even when earlier sources fill the limit. With cross-label
predicates, first matching series references determine the arbitrary subset.
For unfiltered/own-label head discovery and v1 map iteration, Go does not promise
a particular subset; Rust uses deterministic traversal without promising the
same subset as any particular Go replay. `HeadIndexReader` supports both modes
with its existing in-order and combined discovery windows.

The [label-hints oracle](../../../testdata/tsdb/LABEL-HINTS.md) checks 14,300 cases:
99,818 exact value results and 282 contract checks where Go permits any subset,
plus exact name results. It includes 362 deterministic results that differ
between modes.

The output collector bounds retained string references during collection,
rather than collecting every result before truncating. Unfiltered block
discovery and value predicates on the requested label use sorted index keys
and stop when later values cannot improve the result. Other predicates combine
postings and visit label records without allocating chunk metadata. Head
discovery scans retained label sets in reference order. Arbitrary subsets stop
once a source has enough distinct values. Merging them retains at most one
source limit and one global limit at a time; candidate postings remain materialized.

`QueryOptions` memory, cancellation and deadline controls apply. Discovery does
not consume series/sample output quotas or read chunks. A result limit is
distinct from a resource limit: the former truncates results, while the latter
returns an error. Candidate postings can still require memory proportional to
the matching series count; `LabelHints` bounds result storage, not all query
workspace.

## Explicit empty values

Go's postings shortcuts distinguish an indexed empty value from a missing
label in some cases. For example, predicates `opt=""` select series
missing `opt`, while `opt!=""` include every indexed `opt`, even an explicit
empty value. The exact shortcuts also depend on other predicates on the same
label. This is distinct from evaluating `labels.Matcher.Matches("")` directly.

Go's label-value fast path evaluates predicates on values directly when every
predicate refers to the requested label. Consequently, querying values of
`opt` with `opt=""` can return `[""]`, while querying names or another label
with that predicate selects missing-label series. Rust discovery preserves
these observable differences. When querying values with cross-label predicates,
requested-label predicates also filter the candidate values directly before
postings intersection; explicit empty values must pass both checks. Sample
selection and discovery now share the same Go postings semantics. `Matcher::matches` remains direct value evaluation;
it does not implement conjunction-dependent postings shortcuts.

The [Go oracle](../../../testdata/tsdb/DISCOVERY.md) covers block, store and replayed
head discovery through both buffered and mapped access.

## Scored search

The same queriers expose `search_label_names(matchers, hints)` and
`search_label_values(name, matchers, hints)`, returning `Result<SearchResults>`.
`SearchHints` contains an optional scoring function, a result limit and one of
`ValueAsc`, `ValueDesc` or `ScoreDesc`. Score ordering breaks ties by ascending
text. A missing filter accepts every value with score 1. Zero limit is unlimited.
Metric-name search uses label-value search for `__name__`.

A filter returns `None` to reject a value or `Some(score)` to accept it. Scores
must be finite and in `[0, 1]`; invalid accepted scores return an error, which
Go documents but does not check. The
function must produce the same score for a value across calls and sources,
matching Go's storage contract. It is borrowed only during collection and must
be `Sync`, so the same hints can be shared by concurrent queries. Callback order
and call count are unspecified. The callback's own allocations are caller-owned.

Search shares discovery's source windows, empty-label matcher semantics and
metadata-only behavior. Limits apply after filtering, ranking and deduplication
across sources. The bounded collector retains at most the requested number of
ranked results. Sorted index scans stop when later values cannot improve a
value-ordered result, scanning backwards for bounded descending searches.
Unlimited searches collect in ascending order before the final sort. Score ranking
with a filter examines every candidate. Cross-label postings and head scans can
still require more workspace than the result bound.

Collection and ranking occur when the search method is called. The returned
fallible iterator borrows strings from the database, not the querier or filter.
It retains its query workspace until exhaustion or drop; `Drop` replaces Go's
explicit `Close`. Cancellation is checked during collection and after callback
execution; consuming results does not observe it, like Go. Errors fuse the
iterator. As in Go, a source whose index read fails contributes nothing:
surviving results come first, then one error (`ErrorKind::SearchSources` for
several). Cancellation, limits and invalid scores fail the call instead. Series,
sample and chunk-read quotas do not count metadata search results.

The [search oracle](../../../testdata/tsdb/SEARCH.md) compares 4,032 direct Go cases
without exceptions; the [search-errors oracle](../../../testdata/tsdb/search-errors/README.md)
adds 7,568 failing-source cases. The broader [API audit](reader-api-parity.md) identifies
remaining reader capabilities; scored search does not complete reader parity.
