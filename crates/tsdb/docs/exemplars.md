# Exemplar reading

`Tsdb::exemplar_querier(range)` reads retained checkpoint/WAL exemplars using a
half-open millisecond range. Opening defaults to no exemplar retention, matching
Go's disabled-by-default storage. Configure the global capacity and lateness:

```rust,no_run
use prometheus_tsdb::{Matcher, ReplayOptions, Tsdb};

let db = Tsdb::open_with_options("data", ReplayOptions {
    max_exemplars: 100_000,
    exemplar_out_of_order_window_ms: 60_000,
    ..Default::default()
})?;
let matchers = [Matcher::equal("job", "api")];
let querier = db.exemplar_querier(0..1_000_000)?;
for series in querier.select(&[&matchers])? {
    let series = series?;
    for exemplar in series.exemplars() {
        println!("{} {}", exemplar.timestamp, exemplar.value);
    }
}
# Ok::<(), prometheus_tsdb::Error>(())
```

Matcher groups combine with OR, and matchers within each group combine with
AND. `select(&[])` returns nothing; `select(&[&[]])` selects all series with
retained exemplars in the range. Missing labels match the empty string directly,
without the indexed-empty shortcut used by sample selection. Series are sorted
lexicographically by labels, exemplars by timestamp. Equal timestamps preserve
ingestion order. Blocks and tombstones do not participate in exemplar selection.

Results borrow labels and contiguous exemplar slices from the immutable TSDB.
They may outlive the querier and selection iterator, but not the TSDB. Selection
uses binary searches for the requested timestamp range and allocates no result
copies. New queriers get independent `QueryOptions`; clones share accounting.
Each result counts toward `max_series`, each exemplar toward `max_samples`.
An over-budget group returns an error without partially emitting its slice.
Cancellation/deadlines are cooperative, and errors fuse the iterator. Loaded
exemplar storage belongs to the replay budget, not query working memory.

## Replay rules

The global ring evicts the oldest ingestion, irrespective of timestamps. Go's
`MaxExemplars` corresponds to `max_exemplars`. Go uses `OutOfOrderTimeWindow`
for exemplars; the Rust `exemplar_out_of_order_window_ms` option applies only to
exemplars. Negative windows normalize to zero. Older timestamps must fall
strictly inside the window relative to the newest exemplar in the same series.

The WAL does not preserve whether a timestamp was explicitly supplied. Like Go,
replay sets `has_timestamp` to false. Duplicate comparison against the newest
exemplar therefore ignores timestamps: equal labels and equal floating-point
values are a no-op, even at different timestamps. Signed zeros compare equal;
NaNs do not. Accepted duplicate no-ops still update the series' latest accepted
exemplar timestamp for startup GC. A non-newest timestamp already present during
OOO insertion is also a no-op, irrespective of value or labels.

Same-timestamp entries cannot decrease value or, at equal value, label hash.
The hash uses the pinned Go default `stringlabels` length-prefixed encoding;
Go's alternative label builds use different hashes and can accept different ties.
Exemplar labels have Go's 128-Unicode-rune total limit. Rejected labels or
out-of-order exemplars are skipped, while allocation/cancellation errors fail
opening. Recorded label order and floating-point bits are retained.

Replay resolves reference aliases and skips unknown references and timestamps
before the effective persisted cutoff. WBL exemplar records are ignored. The
exemplar ring is independent of sample-series GC: retained exemplars can remain
queryable after the associated sample definition disappears. Recent accepted
exemplars can also preserve empty sample definitions, even after ring eviction.

The replay budget accounts ring capacity, retained labels, series indexing and
the temporary sorted result vectors. Eviction releases payload/index charges;
record decoding remains bounded separately by `max_record_bytes`. This is a
conservative working allowance, not a process RSS limit.

The [Go fixture](../../../testdata/tsdb/exemplars/README.md) records 4,050 queries per
backend and startup GC across 75 configurations. The
benchmark evidence measures borrowed queries.
The broader reader/querier goal remains active.
