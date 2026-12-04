# Series-only and inert selection hints

`tools/generate-series-only-fixtures.go` queries Prometheus
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f` through its real block, merged and
full-directory queriers. Run from that Go checkout:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-series-only-fixtures.go /path/to/prometheus.rs /tmp/series-only.json
```

The 3,168 cases cover 11 sources, six time ranges, two matcher sets, two shard
settings, two limits, normal/untrimmed selection, and three function hints:
empty, `series`, and `rate`. The `rate` controls additionally set Step, Range,
Grouping, By, ProjectionLabels and ProjectionInclude. Those controls return the
same labels and timestamps as the ordinary TSDB path. `series` preserves
selected labels while returning no samples; the Go generator also checks that
seeking and advancing the empty iterators remains empty.

Sources reuse the query/index-v1/index-v3 fixtures, single/duplicate/mixed
stores, the three overlapping store-merge blocks, a block-only TSDB with an
empty head, and discovery/ST/checkpoint head directories. Go reopens temporary
copies using the same documented replay settings as the selection-limit oracle.
No fixture inputs or the Go repository are modified.

`tests/select_limits.rs` compares full ordered labels and sample timestamps
with both buffered and mmap readers. Series-only queries use zero sample and
chunk budgets; native and float-projected iterators and repeated consuming seeks
remain empty. Separate regressions cover shared series quotas, cancellation,
fused errors and corrupt payloads skipped only by series-only handles.
The existing 48 metadata-corruption cases also run with series-only selection,
preserving error positions and suppression after a merged result limit.

Two independent generations are byte-identical. `series-only-provenance.json`
records hashes of the generator, outputs and existing inputs. Per-selection
time-range overrides, alternate backends and exhaustive fuzzing are not proven
by this corpus.
