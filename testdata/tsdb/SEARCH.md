# Scored metadata search oracle

`search.json` records direct `storage.Searcher` calls against Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f`. It covers 4,032 cases: seven sources,
four ranges, four matcher sets, four filters, three orders and limits 0/1/3.
Each case searches names plus values of `__name__`, `id`, `opt`, `region` and an
absent label. Scores and output order compare exactly, without exceptions.

Sources include block indexes v1/v2/v3, a three-block merge, and full-directory
`discovery`, `st` and `semantic` fixtures. Cases cover explicit empty versus
missing labels, cross-source duplicates, tombstones, outside-block metadata,
head bounds and OOO-only time windows. Filters accept all, reject all, accept
an `s` prefix or empty value at score 0.5, and use a deterministic UTF-8 byte
sum modulo 17 divided by 16 while rejecting byte lengths congruent to 2 modulo
3. The weighted filter creates nontrivial ranking and score ties with exactly
representable scores.

Tests use both buffered and mmap readers with zero series/sample/chunk-byte
quotas. Separate tests remove payload files, prove memory release after iterator
exhaustion/drop, and show that results outlive their querier/filter. Like Go's
materialized sets, collected results ignore later cancellation. Units cover
fixed-budget replacement, invalid scores, callback-triggered cancellation,
failed-source isolation and signed-zero score ties. Go documents the finite
`[0, 1]` score contract; Rust rejects violations rather than promising Go
behavior for invalid callback outputs. Failing sources are covered by the
[search-errors oracle](search-errors/README.md).

Reproduce from the pinned Prometheus checkout:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-search-fixtures.go /absolute/path/to/prometheus.rs /tmp/search.json
```

The generator uses actual block, merged and database queriers. It clones returned
strings before closing mapped readers, closes every result set, and reopens
private directory copies. Two generations on 2026-11-10 were byte-identical.
Normal Rust tests require no Go installation.
