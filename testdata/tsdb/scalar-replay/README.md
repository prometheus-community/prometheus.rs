# Scalar WAL replay chunk oracle

The generator uses Prometheus commit
`bd517f6636ce1b6263dada9dfecb3fe92c84d96f` to write a WAL, append scalar chunks,
reopen private database copies, inspect head chunk metadata and query samples.
The saved input is never opened for writing by tests.

`sizes.json` contains 27,600 official Go appender byte lengths, checked after
every append. Eight datasets cover regular, constant and changing sample rates,
raw floating-point bits, timestamp jitter, changing/absent start timestamps,
stale markers, signed zero, NaN payloads and timestamps crossing zero. Both
classic XOR and XOR2 are included. The deleted series has prefix and suffix
tombstones, including a fully deleted newest chunk for small chunk targets.

`expected.json` contains 16 reopen configurations: two scalar encodings,
sample targets 1/4/120/10,000 and chunk ranges 500/7,200,000 milliseconds.
Tests compare all 128 series' actual chunk bounds and sample counts. Six query
ranges with trimming on/off produce 1,536 exact membership and sample checks
per backend. Expected positions refer to the original `sizes.json` points;
the Go generator asserts every output's timestamp, value bits and start
timestamp before recording its position. Rust compares those fields again.
Consuming seek expectations derive from each independently obtained Go output.

The large sample target exercises the byte threshold. Constant values, changing
rates and small targets also exercise time prediction and the doubled sample
cap. Rust tracks encoded length without allocating encoded bytes. The fixtures
do not establish exhaustive float-window or extreme timestamp coverage, nor
histogram chunk reconstruction or mixed scalar/histogram appender normalization.

Use the same reopen options when comparing readers. Rust and Go both default
to classic XOR, which drops recorded start timestamps; XOR2 preserves them.
The fixture explicitly configures both implementations.

Reproduce from the pinned Prometheus checkout into a fresh directory:

```sh
go run /absolute/path/to/prometheus.rs/crates/tsdb/tools/generate-scalar-replay-fixtures.go /tmp/scalar-replay
```

Two final generations were byte-identical on 2026-11-10. `provenance.json`
records the generator and data digests. Normal Rust tests require no Go tools.
