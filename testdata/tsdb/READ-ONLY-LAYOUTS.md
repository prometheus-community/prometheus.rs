# Go DBReadOnly layouts and discovery

`tools/generate-read-only-layouts.go` runs actual `DBReadOnly` operations at
Prometheus `bd517f6636ce1b6263dada9dfecb3fe92c84d96f`, with Go 1.26.10.
It reuses input specifications from three existing differential corpora, then
recomputes every expected result through the read-only API:

- 210 block-order layouts, including 1/2/12/13/16/32/64 blocks, equal minima,
  varying maxima and the Go sort's partition thresholds.
- 147 eligibility layouts, including deletable blocks, cyclic/self ancestry,
  healthy/corrupt parents and children, malformed headers, and legacy metadata.
- 83 metadata layouts with directory/metadata identity differences, case
  normalization, duplicate/null fields and repeated identities.
- Seven missing-WAL layouts that expose the cutoff of the last sorted block,
  plus empty databases with and without a WAL.

No expected order, sample winner or error is copied from the default DB oracle.
The normalized input specification is embedded in each JSONL record; only the
64 official Go-written block templates and the existing three-sample WAL are
external inputs. Non-head layouts receive an empty WAL unless explicitly absent.
The generator requires `zstd` to read its source specifications.

## Observed differences and fixes

Go DBReadOnly skips metadata-v2 blocks. Default Go DB startup repairs them before
its discovery pass; the read-only entry point never invokes that repair. The
old shared Rust policy retained a legacy child in `eligibility-version-child`,
returning directories `[1,2,3]` where Go returned `[1,3]`. Read-only discovery now
uses strict metadata-v1 acceptance and retains a diagnostic for the skipped
block. Default Store/Tsdb legacy interpretation remains covered separately.

Direct `DBReadOnly.Block` rejects missing chunk directories and malformed segment
headers. Rust's direct helper previously returned such a block, including the
bad-magic parent in `eligibility-chunk-magic-block-1`. It now checks directory
presence and segment headers before caching/returning the block. Payload CRC
and sample decoding remain lazy. Both fixes preserve immutable input bytes.

## Exact comparisons

Each backend compares all 449 layouts through `ReadOnlyDb` and the block order
through `Store::open_read_only`. Thirteen layouts fail discovery. Direct helper
checks run before discovery, including calls after failed direct access. Cached
Rust handles run successive high and low query windows, including replay errors.

Per backend, the corpus checks:

| Observation | Count |
| --- | ---: |
| Direct block calls | 6,925 |
| Direct block errors | 503 |
| Query cases, each using sample and chunk APIs | 16,164 |
| Query construction errors | 672 |
| Selected sample series | 13,690 |
| Complete scalar timestamp/ST/value-bit tuples | 38,476 |
| Consuming seek results | 82,140 |
| Exact encoded chunks, with bounds and codec | 13,676 |
| Label-name/value calls | 46,476 |
| Scored label-name/value searches | 46,476 |

Six source windows, two selection windows and three regex matchers exercise
source participation, duplicate sample winners and cutoff boundaries. Label
limits cycle through zero, one and two in both smallest and arbitrary-subset
modes. Search cycles all three orderings with deterministic fractional scores.
This corpus's labels are deliberately small (`__name__` and an absent label);
it does not establish all richer-label or combined-head discovery behavior.

All labels, scalar bits, STs, chunk bytes and search scores compare exactly.
Expected corruption identities compare as sorted sets because Go error-map
iteration is unspecified. Rust also verifies unchanged files after direct
failures, discovery and queries. Case-insensitive filesystems skip the one
layout requiring two names differing only by case, with explicit count changes.
Local Linux ran all layouts; macOS/Windows execution remains unverified.

## Reproduction

From the pinned Prometheus checkout, choose a new output path:

```sh
go run /path/to/prometheus.rs/crates/tsdb/tools/generate-read-only-layouts.go /path/to/prometheus.rs /tmp/read-only-layouts.jsonl
zstd -f /tmp/read-only-layouts.jsonl -o /path/to/prometheus.rs/testdata/tsdb/read-only-layouts.jsonl.zst
```

Two independent final generations are byte-identical.
[Provenance](read-only-layouts-provenance.json) records generator, input and
output hashes. Broader simultaneous component errors, malformed/fuzz inputs,
platform execution and richer read-only discovery remain separate work. The
read-only audit tracks the remaining
scope; the [head recovery corpus](HEAD-RECOVERY.md) covers persisted corruption.
