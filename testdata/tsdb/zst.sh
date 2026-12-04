#!/usr/bin/env bash
# Packs or unpacks the large JSON fixtures, which are stored zstd-compressed.
# Generators read and write plain JSON: run `unpack` before regenerating and
# `pack` afterwards. Provenance hashes are of the decompressed JSON.
set -euo pipefail

cd "$(dirname "$0")"

files=(
    block-reader/expected.json
    discovery.json
    encodings/expected.json
    exemplars/expected.json
    histogram-projection/expected-float.json
    histogram-projection/expected.json
    histogram-replay/expected.json
    matchers.json
    ooo-histogram/expected.json
    scalar-encoding.json
    scalar-replay/expected.json
    scalar-replay/sizes.json
    search.json
    selection-range.json
    select-limits.json
    series-only.json
    untrimmed/expected.json
    write-api/compaction.json
    write-api/deletion.json
    write-api/scenarios.json
)

case "${1:-}" in
pack)
    for f in "${files[@]}"; do
        zstd -19 -q -f --rm "$f" -o "$f.zst"
    done
    ;;
unpack)
    for f in "${files[@]}"; do
        zstd -d -q -f "$f.zst" -o "$f"
    done
    ;;
*)
    echo "usage: $0 pack|unpack" >&2
    exit 2
    ;;
esac
