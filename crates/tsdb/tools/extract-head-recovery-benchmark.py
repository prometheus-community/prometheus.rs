#!/usr/bin/env python3
"""Extract the three opening workloads from an uncompressed recovery oracle."""
import json
from pathlib import Path
import sys

if len(sys.argv) != 3:
    raise SystemExit("usage: extract-head-recovery-benchmark.py INPUT_JSONL NEW_DIRECTORY")
source, destination = map(Path, sys.argv[1:])
destination.mkdir(parents=True, exist_ok=False)
names = {
    f"{damage}-ooo-false-wal-true-block-false"
    for damage in ("healthy", "crc-middle", "length-large-valid")
}
with source.open() as stream:
    for line in stream:
        case = json.loads(line)
        if case["name"] not in names:
            continue
        root = destination / case["name"]
        for relative, encoded in case["files"].items():
            path = root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(bytes.fromhex(encoded))
        names.remove(case["name"])
if names:
    raise SystemExit(f"missing oracle cases: {sorted(names)}")
