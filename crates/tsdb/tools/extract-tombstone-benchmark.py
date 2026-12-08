"""Copy an immutable block and optionally apply one recorded Go tombstone case."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("fixtures", type=Path)
parser.add_argument("output", type=Path)
parser.add_argument("case", choices=["healthy", "case-0", "case-6", "case-834"])
args = parser.parse_args()
raw = None
if args.case != "healthy":
    rows = subprocess.check_output(
        ["zstd", "-dc", str(args.fixtures / "queries.jsonl.zst")], text=True
    )
    case = next(row for row in map(json.loads, rows.splitlines()) if row["name"] == args.case)
    raw = bytes.fromhex(case["stones"]["hex"])
shutil.copytree(args.fixtures / "input", args.output)
if raw is not None:
    (args.output / "tombstones").write_bytes(raw)
print(args.case, args.output)
